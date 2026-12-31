// SPDX-License-Identifier: Apache-2.0

package jepsen

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	mrand "math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/server"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// resolveAgentBinary locates the compiled //cmd/agent binary in Bazel runfiles.

func resolveAgentBinary(t *testing.T) string {
	t.Helper()
	var candidates []string
	srcdir := os.Getenv("TEST_SRCDIR")
	if rloc := os.Getenv("SYNOD_AGENT_BIN"); rloc != "" {
		if srcdir != "" {
			candidates = append(candidates, filepath.Join(srcdir, rloc))
		}
		candidates = append(candidates, rloc)
	}
	if srcdir != "" {
		ws := os.Getenv("TEST_WORKSPACE")
		if ws == "" {
			ws = "_main"
		}
		candidates = append(candidates,
			filepath.Join(srcdir, ws, "cmd", "agent", "agent_", "agent"),
		)
	}
	candidates = append(candidates,
		"../../cmd/agent/agent_/agent",
		"cmd/agent/agent_/agent",
	)
	for _, p := range candidates {
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			abs, err := filepath.Abs(p)
			if err == nil {
				return abs
			}
			return p
		}
	}
	t.Fatalf("could not locate //cmd/agent binary in runfiles (checked %v)", candidates)
	return ""
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestJepsen_CheckerSelfTest verifies that the exact Wing & Gong register
// linearizability checker and lock mutual-exclusion checker accept valid
// concurrent histories (including indeterminate OpInfo timeouts) and reject
// stale reads, double-CAS wins, and overlapping leases.
func TestJepsen_CheckerSelfTest(t *testing.T) {
	validHistory := []HistoryOp{
		{ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "v1", Outcome: OpOk, InvokeNs: 10, CompleteNs: 50},
		// Indeterminate concurrent write that actually took effect right after v1:
		{ID: 2, Client: 1, Type: OpCAS, Expected: "v1", Value: "v2", Outcome: OpInfo, InvokeNs: 20, CompleteNs: 90},
		{ID: 3, Client: 2, Type: OpRead, Value: "v2", Outcome: OpOk, InvokeNs: 60, CompleteNs: 80},
	}
	if ok, witness := CheckLinearizableRegister("", validHistory); !ok {
		t.Fatalf("expected valid history to linearize, got:\n%s", witness)
	}

	// Double-CAS win: two concurrent CAS("" -> "v1") both returning OpOk is impossible!
	doubleCAS := []HistoryOp{
		{ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "v1", Outcome: OpOk, InvokeNs: 10, CompleteNs: 50},
		{ID: 2, Client: 1, Type: OpCAS, Expected: "", Value: "v1", Outcome: OpOk, InvokeNs: 15, CompleteNs: 55},
	}
	if ok, _ := CheckLinearizableRegister("", doubleCAS); ok {
		t.Fatalf("expected checker to reject duplicate concurrent CAS(\"\"->\"v1\") wins")
	}

	// Stale read after completed write:
	staleRead := []HistoryOp{
		{ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "v1", Outcome: OpOk, InvokeNs: 10, CompleteNs: 30},
		{ID: 2, Client: 1, Type: OpRead, Value: "", Outcome: OpOk, InvokeNs: 40, CompleteNs: 60},
	}
	if ok, _ := CheckLinearizableRegister("", staleRead); ok {
		t.Fatalf("expected checker to reject stale read after completed write")
	}

	// Overlapping exclusive lock leases by distinct holders on the same key:
	overlappingLeases := []LockLeaseInterval{
		{Holder: "agent-a", KeyPath: "/jobs/_lockable", AcquiredDoneNs: 100, ReleasedStartNs: 300},
		{Holder: "agent-b", KeyPath: "/jobs/_lockable", AcquiredDoneNs: 200, ReleasedStartNs: 400},
	}
	if ok, _ := CheckExclusiveLocks(overlappingLeases); ok {
		t.Fatalf("expected lock checker to reject overlapping leases held by distinct agents")
	}

	// Overlapping leases on DISTINCT lock keys are valid:
	distinctKeyLeases := []LockLeaseInterval{
		{Holder: "agent-a", KeyPath: "/jobs/a/_lockable", AcquiredDoneNs: 100, ReleasedStartNs: 300},
		{Holder: "agent-b", KeyPath: "/jobs/b/_lockable", AcquiredDoneNs: 200, ReleasedStartNs: 400},
	}
	if ok, witness := CheckExclusiveLocks(distinctKeyLeases); !ok {
		t.Fatalf("expected lock checker to allow overlapping leases on distinct keys, got: %s", witness)
	}

	// OpWrite, OpFail, and unlinearized OpInfo (skipped when incompatible with later reads):
	writeFailInfo := []HistoryOp{
		{ID: 1, Client: 0, Type: OpWrite, Value: "w1", Outcome: OpOk, InvokeNs: 10, CompleteNs: 20},
		{ID: 2, Client: 1, Type: OpCAS, Expected: "w1", Value: "bad", Outcome: OpFail, InvokeNs: 25, CompleteNs: 35},
		{ID: 3, Client: 2, Type: OpCAS, Expected: "w1", Value: "ghost", Outcome: OpInfo, InvokeNs: 30, CompleteNs: 90},
		{ID: 4, Client: 3, Type: OpRead, Value: "w1", Outcome: OpOk, InvokeNs: 40, CompleteNs: 50},
	}
	if ok, witness := CheckLinearizableRegister("", writeFailInfo); !ok {
		t.Fatalf("expected write/fail/unapplied-info history to linearize, got:\n%s", witness)
	}

	// EDN history export writes expected event lines to TEST_UNDECLARED_OUTPUTS_DIR:
	ednDir := t.TempDir()
	t.Setenv("TEST_UNDECLARED_OUTPUTS_DIR", ednDir)
	if err := ExportJepsenEDN("selftest.edn", writeFailInfo); err != nil {
		t.Fatalf("ExportJepsenEDN: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(ednDir, "selftest.edn"))
	if err != nil || !strings.Contains(string(data), ":type :invoke") || !strings.Contains(string(data), ":type :info") {
		t.Fatalf("unexpected EDN output (err=%v): %s", err, string(data))
	}
}

// TestJepsen_MajorityQuorumUnderMinorityPartition verifies that a 5-node Synod
// cell partitioned into a 2-node minority {0,1} and a 3-node majority {2,3,4}
// refuses writes on the isolated minority, sustains linearizable transitions on
// the majority, and converges all 5 nodes once the partition heals.
func TestJepsen_MajorityQuorumUnderMinorityPartition(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     5,
		EnableMTLS:   false,
		SyncInterval: 150 * time.Millisecond,
	})

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }
	var history []HistoryOp
	opID := 0

	// Partition {0, 1} away from {2, 3, 4} via TCP RST cuts.
	c.Mesh.Partition([]int{0, 1}, ModeCutRST)

	// Minority node 0 must fail to commit a majority write within its deadline.
	invMin := nowNs()
	minCtx, minCancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	minResp, minErr := c.UserClient[0].CompareAndWrite(minCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/reg",
		OldValue: nil,
		NewValue: []byte("minority-ghost"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	minCancel()
	doneMin := nowNs()
	if minErr == nil && minResp.GetSuccess() {
		t.Fatalf("2-of-5 minority partition unexpectedly committed majority write!")
	}
	minOutcome := OpFail
	if minErr != nil {
		minOutcome = OpInfo
	}
	history = append(history, HistoryOp{
		ID: opID, Client: 0, Type: OpCAS, Expected: "", Value: "minority-ghost",
		Outcome: minOutcome, InvokeNs: invMin, CompleteNs: doneMin, Note: "minority-node-0",
	})
	opID++

	// Majority partition {2, 3, 4} executes sequential CAS transitions and synced reads.
	cur := ""
	for step := 1; step <= 3; step++ {
		next := fmt.Sprintf("maj-v%d", step)
		targetIdx := 2 + (step % 3)
		inv := nowNs()
		wCtx, wCancel := context.WithTimeout(context.Background(), 30*time.Second)
		var oldBytes []byte
		if cur != "" {
			oldBytes = []byte(cur)
		}
		resp, err := c.UserClient[targetIdx].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/reg",
			OldValue: oldBytes,
			NewValue: []byte(next),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		wCancel()
		done := nowNs()
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("majority write step %d on node %d failed: err=%v msg=%s", step, targetIdx, err, resp.GetMessage())
		}
		history = append(history, HistoryOp{
			ID: opID, Client: 1, Type: OpCAS, Expected: cur, Value: next,
			Outcome: OpOk, InvokeNs: inv, CompleteNs: done, Note: fmt.Sprintf("node-%d", targetIdx),
		})
		opID++
		cur = next

		// Sync majority peers so quorum read across {2,3,4} observes the committed step.
		for idx := 2; idx < 5; idx++ {
			sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
			c.Nodes[idx].Cell.SyncWithPeers(sCtx)
			sCancel()
		}
		rIdx := 2 + ((step + 1) % 3)
		rInv := nowNs()
		rCtx, rCancel := context.WithTimeout(context.Background(), 3*time.Second)
		rResp, rErr := c.UserClient[rIdx].Read(rCtx, &paxosv1.ReadRequest{
			Key:    "/jepsen/reg",
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		rDone := nowNs()
		if rErr != nil {
			t.Fatalf("majority read step %d on node %d failed: %v", step, rIdx, rErr)
		}
		history = append(history, HistoryOp{
			ID: opID, Client: 2, Type: OpRead, Value: string(rResp.GetValue()),
			Outcome: OpOk, InvokeNs: rInv, CompleteNs: rDone, Note: fmt.Sprintf("node-%d", rIdx),
		})
		opID++
	}

	// Heal the partition and verify all 5 nodes converge to `cur` without minority ghost data.
	c.Mesh.HealAll()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		allConverged := true
		for i, n := range c.Nodes {
			sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
			n.Cell.SyncWithPeers(sCtx)
			sCancel()
			v, _, _, _, err := n.Store.GetKVEntry("/jepsen/reg")
			if err != nil || string(v) != cur {
				allConverged = false
				_ = i
			}
		}
		if allConverged {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i, n := range c.Nodes {
		v, _, _, _, err := n.Store.GetKVEntry("/jepsen/reg")
		if err != nil || string(v) != cur {
			t.Fatalf("node %d failed to converge after partition heal: got %q (err=%v), want %q", i, string(v), err, cur)
		}
	}

	_ = ExportJepsenEDN("majority_partition.edn", history)
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("linearizability violation under minority partition:\n%s", witness)
	}
}

// TestJepsen_MTLSFlappingPartitionsAndJitter runs a 3-node TLS 1.3 mTLS cell
// through rotating single-node TCP RST partitions and fixed per-chunk link
// delays, verifying linearizability and post-heal convergence.
func TestJepsen_MTLSFlappingPartitionsAndJitter(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   true,
		SyncInterval: 100 * time.Millisecond,
	})

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }
	var history []HistoryOp
	opID := 0
	cur := ""

	for round := 0; round < 3; round++ {
		isolated := round % 3
		c.Mesh.HealAll()
		c.Mesh.SetGlobalDelay(5 * time.Millisecond)
		c.Mesh.Isolate(isolated, ModeCutRST)

		// Pick one of the two healthy nodes to drive the next transition.
		healthyA := (isolated + 1) % 3
		healthyB := (isolated + 2) % 3
		sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
		c.Nodes[healthyA].Cell.SyncWithPeers(sCtx)
		c.Nodes[healthyB].Cell.SyncWithPeers(sCtx)
		sCancel()

		next := fmt.Sprintf("mtls-r%d", round)
		var oldBytes []byte
		if cur != "" {
			oldBytes = []byte(cur)
		}
		inv := nowNs()
		wCtx, wCancel := context.WithTimeout(context.Background(), 30*time.Second)
		resp, err := c.UserClient[healthyA].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/mtls",
			OldValue: oldBytes,
			NewValue: []byte(next),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		wCancel()
		done := nowNs()
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("round %d (isolated=%d): write on healthy node %d failed: err=%v msg=%s",
				round, isolated, healthyA, err, resp.GetMessage())
		}
		history = append(history, HistoryOp{
			ID: opID, Client: 0, Type: OpCAS, Expected: cur, Value: next,
			Outcome: OpOk, InvokeNs: inv, CompleteNs: done, Note: fmt.Sprintf("healthy-%d", healthyA),
		})
		opID++
		cur = next

		// Heal and wait until the previously isolated node reconnects and catches up
		// `cur` before rotating the fault to isolate a different node in the next round.
		c.Mesh.HealAll()
		healed := false
		healDeadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(healDeadline) {
			hCtx, hCancel := context.WithTimeout(context.Background(), 3*time.Second)
			for _, n := range c.Nodes {
				n.Cell.SyncWithPeers(hCtx)
			}
			hCancel()
			v, _, _, _, err := c.Nodes[isolated].Store.GetKVEntry("/jepsen/mtls")
			if err == nil && string(v) == cur {
				healed = true
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !healed {
			t.Fatalf("round %d: isolated node %d did not catch up %q after partition heal", round, isolated, cur)
		}
	}

	_ = ExportJepsenEDN("mtls_flapping.edn", history)
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("linearizability violation under mTLS flapping nemesis:\n%s", witness)
	}
}

// TestJepsen_AsymmetricBridgePartitionConvergence injects an asymmetric bridge
// topology (node 0 <-> node 1 <-> node 2, while node 0 and node 2 cannot reach
// each other directly) and verifies consensus through bridge node 1 and full
// Watch / state convergence.
func TestJepsen_AsymmetricBridgePartitionConvergence(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 100 * time.Millisecond,
	})
	// Cut 0 <-> 2 directly; node 1 bridges both!
	c.Mesh.Link(0, 2).SetMode(ModeCutRST)
	c.Mesh.Link(2, 0).SetMode(ModeCutRST)

	wCtx, wCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer wCancel()
	watchStream, err := c.UserClient[2].Watch(wCtx, &paxosv1.WatchRequest{
		Prefix:       "/jepsen/bridge",
		SinceVersion: 0,
	})
	if err != nil {
		t.Fatalf("open Watch on node 2: %v", err)
	}

	// Node 0 proposes via majority {0, 1} even though 0 -> 2 is cut.
	resp, err := c.UserClient[0].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/bridge/k1",
		OldValue: nil,
		NewValue: []byte("bridged-value"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	if err != nil || !resp.GetSuccess() {
		t.Fatalf("node 0 write across bridge failed: err=%v msg=%s", err, resp.GetMessage())
	}

	// Node 1 catches up from Node 0, then Node 2 catches up transitively from Node 1!
	c.Nodes[1].Cell.SyncWithPeers(wCtx)
	c.Nodes[2].Cell.SyncWithPeers(wCtx)

	ev, err := watchStream.Recv()
	if err != nil {
		t.Fatalf("Watch on node 2 did not receive transitive update: %v", err)
	}
	if ev.GetKey() != "/jepsen/bridge/k1" || string(ev.GetValue()) != "bridged-value" {
		t.Fatalf("unexpected Watch event: %+v", ev)
	}
}

// =============================================================================
// Adversarial Bug-Reproducing Jepsen Workloads
// =============================================================================

// TestJepsen_ConcurrentCASLinearizability blasts concurrent CompareAndWrite
// operations across all 3 nodes and verifies exact register linearizability.
// Exposes CAS lost-update / duplicate-win bugs when concurrent proposers race.
func TestJepsen_ConcurrentCASLinearizability(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	// Realistic 40ms inter-node latency ensures concurrent clients check the CAS
	// precondition on distinct nodes before peer sync propagates the winner.
	c.Mesh.SetGlobalDelay(40 * time.Millisecond)

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }
	var mu sync.Mutex
	var history []HistoryOp
	var nextID atomic.Int32

	const rounds = 3
	for r := 0; r < rounds; r++ {
		key := fmt.Sprintf("/jepsen/cas-%d", r)
		var roundHist []HistoryOp
		var wg sync.WaitGroup
		startGate := make(chan struct{})
		candidates := []string{"init-A", "init-B", "init-A"}
		sawSuccessOrInfo := false
		for clientID := 0; clientID < 3; clientID++ {
			wg.Add(1)
			go func(cid int, val string) {
				defer wg.Done()
				<-startGate
				inv := nowNs()
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				resp, err := c.UserClient[cid].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
					Key:      key,
					OldValue: nil,
					NewValue: []byte(val),
					Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
				})
				cancel()
				done := nowNs()
				outcome := OpFail
				if err != nil {
					outcome = OpInfo
				} else if resp.GetSuccess() {
					outcome = OpOk
				}
				id := int(nextID.Add(1))
				mu.Lock()
				if outcome == OpOk || outcome == OpInfo {
					sawSuccessOrInfo = true
				}
				op := HistoryOp{
					ID: id, Client: cid, Type: OpCAS, Expected: "", Value: val,
					Outcome: outcome, InvokeNs: inv, CompleteNs: done,
					Note: fmt.Sprintf("node-%d v=%d", cid, resp.GetVersion()),
				}
				roundHist = append(roundHist, op)
				history = append(history, op)
				mu.Unlock()
			}(clientID, candidates[clientID])
		}
		close(startGate)
		wg.Wait()
		if !sawSuccessOrInfo {
			t.Fatalf("round %d (%s): all concurrent CAS attempts returned definite failure", r, key)
		}

		// Follow with a read to observe the actual surviving value!
		for _, n := range c.Nodes {
			sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
			n.Cell.SyncWithPeers(sCtx)
			sCancel()
		}
		rInv := nowNs()
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		rResp, rErr := c.UserClient[0].Read(rCtx, &paxosv1.ReadRequest{
			Key:    key,
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		rDone := nowNs()
		if rErr != nil {
			t.Fatalf("round %d (%s): post-round Read failed: %v", r, key, rErr)
		}
		op := HistoryOp{
			ID: int(nextID.Add(1)), Client: 9, Type: OpRead, Value: string(rResp.GetValue()),
			Outcome: OpOk, InvokeNs: rInv, CompleteNs: rDone, Note: "post-round-read",
		}
		roundHist = append(roundHist, op)
		history = append(history, op)

		if ok, witness := CheckLinearizableRegister("", roundHist); !ok {
			_ = ExportJepsenEDN(fmt.Sprintf("concurrent_cas_round_%d_failure.edn", r), roundHist)
			t.Fatalf("round %d (%s) violated CAS linearizability:\n%s", r, key, witness)
		}
	}
	_ = history
}

// TestJepsen_LinearizableQuorumReadAfterLeaderPartition verifies that once a
// CompareAndWrite(WRITE_QUORUM_MAJORITY) returns Success: true to a client, an
// immediately following Read(READ_QUORUM_MAJORITY) on the surviving majority
// MUST observe the committed value even if the proposer partitions before
// background SyncWithPeers runs.
func TestJepsen_LinearizableQuorumReadAfterLeaderPartition(t *testing.T) {
	// Disable periodic background SyncLoop so we deterministically catch the window
	// right after proposer node 0 commits on {0, 1} and partitions away!
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }
	var history []HistoryOp

	// Block 0 <-> 2 so node 0 forms its write majority strictly with {0, 1}.
	c.Mesh.Link(0, 2).SetMode(ModeCutRST)
	c.Mesh.Link(2, 0).SetMode(ModeCutRST)

	invW := nowNs()
	wCtx, wCancel := context.WithTimeout(context.Background(), 20*time.Second)
	wResp, wErr := c.UserClient[0].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/quorum-read",
		OldValue: nil,
		NewValue: []byte("committed-v1"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	wCancel()
	doneW := nowNs()
	if wErr != nil || !wResp.GetSuccess() {
		t.Fatalf("initial majority write on node 0 failed: err=%v msg=%s", wErr, wResp.GetMessage())
	}
	history = append(history, HistoryOp{
		ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "committed-v1",
		Outcome: OpOk, InvokeNs: invW, CompleteNs: doneW, Note: "node-0-proposer",
	})

	// Immediately isolate proposer node 0 completely; surviving majority is {1, 2},
	// where node 1 accepted `/jepsen/quorum-read@1 = "committed-v1"` in Phase 2b
	// and node 2 has no local acceptor record yet. Read from node 2 FIRST so a
	// local-only acceptor check cannot pass while leaving node 2 stale!
	c.Mesh.Isolate(0, ModeCutRST)

	for i, targetIdx := range []int{2, 1} {
		invR := nowNs()
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		rResp, rErr := c.UserClient[targetIdx].Read(rCtx, &paxosv1.ReadRequest{
			Key:    "/jepsen/quorum-read",
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		doneR := nowNs()
		if rErr != nil {
			t.Fatalf("majority read on surviving node %d failed: %v", targetIdx, rErr)
		}
		history = append(history, HistoryOp{
			ID: 2 + i, Client: 1 + i, Type: OpRead, Value: string(rResp.GetValue()),
			Outcome: OpOk, InvokeNs: invR, CompleteNs: doneR, Note: fmt.Sprintf("node-%d v=%d", targetIdx, rResp.GetVersion()),
		})
	}

	_ = ExportJepsenEDN("stale_quorum_read.edn", history)
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("READ_QUORUM_MAJORITY returned stale data after majority write:\n%s", witness)
	}
}

// TestJepsen_LockReleaseAndDeletionReplication verifies that empty-value
// deletions and ReleaseLock immediately replicate across SyncWithPeers (allowing
// another node to acquire the lock without waiting for TTL expiry) and that
// out-of-order CommitKV calls never regress a key to an older version.
func TestJepsen_LockReleaseAndDeletionReplication(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Node 0 acquires a 60-second lock, then immediately releases it.
	acq, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    "/jepsen/_lockable/resource",
		DurationMs: 60_000,
	})
	if err != nil || !acq.GetSuccess() {
		t.Fatalf("node 0 AcquireLock failed: err=%v msg=%s", err, acq.GetMessage())
	}
	for _, n := range c.Nodes {
		n.Cell.SyncWithPeers(ctx)
	}

	rel, err := c.UserClient[0].ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{
		KeyPath: "/jepsen/_lockable/resource",
	})
	if err != nil || !rel.GetSuccess() {
		t.Fatalf("node 0 ReleaseLock failed: err=%v msg=%s", err, rel.GetMessage())
	}

	// Sync node 1 and attempt to acquire immediately (TTL still has ~59s remaining!).
	c.Nodes[1].Cell.SyncWithPeers(ctx)
	acq2, err := c.UserClient[1].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    "/jepsen/_lockable/resource",
		DurationMs: 10_000,
	})
	if err != nil || !acq2.GetSuccess() {
		t.Fatalf("node 1 failed to acquire lock immediately after node 0 released and synced (deletion failed to replicate): err=%v msg=%s",
			err, acq2.GetMessage())
	}

	// 2. Out-of-order CommitKV must not regress version 2 back to version 1!
	if err := c.Nodes[0].Store.CommitKV("/jepsen/monotonic", []byte("v2"), "data", 2); err != nil {
		t.Fatalf("CommitKV v2: %v", err)
	}
	_ = c.Nodes[0].Store.CommitKV("/jepsen/monotonic", []byte("stale-v1"), "data", 1)
	gotVal, _, gotVer, _, err := c.Nodes[0].Store.GetKVEntry("/jepsen/monotonic")
	if err != nil {
		t.Fatalf("GetKVEntry: %v", err)
	}
	if gotVer != 2 || !bytes.Equal(gotVal, []byte("v2")) {
		t.Fatalf("CommitKV regressed version/value backwards: got (%q, v=%d), want (\"v2\", v=2)", string(gotVal), gotVer)
	}
}

// TestJepsen_CatchUpPreservesAcceptorPromisesAndRaceFreeProposer verifies that
// SetAcceptedValue / CatchUp never lowers an Acceptor's promised proposal ID
// (Paxos P2b invariant) and that concurrent SyncWithPeers + Propose runs cleanly.
func TestJepsen_CatchUpPreservesAcceptorPromisesAndRaceFreeProposer(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 5 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Exercise concurrent SyncWithPeers (refreshPeers) alongside repeated Cell.Propose for -race detection.
	stopSync := make(chan struct{})
	var syncWG sync.WaitGroup
	syncWG.Add(1)
	go func() {
		defer syncWG.Done()
		for {
			select {
			case <-stopSync:
				return
			default:
				sCtx, sCancel := context.WithTimeout(ctx, 2*time.Second)
				c.Nodes[0].Cell.SyncWithPeers(sCtx)
				sCancel()
			}
		}
	}()
	for i := 0; i < 5; i++ {
		if err := c.Nodes[0].Cell.Propose(ctx, fmt.Sprintf("/jepsen/race-probe-%d", i), []byte("probe"), paxos.QuorumMajority); err != nil {
			close(stopSync)
			syncWG.Wait()
			t.Fatalf("Cell.Propose probe %d failed: %v", i, err)
		}
	}
	close(stopSync)
	syncWG.Wait()

	// Promise proposal #10 on `/jepsen/p2b@1` at node 1.
	highProp := &paxosv1.ProposalID{Number: 10, AgentId: "z-high"}
	pResp, err := c.Nodes[1].Acceptor.Prepare(ctx, &paxosv1.PrepareRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        "/jepsen/p2b@1",
		ProposalId: highProp,
		Nonce:      "n1",
	})
	if err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare(#10) failed: err=%v resp=%+v", err, pResp)
	}

	// Simulate an out-of-band SetAcceptedValue with lower proposal #2: promised_id MUST NOT drop below #10!
	lowProp := &paxosv1.ProposalID{Number: 2, AgentId: "a-low"}
	if err := c.Nodes[1].Store.SetAcceptedValue("/jepsen/p2b@1", lowProp, []byte("stale")); err != nil {
		t.Fatalf("SetAcceptedValue: %v", err)
	}

	// Now a stale proposer attempting Accept(#5) (< promised #10!) MUST be rejected!
	aResp, err := c.Nodes[1].Acceptor.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        "/jepsen/p2b@1",
		ProposalId: &paxosv1.ProposalID{Number: 5, AgentId: "m-mid"},
		Value:      []byte("violates-p2b"),
		Nonce:      "n2",
	})
	if err != nil {
		t.Fatalf("Accept(#5) error: %v", err)
	}
	if aResp.GetAccepted() {
		t.Fatalf("PAXOS P2B SAFETY VIOLATION: Acceptor accepted proposal #5 after promising #10 (SetAcceptedValue regressed promised_id to %v)!",
			aResp.GetHighestPromisedId())
	}

	// Also exercise Cell.CatchUp against a peer reporting version 1 (< promised #10) on `/jepsen/p2b-cu@1`.
	cuPrep, err := c.Nodes[1].Acceptor.Prepare(ctx, &paxosv1.PrepareRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        "/jepsen/p2b-cu@1",
		ProposalId: highProp,
		Nonce:      "n3",
	})
	if err != nil || !cuPrep.GetPromised() {
		t.Fatalf("Prepare(#10) for CatchUp failed: err=%v resp=%+v", err, cuPrep)
	}
	if err := c.Nodes[0].Store.CommitKV("/jepsen/p2b-cu", []byte("v1"), "data", 1); err != nil {
		t.Fatalf("seed CatchUp key on node 0: %v", err)
	}
	for _, peer := range c.Nodes[1].Cell.GetActivePeers() {
		if peer.AgentID() == c.Nodes[0].ID {
			c.Nodes[1].Cell.CatchUp(ctx, peer, "/jepsen/p2b-cu")
		}
	}
	cuAcc, err := c.Nodes[1].Acceptor.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        "/jepsen/p2b-cu@1",
		ProposalId: &paxosv1.ProposalID{Number: 5, AgentId: "m-mid"},
		Value:      []byte("violates-p2b-catchup"),
		Nonce:      "n4",
	})
	if err != nil {
		t.Fatalf("Accept(#5) after CatchUp error: %v", err)
	}
	if cuAcc.GetAccepted() {
		t.Fatalf("PAXOS P2B SAFETY VIOLATION after CatchUp: Acceptor accepted #5 after promising #10 (promised=%v)!",
			cuAcc.GetHighestPromisedId())
	}
}

// TestJepsen_ConcurrentLockMutualExclusionAndNestedRollback verifies that
// concurrent AcquireLock calls across distinct nodes never grant overlapping
// leases, and that failing to acquire an inner nested `_lockable` segment
// rolls back the outer lock instead of leaking it.
func TestJepsen_ConcurrentLockMutualExclusionAndNestedRollback(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	c.Mesh.SetGlobalDelay(40 * time.Millisecond)
	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }

	// 1. Concurrent AcquireLock contention across all 3 nodes.
	const leaseDurationMs = 15_000
	var mu sync.Mutex
	var leases []LockLeaseInterval
	for round := 0; round < 3; round++ {
		lockKey := fmt.Sprintf("/jepsen/mutex-%d/_lockable/item", round)
		var wg sync.WaitGroup
		startGate := make(chan struct{})
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-startGate
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				resp, err := c.UserClient[idx].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
					KeyPath:    lockKey,
					DurationMs: leaseDurationMs,
				})
				if err == nil && resp.GetSuccess() {
					acqDone := nowNs()
					// This test does not call ReleaseLock, so the lease remains active for its full TTL.
					relStart := acqDone + int64(leaseDurationMs*int64(time.Millisecond))
					mu.Lock()
					leases = append(leases, LockLeaseInterval{
						Holder:          c.Nodes[idx].ID,
						KeyPath:         lockKey,
						AcquiredDoneNs:  acqDone,
						ReleasedStartNs: relStart,
					})
					mu.Unlock()
				}
			}(i)
		}
		close(startGate)
		wg.Wait()
		if len(leases) == 0 {
			t.Fatalf("round %d (%s): no node acquired the lock", round, lockKey)
		}
		if ok, witness := CheckExclusiveLocks(leases); !ok {
			t.Fatalf("round %d violated distributed lock mutual exclusion:\n%s", round, witness)
		}
		leases = nil
	}

	// 2. Nested `_lockable` rollback on partial failure:
	// Seed inner `/partial/_lockable/inner/_lockable` held by Node 0 while outer `/partial/_lockable` is free.
	c.Mesh.HealAll()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	innerOnly := fmt.Sprintf(`{"agent_id":%q,"expires_at":%d}`, c.Nodes[0].ID, time.Now().Add(30*time.Second).UnixNano())
	for _, n := range c.Nodes {
		if err := n.Store.CommitKV("/partial/_lockable/inner/_lockable", []byte(innerOnly), "data", 1); err != nil {
			t.Fatalf("seed inner lock: %v", err)
		}
	}
	// Node 1 tries to acquire `/partial/_lockable/inner/_lockable/leaf`: outer `/partial/_lockable`
	// is free, inner is held by Node 0 -> AcquireLock MUST return Success: false AND leave outer unlocked!
	pResp, err := c.UserClient[1].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    "/partial/_lockable/inner/_lockable/leaf",
		DurationMs: 30_000,
	})
	if err != nil || pResp.GetSuccess() {
		t.Fatalf("expected nested AcquireLock to fail on contended inner lock, got err=%v success=%v", err, pResp.GetSuccess())
	}
	for _, n := range c.Nodes {
		n.Cell.SyncWithPeers(ctx)
	}
	outerVal, _, _, _, _ := c.Nodes[0].Store.GetKVEntry("/partial/_lockable")
	if len(outerVal) != 0 {
		t.Fatalf("failed nested AcquireLock leaked outer lock /partial/_lockable: %s", string(outerVal))
	}
}

// TestJepsen_CrashRestartPreservesMembershipAndPromises verifies that crashing
// and restarting a Synod node on its persistent SQLite `--state_dir` preserves
// `/_internal/peers` cluster membership and `/_internal` Paxos promises rather
// than waking up with an empty in-memory membership map.
func TestJepsen_CrashRestartPreservesMembershipAndPromises(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 100 * time.Millisecond,
	})

	// Record a Paxos promise on `/_internal/peers@99` before crashing node 2.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	promiseKey := constants.PeersKey + "@99"
	pResp, err := c.Nodes[2].Acceptor.Prepare(ctx, &paxosv1.PrepareRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        promiseKey,
		ProposalId: &paxosv1.ProposalID{Number: 10, AgentId: "z-high"},
		Nonce:      "crash-prep",
	})
	if err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare(#10) before crash failed: err=%v resp=%+v", err, pResp)
	}

	// Crash and restart node 2 on its existing StateDir WITHOUT manual re-seeding!
	restarted := c.RestartNode(2)

	members, err := restarted.Store.GetMembers()
	if err != nil {
		t.Fatalf("GetMembers on restarted node: %v", err)
	}
	if len(members) != 3 {
		t.Fatalf("restarted node lost persisted cluster membership from SQLite state_dir: got %d members (%v), want 3",
			len(members), members)
	}

	// Verify the `/_internal` Paxos promise survived restart: Accept(#5) MUST be rejected.
	aResp, err := restarted.Acceptor.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    c.Nodes[0].ID,
		Key:        promiseKey,
		ProposalId: &paxosv1.ProposalID{Number: 5, AgentId: "a-low"},
		Value:      []byte("{}"),
		Nonce:      "post-crash-acc",
	})
	if err != nil {
		t.Fatalf("Accept(#5) after restart error: %v", err)
	}
	if aResp.GetAccepted() {
		t.Fatalf("restarted node forgot /_internal Paxos promise: accepted #5 after promising #10")
	}

	// Verify restarted node reconnects and exchanges state with peers.
	restarted.Cell.SyncWithPeers(ctx)
	if got := len(restarted.Cell.GetActivePeers()); got != 2 {
		t.Fatalf("restarted node has %d active peers after SyncWithPeers, want 2", got)
	}
}

// TestJepsen_MinorityBlackholeDoesNotStallMajorityQuorum verifies that when 1
// minority node out of 3 experiences a silent packet blackhole (no TCP RST,
// e.g. firewall drop or frozen VM), CompareAndWrite(WRITE_QUORUM_MAJORITY) and
// Read(READ_QUORUM_MAJORITY) on the remaining 2/3 majority still succeed promptly
// rather than blocking until the client context deadline expires.
func TestJepsen_MinorityBlackholeDoesNotStallMajorityQuorum(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})

	// Silently blackhole node 2 (packets accepted into blackhole, never answered or RST).
	c.Mesh.Isolate(2, ModeBlackhole)

	wCtx, wCancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer wCancel()
	wResp, wErr := c.UserClient[0].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/blackhole",
		OldValue: nil,
		NewValue: []byte("majority-alive"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	if wErr != nil || !wResp.GetSuccess() {
		t.Fatalf("WRITE_QUORUM_MAJORITY stalled/failed when 1-of-3 minority node was blackholed: err=%v msg=%s",
			wErr, wResp.GetMessage())
	}

	rCtx, rCancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer rCancel()
	rResp, rErr := c.UserClient[0].Read(rCtx, &paxosv1.ReadRequest{
		Key:    "/jepsen/blackhole",
		Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
	})
	if rErr != nil || string(rResp.GetValue()) != "majority-alive" {
		t.Fatalf("READ_QUORUM_MAJORITY stalled/failed when 1-of-3 minority node was blackholed: err=%v val=%q",
			rErr, string(rResp.GetValue()))
	}
}

// TestJepsen_AgentSubprocessMTLSJoinAndBootstrapEndpoints launches real
// `//cmd/agent` OS subprocesses configured with TLS 1.3 mTLS (`--tls_cert`,
// `--tls_key`, `--tls_ca`) and `--peer`, verifying that node 2 joins node 1 over
// mTLS and that node 1's bootstrap `/_internal/peers` record advertises its real
// gRPC host:port and HTTP URL.
func TestJepsen_AgentSubprocessMTLSJoinAndBootstrapEndpoints(t *testing.T) {
	agentBin := resolveAgentBinary(t)
	mtls := GenerateMTLSBundle(t)

	pickPort := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("pickPort: %v", err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		return port
	}

	gPort1, hPort1 := pickPort(), pickPort()
	gPort2, hPort2 := pickPort(), pickPort()
	dir1, dir2 := t.TempDir(), t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cmd1 := exec.CommandContext(ctx, agentBin,
		"--logtostderr",
		"--state_dir="+dir1,
		fmt.Sprintf("--grpc_addr=127.0.0.1:%d", gPort1),
		fmt.Sprintf("--http_addr=127.0.0.1:%d", hPort1),
		"--tls_cert="+mtls.CertFile,
		"--tls_key="+mtls.KeyFile,
		"--tls_ca="+mtls.CAFile,
	)
	var out1, out2 syncBuffer
	cmd1.Stdout, cmd1.Stderr = &out1, &out1
	if err := cmd1.Start(); err != nil {
		t.Fatalf("start agent 1: %v", err)
	}
	defer func() { _ = cmd1.Process.Kill(); _ = cmd1.Wait() }()

	// Wait for agent 1's gRPC port to accept TCP connections.
	addr1 := fmt.Sprintf("127.0.0.1:%d", gPort1)
	up := false
	for i := 0; i < 50; i++ {
		if conn, err := net.DialTimeout("tcp", addr1, 200*time.Millisecond); err == nil {
			_ = conn.Close()
			up = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !up {
		t.Fatalf("agent 1 did not bind %s:\n%s", addr1, out1.String())
	}

	cmd2 := exec.CommandContext(ctx, agentBin,
		"--logtostderr",
		"--state_dir="+dir2,
		fmt.Sprintf("--grpc_addr=127.0.0.1:%d", gPort2),
		fmt.Sprintf("--http_addr=127.0.0.1:%d", hPort2),
		"--peer="+addr1,
		"--tls_cert="+mtls.CertFile,
		"--tls_key="+mtls.KeyFile,
		"--tls_ca="+mtls.CAFile,
	)
	cmd2.Stdout, cmd2.Stderr = &out2, &out2
	if err := cmd2.Start(); err != nil {
		t.Fatalf("start agent 2: %v", err)
	}
	defer func() { _ = cmd2.Process.Kill(); _ = cmd2.Wait() }()

	// Dial agent 1 over TLS 1.3 mTLS and wait up to 8s for `/_internal/peers` to list BOTH nodes with non-empty grpc_addr!
	pCli, err := server.NewBootstrapPaxosClientWithTLS(addr1, mtls.ClientTLS)
	if err != nil {
		t.Fatalf("dial probe client: %v", err)
	}
	defer pCli.Close()

	joined := false
	var lastVal string
	for i := 0; i < 40; i++ {
		rCtx, rCancel := context.WithTimeout(ctx, time.Second)
		kv, err := pCli.GetKVEntry(rCtx, &paxosv1.GetKVEntryRequest{Key: constants.PeersKey})
		rCancel()
		if err == nil && len(kv.GetValue()) > 0 {
			lastVal = string(kv.GetValue())
			if strings.Count(lastVal, `"grpc_addr"`) >= 2 &&
				!strings.Contains(lastVal, `"grpc_addr":""`) &&
				!strings.Contains(lastVal, `"http_url":""`) {
				joined = true
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !joined {
		t.Fatalf("mTLS 2-node subprocess cluster failed to join with valid grpc_addr endpoints; /_internal/peers=%s\n--- agent1 ---\n%s\n--- agent2 ---\n%s",
			lastVal, out1.String(), out2.String())
	}
}

// =============================================================================
// Wave 2 Adversarial Jepsen Workloads
// =============================================================================

// TestJepsen_HighLatencyContentionAndCleanStop stresses quorum sync timeouts,
// concurrent CAS/Lock contention backoff, and clean gRPC server drain under
// WAN-style link latency.
func TestJepsen_HighLatencyContentionAndCleanStop(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	// 220ms one-way delay (440ms RTT): within the 1500ms Paxos round budget,
	// yet exceeds syncQuorum's old hardcoded 400ms per-peer Sync timeout.
	c.Mesh.SetGlobalDelay(220 * time.Millisecond)

	// 1. Fully isolate node 2 during the seed write and node 1 sync so node 2
	// cannot hold version 1 locally and node 1 deterministically holds v=1
	// before healing; node 2's SyncKeyQuorum then executes catchUp across
	// 220ms one-way link delay (440ms RTT).
	c.Mesh.Isolate(2, ModeCutRST)
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 15*time.Second)
	seedResp, seedErr := c.UserClient[0].CompareAndWrite(seedCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/highlat-seed",
		OldValue: nil,
		NewValue: []byte("seeded"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	seedCancel()
	if seedErr != nil || !seedResp.GetSuccess() {
		t.Fatalf("seed write under 220ms delay failed: err=%v msg=%s", seedErr, seedResp.GetMessage())
	}
	if _, _, vBefore, _, _ := c.Nodes[2].Store.GetKVEntry("/jepsen/highlat-seed"); vBefore != 0 {
		t.Fatalf("expected isolated node 2 to lack /jepsen/highlat-seed before sync, got v=%d", vBefore)
	}
	s1Ctx, s1Cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := c.Nodes[1].Cell.SyncKeyQuorum(s1Ctx, "/jepsen/highlat-seed", paxos.QuorumMajority); err != nil {
		s1Cancel()
		t.Fatalf("node 1 SyncKeyQuorum failed under 220ms delay: %v", err)
	}
	s1Cancel()
	if _, _, v1, _, err := c.Nodes[1].Store.GetKVEntry("/jepsen/highlat-seed"); err != nil || v1 != 1 {
		t.Fatalf("expected node 1 to hold /jepsen/highlat-seed v=1 before healing node 2, got v=%d err=%v", v1, err)
	}
	c.Mesh.HealAll()
	c.Mesh.SetGlobalDelay(220 * time.Millisecond)
	syncCtx, syncCancel := context.WithTimeout(context.Background(), 10*time.Second)
	syncErr := c.Nodes[2].Cell.SyncKeyQuorum(syncCtx, "/jepsen/highlat-seed", paxos.QuorumMajority)
	syncCancel()
	if syncErr != nil {
		t.Fatalf("SyncKeyQuorum failed under 220ms one-way delay (440ms RTT): %v", syncErr)
	}
	got, _, ver, _, err := c.Nodes[2].Store.GetKVEntry("/jepsen/highlat-seed")
	if err != nil || string(got) != "seeded" || ver != 1 {
		t.Fatalf("node 2 did not catch up /jepsen/highlat-seed under 220ms delay: val=%q ver=%d err=%v", string(got), ver, err)
	}

	// 2. Concurrent CAS contention across all 3 nodes with 120ms link delay.
	c.Mesh.SetGlobalDelay(120 * time.Millisecond)
	var wg sync.WaitGroup
	var casWins atomic.Int32
	var casErrs atomic.Int32
	var mu sync.Mutex
	var winningVal string
	startCAS := make(chan struct{})
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCAS
			val := fmt.Sprintf("w-%d", idx)
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			resp, err := c.UserClient[idx].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
				Key:      "/jepsen/highlat-reg",
				OldValue: nil,
				NewValue: []byte(val),
				Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
			})
			if err != nil {
				casErrs.Add(1)
				t.Errorf("CAS worker %d returned RPC error: %v", idx, err)
				return
			}
			if resp.GetSuccess() {
				casWins.Add(1)
				mu.Lock()
				winningVal = val
				mu.Unlock()
			}
		}(i)
	}
	close(startCAS)
	wg.Wait()
	if casErrs.Load() != 0 || casWins.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent CAS winner with 0 RPC errors under 120ms delay, got wins=%d errs=%d",
			casWins.Load(), casErrs.Load())
	}
	for i, n := range c.Nodes {
		sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
		n.Cell.SyncWithPeers(sCtx)
		sCancel()
		v, _, _, _, err := n.Store.GetKVEntry("/jepsen/highlat-reg")
		if err != nil || string(v) != winningVal {
			t.Fatalf("node %d diverged on /jepsen/highlat-reg: got %q (err=%v), want %q", i, string(v), err, winningVal)
		}
	}

	// 3. Concurrent AcquireLock contention across all 3 nodes with 120ms link delay.
	var lockWins atomic.Int32
	var lockErrs atomic.Int32
	startLock := make(chan struct{})
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startLock
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			resp, err := c.UserClient[idx].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
				KeyPath:    "/jepsen/highlat-lock/_lockable/item",
				DurationMs: 15_000,
			})
			if err != nil {
				lockErrs.Add(1)
				t.Errorf("AcquireLock worker %d returned RPC error: %v", idx, err)
				return
			}
			if resp.GetSuccess() {
				lockWins.Add(1)
			}
		}(i)
	}
	close(startLock)
	wg.Wait()
	if lockErrs.Load() != 0 || lockWins.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent AcquireLock winner with 0 RPC errors under 120ms delay, got wins=%d errs=%d",
			lockWins.Load(), lockErrs.Load())
	}

	// 4. Restart node 2 while Reads are hitting it, capturing client before
	// spawning the goroutine to avoid racing with RestartNode updating the slice.
	c.Mesh.HealAll()
	node2Client := c.UserClient[2]
	stopReads := make(chan struct{})
	inFlightDone := make(chan struct{})
	go func() {
		defer close(inFlightDone)
		for {
			select {
			case <-stopReads:
				return
			default:
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := node2Client.Read(ctx, &paxosv1.ReadRequest{
					Key:    "/jepsen/highlat-seed",
					Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
				})
				cancel()
				if err != nil && strings.Contains(err.Error(), "database is closed") {
					t.Errorf("Read hit closed SQLite database during restart: %v", err)
				}
			}
		}
	}()
	time.Sleep(25 * time.Millisecond)
	restarted := c.RestartNode(2)
	close(stopReads)
	<-inFlightDone
	if restarted == nil {
		t.Fatalf("RestartNode(2) returned nil")
	}
	rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
	rResp, rErr := c.UserClient[2].Read(rCtx, &paxosv1.ReadRequest{
		Key:    "/jepsen/highlat-seed",
		Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
	})
	rCancel()
	if rErr != nil || string(rResp.GetValue()) != "seeded" {
		t.Fatalf("post-restart Read on node 2 failed: err=%v val=%q", rErr, string(rResp.GetValue()))
	}
}

// TestJepsen_IsolatedRestartCannotSplitBrainOrShrinkQuorum verifies that an
// isolated restarted node, a 2-of-5 minority whose committed electorate
// contains missing-endpoint members, and a //cmd/agent subprocess restarted on
// a persisted 3-node state_dir without --peer cannot unilaterally commit
// majority writes or membership removals.
func TestJepsen_IsolatedRestartCannotSplitBrainOrShrinkQuorum(t *testing.T) {
	t.Run("IsolatedRestart", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   false,
			SyncInterval: 0,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/split",
			OldValue: nil,
			NewValue: []byte("v1"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("initial write failed: err=%v msg=%s", err, resp.GetMessage())
		}

		c.Mesh.Isolate(2, ModeCutRST)
		restarted := c.RestartNode(2)

		pCtx, pCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		pErr := restarted.Cell.Propose(pCtx, "/jepsen/split", []byte("isolated-split-brain"), paxos.QuorumMajority)
		pCancel()
		if pErr == nil {
			t.Fatalf("SPLIT-BRAIN: isolated restarted 1-of-3 node committed majority write!")
		}

		rCtx, rCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		rErr := restarted.Cell.ProposeRemoval(rCtx, c.Nodes[0].ID)
		rCancel()
		if rErr == nil {
			t.Fatalf("SPLIT-BRAIN: isolated restarted 1-of-3 node committed removal of node 0!")
		}
	})

	t.Run("MissingEndpointsShrinkQuorum", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     5,
			EnableMTLS:   false,
			SyncInterval: 0,
		})
		// Commit a readable key before partitioning so READ_QUORUM_MAJORITY fails
		// strictly on quorum enforcement rather than not-found.
		seedCtx, seedCancel := context.WithTimeout(context.Background(), 10*time.Second)
		seedResp, seedErr := c.UserClient[0].CompareAndWrite(seedCtx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/missing-ep-read",
			OldValue: nil,
			NewValue: []byte("committed"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		seedCancel()
		if seedErr != nil || !seedResp.GetSuccess() {
			t.Fatalf("seed write failed: err=%v msg=%s", seedErr, seedResp.GetMessage())
		}
		raw, _, ver, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
		if err != nil || len(raw) == 0 {
			t.Fatalf("read peers: ver=%d err=%v", ver, err)
		}
		var peers map[string]state.PeerInfo
		if err := json.Unmarshal(raw, &peers); err != nil {
			t.Fatalf("unmarshal peers: %v", err)
		}
		for _, idx := range []int{3, 4} {
			info := peers[c.Nodes[idx].ID]
			info.GRPCAddr = ""
			peers[c.Nodes[idx].ID] = info
		}
		updated, err := json.Marshal(peers)
		if err != nil {
			t.Fatalf("marshal peers: %v", err)
		}
		for _, n := range c.Nodes {
			if err := n.Store.CommitKV(constants.PeersKey, updated, "membership", ver+1); err != nil {
				t.Fatalf("commit missing-endpoint peers on node %d: %v", n.Index, err)
			}
			n.Cell.ApplyMembershipChange(updated)
		}

		c.Mesh.Partition([]int{0, 1}, ModeCutRST)
		n0 := c.RestartNode(0)
		n1 := c.RestartNode(1)
		sCtx, sCancel := context.WithTimeout(context.Background(), 2*time.Second)
		n0.Cell.SyncWithPeers(sCtx)
		n1.Cell.SyncWithPeers(sCtx)
		sCancel()
		if got := n0.Cell.VotingMemberCount(); got != 5 {
			t.Fatalf("expected restarted node 0 VotingMemberCount=5, got %d", got)
		}
		locCtx, locCancel := context.WithTimeout(context.Background(), 2*time.Second)
		locResp, locErr := c.UserClient[0].Read(locCtx, &paxosv1.ReadRequest{
			Key:    "/jepsen/missing-ep-read",
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_LOCAL,
		})
		locCancel()
		if locErr != nil || string(locResp.GetValue()) != "committed" {
			t.Fatalf("expected node 0 local read to succeed post-restart, got val=%q err=%v", string(locResp.GetValue()), locErr)
		}

		wCtx, wCancel := context.WithTimeout(context.Background(), 2*time.Second)
		wResp, wErr := c.UserClient[0].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/missing-ep",
			OldValue: nil,
			NewValue: []byte("minority-2-of-5"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		wCancel()
		if wErr == nil && wResp.GetSuccess() {
			t.Fatalf("SPLIT-BRAIN: 2-of-5 minority with missing-endpoint peers committed majority write!")
		}

		rCtx, rCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, rErr := c.UserClient[0].Read(rCtx, &paxosv1.ReadRequest{
			Key:    "/jepsen/missing-ep-read",
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		if rErr == nil {
			t.Fatalf("SPLIT-BRAIN: 2-of-5 minority with missing-endpoint peers succeeded READ_QUORUM_MAJORITY!")
		}
	})

	t.Run("AgentSubprocessRestartWithoutPeerCannotSplitBrain", func(t *testing.T) {
		agentBin := resolveAgentBinary(t)
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   false,
			SyncInterval: 0,
		})
		stateDir := c.Nodes[2].StateDir
		grpcAddr := c.Nodes[2].RealGRPCAddr
		// Stop all 3 in-process nodes so the restarted subprocess holds an isolated
		// 3-node persisted state_dir with the other 2 peers unreachable.
		c.Nodes[2].Stop()
		c.Nodes[1].Stop()
		c.Nodes[0].Stop()

		hLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("pick HTTP port: %v", err)
		}
		hAddr := hLis.Addr().String()
		_ = hLis.Close()

		procCtx, procCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, agentBin,
			"--logtostderr",
			"--state_dir="+stateDir,
			"--grpc_addr="+grpcAddr,
			"--http_addr="+hAddr,
		)
		var out syncBuffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			t.Fatalf("start restarted agent subprocess: %v", err)
		}
		defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("dial restarted agent: %v", err)
		}
		defer conn.Close()
		uCli := paxosv1.NewUserServiceClient(conn)

		up := false
		for i := 0; i < 50; i++ {
			rCtx, rCancel := context.WithTimeout(procCtx, 300*time.Millisecond)
			_, rErr := uCli.Read(rCtx, &paxosv1.ReadRequest{
				Key:    constants.PeersKey,
				Quorum: paxosv1.ReadQuorum_READ_QUORUM_LOCAL,
			})
			rCancel()
			if rErr == nil {
				up = true
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !up {
			t.Fatalf("restarted agent subprocess did not serve local reads without --peer:\n%s", out.String())
		}

		wCtx, wCancel := context.WithTimeout(procCtx, 2*time.Second)
		wResp, wErr := uCli.CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/subproc-split",
			OldValue: nil,
			NewValue: []byte("isolated-subproc"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		wCancel()
		if wErr == nil && wResp.GetSuccess() {
			t.Fatalf("SPLIT-BRAIN: isolated restarted cmd/agent committed majority write without --peer:\n%s", out.String())
		}
	})
}

// TestJepsen_WatchTombstonesAcrossPartitionReconnectAndReadPrefixSync verifies
// that ReadPrefix performs peer sync across healed partitions (excluding
// tombstones) and that reconnecting Watch(SinceVersion) across a partition
// emits Deleted: true tombstone events for keys deleted while disconnected.
func TestJepsen_WatchTombstonesAcrossPartitionReconnectAndReadPrefixSync(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Isolate node 2 during writes so node 2 is guaranteed to have 0 local entries.
	c.Mesh.Isolate(2, ModeCutRST)
	for _, kv := range [][2]string{{"/jepsen/watch/k1", "v1"}, {"/jepsen/watch/k2", "v2"}} {
		resp, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key:      kv[0],
			OldValue: nil,
			NewValue: []byte(kv[1]),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("write %s failed: err=%v msg=%s", kv[0], err, resp.GetMessage())
		}
	}
	if local, _ := c.Nodes[2].Store.GetKVsByPrefix("/jepsen/watch/"); len(local) != 0 {
		t.Fatalf("expected isolated node 2 to have 0 local entries before heal, got %+v", local)
	}

	t.Run("ReadPrefixSyncsWithPeers", func(t *testing.T) {
		c.Mesh.HealAll()
		pfxResp, err := c.UserClient[2].ReadPrefix(ctx, &paxosv1.ReadPrefixRequest{Prefix: "/jepsen/watch/"})
		if err != nil {
			t.Fatalf("ReadPrefix on node 2 failed: %v", err)
		}
		if len(pfxResp.GetEntries()) != 2 {
			t.Fatalf("ReadPrefix on healed node 2 returned %d entries, want 2: %+v",
				len(pfxResp.GetEntries()), pfxResp.GetEntries())
		}
	})

	t.Run("WatchEmitsDeletionTombstonesOnSinceVersionCatchUp", func(t *testing.T) {
		// Connect Watch on node 1 at v1, disconnect, isolate node 1 while node 0
		// deletes /jepsen/watch/k1@2, heal, and reconnect Watch(SinceVersion=1).
		w1Ctx, w1Cancel := context.WithTimeout(context.Background(), 3*time.Second)
		s1, err := c.UserClient[1].Watch(w1Ctx, &paxosv1.WatchRequest{Prefix: "/jepsen/watch/", SinceVersion: 0})
		if err != nil {
			w1Cancel()
			t.Fatalf("open initial Watch on node 1: %v", err)
		}
		if _, err := s1.Recv(); err != nil {
			w1Cancel()
			t.Fatalf("initial Watch Recv on node 1 failed: %v", err)
		}
		w1Cancel()

		c.Mesh.Isolate(1, ModeCutRST)
		delResp, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/watch/k1",
			OldValue: []byte("v1"),
			NewValue: nil,
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		if err != nil || !delResp.GetSuccess() || delResp.GetVersion() != 2 {
			t.Fatalf("delete /jepsen/watch/k1 failed: err=%v resp=%+v", err, delResp)
		}
		if _, _, v1Local, _, _ := c.Nodes[1].Store.GetKVEntry("/jepsen/watch/k1"); v1Local >= 2 {
			t.Fatalf("expected isolated node 1 to lack tombstone v2 before heal, got v=%d", v1Local)
		}

		c.Mesh.HealAll()
		wCtx, wCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer wCancel()
		stream, err := c.UserClient[1].Watch(wCtx, &paxosv1.WatchRequest{
			Prefix:       "/jepsen/watch/",
			SinceVersion: 1,
		})
		if err != nil {
			t.Fatalf("reconnect Watch on node 1: %v", err)
		}
		ev, err := stream.Recv()
		if err != nil {
			t.Fatalf("reconnected Watch(SinceVersion=1) failed to emit deletion tombstone: %v", err)
		}
		if ev.GetKey() != "/jepsen/watch/k1" || ev.GetVersion() != 2 || !ev.GetDeleted() {
			t.Fatalf("unexpected Watch tombstone event: %+v", ev)
		}

		// ReadPrefix on node 2 after deletion must sync the tombstone and omit k1.
		pfxAfter, err := c.UserClient[2].ReadPrefix(ctx, &paxosv1.ReadPrefixRequest{Prefix: "/jepsen/watch/"})
		if err != nil || len(pfxAfter.GetEntries()) != 1 || pfxAfter.GetEntries()[0].GetKey() != "/jepsen/watch/k2" {
			t.Fatalf("expected post-delete ReadPrefix to return only /jepsen/watch/k2, got %+v (err=%v)", pfxAfter, err)
		}
	})
}

// TestJepsen_ConcurrentDynamicMembershipAndAsymmetricPingSafety verifies that
// asymmetric-partition PingPeers cannot poison /_internal/peers slots and
// block subsequent joins after healing, and that concurrent admissions across
// nodes do not lose newly joined members.
func TestJepsen_ConcurrentDynamicMembershipAndAsymmetricPingSafety(t *testing.T) {
	t.Run("AsymmetricPingDoesNotDeadlockJoin", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   false,
			SyncInterval: 0,
		})
		_, _, startVer, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
		if err != nil {
			t.Fatalf("read initial peers version: %v", err)
		}

		// Asymmetric bridge: node 0 <-> node 1 <-> node 2, while 0 <-> 2 is cut.
		c.Mesh.Link(0, 2).SetMode(ModeCutRST)
		c.Mesh.Link(2, 0).SetMode(ModeCutRST)

		var wg sync.WaitGroup
		for _, idx := range []int{0, 2} {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				pCtx, pCancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
				defer pCancel()
				c.Nodes[i].Cell.PingPeers(pCtx)
			}(idx)
		}
		wg.Wait()

		nextSlot := fmt.Sprintf("%s@%d", constants.PeersKey, startVer+1)
		for _, idx := range []int{0, 2} {
			if _, accID, accVal, err := c.Nodes[idx].Store.GetAcceptorState(nextSlot); err != nil || accID != nil || len(accVal) != 0 {
				t.Fatalf("node %d poisoned local acceptor_state on %s: accID=%+v val=%q err=%v",
					idx, nextSlot, accID, string(accVal), err)
			}
		}

		c.Mesh.HealAll()
		newIdent, err := identity.Generate("node-3")
		if err != nil {
			t.Fatalf("generate node-3 identity: %v", err)
		}
		newInfo := state.PeerInfo{
			ShortName:   "node-3",
			GRPCAddr:    "127.0.0.1:59999",
			HTTPURL:     "http://127.0.0.1:18099",
			Certificate: newIdent.Certificate.Raw,
		}
		mCtx, mCancel := context.WithTimeout(context.Background(), 5*time.Second)
		mErr := c.Nodes[1].Cell.ProposeMembership(mCtx, newIdent.AgentID(), newInfo)
		mCancel()
		if mErr != nil {
			t.Fatalf("membership deadlocked after asymmetric PingPeers + HealAll: %v", mErr)
		}
		members, err := c.Nodes[1].Store.GetMembers()
		if err != nil || len(members) != 4 {
			t.Fatalf("expected 4 members after admitting node-3, got %d (err=%v)", len(members), err)
		}
	})

	t.Run("ConcurrentAdmissionsPreserveBothMembers", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   false,
			SyncInterval: 0,
		})
		idA, err := identity.Generate("join-a")
		if err != nil {
			t.Fatalf("generate join-a: %v", err)
		}
		idB, err := identity.Generate("join-b")
		if err != nil {
			t.Fatalf("generate join-b: %v", err)
		}
		infoA := state.PeerInfo{ShortName: "join-a", GRPCAddr: "", HTTPURL: "http://127.0.0.1:19001", Certificate: idA.Certificate.Raw}
		infoB := state.PeerInfo{ShortName: "join-b", GRPCAddr: "", HTTPURL: "http://127.0.0.1:19002", Certificate: idB.Certificate.Raw}

		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		start := make(chan struct{})
		for _, spec := range []struct {
			node int
			id   string
			info state.PeerInfo
		}{
			{0, idA.AgentID(), infoA},
			{2, idB.AgentID(), infoB},
		} {
			wg.Add(1)
			go func(node int, id string, info state.PeerInfo) {
				defer wg.Done()
				<-start
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := c.Nodes[node].Cell.ProposeMembership(ctx, id, info); err != nil {
					errCh <- fmt.Errorf("node %d admit %s: %w", node, info.ShortName, err)
				}
			}(spec.node, spec.id, spec.info)
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("%v", err)
		}

		sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer sCancel()
		c.Nodes[1].Cell.SyncWithPeers(sCtx)
		members, err := c.Nodes[1].Store.GetMembers()
		if err != nil || len(members) != 5 {
			t.Fatalf("expected 5 members after concurrent admissions (no lost join), got %d (err=%v): %+v", len(members), err, members)
		}
		if _, ok := members[idA.AgentID()]; !ok {
			t.Fatalf("concurrent admission lost join-a")
		}
		if _, ok := members[idB.AgentID()]; !ok {
			t.Fatalf("concurrent admission lost join-b")
		}
	})
}

// TestJepsen_TamperedAndSpoofedAuthSignaturesRejected verifies that Synod gRPC
// servers enforce cryptographic RPC authentication across unary requests,
// consensus Prepare/Accept messages, known-member certificate pinning, and
// streaming Watch requests.
func TestJepsen_TamperedAndSpoofedAuthSignaturesRejected(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	conn, err := grpc.NewClient(c.Nodes[0].RealGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial node 0: %v", err)
	}
	defer conn.Close()
	uCli := paxosv1.NewUserServiceClient(conn)
	pCli := paxosv1.NewPaxosServiceClient(conn)

	t.Run("TamperedCompareAndWrite", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req := &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/auth/tampered",
			OldValue: nil,
			NewValue: []byte("legit"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		}
		c.Nodes[1].Ident.Authenticate(req)
		req.NewValue = []byte("tampered")
		resp, err := uCli.CompareAndWrite(ctx, req)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("AUTH BYPASS: tampered CompareAndWrite code=%v resp=%+v err=%v", status.Code(err), resp, err)
		}
		for i, n := range c.Nodes {
			if val, _, ver, _, _ := n.Store.GetKVEntry("/jepsen/auth/tampered"); ver != 0 || len(val) != 0 {
				t.Fatalf("node %d committed tampered key: val=%q ver=%d", i, string(val), ver)
			}
		}
	})

	t.Run("SpoofedVoluntaryRemovalAccept", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		raw, _, ver, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
		if err != nil || len(raw) == 0 {
			t.Fatalf("read peers: ver=%d err=%v", ver, err)
		}
		var peers map[string]state.PeerInfo
		if err := json.Unmarshal(raw, &peers); err != nil {
			t.Fatalf("unmarshal peers: %v", err)
		}
		delete(peers, c.Nodes[1].ID)
		withoutNode1, err := json.Marshal(peers)
		if err != nil {
			t.Fatalf("marshal peers: %v", err)
		}
		rogue, err := identity.Generate("rogue-attacker")
		if err != nil {
			t.Fatalf("generate rogue identity: %v", err)
		}
		req := &paxosv1.AcceptRequest{
			AgentId:    c.Nodes[1].ID,
			ProposalId: &paxosv1.ProposalID{Number: 100, AgentId: c.Nodes[1].ID},
			Key:        fmt.Sprintf("%s@%d", constants.PeersKey, ver+1),
			Value:      withoutNode1,
			Nonce:      "spoof-1",
		}
		rogue.Authenticate(req)
		resp, err := pCli.Accept(ctx, req)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("AUTH BYPASS: spoofed self-removal Accept code=%v resp=%+v err=%v", status.Code(err), resp, err)
		}
		nonMemberPrep := &paxosv1.PrepareRequest{
			AgentId:    rogue.AgentID(),
			ProposalId: &paxosv1.ProposalID{Number: 200, AgentId: rogue.AgentID()},
			Key:        "/jepsen/auth/nonmember@1",
			Nonce:      "nonmember-prep",
		}
		rogue.Authenticate(nonMemberPrep)
		if pResp, err := pCli.Prepare(ctx, nonMemberPrep); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("AUTH BYPASS: non-member self-signed Prepare code=%v resp=%+v err=%v", status.Code(err), pResp, err)
		}
		nonMemberAcc := &paxosv1.AcceptRequest{
			AgentId:    rogue.AgentID(),
			ProposalId: &paxosv1.ProposalID{Number: 200, AgentId: rogue.AgentID()},
			Key:        "/jepsen/auth/nonmember@1",
			Value:      []byte("poison"),
			Nonce:      "nonmember-acc",
		}
		rogue.Authenticate(nonMemberAcc)
		if aResp, err := pCli.Accept(ctx, nonMemberAcc); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("AUTH BYPASS: non-member self-signed Accept code=%v resp=%+v err=%v", status.Code(err), aResp, err)
		}
		members, err := c.Nodes[0].Store.GetMembers()
		if err != nil {
			t.Fatalf("GetMembers: %v", err)
		}
		if _, ok := members[c.Nodes[1].ID]; !ok {
			t.Fatalf("node 1 missing from membership after spoofed removal")
		}
	})

	t.Run("UnsignedConsensusPrepareAndAccept", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		prepResp, err := pCli.Prepare(ctx, &paxosv1.PrepareRequest{
			AgentId:    c.Nodes[1].ID,
			ProposalId: &paxosv1.ProposalID{Number: 10, AgentId: c.Nodes[1].ID},
			Key:        "/jepsen/auth/unsigned@1",
			Nonce:      "unsigned-prep",
		})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("AUTH BYPASS: unsigned Prepare code=%v resp=%+v err=%v", status.Code(err), prepResp, err)
		}
		accResp, err := pCli.Accept(ctx, &paxosv1.AcceptRequest{
			AgentId:    c.Nodes[1].ID,
			ProposalId: &paxosv1.ProposalID{Number: 10, AgentId: c.Nodes[1].ID},
			Key:        "/jepsen/auth/unsigned@1",
			Value:      []byte("evil"),
			Nonce:      "unsigned-acc",
		})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("AUTH BYPASS: unsigned Accept code=%v resp=%+v err=%v", status.Code(err), accResp, err)
		}
	})

	t.Run("KnownMemberCertificateMismatchAndTamperedWatchStream", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		priv, ok := c.Nodes[1].Ident.PrivateKey.(*ecdsa.PrivateKey)
		if !ok {
			t.Fatalf("expected *ecdsa.PrivateKey on node 1, got %T", c.Nodes[1].Ident.PrivateKey)
		}
		altTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(7777777),
			Subject:      pkix.Name{CommonName: "node-1-alt"},
			NotBefore:    time.Now().Add(-time.Minute),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		altDER, err := x509.CreateCertificate(rand.Reader, altTmpl, altTmpl, &priv.PublicKey, priv)
		if err != nil {
			t.Fatalf("CreateCertificate alt: %v", err)
		}
		altCert, err := x509.ParseCertificate(altDER)
		if err != nil {
			t.Fatalf("ParseCertificate alt: %v", err)
		}
		altIdent := &identity.Identity{Certificate: altCert, PrivateKey: priv}
		pingReq := &paxosv1.PingRequest{
			AgentId: c.Nodes[1].ID,
			Nonce:   "alt-cert-ping",
		}
		altIdent.Authenticate(pingReq)
		if _, err := pCli.Ping(ctx, pingReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("cert mismatch Ping code=%v, want PermissionDenied (err=%v)", status.Code(err), err)
		}

		watchReq := &paxosv1.WatchRequest{Prefix: "/jepsen/auth/"}
		c.Nodes[1].Ident.Authenticate(watchReq)
		watchReq.Prefix = "/jepsen/auth/tampered/"
		stream, err := uCli.Watch(ctx, watchReq)
		if err == nil {
			_, err = stream.Recv()
		}
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("tampered Watch stream code=%v, want Unauthenticated (err=%v)", status.Code(err), err)
		}
	})
}

// TestJepsen_MultiNemesisCombinedChaosLinearizability runs a 5-node TLS 1.3
// mTLS cell through 4 combined fault phases (asymmetric cuts + PingPeers,
// mixed blackhole/RST + jitter, crash/restart + minority isolation, and a
// 3-vs-2 mixed split) under concurrent CAS, majority reads, hierarchical locks,
// and Watch/ReadPrefix workloads, then verifies linearizability, lock mutual
// exclusion, 5-node convergence, and Watch deletion tombstones.
func TestJepsen_MultiNemesisCombinedChaosLinearizability(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     5,
		EnableMTLS:   true,
		SyncInterval: 500 * time.Millisecond,
		PingInterval: 0,
	})

	rng := mrand.New(mrand.NewSource(20261229))
	nodeIDs := make([]string, 5)
	var clientMu sync.RWMutex
	clients := make([]paxosv1.UserServiceClient, 5)
	for i := 0; i < 5; i++ {
		nodeIDs[i] = c.Nodes[i].ID
		clients[i] = c.UserClient[i]
	}
	getClient := func(idx int) paxosv1.UserServiceClient {
		clientMu.RLock()
		defer clientMu.RUnlock()
		return clients[idx]
	}

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }

	const (
		regKey        = "/jepsen/chaos/reg"
		lockKey       = "/jepsen/chaos/_lockable"
		lockPath      = "/jepsen/chaos/_lockable/item"
		watchPrefix   = "/jepsen/chaos/watch/"
		leaseDurMs    = 12_000
		maxRegWorkers = 3
		maxOpsBudget  = 240
	)

	type trackedLease struct {
		interval LockLeaseInterval
		released bool
	}

	var (
		histMu       sync.Mutex
		history      []HistoryOp
		nextOpID     atomic.Int32
		nextClientID atomic.Int32
		regOKCAS     atomic.Int32
		regOKRead    atomic.Int32
		totalRegOp   atomic.Int32

		leaseMu          sync.Mutex
		leases           []*trackedLease
		uncertainHolders = make(map[int]bool)
		lockWins         atomic.Int32

		lastCASErr  atomic.Value
		lastLockErr atomic.Value
		lockPhaseMu sync.RWMutex
	)
	nextClientID.Store(maxRegWorkers)

	// releaseActiveLeasesUnlocked must be called with lockPhaseMu held for writing
	// after c.Mesh.HealAll() so no lock worker races against phase transitions.
	// It returns an error instead of calling t.Fatalf so callers can unlock
	// lockPhaseMu before unwinding deferred wg.Wait().
	releaseActiveLeasesUnlocked := func() error {
		now := nowNs()
		leaseMu.Lock()
		byHolder := make(map[int][]*trackedLease)
		needRelease := make(map[int]bool, len(uncertainHolders))
		for idx := range uncertainHolders {
			needRelease[idx] = true
			delete(uncertainHolders, idx)
		}
		for _, l := range leases {
			if l.released {
				continue
			}
			if l.interval.ReleasedStartNs <= now {
				l.released = true
				continue
			}
			for i := 0; i < 5; i++ {
				if nodeIDs[i] == l.interval.Holder {
					byHolder[i] = append(byHolder[i], l)
					needRelease[i] = true
					break
				}
			}
		}
		leaseMu.Unlock()
		for holderIdx := 0; holderIdx < 5; holderIdx++ {
			if !needRelease[holderIdx] {
				continue
			}
			holderLeases := byHolder[holderIdx]
			relStart := nowNs()
			var rResp *paxosv1.ReleaseLockResponse
			var rErr error
			deadline := time.Now().Add(10 * time.Second)
			released := false
			for attempt := 0; time.Now().Before(deadline); attempt++ {
				if attempt > 0 {
					time.Sleep(150 * time.Millisecond)
					sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
					c.Nodes[holderIdx].Cell.SyncWithPeers(sCtx)
					sCancel()
				}
				rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
				rResp, rErr = getClient(holderIdx).ReleaseLock(rCtx, &paxosv1.ReleaseLockRequest{KeyPath: lockPath})
				rCancel()
				if rErr == nil && rResp.GetSuccess() {
					released = true
					break
				}
			}
			if released {
				leaseMu.Lock()
				for _, l := range holderLeases {
					l.released = true
					if relStart < l.interval.ReleasedStartNs {
						l.interval.ReleasedStartNs = relStart
					}
				}
				leaseMu.Unlock()
			} else if len(holderLeases) > 0 {
				return fmt.Errorf("failed to release active lock lease for node %d after HealAll(): err=%v msg=%q",
					holderIdx, rErr, rResp.GetMessage())
			}
		}
		return nil
	}

	confirmWatchKey := func(nodes []int, key, want string) bool {
		for _, idx := range nodes {
			rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
			rResp, rErr := getClient(idx).Read(rCtx, &paxosv1.ReadRequest{
				Key:    key,
				Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
			})
			rCancel()
			if rErr == nil && string(rResp.GetValue()) == want {
				return true
			}
		}
		return false
	}
	writeWatchKey := func(nodes []int, key, val string) {
		var lastErr error
		var lastMsg string
		for _, idx := range nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			resp, err := getClient(idx).CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
				Key:      key,
				OldValue: nil,
				NewValue: []byte(val),
				Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
			})
			cancel()
			if err == nil && resp.GetSuccess() {
				return
			}
			lastErr = err
			lastMsg = resp.GetMessage()
			if err == nil && strings.Contains(lastMsg, "old value mismatch") && confirmWatchKey(nodes, key, val) {
				return
			}
		}
		t.Fatalf("failed to write watch key %s via nodes %v (lastErr=%v lastMsg=%q)", key, nodes, lastErr, lastMsg)
	}
	deleteWatchKey := func(nodes []int, key, oldVal string) {
		var lastErr error
		var lastMsg string
		for _, idx := range nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			resp, err := getClient(idx).CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
				Key:      key,
				OldValue: []byte(oldVal),
				NewValue: nil,
				Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
			})
			cancel()
			if err == nil && resp.GetSuccess() {
				return
			}
			lastErr = err
			lastMsg = resp.GetMessage()
			if err == nil && strings.Contains(lastMsg, "old value mismatch") && confirmWatchKey(nodes, key, "") {
				return
			}
		}
		t.Fatalf("failed to delete watch key %s via nodes %v (lastErr=%v lastMsg=%q)", key, nodes, lastErr, lastMsg)
	}

	// Configure Phase 0 links and target majority before starting workers.
	c.Mesh.SetGlobalDelay(5 * time.Millisecond)
	c.Mesh.Link(0, 4).SetMode(ModeCutRST)
	c.Mesh.Link(4, 0).SetMode(ModeCutRST)
	c.Mesh.Link(1, 3).SetMode(ModeBlackhole)
	c.Mesh.Link(3, 1).SetMode(ModeBlackhole)

	var phaseMu sync.RWMutex
	activeTargets := []int{0, 1, 2}
	setTargets := func(targets []int) {
		phaseMu.Lock()
		activeTargets = append([]int(nil), targets...)
		phaseMu.Unlock()
	}
	pickTarget := func(r *mrand.Rand) int {
		phaseMu.RLock()
		defer phaseMu.RUnlock()
		return activeTargets[r.Intn(len(activeTargets))]
	}

	workCtx, stopWork := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer func() {
		stopWork()
		wg.Wait()
	}()

	// Concurrent register CAS + READ_QUORUM_MAJORITY workers.
	for w := 0; w < maxRegWorkers; w++ {
		workerSeed := rng.Int63()
		wg.Add(1)
		go func(cid int, seed int64) {
			defer wg.Done()
			wr := mrand.New(mrand.NewSource(seed))
			lastKnown := ""
			seq := 0
			for {
				if workCtx.Err() != nil || totalRegOp.Load() >= maxOpsBudget {
					return
				}
				target := pickTarget(wr)
				cli := getClient(target)

				if totalRegOp.Add(1) > maxOpsBudget {
					return
				}
				rInv := nowNs()
				rCtx, rCancel := context.WithTimeout(workCtx, 5*time.Second)
				rResp, rErr := cli.Read(rCtx, &paxosv1.ReadRequest{
					Key:    regKey,
					Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
				})
				rCancel()
				rDone := nowNs()
				rOutcome := OpInfo
				rVal := ""
				if rErr == nil {
					rOutcome = OpOk
					rVal = string(rResp.GetValue())
					lastKnown = rVal
					regOKRead.Add(1)
				}
				histMu.Lock()
				history = append(history, HistoryOp{
					ID: int(nextOpID.Add(1)), Client: cid, Type: OpRead, Value: rVal,
					Outcome: rOutcome, InvokeNs: rInv, CompleteNs: rDone,
					Note: fmt.Sprintf("n%d", target),
				})
				histMu.Unlock()
				if rOutcome == OpInfo {
					// Jepsen/Knossos single-threaded process model: after :info,
					// switch to a fresh logical client ID for subsequent ops.
					cid = int(nextClientID.Add(1))
				}

				if workCtx.Err() != nil || totalRegOp.Load() >= maxOpsBudget {
					return
				}

				seq++
				nextVal := fmt.Sprintf("w%d-%d", cid, seq)
				var oldBytes []byte
				if lastKnown != "" {
					oldBytes = []byte(lastKnown)
				}
				if totalRegOp.Add(1) > maxOpsBudget {
					return
				}
				cInv := nowNs()
				cCtx, cCancel := context.WithTimeout(workCtx, 8*time.Second)
				cResp, cErr := cli.CompareAndWrite(cCtx, &paxosv1.CompareAndWriteRequest{
					Key:      regKey,
					OldValue: oldBytes,
					NewValue: []byte(nextVal),
					Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
				})
				cCancel()
				cDone := nowNs()
				cOutcome := OpInfo
				if cErr == nil && cResp.GetSuccess() {
					cOutcome = OpOk
					lastKnown = nextVal
					regOKCAS.Add(1)
				} else if cErr == nil && strings.Contains(cResp.GetMessage(), "old value mismatch") {
					cOutcome = OpFail
				} else if workCtx.Err() == nil {
					lastCASErr.Store(fmt.Sprintf("n%d err=%v msg=%q", target, cErr, cResp.GetMessage()))
				}
				histMu.Lock()
				history = append(history, HistoryOp{
					ID: int(nextOpID.Add(1)), Client: cid, Type: OpCAS, Expected: string(oldBytes),
					Value: nextVal, Outcome: cOutcome, InvokeNs: cInv, CompleteNs: cDone,
					Note: fmt.Sprintf("n%d", target),
				})
				histMu.Unlock()
				if cOutcome == OpInfo {
					cid = int(nextClientID.Add(1))
				}
				time.Sleep(120 * time.Millisecond)
			}
		}(w, workerSeed)
	}

	// Concurrent hierarchical lock Acquire/Renew workers. Active leases are
	// released after HealAll() between phases instead of issuing doomed
	// QuorumAll ReleaseLock RPCs during active partitions.
	for l := 0; l < 2; l++ {
		lockSeed := rng.Int63()
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			lr := mrand.New(mrand.NewSource(seed))
			for {
				if workCtx.Err() != nil {
					return
				}
				lockPhaseMu.RLock()
				if workCtx.Err() != nil {
					lockPhaseMu.RUnlock()
					return
				}
				target := pickTarget(lr)
				cli := getClient(target)
				holderID := nodeIDs[target]
				acqInv := nowNs()
				aCtx, aCancel := context.WithTimeout(workCtx, 8*time.Second)
				aResp, aErr := cli.AcquireLock(aCtx, &paxosv1.AcquireLockRequest{
					KeyPath:    lockPath,
					DurationMs: leaseDurMs,
				})
				aCancel()
				if (aErr != nil || !aResp.GetSuccess()) && workCtx.Err() == nil {
					lastLockErr.Store(fmt.Sprintf("n%d err=%v msg=%q", target, aErr, aResp.GetMessage()))
				}
				if aErr != nil {
					leaseMu.Lock()
					uncertainHolders[target] = true
					leaseMu.Unlock()
					if workCtx.Err() == nil {
						prCtx, prCancel := context.WithTimeout(workCtx, 2*time.Second)
						prResp, prErr := cli.Read(prCtx, &paxosv1.ReadRequest{
							Key:    lockKey,
							Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
						})
						prCancel()
						if prErr == nil && len(prResp.GetValue()) > 0 {
							var ld struct {
								AgentID   string `json:"agent_id"`
								ExpiresAt int64  `json:"expires_at"`
							}
							if json.Unmarshal(prResp.GetValue(), &ld) == nil && ld.AgentID == holderID && ld.ExpiresAt > time.Now().UnixNano() {
								readDone := nowNs()
								leaseMu.Lock()
								leases = append(leases, &trackedLease{
									interval: LockLeaseInterval{
										Holder:          holderID,
										KeyPath:         lockPath,
										AcquiredDoneNs:  readDone,
										ReleasedStartNs: acqInv + leaseDurMs*int64(time.Millisecond),
									},
								})
								leaseMu.Unlock()
							}
						}
					}
				}
				if aErr == nil && aResp.GetSuccess() {
					acqDone := nowNs()
					entry := &trackedLease{
						interval: LockLeaseInterval{
							Holder:          holderID,
							KeyPath:         lockPath,
							AcquiredDoneNs:  acqDone,
							ReleasedStartNs: acqInv + leaseDurMs*int64(time.Millisecond),
						},
					}
					leaseMu.Lock()
					leases = append(leases, entry)
					leaseMu.Unlock()
					lockWins.Add(1)

					time.Sleep(20 * time.Millisecond)
					rnInv := nowNs()
					rnCtx, rnCancel := context.WithTimeout(workCtx, 2*time.Second)
					rnResp, rnErr := cli.RenewLock(rnCtx, &paxosv1.RenewLockRequest{
						KeyPath:    lockPath,
						DurationMs: leaseDurMs,
					})
					rnCancel()
					if rnErr == nil && rnResp.GetSuccess() {
						leaseMu.Lock()
						if !entry.released {
							entry.interval.ReleasedStartNs = rnInv + leaseDurMs*int64(time.Millisecond)
						}
						leaseMu.Unlock()
					}
				}
				lockPhaseMu.RUnlock()
				time.Sleep(180 * time.Millisecond)
			}
		}(lockSeed)
	}

	// Phase 0: Asymmetric cuts + 5ms delay + concurrent PingPeers (must keep all 5 members).
	var pwg sync.WaitGroup
	for _, idx := range []int{0, 1} {
		pwg.Add(1)
		go func(i int) {
			defer pwg.Done()
			pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer pCancel()
			c.Nodes[i].Cell.PingPeers(pCtx)
		}(idx)
	}
	pwg.Wait()
	for _, idx := range []int{0, 1} {
		if got := c.Nodes[idx].Cell.VotingMemberCount(); got != 5 {
			t.Fatalf("Phase 0 asymmetric PingPeers evicted a reachable member on node %d: VotingMemberCount=%d, want 5", idx, got)
		}
	}
	writeWatchKey([]int{0, 1, 2}, watchPrefix+"k0", "v0")
	writeWatchKey([]int{0, 1, 2}, watchPrefix+"k1", "v1")
	time.Sleep(1200 * time.Millisecond)

	runLockedPhase := func(fn func() error) {
		lockPhaseMu.Lock()
		defer lockPhaseMu.Unlock()
		if err := fn(); err != nil {
			t.Fatal(err)
		}
	}

	// Phase 1: Blackhole node 4 + RST node 3 + 5ms global delay (majority {0,1,2}).
	c.Mesh.HealAll()
	runLockedPhase(func() error {
		if err := releaseActiveLeasesUnlocked(); err != nil {
			return err
		}
		c.Mesh.SetGlobalDelay(5 * time.Millisecond)
		c.Mesh.Isolate(4, ModeBlackhole)
		c.Mesh.Isolate(3, ModeCutRST)
		setTargets([]int{0, 1, 2})
		return nil
	})
	writeWatchKey([]int{0, 1, 2}, watchPrefix+"k2", "v2")
	writeWatchKey([]int{0, 1, 2}, watchPrefix+"k3", "v3")
	time.Sleep(1200 * time.Millisecond)

	// Phase 2: Heal, sync, RestartNode(1), then isolate node 0 + 5ms delay (majority {1,2,3,4}).
	c.Mesh.HealAll()
	runLockedPhase(func() error {
		if err := releaseActiveLeasesUnlocked(); err != nil {
			return err
		}
		sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
		for _, n := range c.Nodes {
			n.Cell.SyncWithPeers(sCtx)
		}
		sCancel()
		oldNode1 := c.Nodes[1]
		c.RestartNode(1)
		if _, _, _, snapErr := oldNode1.Cell.ActivePeersSnapshot(context.Background()); snapErr == nil || !strings.Contains(snapErr.Error(), "closed") {
			return fmt.Errorf("expected RestartNode(1) to close old node Cell, got err=%v", snapErr)
		}
		clientMu.Lock()
		clients[1] = c.UserClient[1]
		clientMu.Unlock()
		c.Mesh.SetGlobalDelay(5 * time.Millisecond)
		c.Mesh.Isolate(0, ModeCutRST)
		setTargets([]int{1, 2, 3, 4})
		return nil
	})
	deleteWatchKey([]int{1, 2, 3, 4}, watchPrefix+"k0", "v0")
	time.Sleep(1200 * time.Millisecond)

	// Phase 3: 3-vs-2 split with mixed RST + Blackhole (majority {0,2,4} vs minority {1,3}).
	c.Mesh.HealAll()
	runLockedPhase(func() error {
		if err := releaseActiveLeasesUnlocked(); err != nil {
			return err
		}
		c.Mesh.Partition([]int{0, 2, 4}, ModeCutRST)
		c.Mesh.Link(2, 1).SetMode(ModeBlackhole)
		c.Mesh.Link(1, 2).SetMode(ModeBlackhole)
		setTargets([]int{0, 2, 4})
		return nil
	})
	deleteWatchKey([]int{0, 2, 4}, watchPrefix+"k2", "v2")
	time.Sleep(1200 * time.Millisecond)

	// Stop background workers, heal cluster, and release active leases.
	stopWork()
	wg.Wait()
	c.Mesh.HealAll()
	runLockedPhase(releaseActiveLeasesUnlocked)

	// Wait until node 3's gRPC subchannels to all peers exit post-partition
	// TRANSIENT_FAILURE without pre-syncing watchPrefix.
	var lastPeerSyncErr error
	peersReady := false
	peerDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(peerDeadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 3*time.Second)
		lastPeerSyncErr = c.Nodes[3].Cell.SyncKeyQuorum(pCtx, constants.PeersKey, paxos.QuorumAll)
		pCancel()
		if lastPeerSyncErr == nil {
			peersReady = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !peersReady {
		t.Fatalf("node 3 failed to reach QuorumAll peers on %s after HealAll(): %v", constants.PeersKey, lastPeerSyncErr)
	}

	pfxCtx, pfxCancel := context.WithTimeout(context.Background(), 5*time.Second)
	pfxResp, err := getClient(3).ReadPrefix(pfxCtx, &paxosv1.ReadPrefixRequest{Prefix: watchPrefix})
	pfxCancel()
	if err != nil {
		t.Fatalf("ReadPrefix on node 3 failed: %v", err)
	}
	liveKeys := make(map[string]string, len(pfxResp.GetEntries()))
	for _, e := range pfxResp.GetEntries() {
		liveKeys[e.GetKey()] = string(e.GetValue())
	}
	if len(liveKeys) != 2 || liveKeys[watchPrefix+"k1"] != "v1" || liveKeys[watchPrefix+"k3"] != "v3" {
		t.Fatalf("unexpected live Watch prefix entries on node 3: %+v", liveKeys)
	}

	wCtx, wCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer wCancel()
	stream, err := getClient(3).Watch(wCtx, &paxosv1.WatchRequest{
		Prefix:       watchPrefix,
		SinceVersion: 1,
	})
	if err != nil {
		t.Fatalf("Watch reconnect on node 3 failed: %v", err)
	}
	seenTombstones := make(map[string]bool)
	for len(seenTombstones) < 2 {
		ev, rErr := stream.Recv()
		if rErr != nil {
			t.Fatalf("Watch(SinceVersion=1) missed deletion tombstones (saw %+v): %v", seenTombstones, rErr)
		}
		if ev.GetDeleted() && ev.GetVersion() == 2 {
			seenTombstones[ev.GetKey()] = true
		}
	}
	if !seenTombstones[watchPrefix+"k0"] || !seenTombstones[watchPrefix+"k2"] {
		t.Fatalf("expected deletion tombstones for k0 and k2, got %+v", seenTombstones)
	}

	converged := false
	deadline := time.Now().Add(20 * time.Second)
	var refVal string
	var refVer uint64
	for time.Now().Before(deadline) {
		hCtx, hCancel := context.WithTimeout(context.Background(), 3*time.Second)
		allSynced := true
		for _, n := range c.Nodes {
			if err := n.Cell.SyncQuorum(hCtx, paxos.QuorumAll); err != nil {
				allSynced = false
			}
		}
		hCancel()
		if allSynced {
			v0, _, ver0, _, err0 := c.Nodes[0].Store.GetKVEntry(regKey)
			if err0 == nil {
				allMatch := true
				for i := 1; i < 5; i++ {
					vi, _, veri, _, erri := c.Nodes[i].Store.GetKVEntry(regKey)
					if erri != nil || veri != ver0 || !bytes.Equal(vi, v0) {
						allMatch = false
						break
					}
				}
				if allMatch {
					refVal = string(v0)
					refVer = ver0
					converged = true
					break
				}
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !converged {
		t.Fatalf("5-node cluster failed to converge on %s after HealAll()", regKey)
	}
	if got := c.Nodes[3].Cell.VotingMemberCount(); got != 5 {
		t.Fatalf("expected 5 voting members after chaos heal, got %d", got)
	}
	t.Logf("chaos summary: reg=%q@%d okCAS=%d okReads=%d histOps=%d lockWins=%d",
		refVal, refVer, regOKCAS.Load(), regOKRead.Load(), len(history), lockWins.Load())

	if regOKCAS.Load() == 0 || regOKRead.Load() == 0 {
		t.Fatalf("expected at least 1 successful CAS and 1 majority Read during chaos, got okCAS=%d okReads=%d lastCASErr=%v",
			regOKCAS.Load(), regOKRead.Load(), lastCASErr.Load())
	}
	if lockWins.Load() < 2 {
		t.Fatalf("expected at least 2 lock acquisitions during chaos, got %d lastLockErr=%v", lockWins.Load(), lastLockErr.Load())
	}

	// Record the converged post-heal value as a final linearizable read so
	// losing the last acknowledged CAS across all 5 nodes cannot pass silently.
	finalInv := nowNs()
	finalCtx, finalCancel := context.WithTimeout(context.Background(), 5*time.Second)
	finalResp, finalErr := getClient(3).Read(finalCtx, &paxosv1.ReadRequest{
		Key:    regKey,
		Quorum: paxosv1.ReadQuorum_READ_QUORUM_ALL,
	})
	finalCancel()
	finalDone := nowNs()
	if finalErr != nil {
		t.Fatalf("final READ_QUORUM_ALL on node 3 failed: %v", finalErr)
	}
	if finalResp.GetVersion() < refVer || (finalResp.GetVersion() == refVer && string(finalResp.GetValue()) != refVal) {
		t.Fatalf("final READ_QUORUM_ALL (%q@%d) regressed or disagrees with converged store (%q@%d)",
			string(finalResp.GetValue()), finalResp.GetVersion(), refVal, refVer)
	}
	if finalResp.GetVersion() > refVer {
		// ReadRepair may legitimately commit an accepted-but-uncommitted slot
		// left behind by an OpInfo CAS canceled at stopWork().
		t.Logf("final READ_QUORUM_ALL repaired in-flight slot: %q@%d (was %q@%d)",
			string(finalResp.GetValue()), finalResp.GetVersion(), refVal, refVer)
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		for i, n := range c.Nodes {
			if err := n.Cell.SyncQuorum(rCtx, paxos.QuorumAll); err != nil {
				rCancel()
				t.Fatalf("post-repair SyncQuorum on node %d failed: %v", i, err)
			}
			vi, _, veri, _, erri := n.Store.GetKVEntry(regKey)
			if erri != nil || veri != finalResp.GetVersion() || !bytes.Equal(vi, finalResp.GetValue()) {
				rCancel()
				t.Fatalf("node %d did not converge to repaired value %q@%d (got %q@%d err=%v)",
					i, string(finalResp.GetValue()), finalResp.GetVersion(), string(vi), veri, erri)
			}
		}
		rCancel()
	}
	histMu.Lock()
	history = append(history, HistoryOp{
		ID: int(nextOpID.Add(1)), Client: int(nextClientID.Add(1)), Type: OpRead,
		Value: string(finalResp.GetValue()), Outcome: OpOk,
		InvokeNs: finalInv, CompleteNs: finalDone, Note: "final-all",
	})
	histMu.Unlock()

	_ = ExportJepsenEDN("multi_nemesis_chaos.edn", history)
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("linearizability violation during multi-nemesis chaos:\n%s", witness)
	}
	leaseVals := make([]LockLeaseInterval, 0, len(leases))
	leaseMu.Lock()
	for _, l := range leases {
		leaseVals = append(leaseVals, l.interval)
	}
	leaseMu.Unlock()
	if ok, witness := CheckExclusiveLocks(leaseVals); !ok {
		t.Fatalf("lock mutual-exclusion violation during multi-nemesis chaos:\n%s", witness)
	}
}

// TestJepsen_CrashRestartBallotMonotonicityAndBlackholePreemptionRecovery
// verifies that a crashed-and-restarted Proposer seeds nextNum strictly above
// persisted acceptor_state proposal numbers, and that receiving a higher-ballot
// rejection recovers within contentionReachGraceTimeout instead of stalling the
// full 1500ms maxPaxosRoundTimeout on a blackholed minority peer.
func TestJepsen_CrashRestartBallotMonotonicityAndBlackholePreemptionRecovery(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
		PingInterval: 0,
	})

	// Drive 35 sequential writes through node 0 so persisted acceptor ballots >= 35.
	var prev []byte
	for i := 1; i <= 35; i++ {
		next := []byte(fmt.Sprintf("seed-%d", i))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key:      "/jepsen/ballot/seed",
			OldValue: prev,
			NewValue: next,
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		cancel()
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("seed write %d failed: err=%v msg=%s", i, err, resp.GetMessage())
		}
		prev = next
	}

	// Restart node 0 on its existing SQLite state directory.
	restarted := c.RestartNode(0)

	// Check 1: next ballot proposed after restart must stay strictly above 35.
	arCtx, arCancel := context.WithTimeout(context.Background(), 5*time.Second)
	arResp, arErr := c.UserClient[0].CompareAndWrite(arCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/ballot/after-restart",
		OldValue: nil,
		NewValue: []byte("monotonic"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	arCancel()
	if arErr != nil || !arResp.GetSuccess() {
		t.Fatalf("post-restart CompareAndWrite failed: err=%v msg=%s", arErr, arResp.GetMessage())
	}
	_, accID, _, err := restarted.Store.GetAcceptorState("/jepsen/ballot/after-restart@1")
	if err != nil || accID == nil {
		t.Fatalf("GetAcceptorState(/jepsen/ballot/after-restart@1) failed: accID=%+v err=%v", accID, err)
	}
	if accID.GetNumber() < 36 {
		t.Fatalf("Proposer ballot regressed after crash-restart: got ballot %d, want >= 36", accID.GetNumber())
	}

	// Check 2: preemption rejection from healthy node 2 while minority node 1 is
	// blackholed must exit after contentionReachGraceTimeout (~500ms) instead of
	// stalling >= 1500ms (maxPaxosRoundTimeout).
	if err := c.Nodes[2].Store.SetPromisedID("/jepsen/ballot/preempt@1", &paxosv1.ProposalID{
		Number:  200,
		AgentId: c.Nodes[1].ID,
	}); err != nil {
		t.Fatalf("seed higher promise on node 2: %v", err)
	}
	c.Mesh.Isolate(1, ModeBlackhole)

	roundStart := time.Now()
	pSlotCtx, pSlotCancel := context.WithTimeout(context.Background(), 5*time.Second)
	won, _, slotErr := restarted.Cell.ProposeSlot(pSlotCtx, "/jepsen/ballot/preempt", 1, "op-preempt-probe", []byte("probe"), paxos.QuorumMajority)
	pSlotCancel()
	roundElapsed := time.Since(roundStart)
	if slotErr == nil || won {
		t.Fatalf("expected initial preempted ProposeSlot below ballot 200 to fail Phase 1, got won=%v err=%v", won, slotErr)
	}
	// Unpatched code stalls >= 1500ms (maxPaxosRoundTimeout) waiting on blackholed node 1;
	// patched code exits after contentionReachGraceTimeout (500ms) + 2 SQLite fsyncs.
	if roundElapsed >= 1400*time.Millisecond {
		t.Fatalf("preempted ProposeSlot stalled %v waiting on blackholed minority peer (want < 1400ms)", roundElapsed)
	}

	pCtx, pCancel := context.WithTimeout(context.Background(), 5*time.Second)
	pResp, pErr := c.UserClient[0].CompareAndWrite(pCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/ballot/preempt",
		OldValue: nil,
		NewValue: []byte("fast-recovered"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	pCancel()
	if pErr != nil || !pResp.GetSuccess() {
		t.Fatalf("preempted CompareAndWrite failed after fast-forward: err=%v msg=%s", pErr, pResp.GetMessage())
	}
	_, preemptAccID, _, err := restarted.Store.GetAcceptorState("/jepsen/ballot/preempt@1")
	if err != nil || preemptAccID == nil || preemptAccID.GetNumber() < 201 {
		t.Fatalf("expected post-preemption ballot >= 201, got accID=%+v err=%v", preemptAccID, err)
	}
}

// TestJepsen_WatchLosslessBurstAndPartitionCatchUpOverflow verifies that a
// connected Watch client converges to the latest committed value per key when
// more than 256 matching updates and deletions (with 4 KiB payloads to saturate
// HTTP/2 flow control) burst in during partition catch-up, while still
// suppressing pre-Watch historical tombstones on SinceVersion=0.
func TestJepsen_WatchLosslessBurstAndPartitionCatchUpOverflow(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
		PingInterval: 0,
	})

	prefix := "/jepsen/watchburst/"
	writeKey := func(nodeIdx int, key string, oldVal, newVal []byte) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := c.UserClient[nodeIdx].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key:      key,
			OldValue: oldVal,
			NewValue: newVal,
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		if err != nil {
			return fmt.Errorf("CompareAndWrite(%s) on node %d: %w", key, nodeIdx, err)
		}
		if !resp.GetSuccess() {
			return fmt.Errorf("CompareAndWrite(%s) on node %d failed: %s", key, nodeIdx, resp.GetMessage())
		}
		return nil
	}

	// Seed a historical deleted key and 10 live keys before opening Watch.
	histKey := prefix + "hist-del"
	if err := writeKey(0, histKey, nil, []byte("gone")); err != nil {
		t.Fatal(err)
	}
	if err := writeKey(0, histKey, []byte("gone"), nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := writeKey(0, fmt.Sprintf("%sk%03d", prefix, i), nil, []byte("v1")); err != nil {
			t.Fatal(err)
		}
	}
	syncCtx, syncCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := c.Nodes[2].Cell.SyncQuorum(syncCtx, paxos.QuorumMajority); err != nil {
		syncCancel()
		t.Fatalf("node 2 initial SyncQuorum failed: %v", err)
	}
	syncCancel()

	watchCtx, watchCancel := context.WithCancel(context.Background())
	defer watchCancel()
	stream, err := c.UserClient[2].Watch(watchCtx, &paxosv1.WatchRequest{
		Prefix:       prefix,
		SinceVersion: 0,
	})
	if err != nil {
		t.Fatalf("open Watch on node 2 failed: %v", err)
	}

	var mu sync.Mutex
	mirror := make(map[string]string)
	versions := make(map[string]uint64)
	sawHistDel := false
	var versionErr error
	initialReady := make(chan struct{})
	resumeRead := make(chan struct{})
	var resumeOnce sync.Once
	releaseReader := func() { resumeOnce.Do(func() { close(resumeRead) }) }
	defer releaseReader()
	readerDone := make(chan error, 1)
	go func() {
		paused := false
		for {
			ev, rErr := stream.Recv()
			if rErr != nil {
				readerDone <- rErr
				return
			}
			mu.Lock()
			if ev.GetKey() == histKey {
				sawHistDel = true
			}
			if prev, seen := versions[ev.GetKey()]; seen && ev.GetVersion() <= prev {
				if versionErr == nil {
					versionErr = fmt.Errorf("duplicate or regressed Watch version for %s: got %d after %d", ev.GetKey(), ev.GetVersion(), prev)
				}
			} else {
				versions[ev.GetKey()] = ev.GetVersion()
				if ev.GetDeleted() {
					delete(mirror, ev.GetKey())
				} else {
					mirror[ev.GetKey()] = string(ev.GetValue())
				}
			}
			curLen := len(mirror)
			mu.Unlock()
			if !paused && curLen == 10 {
				paused = true
				close(initialReady)
				<-resumeRead
			}
		}
	}()

	select {
	case <-initialReady:
	case rErr := <-readerDone:
		t.Fatalf("Watch closed before initial snapshot arrived: %v", rErr)
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for initial 10 Watch keys")
	}

	// Partition node 2 and commit 270 4-KiB creates + 30 updates + 25 deletes
	// (325 events > 256 buffer; >1.1 MiB payload saturates HTTP/2 flow control
	// to backpressure server stream.Send while client Recv is paused).
	pad := strings.Repeat("x", 4096)
	v1Val := []byte("v1-" + pad)
	v2Val := []byte("v2-" + pad)
	c.Mesh.Isolate(2, ModeCutRST)
	runSeq := func(lo, hi int, fn func(i int) error) {
		t.Helper()
		var wg sync.WaitGroup
		sem := make(chan struct{}, 16)
		errCh := make(chan error, hi-lo)
		for i := lo; i < hi; i++ {
			sem <- struct{}{}
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()
				if wErr := fn(idx); wErr != nil {
					errCh <- wErr
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for wErr := range errCh {
			t.Fatal(wErr)
		}
	}
	runSeq(10, 280, func(i int) error { return writeKey(0, fmt.Sprintf("%sk%03d", prefix, i), nil, v1Val) })
	runSeq(0, 30, func(i int) error {
		old := v1Val
		if i < 10 {
			old = []byte("v1")
		}
		return writeKey(0, fmt.Sprintf("%sk%03d", prefix, i), old, v2Val)
	})
	runSeq(5, 30, func(i int) error { return writeKey(0, fmt.Sprintf("%sk%03d", prefix, i), v2Val, nil) })

	// Heal node 2 and burst catch-up all 280 keys while Watch reader is paused.
	// Catching up 280 keys executes ~560 sequential SQLite fsyncs on node 2, so
	// allow a generous timeout and check SyncQuorum's error explicitly.
	c.Mesh.HealAll()
	healSyncCtx, healSyncCancel := context.WithTimeout(context.Background(), 120*time.Second)
	healErr := c.Nodes[2].Cell.SyncQuorum(healSyncCtx, paxos.QuorumMajority)
	healSyncCancel()
	if healErr != nil {
		t.Fatalf("node 2 post-heal SyncQuorum failed: %v", healErr)
	}
	time.Sleep(150 * time.Millisecond)
	releaseReader()

	// Continue live writes after resuming the Watch reader and sync node 2 so
	// quorum-accepted entries commit into node 2's kv_store (SyncInterval=0).
	for i := 280; i < 285; i++ {
		if err := writeKey(0, fmt.Sprintf("%sk%03d", prefix, i), nil, []byte("v1")); err != nil {
			t.Fatal(err)
		}
	}
	postSyncCtx, postSyncCancel := context.WithTimeout(context.Background(), 30*time.Second)
	postErr := c.Nodes[2].Cell.SyncQuorum(postSyncCtx, paxos.QuorumMajority)
	postSyncCancel()
	if postErr != nil {
		t.Fatalf("node 2 post-write SyncQuorum failed: %v", postErr)
	}

	rpCtx, rpCancel := context.WithTimeout(context.Background(), 5*time.Second)
	rpResp, rpErr := c.UserClient[0].ReadPrefix(rpCtx, &paxosv1.ReadPrefixRequest{Prefix: prefix})
	rpCancel()
	if rpErr != nil {
		t.Fatalf("ReadPrefix failed: %v", rpErr)
	}
	want := make(map[string]string, len(rpResp.GetEntries()))
	for _, e := range rpResp.GetEntries() {
		want[e.GetKey()] = string(e.GetValue())
	}
	if len(want) != 260 {
		t.Fatalf("unexpected authoritative live key count: got %d, want 260", len(want))
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case rErr := <-readerDone:
			t.Fatalf("Watch stream exited before mirror converged: %v", rErr)
		default:
		}
		mu.Lock()
		vErr := versionErr
		match := len(mirror) == len(want)
		if match {
			for k, wv := range want {
				if mv, ok := mirror[k]; !ok || mv != wv {
					match = false
					break
				}
			}
		}
		mu.Unlock()
		if vErr != nil {
			t.Fatal(vErr)
		}
		if match {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if versionErr != nil {
		t.Fatal(versionErr)
	}
	if sawHistDel {
		t.Fatalf("Watch(SinceVersion=0) unexpectedly emitted pre-Watch tombstone %s", histKey)
	}
	missing, mismatched, extra := 0, 0, 0
	for k, wv := range want {
		mv, ok := mirror[k]
		if !ok {
			missing++
		} else if mv != wv {
			mismatched++
		}
	}
	for k := range mirror {
		if _, ok := want[k]; !ok {
			extra++
		}
	}
	if missing != 0 || mismatched != 0 || extra != 0 {
		t.Fatalf("Watch mirror permanently diverged after burst overflow: got=%d want=%d missing=%d mismatched=%d extra=%d",
			len(mirror), len(want), missing, mismatched, extra)
	}
}

// TestJepsen_EvictedMemberAutoRejoinsViaAuthenticatedJoinCluster verifies that
// a node evicted during a network partition syncs membership after healing,
// rejoins via authenticated JoinCluster instead of failing with
// PermissionDenied on Prepare, and resumes proposing writes and locks.
func TestJepsen_EvictedMemberAutoRejoinsViaAuthenticatedJoinCluster(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   true,
		SyncInterval: 150 * time.Millisecond,
		PingInterval: 0,
	})

	loopCtx, loopCancel := context.WithCancel(context.Background())
	defer loopCancel()
	c.Nodes[2].Cell.StartSelfCheckLoop(loopCtx, 150*time.Millisecond)

	// Isolate node 2 and trigger eviction via node 0's PingPeers.
	c.Mesh.Isolate(2, ModeCutRST)
	pingCtx, pingCancel := context.WithTimeout(context.Background(), 10*time.Second)
	c.Nodes[0].Cell.PingPeers(pingCtx)
	pingCancel()

	members, err := c.Nodes[0].Store.GetMembers()
	if err != nil {
		t.Fatalf("GetMembers on node 0 failed: %v", err)
	}
	if _, stillMember := members[c.Nodes[2].ID]; stillMember || len(members) != 2 {
		t.Fatalf("expected node 2 evicted (2 members), got len=%d stillMember=%v", len(members), stillMember)
	}

	// Heal network and wait for node 2's StartSelfCheckLoop to auto-rejoin.
	c.Mesh.HealAll()
	rejoined := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		allOK := true
		for _, n := range c.Nodes {
			m, mErr := n.Store.GetMembers()
			if mErr != nil || len(m) != 3 {
				allOK = false
				break
			}
			if _, ok := m[c.Nodes[2].ID]; !ok {
				allOK = false
				break
			}
		}
		if allOK {
			rejoined = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !rejoined {
		m0, _ := c.Nodes[0].Store.GetMembers()
		m2, _ := c.Nodes[2].Store.GetMembers()
		t.Fatalf("evicted node 2 failed to auto-rejoin within 10s (node0 members=%d, node2 members=%d)", len(m0), len(m2))
	}

	// Verify node 2 cleared selfExcluded and is counted as a voting member.
	snapCtx, snapCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, totalVoters, selfVoter, snapErr := c.Nodes[2].Cell.ActivePeersSnapshot(snapCtx)
	snapCancel()
	if snapErr != nil || totalVoters != 3 || !selfVoter {
		t.Fatalf("expected rejoined node 2 voting snapshot (total=3, selfVoter=true), got total=%d selfVoter=%v err=%v", totalVoters, selfVoter, snapErr)
	}

	// Node 2 must now be able to propose CompareAndWrite and AcquireLock directly.
	wCtx, wCancel := context.WithTimeout(context.Background(), 5*time.Second)
	wResp, wErr := c.UserClient[2].CompareAndWrite(wCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/rejoin/check",
		OldValue: nil,
		NewValue: []byte("rejoined-ok"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	wCancel()
	if wErr != nil || !wResp.GetSuccess() {
		t.Fatalf("rejoined node 2 CompareAndWrite failed: err=%v msg=%s", wErr, wResp.GetMessage())
	}

	rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
	rResp, rErr := c.UserClient[0].Read(rCtx, &paxosv1.ReadRequest{
		Key:    "/jepsen/rejoin/check",
		Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
	})
	rCancel()
	if rErr != nil || string(rResp.GetValue()) != "rejoined-ok" {
		t.Fatalf("node 0 majority Read of rejoined write failed: val=%q err=%v", string(rResp.GetValue()), rErr)
	}

	lCtx, lCancel := context.WithTimeout(context.Background(), 5*time.Second)
	lResp, lErr := c.UserClient[2].AcquireLock(lCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    "/jepsen/rejoin/_lockable",
		DurationMs: 5000,
	})
	lCancel()
	if lErr != nil || !lResp.GetSuccess() {
		t.Fatalf("rejoined node 2 AcquireLock failed: err=%v msg=%s", lErr, lResp.GetMessage())
	}
}

// TestJepsen_LockRenewExpiryFencingAndMinorityFaultRelease verifies that
// RenewLock rejects expired owner, active/expired foreign locks without
// shrinking active leases, and that ReleaseLock succeeds promptly via
// QuorumMajority fallback when a minority peer is blackholed.
func TestJepsen_LockRenewExpiryFencingAndMinorityFaultRelease(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   true,
		SyncInterval: 0,
		PingInterval: 0,
	})

	// Phase A: expired lock cannot be resurrected by ex-holder or hijacked by another agent via RenewLock.
	singleLock := "/jepsen/lockops/_lockable"
	acqCtx, acqCancel := context.WithTimeout(context.Background(), 15*time.Second)
	acqResp, acqErr := c.UserClient[0].AcquireLock(acqCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    singleLock,
		DurationMs: 10000,
	})
	acqCancel()
	if acqErr != nil || !acqResp.GetSuccess() {
		t.Fatalf("node 0 AcquireLock failed: err=%v msg=%s", acqErr, acqResp.GetMessage())
	}
	// Active foreign RenewLock must fail cleanly.
	actForeignCtx, actForeignCancel := context.WithTimeout(context.Background(), 5*time.Second)
	actForeignResp, actForeignErr := c.UserClient[1].RenewLock(actForeignCtx, &paxosv1.RenewLockRequest{
		KeyPath:    singleLock,
		DurationMs: 10000,
	})
	actForeignCancel()
	if actForeignErr != nil || actForeignResp.GetSuccess() {
		t.Fatalf("active foreign RenewLock should fail cleanly: err=%v msg=%s", actForeignErr, actForeignResp.GetMessage())
	}
	// Re-acquire a short lease on a fresh key and let it expire.
	expLock := "/jepsen/lockops-exp/_lockable"
	expAcqCtx, expAcqCancel := context.WithTimeout(context.Background(), 15*time.Second)
	expAcqResp, expAcqErr := c.UserClient[0].AcquireLock(expAcqCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    expLock,
		DurationMs: 350,
	})
	expAcqCancel()
	if expAcqErr != nil || !expAcqResp.GetSuccess() {
		t.Fatalf("node 0 short AcquireLock failed: err=%v msg=%s", expAcqErr, expAcqResp.GetMessage())
	}
	time.Sleep(450 * time.Millisecond)

	resurrectCtx, resurrectCancel := context.WithTimeout(context.Background(), 5*time.Second)
	resurrectResp, resurrectErr := c.UserClient[0].RenewLock(resurrectCtx, &paxosv1.RenewLockRequest{
		KeyPath:    expLock,
		DurationMs: 10000,
	})
	resurrectCancel()
	if resurrectErr != nil || resurrectResp.GetSuccess() {
		t.Fatalf("expired holder node 0 RenewLock should fail cleanly: err=%v msg=%s", resurrectErr, resurrectResp.GetMessage())
	}

	hijackCtx, hijackCancel := context.WithTimeout(context.Background(), 5*time.Second)
	hijackResp, hijackErr := c.UserClient[1].RenewLock(hijackCtx, &paxosv1.RenewLockRequest{
		KeyPath:    expLock,
		DurationMs: 10000,
	})
	hijackCancel()
	if hijackErr != nil || hijackResp.GetSuccess() {
		t.Fatalf("expired foreign node 1 RenewLock should fail cleanly: err=%v msg=%s", hijackErr, hijackResp.GetMessage())
	}

	// Phase B: shorter RenewLock never shrinks active nested lease expiry.
	nestedKey := "/jepsen/lockops/outer/_lockable/inner/_lockable/res"
	outerLock := "/jepsen/lockops/outer/_lockable"
	innerLock := "/jepsen/lockops/outer/_lockable/inner/_lockable"
	nAcqCtx, nAcqCancel := context.WithTimeout(context.Background(), 15*time.Second)
	nAcqResp, nAcqErr := c.UserClient[0].AcquireLock(nAcqCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    nestedKey,
		DurationMs: 15000,
	})
	nAcqCancel()
	if nAcqErr != nil || !nAcqResp.GetSuccess() {
		t.Fatalf("node 0 nested AcquireLock failed: err=%v msg=%s", nAcqErr, nAcqResp.GetMessage())
	}

	type lockJSON struct {
		AgentID   string `json:"agent_id"`
		ExpiresAt int64  `json:"expires_at"`
	}
	readExpiry := func(lockPath string) int64 {
		t.Helper()
		raw, _, _, _, err := c.Nodes[0].Store.GetKVEntry(lockPath)
		if err != nil || len(raw) == 0 {
			t.Fatalf("read lock %s failed: len=%d err=%v", lockPath, len(raw), err)
		}
		var ld lockJSON
		if err := json.Unmarshal(raw, &ld); err != nil {
			t.Fatalf("unmarshal lock %s: %v", lockPath, err)
		}
		return ld.ExpiresAt
	}
	outerBefore := readExpiry(outerLock)
	innerBefore := readExpiry(innerLock)

	shrinkCtx, shrinkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	shrinkResp, shrinkErr := c.UserClient[0].RenewLock(shrinkCtx, &paxosv1.RenewLockRequest{
		KeyPath:    nestedKey,
		DurationMs: 2000,
	})
	shrinkCancel()
	if shrinkErr != nil || !shrinkResp.GetSuccess() {
		t.Fatalf("shorter active RenewLock failed: err=%v msg=%s", shrinkErr, shrinkResp.GetMessage())
	}
	if after := readExpiry(outerLock); after < outerBefore {
		t.Fatalf("RenewLock shrank outer lease expiry: got %d, before %d", after, outerBefore)
	}
	if after := readExpiry(innerLock); after < innerBefore {
		t.Fatalf("RenewLock shrank inner lease expiry: got %d, before %d", after, innerBefore)
	}

	// Phase C: ReleaseLock completes promptly (< 10s, well before the 20s lease TTL)
	// with minority node 2 blackholed.
	relKey := "/jepsen/lockops/rel/_lockable/inner/_lockable/res"
	rAcqCtx, rAcqCancel := context.WithTimeout(context.Background(), 15*time.Second)
	rAcqResp, rAcqErr := c.UserClient[0].AcquireLock(rAcqCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    relKey,
		DurationMs: 20000,
	})
	rAcqCancel()
	if rAcqErr != nil || !rAcqResp.GetSuccess() {
		t.Fatalf("node 0 Phase C AcquireLock failed: err=%v msg=%s", rAcqErr, rAcqResp.GetMessage())
	}
	c.Mesh.Isolate(2, ModeBlackhole)
	relStart := time.Now()
	relCtx, relCancel := context.WithTimeout(context.Background(), 10*time.Second)
	relResp, relErr := c.UserClient[0].ReleaseLock(relCtx, &paxosv1.ReleaseLockRequest{
		KeyPath: relKey,
	})
	relCancel()
	relElapsed := time.Since(relStart)
	if relErr != nil || !relResp.GetSuccess() {
		t.Fatalf("ReleaseLock stalled/failed under minority blackhole after %v: err=%v msg=%s", relElapsed, relErr, relResp.GetMessage())
	}
	if relElapsed >= 10*time.Second {
		t.Fatalf("ReleaseLock took %v (>= 10s) under minority blackhole", relElapsed)
	}

	handoffCtx, handoffCancel := context.WithTimeout(context.Background(), 15*time.Second)
	handoffResp, handoffErr := c.UserClient[1].AcquireLock(handoffCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    relKey,
		DurationMs: 15000,
	})
	handoffCancel()
	if handoffErr != nil || !handoffResp.GetSuccess() {
		t.Fatalf("node 1 failed immediate AcquireLock after node 0 ReleaseLock under minority blackhole: err=%v msg=%s", handoffErr, handoffResp.GetMessage())
	}
}

// TestJepsen_ZombieExpiredLockHolderFencedFromProtectedKey verifies that an
// ex-lock-holder whose Phase 2 Accept or ResolveSlot orphan stalls past lease
// expiry cannot overwrite a lock-protected key after another node acquires the
// lock, while a legitimate 2-of-3 majority-accepted write made before expiry is
// still preserved by ReadRepair (Paxos P2c).
func TestJepsen_ZombieExpiredLockHolderFencedFromProtectedKey(t *testing.T) {
	waitPeerPing := func(t *testing.T, c *JepsenCluster, fromIdx, toIdx int) {
		t.Helper()
		from, toID := c.Nodes[fromIdx], c.Nodes[toIdx].ID
		var peer paxos.PeerClient
		for _, p := range from.Cell.GetActivePeers() {
			if p.AgentID() == toID {
				peer = p
				break
			}
		}
		if peer == nil {
			t.Fatalf("node %d has no cached peer client for node %d", fromIdx, toIdx)
		}
		members, _ := from.Store.GetMembers()
		self := members[from.ID]
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			req := &paxosv1.PingRequest{
				AgentId:  from.ID,
				Nonce:    fmt.Sprintf("heal-%d-%d-%d", fromIdx, toIdx, time.Now().UnixNano()),
				HostPort: self.GRPCAddr,
				HttpUrl:  self.HTTPURL,
			}
			from.Ident.Authenticate(req)
			pCtx, pCancel := context.WithTimeout(context.Background(), time.Second)
			_, err := peer.Ping(pCtx, req)
			pCancel()
			if err == nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for node %d Ping to node %d after HealAll", fromIdx, toIdx)
	}
	t.Run("ResolveSlotAndDelayedAcceptFencedAfterExpiry", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   true,
			SyncInterval: 0,
			PingInterval: 0,
		})

		lockPath := "/jepsen/fence/_lockable"
		keyPath := lockPath + "/reg"
		slotKey := keyPath + "@1"

		// Node 0 acquires a 20000ms (unexpired) lease and replicates it to all 3 nodes.
		acqCtx, acqCancel := context.WithTimeout(context.Background(), 15*time.Second)
		acqResp, acqErr := c.UserClient[0].AcquireLock(acqCtx, &paxosv1.AcquireLockRequest{
			KeyPath:    lockPath,
			DurationMs: 20000,
		})
		acqCancel()
		if acqErr != nil || !acqResp.GetSuccess() {
			t.Fatalf("node 0 AcquireLock failed: err=%v msg=%s", acqErr, acqResp.GetMessage())
		}
		syncCtx, syncCancel := context.WithTimeout(context.Background(), 15*time.Second)
		for i, n := range c.Nodes {
			if err := n.Cell.SyncQuorum(syncCtx, paxos.QuorumMajority); err != nil {
				syncCancel()
				t.Fatalf("node %d initial SyncQuorum failed: %v", i, err)
			}
		}
		syncCancel()

		// Isolate node 2 so it retains node 0's stale unexpired lease at version 1.
		c.Mesh.Isolate(2, ModeCutRST)

		// While node 2 is isolated, node 0 releases the lock (QuorumMajority fallback
		// on {0,1}) and node 1 acquires the lock on {0,1}.
		relCtx, relCancel := context.WithTimeout(context.Background(), 15*time.Second)
		relResp, relErr := c.UserClient[0].ReleaseLock(relCtx, &paxosv1.ReleaseLockRequest{
			KeyPath: lockPath,
		})
		relCancel()
		if relErr != nil || !relResp.GetSuccess() {
			t.Fatalf("node 0 ReleaseLock under minority isolation failed: err=%v msg=%s", relErr, relResp.GetMessage())
		}
		takeCtx, takeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		takeResp, takeErr := c.UserClient[1].AcquireLock(takeCtx, &paxosv1.AcquireLockRequest{
			KeyPath:    lockPath,
			DurationMs: 20000,
		})
		takeCancel()
		if takeErr != nil || !takeResp.GetSuccess() {
			t.Fatalf("node 1 AcquireLock after release failed: err=%v msg=%s", takeErr, takeResp.GetMessage())
		}

		// Seed the 1-of-3 local v2 "fresh" orphan on node 0 as left behind by a stalled Phase 2.
		if err := c.Nodes[0].Store.SetAcceptedValue(
			slotKey,
			&paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[0].ID},
			[]byte("\x00synod-slot-v1:\x01v2:fresh\x01"+c.Nodes[0].ID+"\x01op-zombie\x00zombie-v1"),
		); err != nil {
			t.Fatalf("seed 1-of-3 local orphan on node 0: %v", err)
		}

		// Heal and wait for cached gRPC peer clients to exit reconnect backoff
		// without syncing node 2's stale lock version 1.
		c.Mesh.HealAll()
		waitPeerPing(t, c, 0, 2)
		waitPeerPing(t, c, 1, 2)
		waitPeerPing(t, c, 2, 1)

		// 1. Node 0 retrying ResolveSlot on the 1-of-3 orphan must be refused by lock policy.
		resCtx, resCancel := context.WithTimeout(context.Background(), 5*time.Second)
		won, resErr := c.Nodes[0].Cell.ResolveSlot(resCtx, keyPath, 1, "op-zombie", []byte("zombie-v1"), paxos.QuorumMajority)
		resCancel()
		if resErr == nil || won || !strings.Contains(resErr.Error(), "write refused by lock policy") {
			t.Fatalf("expected permanent lock-policy refusal on ResolveSlot orphan, got won=%v err=%v", won, resErr)
		}

		// 2. Verify lagging node 2 still holds node 0's stale unexpired lease at version 1,
		// then send a delayed fresh v2 Accept on @2 to node 2. validateAccept must refresh
		// lockPath via SyncKeyQuorum (verAfter >= 2) and explicitly reject the Accept.
		if _, _, verBefore, _, err := c.Nodes[2].Store.GetKVEntry(lockPath); err != nil || verBefore != 1 {
			t.Fatalf("expected lagging node 2 to still hold stale lock version 1 before Accept, got ver=%d err=%v", verBefore, err)
		}
		delayedClient, err := server.NewPaxosClientWithTLS(c.Nodes[2].ID, c.Mesh.Link(0, 2).Addr(), c.mtls.ClientTLS)
		if err != nil {
			t.Fatalf("dial node 2 via mesh: %v", err)
		}
		defer delayedClient.Close()
		delayedReq := &paxosv1.AcceptRequest{
			AgentId:    c.Nodes[0].ID,
			ProposalId: &paxosv1.ProposalID{Number: 9, AgentId: c.Nodes[0].ID},
			Key:        keyPath + "@2",
			Value:      []byte("\x00synod-slot-v1:\x01v2:fresh\x01" + c.Nodes[0].ID + "\x01op-delayed\x00delayed-zombie"),
			Nonce:      "delayed-fresh-accept",
		}
		c.Nodes[0].Ident.Authenticate(delayedReq)
		accCtx, accCancel := context.WithTimeout(context.Background(), 5*time.Second)
		accResp, accErr := delayedClient.Accept(accCtx, delayedReq)
		accCancel()
		if accErr != nil || accResp.GetAccepted() || accResp.GetHighestPromisedId() != nil {
			t.Fatalf("expected explicit validateAccept rejection on lagging node 2 fresh slot @2, got resp=%+v err=%v", accResp, accErr)
		}
		if _, _, verAfter, _, err := c.Nodes[2].Store.GetKVEntry(lockPath); err != nil || verAfter < 2 {
			t.Fatalf("expected lagging node 2 lock version refreshed to >= 2 by SyncKeyQuorum, got ver=%d err=%v", verAfter, err)
		}

		// Re-isolate node 2 to verify the scrubbed orphan on node 0 does not
		// resurrect even under a subsequent minority fault, and version 1 stays free.
		c.Mesh.Isolate(2, ModeCutRST)

		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		rResp, rErr := c.UserClient[1].Read(rCtx, &paxosv1.ReadRequest{
			Key:    keyPath,
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		if rErr != nil {
			t.Fatalf("node 1 majority Read failed: %v", rErr)
		}
		if rResp.GetVersion() != 0 || string(rResp.GetValue()) == "zombie-v1" || string(rResp.GetValue()) == "delayed-zombie" {
			t.Fatalf("protected key %s expected empty v0 after scrubbed orphan, got %q at version %d", keyPath, string(rResp.GetValue()), rResp.GetVersion())
		}

		legitCtx, legitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		legitResp, legitErr := c.UserClient[1].CompareAndWrite(legitCtx, &paxosv1.CompareAndWriteRequest{
			Key:      keyPath,
			OldValue: nil,
			NewValue: []byte("holder1-legit"),
			Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
		})
		legitCancel()
		if legitErr != nil || !legitResp.GetSuccess() || legitResp.GetVersion() != 1 {
			t.Fatalf("active lock holder node 1 write failed (want v1): err=%v resp=%+v", legitErr, legitResp)
		}
	})

	t.Run("MajorityCommittedBeforeExpiryPreservedByReadRepair", func(t *testing.T) {
		c := NewJepsenCluster(t, ClusterOptions{
			NumNodes:     3,
			EnableMTLS:   true,
			SyncInterval: 0,
			PingInterval: 0,
		})
		lockPath := "/jepsen/fence2/_lockable"
		keyPath := lockPath + "/reg"

		acqCtx, acqCancel := context.WithTimeout(context.Background(), 15*time.Second)
		acqResp, acqErr := c.UserClient[1].AcquireLock(acqCtx, &paxosv1.AcquireLockRequest{
			KeyPath:    lockPath,
			DurationMs: 2000,
		})
		acqCancel()
		if acqErr != nil || !acqResp.GetSuccess() {
			t.Fatalf("node 1 AcquireLock failed: err=%v msg=%s", acqErr, acqResp.GetMessage())
		}
		var lockData struct {
			ExpiresAt int64 `json:"expires_at"`
		}
		rawLock, _, _, _, lErr := c.Nodes[1].Store.GetKVEntry(lockPath)
		if lErr != nil || json.Unmarshal(rawLock, &lockData) != nil {
			t.Fatalf("read node 1 lock expiry: err=%v raw=%q", lErr, string(rawLock))
		}

		// Isolate node 0 and seed an accepted-but-uncommitted 2-of-3 v2 "fresh"
		// write on {1,2} without committing to kv_store so ReadRepair must adopt
		// it via Paxos P2c (v2:fresh -> v2:p2c) after lease expiry.
		c.Mesh.Isolate(0, ModeCutRST)
		p2cBallot := &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[1].ID}
		p2cRaw := []byte("\x00synod-slot-v1:\x01v2:fresh\x01" + c.Nodes[1].ID + "\x01op-p2c\x00holder1-committed")
		for _, idx := range []int{1, 2} {
			if err := c.Nodes[idx].Store.SetAcceptedValue(keyPath+"@1", p2cBallot, p2cRaw); err != nil {
				t.Fatalf("seed uncommitted 2-of-3 accept on node %d: %v", idx, err)
			}
		}

		// Wait until node 1's lease expires, then heal node 0 and read via ReadRepair.
		if rem := time.Until(time.Unix(0, lockData.ExpiresAt).Add(150 * time.Millisecond)); rem > 0 {
			time.Sleep(rem)
		}
		c.Mesh.HealAll()
		waitPeerPing(t, c, 0, 1)
		waitPeerPing(t, c, 0, 2)
		rCtx, rCancel := context.WithTimeout(context.Background(), 10*time.Second)
		rResp, rErr := c.UserClient[0].Read(rCtx, &paxosv1.ReadRequest{
			Key:    keyPath,
			Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		if rErr != nil || rResp.GetVersion() != 1 || string(rResp.GetValue()) != "holder1-committed" {
			t.Fatalf("expected ReadRepair after expiry to adopt uncommitted 2-of-3 value %q at v1, got %q v%d (err=%v)",
				"holder1-committed", string(rResp.GetValue()), rResp.GetVersion(), rErr)
		}
	})
}

// TestJepsen_EndpointPoisoningLoopbackAliasingAndCLIValidation verifies that
// invalid/aliased peer endpoints are rejected across Ping/Sync/JoinCluster,
// ListenWithRetry preserves requested loopback interfaces, cross-origin HTTP
// mutations are refused, and cmd/agent exits with code 2 before side effects.
func TestJepsen_EndpointPoisoningLoopbackAliasingAndCLIValidation(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pCli, err := server.NewPaxosClient(c.Nodes[0].ID, c.Nodes[0].RealGRPCAddr)
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pCli.Close()

	origMembers, err := c.Nodes[0].Store.GetMembers()
	if err != nil {
		t.Fatalf("GetMembers: %v", err)
	}
	origNode1 := origMembers[c.Nodes[1].ID]

	for _, tc := range []struct {
		name, hostPort, httpURL string
	}{
		{"empty hostPort", "", origNode1.HTTPURL},
		{"mapped unspecified", "[::ffff:0.0.0.0]:5000", origNode1.HTTPURL},
		{"mapped multicast", "[::ffff:224.0.0.1]:5000", origNode1.HTTPURL},
		{"mapped broadcast", "[::ffff:255.255.255.255]:5000", origNode1.HTTPURL},
		{"javascript httpUrl", origNode1.GRPCAddr, "javascript:alert(1)"},
		{"userinfo httpUrl", origNode1.GRPCAddr, "http://user:pass@127.0.0.1:18081"},
	} {
		pingReq := &paxosv1.PingRequest{
			AgentId:  c.Nodes[1].ID,
			Nonce:    "bad-ep",
			HostPort: tc.hostPort,
			HttpUrl:  tc.httpURL,
		}
		c.Nodes[1].Ident.Authenticate(pingReq)
		if _, err := pCli.Ping(ctx, pingReq); err != nil {
			t.Fatalf("Ping(%s) unexpected RPC error: %v", tc.name, err)
		}
		syncReq := &paxosv1.SyncRequest{
			AgentId:  c.Nodes[1].ID,
			HostPort: tc.hostPort,
			HttpUrl:  tc.httpURL,
		}
		c.Nodes[1].Ident.Authenticate(syncReq)
		if _, err := pCli.Sync(ctx, syncReq); err != nil {
			t.Fatalf("Sync(%s) unexpected RPC error: %v", tc.name, err)
		}
		after, err := c.Nodes[0].Store.GetMembers()
		if err != nil {
			t.Fatalf("GetMembers after %s: %v", tc.name, err)
		}
		if got := after[c.Nodes[1].ID]; got.GRPCAddr != origNode1.GRPCAddr || got.HTTPURL != origNode1.HTTPURL {
			t.Fatalf("endpoint poisoned by %s: got (%q, %q), want (%q, %q)",
				tc.name, got.GRPCAddr, got.HTTPURL, origNode1.GRPCAddr, origNode1.HTTPURL)
		}
	}

	// JoinCluster rejects dual-stack loopback aliases and invalid addresses.
	_, port0, _ := net.SplitHostPort(c.Nodes[0].RealGRPCAddr)
	aliasIdent, err := identity.Generate("alias-node")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	for _, badAddr := range []string{"[::ffff:127.0.0.1]:" + port0, "localhost:" + port0, "0.0.0.0:5000", "127.0.0.1:080"} {
		req := &paxosv1.JoinClusterRequest{
			AgentId:   aliasIdent.AgentID(),
			HostPort:  badAddr,
			ShortName: "alias-node",
			HttpUrl:   "http://127.0.0.1:19090",
		}
		aliasIdent.Authenticate(req)
		resp, err := pCli.JoinCluster(ctx, req)
		if err != nil {
			t.Fatalf("JoinCluster(%q) unexpected RPC error: %v", badAddr, err)
		}
		if resp.GetSuccess() {
			t.Fatalf("JoinCluster(%q) unexpectedly succeeded", badAddr)
		}
	}

	// ListenWithRetry keeps loopback binding when requested port is busy.
	occ, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied: %v", err)
	}
	defer occ.Close()
	rebound, err := server.ListenWithRetry(occ.Addr().String())
	if err != nil {
		t.Fatalf("ListenWithRetry: %v", err)
	}
	defer rebound.Close()
	if host, _, _ := net.SplitHostPort(rebound.Addr().String()); host != "127.0.0.1" {
		t.Fatalf("ListenWithRetry(%q) widened host to %q", occ.Addr().String(), rebound.Addr().String())
	}

	// Cross-origin dashboard POST is rejected with 403 without mutating KV state.
	hLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen http: %v", err)
	}
	defer hLis.Close()
	hSrv := server.NewHTTPServer(hLis.Addr().String(), c.Nodes[0].Store, c.Nodes[0].Cell)
	go hSrv.Run(hLis)
	form := url.Values{"key": {"/jepsen/csrf"}, "value": {"blocked"}}
	req, _ := http.NewRequest(http.MethodPost, "http://"+hLis.Addr().String()+"/api/command", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http POST: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin POST status = %d, want 403", resp.StatusCode)
	}
	if val, _, ver, _, _ := c.Nodes[0].Store.GetKVEntry("/jepsen/csrf"); ver != 0 || len(val) != 0 {
		t.Fatalf("cross-origin POST mutated /jepsen/csrf: val=%q ver=%d", string(val), ver)
	}

	// cmd/agent fails upfront with exit code 2 without creating state_dir.
	agentBin := resolveAgentBinary(t)
	badState := filepath.Join(t.TempDir(), "must-not-exist")
	cmdCtx, cmdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cmdCancel()
	cmd := exec.CommandContext(cmdCtx, agentBin, "--state_dir="+badState, "--peer=not-a-peer", "--ping_interval=0s")
	cmdOut, cmdErr := cmd.CombinedOutput()
	ee, ok := cmdErr.(*exec.ExitError)
	if !ok || ee.ExitCode() != 2 {
		t.Fatalf("invalid CLI flags err=%v (out=%s), want exit code 2", cmdErr, string(cmdOut))
	}
	if _, statErr := os.Stat(badState); !os.IsNotExist(statErr) {
		t.Fatalf("expected %s not to be created on invalid CLI flags (statErr=%v)", badState, statErr)
	}
}

type staleNoncePingServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
	id    string
}

func (s *staleNoncePingServer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	resp := &paxosv1.PingResponse{AgentId: s.id, Nonce: "stale-wrong-nonce"}
	s.ident.Authenticate(resp)
	return resp, nil
}

// TestJepsen_CrossRPCSignatureReplayAndX509ConstraintEnforcement verifies end
// to end against live TLS 1.3 mTLS cluster nodes that protobuf signatures
// cannot be replayed across RPC types, invalid X.509 certs are rejected with
// zero state mutation, and PingResponse nonces are enforced.
func TestJepsen_CrossRPCSignatureReplayAndX509ConstraintEnforcement(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   true,
		SyncInterval: 0,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rawConn, err := grpc.NewClient(c.Nodes[0].RealGRPCAddr, grpc.WithTransportCredentials(credentials.NewTLS(c.mtls.ClientTLS)))
	if err != nil {
		t.Fatalf("dial node 0 over mTLS: %v", err)
	}
	defer rawConn.Close()
	pCli := paxosv1.NewPaxosServiceClient(rawConn)
	uCli := paxosv1.NewUserServiceClient(rawConn)

	// Cross-message-type replay sent over mTLS to live node 0 must fail Unauthenticated.
	epReq := &paxosv1.GetPeerEndpointsRequest{AgentId: c.Nodes[1].ID}
	c.Nodes[1].Ident.Authenticate(epReq)
	replayedSync := &paxosv1.SyncRequest{AgentId: c.Nodes[1].ID, Auth: epReq.Auth}
	if _, err := pCli.Sync(ctx, replayedSync); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("live Sync cross-RPC replay code = %v, want Unauthenticated", status.Code(err))
	}

	readPfx := &paxosv1.ReadPrefixRequest{Prefix: "/jepsen/"}
	c.Nodes[1].Ident.Authenticate(readPfx)
	replayedRead := &paxosv1.ReadRequest{Key: "/jepsen/", Auth: readPfx.Auth}
	if _, err := uCli.Read(ctx, replayedRead); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("live Read cross-RPC replay code = %v, want Unauthenticated", status.Code(err))
	}

	// Expired, EmailProtection, extra KeyUsage, and unknown critical OID certs sent to live node 0 fail.
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	for _, tc := range []struct {
		name string
		tmpl *x509.Certificate
	}{
		{"expired", &x509.Certificate{
			SerialNumber: big.NewInt(10), Subject: pkix.Name{CommonName: "exp"},
			NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(-time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature,
		}},
		{"email_eku", &x509.Certificate{
			SerialNumber: big.NewInt(11), Subject: pkix.Name{CommonName: "email"},
			NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageEmailProtection},
		}},
		{"extra_ku", &x509.Certificate{
			SerialNumber: big.NewInt(12), Subject: pkix.Name{CommonName: "ku"},
			NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		}},
		{"crit_oid", &x509.Certificate{
			SerialNumber: big.NewInt(13), Subject: pkix.Name{CommonName: "crit"},
			NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
			KeyUsage:        x509.KeyUsageDigitalSignature,
			ExtraExtensions: []pkix.Extension{{Id: []int{1, 2, 840, 113549, 1, 9, 99999}, Critical: true, Value: []byte{0x05, 0x00}}},
		}},
	} {
		der, err := x509.CreateCertificate(rand.Reader, tc.tmpl, tc.tmpl, &priv.PublicKey, priv)
		if err != nil {
			t.Fatalf("create %s: %v", tc.name, err)
		}
		cert, _ := x509.ParseCertificate(der)
		id := &identity.Identity{Certificate: cert, PrivateKey: priv}
		prepReq := &paxosv1.PrepareRequest{
			AgentId:    id.AgentID(),
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: id.AgentID()},
			Key:        "/jepsen/x509-bad@1",
			Nonce:      "n",
		}
		id.Authenticate(prepReq)
		if _, err := pCli.Prepare(ctx, prepReq); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("live Prepare with %s cert code = %v, want Unauthenticated", tc.name, status.Code(err))
		}
	}
	if pID, aID, _, _ := c.Nodes[0].Store.GetAcceptorState("/jepsen/x509-bad@1"); pID != nil || aID != nil {
		t.Fatalf("invalid-cert Prepare mutated acceptor_state: p=%+v a=%+v", pID, aID)
	}

	// Mismatched PingResponse nonce is rejected by PaxosClient.Ping.
	staleLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stale: %v", err)
	}
	defer staleLis.Close()
	staleSrv := grpc.NewServer()
	paxosv1.RegisterPaxosServiceServer(staleSrv, &staleNoncePingServer{ident: c.Nodes[0].Ident, id: c.Nodes[0].ID})
	go staleSrv.Serve(staleLis)
	defer staleSrv.Stop()
	cli, err := server.NewPaxosClient(c.Nodes[0].ID, staleLis.Addr().String())
	if err != nil {
		t.Fatalf("NewPaxosClient stale: %v", err)
	}
	defer cli.Close()
	if _, err := cli.Ping(ctx, &paxosv1.PingRequest{AgentId: c.Nodes[1].ID, Nonce: "expected-nonce"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("PaxosClient.Ping mismatched nonce code = %v, want Unauthenticated", status.Code(err))
	}
}

// TestJepsen_FilesystemSymlinkAndPermissionHardening verifies end to end that
// state.NewStore, server.LoadMTLSConfigs, and the cmd/agent binary reject
// symlink ancestors, leaf symlinks, world-writable non-sticky directories, and
// 0666/0410 sensitive files while creating state dirs/DBs with 0700/0600 modes.
func TestJepsen_FilesystemSymlinkAndPermissionHardening(t *testing.T) {
	root := t.TempDir()
	realGrand := filepath.Join(root, "real-grand")
	if err := os.Mkdir(realGrand, 0o700); err != nil {
		t.Fatalf("mkdir real-grand: %v", err)
	}
	linkGrand := filepath.Join(root, "link-grand")
	if err := os.Symlink(realGrand, linkGrand); err != nil {
		t.Fatalf("symlink link-grand: %v", err)
	}
	if s, err := state.NewStore(filepath.Join(linkGrand, "state")); err == nil {
		s.Close()
		t.Fatalf("state.NewStore followed symlinked grandparent")
	}

	openDir := filepath.Join(root, "open-dir")
	_ = os.Mkdir(openDir, 0o777)
	_ = os.Chmod(openDir, 0o777)
	if s, err := state.NewStore(openDir); err == nil {
		s.Close()
		t.Fatalf("state.NewStore accepted 0777 non-sticky dir")
	}

	fresh := filepath.Join(root, "fresh-state")
	s, err := state.NewStore(fresh)
	if err != nil {
		t.Fatalf("state.NewStore fresh: %v", err)
	}
	fiDir, err := os.Stat(fresh)
	if err != nil {
		s.Close()
		t.Fatalf("stat %s: %v", fresh, err)
	}
	fiDB, err := os.Stat(filepath.Join(fresh, "paxos.db"))
	if err != nil {
		s.Close()
		t.Fatalf("stat paxos.db: %v", err)
	}
	s.Close()
	if fiDir.Mode().Perm() != 0o700 || fiDB.Mode().Perm() != 0o600 {
		t.Fatalf("expected dir=0700 db=0600, got dir=%04o db=%04o", fiDir.Mode().Perm(), fiDB.Mode().Perm())
	}

	mtls := GenerateMTLSBundle(t)
	keyLink := filepath.Join(root, "key-link.pem")
	_ = os.Symlink(mtls.KeyFile, keyLink)
	if _, _, err := server.LoadMTLSConfigs(mtls.CertFile, keyLink, mtls.CAFile); err == nil {
		t.Fatalf("LoadMTLSConfigs followed symlinked private key")
	}
	rawKey, _ := os.ReadFile(mtls.KeyFile)
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"world_read", 0o644},
		{"world_write", 0o666},
		{"exec_key", 0o410},
	} {
		p := filepath.Join(root, tc.name+".key")
		_ = os.WriteFile(p, rawKey, 0o600)
		_ = os.Chmod(p, tc.mode)
		if _, _, err := server.LoadMTLSConfigs(mtls.CertFile, p, mtls.CAFile); err == nil {
			t.Fatalf("LoadMTLSConfigs accepted %04o key", tc.mode)
		}
	}

	// cmd/agent exits with code 2 without creating state_dir for symlink ancestor
	// or invalid entry inside --trusted_certs_dir.
	agentBin := resolveAgentBinary(t)
	cmdCtx, cmdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cmdCancel()
	cmd := exec.CommandContext(cmdCtx, agentBin, "--state_dir="+filepath.Join(linkGrand, "agent-state"))
	out, cmdErr := cmd.CombinedOutput()
	ee, ok := cmdErr.(*exec.ExitError)
	if !ok || ee.ExitCode() != 2 {
		t.Fatalf("cmd/agent symlink state_dir err=%v (out=%s), want exit code 2", cmdErr, string(out))
	}
	if _, statErr := os.Stat(filepath.Join(realGrand, "agent-state")); !os.IsNotExist(statErr) {
		t.Fatalf("cmd/agent created state dir through symlink ancestor")
	}
	badTrustDir := filepath.Join(root, "bad-trust")
	if err := os.Mkdir(badTrustDir, 0o700); err != nil {
		t.Fatalf("mkdir bad-trust: %v", err)
	}
	_ = os.Symlink(mtls.CertFile, filepath.Join(badTrustDir, "sym.pem"))
	trustState := filepath.Join(root, "must-not-exist-trust")
	cmd2 := exec.CommandContext(cmdCtx, agentBin, "--state_dir="+trustState, "--trusted_certs_dir="+badTrustDir)
	out2, cmdErr2 := cmd2.CombinedOutput()
	ee2, ok2 := cmdErr2.(*exec.ExitError)
	if !ok2 || ee2.ExitCode() != 2 {
		t.Fatalf("cmd/agent bad trusted_certs_dir err=%v (out=%s), want exit code 2", cmdErr2, string(out2))
	}
	if _, statErr := os.Stat(trustState); !os.IsNotExist(statErr) {
		t.Fatalf("cmd/agent created state dir despite invalid --trusted_certs_dir")
	}
}

// TestJepsen_StrictJSONLockTimestampBoundsAndSafeTextInvariants verifies end to
// end on a 3-node cluster that AcquireLock validates before consensus writes,
// rejects unbounded durations, fails closed on corrupt/unknown-field/trailing
// LockData without clobbering it, and that CompareAndWrite and JoinCluster
// enforce strict UTF-8/text/key allowlists (including '@' exclusion and 1024-byte
// valid keys).
func TestJepsen_StrictJSONLockTimestampBoundsAndSafeTextInvariants(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     3,
		EnableMTLS:   false,
		SyncInterval: 0,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Pre-side-effect validation: traversal/relative keys leave _lockable untouched.
	for _, badKey := range []string{"/jepsen/pre/_lockable/../escape", "relative"} {
		resp, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    badKey,
			DurationMs: 10_000,
		})
		if err != nil || resp.GetSuccess() {
			t.Fatalf("AcquireLock(%q) = (%+v, %v), want Success=false", badKey, resp, err)
		}
	}
	for i := range c.Nodes {
		if val, _, ver, _, _ := c.Nodes[i].Store.GetKVEntry("/jepsen/pre/_lockable"); ver != 0 || len(val) != 0 {
			t.Fatalf("node %d mutated /jepsen/pre/_lockable before rejecting bad path: ver=%d val=%q", i, ver, val)
		}
	}

	// 2. Unbounded or non-positive lock durations rejected; valid lock lifecycle works.
	for _, badDur := range []int64{0, -100, 100_000_000_000} {
		if resp, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/jepsen/dur/_lockable/item",
			DurationMs: badDur,
		}); err != nil || resp.GetSuccess() {
			t.Fatalf("AcquireLock(dur=%d) = (%+v, %v), want Success=false", badDur, resp, err)
		}
	}
	if acq, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    "/jepsen/dur/_lockable/item",
		DurationMs: 15_000,
	}); err != nil || !acq.GetSuccess() {
		t.Fatalf("valid AcquireLock failed: (%+v, %v)", acq, err)
	}
	if ren, err := c.UserClient[0].RenewLock(ctx, &paxosv1.RenewLockRequest{
		KeyPath:    "/jepsen/dur/_lockable/item",
		DurationMs: 100_000_000_000,
	}); err != nil || ren.GetSuccess() {
		t.Fatalf("RenewLock(multi-year) = (%+v, %v), want Success=false", ren, err)
	}
	if ren, err := c.UserClient[0].RenewLock(ctx, &paxosv1.RenewLockRequest{
		KeyPath:    "/jepsen/dur/_lockable/item",
		DurationMs: 20_000,
	}); err != nil || !ren.GetSuccess() {
		t.Fatalf("valid RenewLock failed: (%+v, %v)", ren, err)
	}
	if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/dur/_lockable/item",
		NewValue: []byte("protected"),
	}); err != nil || !w.GetSuccess() {
		t.Fatalf("guarded CompareAndWrite failed: (%+v, %v)", w, err)
	}
	if rel, err := c.UserClient[0].ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{
		KeyPath: "/jepsen/dur/_lockable/item",
	}); err != nil || !rel.GetSuccess() {
		t.Fatalf("valid ReleaseLock failed: (%+v, %v)", rel, err)
	}

	// 3. Corrupt/unknown-field/trailing-token/far-future LockData fails closed without clobbering.
	goodExp := time.Now().Add(time.Minute).UnixNano()
	farExp := time.Now().Add(48 * time.Hour).UnixNano()
	corruptPayloads := []struct {
		name string
		raw  string
	}{
		{"unknown_field", fmt.Sprintf(`{"agent_id":%q,"expires_at":%d,"extra":true}`, c.Nodes[1].ID, goodExp)},
		{"trailing_token", fmt.Sprintf(`{"agent_id":%q,"expires_at":%d}{}`, c.Nodes[1].ID, goodExp)},
		{"far_future", fmt.Sprintf(`{"agent_id":%q,"expires_at":%d}`, c.Nodes[1].ID, farExp)},
	}
	for _, tc := range corruptPayloads {
		lockPath := "/jepsen/corrupt/" + tc.name + "/_lockable"
		for i := range c.Nodes {
			if err := c.Nodes[i].Store.CommitKV(lockPath, []byte(tc.raw), "data", 1); err != nil {
				t.Fatalf("node %d CommitKV(%s): %v", i, lockPath, err)
			}
		}
		if acq, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath: lockPath + "/x", DurationMs: 5_000,
		}); err != nil || acq.GetSuccess() {
			t.Fatalf("AcquireLock clobbered %s: (%+v, %v)", tc.name, acq, err)
		}
		if rel, err := c.UserClient[0].ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{
			KeyPath: lockPath + "/x",
		}); err != nil || rel.GetSuccess() {
			t.Fatalf("ReleaseLock clobbered %s: (%+v, %v)", tc.name, rel, err)
		}
		if ren, err := c.UserClient[0].RenewLock(ctx, &paxosv1.RenewLockRequest{
			KeyPath: lockPath + "/x", DurationMs: 5_000,
		}); err != nil || ren.GetSuccess() {
			t.Fatalf("RenewLock accepted %s: (%+v, %v)", tc.name, ren, err)
		}
		if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key: lockPath + "/x", NewValue: []byte("bypass"),
		}); err != nil || w.GetSuccess() {
			t.Fatalf("guarded CompareAndWrite bypassed %s: (%+v, %v)", tc.name, w, err)
		}
		if got, _, ver, _, _ := c.Nodes[0].Store.GetKVEntry(lockPath); ver != 1 || string(got) != tc.raw {
			t.Fatalf("corrupt lock %s mutated on node 0: ver=%d val=%q", tc.name, ver, got)
		}
	}

	// 4. Safe key/name allowlists reject unsafe strings while accepting valid 1024-byte keys.
	badKeys := []string{
		"/bad/\x1b[31mred",
		"/bad/\abell",
		"/bad/\u0085c1",
		"/bad/\u202ebidi",
		"/bad/\u00a0nbsp",
		"/bad/-flag",
		"/bad/dot.",
		"/bad/a..b",
		"/_internal/peers@evil",
	}
	for _, k := range badKeys {
		if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
			Key: k, NewValue: []byte("v"),
		}); err != nil || w.GetSuccess() {
			t.Fatalf("CompareAndWrite(%q) = (%+v, %v), want Success=false", k, w, err)
		}
	}
	// Invalid UTF-8 is rejected both by protobuf marshaling over gRPC and directly by Store.CommitKV.
	if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/bad/\xffutf8", NewValue: []byte("v"),
	}); err == nil && w.GetSuccess() {
		t.Fatalf("CompareAndWrite(invalid UTF-8) unexpectedly succeeded: %+v", w)
	}
	if err := c.Nodes[0].Store.CommitKV("/bad/\xffutf8", []byte("v"), "data", 1); err == nil {
		t.Fatalf("Store.CommitKV(invalid UTF-8) unexpectedly succeeded")
	}

	maxKey := "/" + strings.Repeat("k", 1023)
	if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: maxKey, NewValue: []byte("max-ok"),
	}); err != nil || !w.GetSuccess() {
		t.Fatalf("CompareAndWrite(1024-byte key) failed: (%+v, %v)", w, err)
	}
	for i := range c.Nodes {
		c.Nodes[i].Cell.SyncWithPeers(ctx)
		if got, _, ver, _, _ := c.Nodes[i].Store.GetKVEntry(maxKey); ver != 1 || string(got) != "max-ok" {
			t.Fatalf("node %d missing 1024-byte key: ver=%d val=%q", i, ver, got)
		}
	}

	pCli, err := server.NewPaxosClient(c.Nodes[0].ID, c.Nodes[0].RealGRPCAddr)
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pCli.Close()
	badJoiner, err := identity.Generate("valid-joiner")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	jReq := &paxosv1.JoinClusterRequest{
		AgentId:   badJoiner.AgentID(),
		HostPort:  "127.0.0.1:59988",
		ShortName: "ansi\x1b[31m\u202ename",
		HttpUrl:   "http://127.0.0.1:19988",
	}
	badJoiner.Authenticate(jReq)
	if jResp, err := pCli.JoinCluster(ctx, jReq); err != nil || jResp.GetSuccess() {
		t.Fatalf("JoinCluster(unsafe ShortName) = (%+v, %v), want Success=false", jResp, err)
	}
}

// TestJepsen_LockRecordProtectionTrailingSlashAndConsensusLockSlotFencing
// verifies on a 3-node cluster that public CompareAndWrite cannot mutate active
// _lockable records, trailing-slash keys beneath _lockable/ stay fenced, and
// direct consensus Accept messages against _lockable slots from non-holders
// are rejected while normal lock lifecycle operations continue to succeed.
func TestJepsen_LockRecordProtectionTrailingSlashAndConsensusLockSlotFencing(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{NumNodes: 3})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Public CompareAndWrite cannot delete or overwrite Node 0's active lock record.
	if acq, err := c.UserClient[0].AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath: "/jepsen/w5/_lockable/secret", DurationMs: 60_000,
	}); err != nil || !acq.GetSuccess() {
		t.Fatalf("AcquireLock failed: (%+v, %v)", acq, err)
	}
	lockRaw, _, lockVer, _, _ := c.Nodes[0].Store.GetKVEntry("/jepsen/w5/_lockable")
	if w, err := c.UserClient[1].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w5/_lockable", OldValue: lockRaw, NewValue: []byte{},
	}); err != nil || w.GetSuccess() {
		t.Fatalf("CompareAndWrite unexpectedly mutated /jepsen/w5/_lockable: (%+v, %v)", w, err)
	}
	if got, _, ver, _, _ := c.Nodes[0].Store.GetKVEntry("/jepsen/w5/_lockable"); ver != lockVer || !bytes.Equal(got, lockRaw) {
		t.Fatalf("lock record altered after rejected CompareAndWrite: ver=%d got=%q", ver, got)
	}

	// 2. Trailing-slash key /jepsen/w5/_lockable/ is fenced against non-holder Accept.
	pCli, err := server.NewPaxosClient(c.Nodes[0].ID, c.Nodes[0].RealGRPCAddr)
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pCli.Close()
	prepTS := &paxosv1.PrepareRequest{
		AgentId: c.Nodes[1].ID, Key: "/jepsen/w5/_lockable/@1",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[1].ID}, Nonce: "ts-1",
	}
	c.Nodes[1].Ident.Authenticate(prepTS)
	if pResp, err := pCli.Prepare(ctx, prepTS); err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare trailing-slash failed: resp=%+v err=%v", pResp, err)
	}
	accTS := &paxosv1.AcceptRequest{
		AgentId: c.Nodes[1].ID, Key: "/jepsen/w5/_lockable/@1",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[1].ID},
		Value:      []byte("\x00synod-slot-v1:\x01v2:fresh\x01" + c.Nodes[1].ID + "\x01op-ts\x00bypass"),
		Nonce:      "ts-1",
	}
	c.Nodes[1].Ident.Authenticate(accTS)
	if resp, err := pCli.Accept(ctx, accTS); err != nil || resp.GetAccepted() {
		t.Fatalf("Accept trailing-slash /jepsen/w5/_lockable/@1 unexpectedly accepted: (%+v, %v)", resp, err)
	}

	// 3. Direct non-holder fresh Accept against /jepsen/w5/_lockable@2 is rejected.
	prepRec := &paxosv1.PrepareRequest{
		AgentId: c.Nodes[1].ID, Key: "/jepsen/w5/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[1].ID}, Nonce: "rec-1",
	}
	c.Nodes[1].Ident.Authenticate(prepRec)
	if pResp, err := pCli.Prepare(ctx, prepRec); err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare lock-record failed: resp=%+v err=%v", pResp, err)
	}
	accRec := &paxosv1.AcceptRequest{
		AgentId: c.Nodes[1].ID, Key: "/jepsen/w5/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[1].ID},
		Value:      []byte("\x00synod-slot-v1:\x01v2:fresh\x01" + c.Nodes[1].ID + "\x01op-rec\x00"),
		Nonce:      "rec-1",
	}
	c.Nodes[1].Ident.Authenticate(accRec)
	if resp, err := pCli.Accept(ctx, accRec); err != nil || resp.GetAccepted() {
		t.Fatalf("Accept unfenced /jepsen/w5/_lockable@2 unexpectedly accepted: (%+v, %v)", resp, err)
	}

	// 4. Legitimate holder renew, guarded write, and release succeed end to end.
	if ren, err := c.UserClient[0].RenewLock(ctx, &paxosv1.RenewLockRequest{
		KeyPath: "/jepsen/w5/_lockable/secret", DurationMs: 90_000,
	}); err != nil || !ren.GetSuccess() {
		t.Fatalf("valid RenewLock failed: (%+v, %v)", ren, err)
	}
	if w, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w5/_lockable/secret", NewValue: []byte("ok"),
	}); err != nil || !w.GetSuccess() {
		t.Fatalf("valid guarded write failed: (%+v, %v)", w, err)
	}
	if rel, err := c.UserClient[0].ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{
		KeyPath: "/jepsen/w5/_lockable/secret",
	}); err != nil || !rel.GetSuccess() {
		t.Fatalf("valid ReleaseLock failed: (%+v, %v)", rel, err)
	}
}

// TestJepsen_DynamicEndpointRotationReconnectionAndNoFalseEviction verifies on
// a 3-node direct-TCP cluster that rotating a live peer's gRPC listener to a
// new port causes refreshPeers to close stale connections and reconnect rather
// than falsely evicting the live peer during PingPeers, keeping READ_QUORUM_ALL
// and CompareAndWrite linearizable.
func TestJepsen_DynamicEndpointRotationReconnectionAndNoFalseEviction(t *testing.T) {
	type rotNode struct {
		idx       int
		dir       string
		shortName string
		httpURL   string
		id        string
		addr      string
		store     *state.Store
		ident     *identity.Identity
		cell      *paxos.Cell
		cancel    context.CancelFunc
		lis       net.Listener
		done      chan struct{}
		conn      *grpc.ClientConn
		userCli   paxosv1.UserServiceClient
	}
	boot := func(idx int, dir, fixedAddr string) *rotNode {
		t.Helper()
		if fixedAddr == "" {
			fixedAddr = "127.0.0.1:0"
		}
		lis, err := net.Listen("tcp", fixedAddr)
		if err != nil {
			t.Fatalf("listen node %d: %v", idx, err)
		}
		addr := lis.Addr().String()
		store, err := state.NewStore(dir)
		if err != nil {
			_ = lis.Close()
			t.Fatalf("NewStore node %d: %v", idx, err)
		}
		id, _, err := store.InitializeAgentID("")
		if err != nil {
			_ = store.Close()
			_ = lis.Close()
			t.Fatalf("InitializeAgentID node %d: %v", idx, err)
		}
		sn := fmt.Sprintf("rot-%d", idx)
		if err := store.SetShortName(sn); err != nil {
			_ = store.Close()
			_ = lis.Close()
			t.Fatalf("SetShortName node %d: %v", idx, err)
		}
		ident, err := store.GetIdentity("")
		if err != nil {
			_ = store.Close()
			_ = lis.Close()
			t.Fatalf("GetIdentity node %d: %v", idx, err)
		}
		httpURL := fmt.Sprintf("http://127.0.0.1:%d", 19080+idx)
		factory := func(targetID, rawAddr string) (paxos.PeerClient, error) {
			return server.NewPaxosClient(targetID, rawAddr)
		}
		acc := paxos.NewAcceptor(id, ident, store)
		cell := paxos.NewCell(id, store, ident, acc, factory, addr, httpURL)
		cell.SetSelfInfo(state.PeerInfo{
			ShortName:   sn,
			GRPCAddr:    addr,
			HTTPURL:     httpURL,
			Certificate: ident.Certificate.Raw,
		})
		srv := server.NewPaxosServer(id, ident, store, acc, cell)
		runCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = server.RunGRPCServerWithOptions(runCtx, lis, srv)
		}()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			_ = lis.Close()
			<-done
			_ = store.Close()
			t.Fatalf("dial user client %d: %v", idx, err)
		}
		return &rotNode{
			idx: idx, dir: dir, shortName: sn, httpURL: httpURL,
			id: id, addr: addr, store: store, ident: ident, cell: cell,
			cancel: cancel, lis: lis, done: done, conn: conn,
			userCli: paxosv1.NewUserServiceClient(conn),
		}
	}
	stop := func(n *rotNode) {
		if n == nil {
			return
		}
		if n.conn != nil {
			_ = n.conn.Close()
			n.conn = nil
		}
		n.cancel()
		_ = n.lis.Close()
		<-n.done
		_ = n.store.Close()
	}

	nodes := make([]*rotNode, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = boot(i, t.TempDir(), "127.0.0.1:0")
	}
	defer func() {
		for _, n := range nodes {
			stop(n)
		}
	}()

	peers := make(map[string]state.PeerInfo, 3)
	for _, n := range nodes {
		peers[n.id] = state.PeerInfo{
			ShortName:   n.shortName,
			GRPCAddr:    n.addr,
			HTTPURL:     n.httpURL,
			Certificate: n.ident.Certificate.Raw,
		}
	}
	peersRaw, err := json.Marshal(peers)
	if err != nil {
		t.Fatalf("marshal peers: %v", err)
	}
	for _, n := range nodes {
		if err := n.store.CommitKV(constants.PeersKey, peersRaw, "membership", 1); err != nil {
			t.Fatalf("seed peers node %d: %v", n.idx, err)
		}
		n.cell.SyncWithPeers(context.Background())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var history []HistoryOp
	// Warm peer connection caches on all 3 nodes with an initial CAS + READ_QUORUM_ALL.
	inv1 := time.Now().UnixNano()
	w1, err := nodes[0].userCli.CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w29", NewValue: []byte("v1"),
	})
	done1 := time.Now().UnixNano()
	if err != nil || !w1.GetSuccess() {
		t.Fatalf("initial CAS failed: (%+v, %v)", w1, err)
	}
	history = append(history, HistoryOp{
		ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "v1",
		Outcome: OpOk, InvokeNs: inv1, CompleteNs: done1, Note: "pre-rotation",
	})
	for i := 0; i < 2; i++ {
		if r, rErr := nodes[i].userCli.Read(ctx, &paxosv1.ReadRequest{
			Key: "/jepsen/w29", Quorum: paxosv1.ReadQuorum_READ_QUORUM_ALL,
		}); rErr != nil || string(r.GetValue()) != "v1" {
			t.Fatalf("pre-rotation READ_QUORUM_ALL on node %d failed: (%+v, %v)", i, r, rErr)
		}
	}

	// Rotate live Node 2 to a brand-new TCP listener port (old port is closed).
	// Reserve the replacement port while oldAddr2 is still bound so the OS
	// cannot immediately reassign oldAddr2 after close.
	oldAddr2 := nodes[2].addr
	dir2 := nodes[2].dir
	reserveLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve replacement port: %v", err)
	}
	reserveAddr := reserveLis.Addr().String()
	stop(nodes[2])
	_ = reserveLis.Close()
	nodes[2] = boot(2, dir2, reserveAddr)
	newAddr2 := nodes[2].addr
	if newAddr2 == oldAddr2 {
		t.Fatalf("expected rotated Node 2 address to differ from %s", oldAddr2)
	}
	newInfo2 := state.PeerInfo{
		ShortName:   nodes[2].shortName,
		GRPCAddr:    newAddr2,
		HTTPURL:     nodes[2].httpURL,
		Certificate: nodes[2].ident.Certificate.Raw,
	}
	if err := nodes[2].cell.ProposeMembership(ctx, nodes[2].id, newInfo2); err != nil {
		t.Fatalf("ProposeMembership for rotated Node 2 failed: %v", err)
	}

	// Nodes 0 and 1 must sync the updated membership, close stale oldAddr2 clients,
	// reconnect to newAddr2, and keep live Node 2 in membership during PingPeers.
	for i := 0; i < 2; i++ {
		if err := nodes[i].cell.SyncKeyQuorum(ctx, constants.PeersKey, paxos.QuorumMajority); err != nil {
			t.Fatalf("node %d SyncKeyQuorum(peers): %v", i, err)
		}
		nodes[i].cell.PingPeers(ctx)
	}

	for i, n := range nodes {
		m, mErr := n.store.GetMembers()
		if mErr != nil {
			t.Fatalf("node %d GetMembers: %v", i, mErr)
		}
		if got := m[nodes[2].id].GRPCAddr; got != newAddr2 {
			t.Fatalf("live rotated peer N2 evicted or stale on node %d: got=%q want=%q", i, got, newAddr2)
		}
	}

	// Verify CAS and READ_QUORUM_ALL succeed across the rotated endpoint.
	inv2 := time.Now().UnixNano()
	w2, err := nodes[1].userCli.CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w29", OldValue: []byte("v1"), NewValue: []byte("v2"),
	})
	done2 := time.Now().UnixNano()
	if err != nil || !w2.GetSuccess() {
		t.Fatalf("post-rotation CAS failed: (%+v, %v)", w2, err)
	}
	history = append(history, HistoryOp{
		ID: 2, Client: 1, Type: OpCAS, Expected: "v1", Value: "v2",
		Outcome: OpOk, InvokeNs: inv2, CompleteNs: done2, Note: "post-rotation",
	})
	for i := 0; i < 3; i++ {
		invR := time.Now().UnixNano()
		r, rErr := nodes[i].userCli.Read(ctx, &paxosv1.ReadRequest{
			Key: "/jepsen/w29", Quorum: paxosv1.ReadQuorum_READ_QUORUM_ALL,
		})
		doneR := time.Now().UnixNano()
		if rErr != nil || string(r.GetValue()) != "v2" {
			t.Fatalf("post-rotation READ_QUORUM_ALL on node %d failed: (%+v, %v)", i, r, rErr)
		}
		history = append(history, HistoryOp{
			ID: 3 + i, Client: i, Type: OpRead, Value: string(r.GetValue()),
			Outcome: OpOk, InvokeNs: invR, CompleteNs: doneR, Note: fmt.Sprintf("post-rotation-read-%d", i),
		})
	}
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("linearizability violation in workload 29:\n%s", witness)
	}
}

// TestJepsen_PartialElectorateUnchosenCertAndBallotZeroFencing verifies on a
// 5-node cluster that (a) a node booting with a partial peer map (len(peers)=3,
// electorateSize=5) waits for the 4th voter under fixed link delay before
// deciding guarded-slot unchosen-orphan adoption instead of adopting a ZOMBIE
// orphan, and (b) live gRPC wire Prepare/Accept probes with nil ProposalID,
// ballot 0, overflow ProposalID, and stale ballots fail cleanly without panics
// or ballot-0 promises/accepts.
func TestJepsen_PartialElectorateUnchosenCertAndBallotZeroFencing(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{NumNodes: 5})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// Part (a): partial peer map on Node 0 (N4 removed from GRPCAddr so len(peers)=3,
	// committed electorateSize=5) with 35ms per-chunk link delay to N3 and an unchosen
	// ZOMBIE orphan on N2 at /jepsen/w30/_lockable/k@1.
	key := "/jepsen/w30/_lockable/k"
	slotKey := key + "@1"
	// Encode using the internal v2 "fresh" slot envelope format (wrapAuthorSlotValue
	// is unexported in internal/paxos). If this format drifted, ReadRepair would
	// commit ZOMBIE unconditionally as an unknown legacy payload and fail below.
	zombieRaw := []byte("\x00synod-slot-v1:\x01v2:fresh\x01" + c.Nodes[2].ID + "\x01op-z\x00ZOMBIE")
	if err := c.Nodes[2].Store.SetAcceptedValue(slotKey, &paxosv1.ProposalID{Number: 1, AgentId: c.Nodes[2].ID}, zombieRaw); err != nil {
		t.Fatalf("seed zombie orphan on N2: %v", err)
	}
	peersRaw, _, peersVer, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
	if err != nil {
		t.Fatalf("read peers: %v", err)
	}
	partialPeers, err := state.ParsePeersMap(peersRaw)
	if err != nil {
		t.Fatalf("parse peers: %v", err)
	}
	n4 := partialPeers[c.Nodes[4].ID]
	n4.GRPCAddr = ""
	partialPeers[c.Nodes[4].ID] = n4
	partialJSON, err := json.Marshal(partialPeers)
	if err != nil {
		t.Fatalf("marshal partial peers: %v", err)
	}
	if err := c.Nodes[0].Store.CommitKV(constants.PeersKey, partialJSON, "membership", peersVer+1); err != nil {
		t.Fatalf("commit partial peers on N0: %v", err)
	}
	c.Mesh.Link(0, 4).SetMode(ModeCutRST)
	n0 := c.RestartNode(0)

	// Warm n0's HTTP/2 channels to N1, N2, and N3 at zero delay first so the
	// 35ms delay applies only to the Prepare round-trip (~70ms < 250ms grace).
	n0.Cell.PingPeers(ctx)
	if gotPeers, gotElectorate := len(n0.Cell.GetActivePeers()), n0.Cell.VotingMemberCount(); gotPeers != 3 || gotElectorate != 5 {
		t.Fatalf("expected partial electorate snapshot (peers=3, electorate=5), got peers=%d electorate=%d", gotPeers, gotElectorate)
	}
	c.Mesh.Link(0, 3).SetDelay(35 * time.Millisecond)

	// Guarded ReadRepair on N0 must wait for N3 (4th voter), form the 5-node
	// Quorum Unchosen Certificate, reject the ZOMBIE orphan, and leave key absent.
	if _, err := n0.Cell.ReadRepair(ctx, key, paxos.QuorumMajority); err != nil {
		t.Fatalf("ReadRepair on partial-electorate N0 failed: %v", err)
	}
	if got, _, ver, _, gErr := n0.Store.GetKVEntry(key); gErr != nil || ver != 0 || string(got) == "ZOMBIE" {
		t.Fatalf("partial-electorate guarded Prepare adopted unchosen ZOMBIE orphan or failed read: ver=%d got=%q err=%v", ver, got, gErr)
	}

	// Restore mesh for Part (b) wire probes and post-probe write/read sanity check.
	c.Mesh.HealAll()
	pCli, err := server.NewPaxosClient(c.Nodes[1].ID, c.Nodes[1].RealGRPCAddr)
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pCli.Close()

	// Seed a promised slot on N1 so nil ProposalID exercises the previously panicking branch.
	if err := c.Nodes[1].Store.SetPromisedID("/jepsen/w30-nil@1", &paxosv1.ProposalID{Number: 5, AgentId: c.Nodes[2].ID}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	nilPrep := &paxosv1.PrepareRequest{AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-nil@1", Nonce: "w30-nil-p"}
	c.Nodes[2].Ident.Authenticate(nilPrep)
	if _, err := pCli.Prepare(ctx, nilPrep); err == nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected wire Prepare(ProposalId=nil) Unauthenticated rejection, got %v", err)
	}
	nilAcc := &paxosv1.AcceptRequest{AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-nil@1", Value: []byte("nil"), Nonce: "w30-nil-a"}
	c.Nodes[2].Ident.Authenticate(nilAcc)
	if _, err := pCli.Accept(ctx, nilAcc); err == nil || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected wire Accept(ProposalId=nil) Unauthenticated rejection, got %v", err)
	}

	zeroPrep := &paxosv1.PrepareRequest{
		AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-zero@1",
		ProposalId: &paxosv1.ProposalID{Number: 0, AgentId: c.Nodes[2].ID}, Nonce: "w30-zp",
	}
	c.Nodes[2].Ident.Authenticate(zeroPrep)
	if resp, err := pCli.Prepare(ctx, zeroPrep); err != nil || resp.GetPromised() {
		t.Fatalf("wire Prepare(Number=0) = (%+v, %v), want Promised=false, nil", resp, err)
	}

	zeroAcc := &paxosv1.AcceptRequest{
		AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-zero@1",
		ProposalId: &paxosv1.ProposalID{Number: 0, AgentId: c.Nodes[2].ID},
		Value:      []byte("evil"), Nonce: "w30-za",
	}
	c.Nodes[2].Ident.Authenticate(zeroAcc)
	if resp, err := pCli.Accept(ctx, zeroAcc); err != nil || resp.GetAccepted() {
		t.Fatalf("wire Accept(Number=0) = (%+v, %v), want Accepted=false, nil", resp, err)
	}

	overflowPrep := &paxosv1.PrepareRequest{
		AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-ovf@1",
		ProposalId: &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1, AgentId: c.Nodes[2].ID}, Nonce: "w30-ovf-p",
	}
	c.Nodes[2].Ident.Authenticate(overflowPrep)
	if _, err := pCli.Prepare(ctx, overflowPrep); err == nil || !strings.Contains(err.Error(), "exceeds int64 range") {
		t.Fatalf("expected wire Prepare(Number>MaxInt64) int64 range rejection, got %v", err)
	}
	overflowAcc := &paxosv1.AcceptRequest{
		AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-ovf@1",
		ProposalId: &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1, AgentId: c.Nodes[2].ID},
		Value:      []byte("ovf"), Nonce: "w30-ovf-a",
	}
	c.Nodes[2].Ident.Authenticate(overflowAcc)
	if _, err := pCli.Accept(ctx, overflowAcc); err == nil || !strings.Contains(err.Error(), "exceeds int64 range") {
		t.Fatalf("expected wire Accept(Number>MaxInt64) int64 range rejection, got %v", err)
	}

	staleAcc := &paxosv1.AcceptRequest{
		AgentId: c.Nodes[2].ID, Key: "/jepsen/w30-nil@1",
		ProposalId: &paxosv1.ProposalID{Number: 4, AgentId: c.Nodes[2].ID},
		Value:      []byte("stale"), Nonce: "w30-stale",
	}
	c.Nodes[2].Ident.Authenticate(staleAcc)
	if resp, err := pCli.Accept(ctx, staleAcc); err != nil || resp.GetAccepted() {
		t.Fatalf("wire Accept(stale ballot) unexpectedly accepted: (%+v, %v)", resp, err)
	}

	// Verify none of the adversarial probes mutated acceptor_state.
	for _, untouched := range []string{"/jepsen/w30-zero@1", "/jepsen/w30-ovf@1"} {
		if gotP, gotA, gotV, err := c.Nodes[1].Store.GetAcceptorState(untouched); err != nil || gotP != nil || gotA != nil || len(gotV) != 0 {
			t.Fatalf("probe mutated %s: p=%+v a=%+v v=%q err=%v", untouched, gotP, gotA, gotV, err)
		}
	}
	if gotP, gotA, gotV, err := c.Nodes[1].Store.GetAcceptorState("/jepsen/w30-nil@1"); err != nil || gotP == nil || gotP.GetNumber() != 5 || gotA != nil || len(gotV) != 0 {
		t.Fatalf("probe mutated /jepsen/w30-nil@1: p=%+v a=%+v v=%q err=%v", gotP, gotA, gotV, err)
	}

	// Normal CAS + READ_QUORUM_MAJORITY remain healthy after adversarial probes.
	if w, err := c.UserClient[1].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w30-ok", NewValue: []byte("healthy"),
	}); err != nil || !w.GetSuccess() {
		t.Fatalf("post-probe CAS failed: (%+v, %v)", w, err)
	}
	if r, err := c.UserClient[2].Read(ctx, &paxosv1.ReadRequest{
		Key: "/jepsen/w30-ok", Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
	}); err != nil || string(r.GetValue()) != "healthy" {
		t.Fatalf("post-probe Read failed: (%+v, %v)", r, err)
	}
}

type adversarialKVServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
	resp  *paxosv1.GetKVEntryResponse
}

func (s *adversarialKVServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	out := &paxosv1.GetKVEntryResponse{
		Key:     s.resp.Key,
		Value:   s.resp.Value,
		Type:    s.resp.Type,
		Version: s.resp.Version,
	}
	s.ident.Authenticate(out)
	return out, nil
}

// TestJepsen_GetKVEntryBindingTypeIsolationAndPeersMapSybilDefense verifies end
// to end that cross-key GetKVEntry substitution is rejected by PaxosClient and
// Cell.CatchUp, Type="membership" on non-membership keys cannot hijack
// store.members, CommitKV rejects version 0 and mismatched types, corrupt
// /_internal/peers catchup leaves acceptor_state clean, and ParsePeersMap /
// CommitKV reject dual-stack Sybil endpoint aliases while normal consensus
// remains linearizable.
func TestJepsen_GetKVEntryBindingTypeIsolationAndPeersMapSybilDefense(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{NumNodes: 3})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	advIdent, err := identity.Generate("adv-kv")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	startAdv := func(t *testing.T, resp *paxosv1.GetKVEntryResponse) (*server.PaxosClient, func()) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen adv: %v", err)
		}
		gs := grpc.NewServer()
		paxosv1.RegisterPaxosServiceServer(gs, &adversarialKVServer{ident: advIdent, resp: resp})
		go gs.Serve(lis)
		cli, err := server.NewPaxosClient(advIdent.AgentID(), lis.Addr().String())
		if err != nil {
			gs.Stop()
			_ = lis.Close()
			t.Fatalf("NewPaxosClient adv: %v", err)
		}
		return cli, func() {
			_ = cli.Close()
			gs.Stop()
			_ = lis.Close()
		}
	}

	origMembers, err := c.Nodes[0].Store.GetMembers()
	if err != nil {
		t.Fatalf("GetMembers: %v", err)
	}

	// 4a. Cross-key GetKVEntry substitution rejected by PaxosClient and CatchUp.
	subCli, stopSub := startAdv(t, &paxosv1.GetKVEntryResponse{
		Key: "/public/k", Value: []byte("spoof"), Type: "data", Version: 2,
	})
	defer stopSub()
	if _, err := subCli.GetKVEntry(ctx, &paxosv1.GetKVEntryRequest{Key: "/target/k"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected cross-key GetKVEntry Unauthenticated, got %v", err)
	}
	c.Nodes[0].Cell.CatchUp(ctx, subCli, "/target/k")
	if _, _, ver, _, _ := c.Nodes[0].Store.GetKVEntry("/target/k"); ver != 0 {
		t.Fatalf("CatchUp applied substituted /public/k onto /target/k (ver=%d)", ver)
	}

	// 4b. Type="membership" on /evil/k cannot hijack store.members.
	evilPeers, _ := json.Marshal(map[string]state.PeerInfo{
		"attacker": {ShortName: "Evil", GRPCAddr: "127.0.0.1:59999"},
	})
	hijackCli, stopHijack := startAdv(t, &paxosv1.GetKVEntryResponse{
		Key: "/evil/k", Value: evilPeers, Type: "membership", Version: 5,
	})
	defer stopHijack()
	c.Nodes[0].Cell.CatchUp(ctx, hijackCli, "/evil/k")
	if m, _ := c.Nodes[0].Store.GetMembers(); len(m) != len(origMembers) {
		t.Fatalf("CatchUp(/evil/k, Type=membership) mutated store.members: %+v", m)
	}

	// 4c. Store.CommitKV rejects version 0 and mismatched valType.
	if err := c.Nodes[0].Store.CommitKV("/jepsen/w31-v0", []byte("x"), "data", 0); err == nil {
		t.Fatalf("Store.CommitKV unexpectedly accepted version 0")
	}
	if err := c.Nodes[0].Store.CommitKV("/jepsen/w31-type", []byte("{}"), "membership", 1); err == nil {
		t.Fatalf("Store.CommitKV unexpectedly accepted membership type on data key")
	}

	// 4d-1. Corrupt /_internal/peers catchup fails before writing acceptor_state.
	corruptCli, stopCorrupt := startAdv(t, &paxosv1.GetKVEntryResponse{
		Key: constants.PeersKey, Value: []byte("{corrupt"), Type: "membership", Version: 99,
	})
	defer stopCorrupt()
	c.Nodes[0].Cell.CatchUp(ctx, corruptCli, constants.PeersKey)
	if pID, aID, aVal, err := c.Nodes[0].Store.GetAcceptorState(constants.PeersKey + "@99"); err != nil || pID != nil || aID != nil || len(aVal) != 0 {
		t.Fatalf("CatchUp poisoned acceptor_state /_internal/peers@99: p=%+v a=%+v v=%q err=%v", pID, aID, aVal, err)
	}

	// 4d-2. CommitKV(/_internal/peers) rejects canonical dual-stack/hostname Sybil aliases.
	for _, sybil := range []string{
		`{"syb-1":{"short_name":"Syb1","grpc_addr":"127.0.0.1:5000"},"syb-2":{"short_name":"Syb2","grpc_addr":"[::1]:5000"}}`,
		`{"syb-1":{"short_name":"Syb1","grpc_addr":"127.0.0.1:5001"},"syb-2":{"short_name":"Syb2","grpc_addr":"localhost:5001"}}`,
	} {
		if err := c.Nodes[0].Store.CommitKV(constants.PeersKey, []byte(sybil), "membership", 99); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("CommitKV(/_internal/peers, %s) = %v, want duplicate endpoint error", sybil, err)
		}
	}

	// Normal CAS + READ_QUORUM_ALL remain linearizable after adversarial attempts.
	inv1 := time.Now().UnixNano()
	w1, err := c.UserClient[0].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
		Key: "/jepsen/w31-reg", NewValue: []byte("safe"),
	})
	done1 := time.Now().UnixNano()
	if err != nil || !w1.GetSuccess() {
		t.Fatalf("normal CAS failed: (%+v, %v)", w1, err)
	}
	inv2 := time.Now().UnixNano()
	r1, err := c.UserClient[1].Read(ctx, &paxosv1.ReadRequest{
		Key: "/jepsen/w31-reg", Quorum: paxosv1.ReadQuorum_READ_QUORUM_ALL,
	})
	done2 := time.Now().UnixNano()
	if err != nil || string(r1.GetValue()) != "safe" {
		t.Fatalf("normal READ_QUORUM_ALL failed: (%+v, %v)", r1, err)
	}
	history := []HistoryOp{
		{ID: 1, Client: 0, Type: OpCAS, Expected: "", Value: "safe", Outcome: OpOk, InvokeNs: inv1, CompleteNs: done1},
		{ID: 2, Client: 1, Type: OpRead, Value: "safe", Outcome: OpOk, InvokeNs: inv2, CompleteNs: done2},
	}
	if ok, witness := CheckLinearizableRegister("", history); !ok {
		t.Fatalf("linearizability violation in workload 31:\n%s", witness)
	}
}

// TestJepsen_ConcurrentHotRegisterLockReleaseAndCellTeardownClean (Workload 32)
// validates targeted single-key sync under unrelated hot-key churn, immediate
// QuorumAll -> QuorumMajority fallback on fast-failing (ModeCutRST) and stalled
// (ModeBlackhole) minority peers, RestartNode closing the old Cell cleanly, and
// 5-node convergence on final state.
func TestJepsen_ConcurrentHotRegisterLockReleaseAndCellTeardownClean(t *testing.T) {
	c := NewJepsenCluster(t, ClusterOptions{
		NumNodes:     5,
		EnableMTLS:   true,
		SyncInterval: 0,
		PingInterval: 0,
	})

	churnCtx, stopChurn := context.WithCancel(context.Background())
	var churnWG sync.WaitGroup
	var hotWrites atomic.Int64
	defer func() {
		stopChurn()
		churnWG.Wait()
	}()
	for w := 0; w < 2; w++ {
		churnWG.Add(1)
		go func(wid int) {
			defer churnWG.Done()
			var prev [5]string
			for seq := 1; churnCtx.Err() == nil; seq++ {
				slot := seq % 5
				key := fmt.Sprintf("/jepsen/w32/hot/%d-%d", wid, slot)
				val := fmt.Sprintf("v-%d", seq)
				ctx, cancel := context.WithTimeout(churnCtx, 3*time.Second)
				resp, err := c.UserClient[wid].CompareAndWrite(ctx, &paxosv1.CompareAndWriteRequest{
					Key:      key,
					OldValue: []byte(prev[slot]),
					NewValue: []byte(val),
					Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
				})
				cancel()
				if err == nil && resp.GetSuccess() {
					prev[slot] = val
					hotWrites.Add(1)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}(w)
	}

	// Let hot-key churn populate multiple unrelated versions across the cell.
	time.Sleep(250 * time.Millisecond)

	// Issue lock/release operations on untouched node 2 (not driving hot churn).
	lockPath := "/jepsen/w32/_lockable/sub/_lockable"
	acqCtx, acqCancel := context.WithTimeout(context.Background(), 10*time.Second)
	acqResp, err := c.UserClient[2].AcquireLock(acqCtx, &paxosv1.AcquireLockRequest{
		KeyPath:    lockPath,
		DurationMs: 20_000,
	})
	acqCancel()
	if err != nil || !acqResp.GetSuccess() {
		t.Fatalf("AcquireLock failed: resp=%+v err=%v", acqResp, err)
	}

	// Fast-failing minority (two ModeCutRST isolated peers): ReleaseLock must fall
	// back without spinning on QuorumAll retries.
	c.Mesh.Isolate(3, ModeCutRST)
	c.Mesh.Isolate(4, ModeCutRST)
	relStart := time.Now()
	relCtx, relCancel := context.WithTimeout(context.Background(), 12*time.Second)
	relResp, err := c.UserClient[2].ReleaseLock(relCtx, &paxosv1.ReleaseLockRequest{KeyPath: lockPath})
	relElapsed := time.Since(relStart)
	relCancel()
	if err != nil || !relResp.GetSuccess() {
		t.Fatalf("ReleaseLock under ModeCutRST minority failed: resp=%+v err=%v (took %v)", relResp, err, relElapsed)
	}
	if relElapsed >= 10*time.Second {
		t.Fatalf("expected fast ReleaseLock fallback under ModeCutRST minority, took %v", relElapsed)
	}
	for _, lp := range []string{"/jepsen/w32/_lockable", lockPath} {
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		rResp, rErr := c.UserClient[2].Read(rCtx, &paxosv1.ReadRequest{
			Key: lp, Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		if rErr != nil || len(rResp.GetValue()) != 0 {
			t.Fatalf("expected lock %s empty on majority after ModeCutRST release, got val=%q err=%v", lp, rResp.GetValue(), rErr)
		}
	}

	// Re-acquire and test mixed ModeCutRST + ModeBlackhole minority peers.
	c.Mesh.HealAll()
	acq2Ctx, acq2Cancel := context.WithTimeout(context.Background(), 10*time.Second)
	acq2Resp, err := c.UserClient[2].AcquireLock(acq2Ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    lockPath,
		DurationMs: 20_000,
	})
	acq2Cancel()
	if err != nil || !acq2Resp.GetSuccess() {
		t.Fatalf("second AcquireLock failed: resp=%+v err=%v", acq2Resp, err)
	}
	c.Mesh.Isolate(3, ModeBlackhole)
	c.Mesh.Isolate(4, ModeCutRST)
	rel2Start := time.Now()
	rel2Ctx, rel2Cancel := context.WithTimeout(context.Background(), 15*time.Second)
	rel2Resp, err := c.UserClient[2].ReleaseLock(rel2Ctx, &paxosv1.ReleaseLockRequest{KeyPath: lockPath})
	rel2Elapsed := time.Since(rel2Start)
	rel2Cancel()
	if err != nil || !rel2Resp.GetSuccess() {
		t.Fatalf("ReleaseLock under mixed minority fault failed: resp=%+v err=%v (took %v)", rel2Resp, err, rel2Elapsed)
	}
	if rel2Elapsed >= 12*time.Second {
		t.Fatalf("expected bounded ReleaseLock fallback under mixed minority fault, took %v", rel2Elapsed)
	}
	for _, lp := range []string{"/jepsen/w32/_lockable", lockPath} {
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		rResp, rErr := c.UserClient[2].Read(rCtx, &paxosv1.ReadRequest{
			Key: lp, Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
		})
		rCancel()
		if rErr != nil || len(rResp.GetValue()) != 0 {
			t.Fatalf("expected lock %s empty on majority after mixed release, got val=%q err=%v", lp, rResp.GetValue(), rErr)
		}
	}

	stopChurn()
	churnWG.Wait()
	if hotWrites.Load() == 0 {
		t.Fatalf("expected concurrent hot-key churn workers to commit at least one write")
	}
	c.Mesh.HealAll()

	oldNode1 := c.Nodes[1]
	c.RestartNode(1)
	if _, _, _, snapErr := oldNode1.Cell.ActivePeersSnapshot(context.Background()); snapErr == nil || !strings.Contains(snapErr.Error(), "closed") {
		t.Fatalf("expected RestartNode(1) to close old Cell, got err=%v", snapErr)
	}

	finalCtx, finalCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer finalCancel()
	wResp, err := c.UserClient[2].CompareAndWrite(finalCtx, &paxosv1.CompareAndWriteRequest{
		Key:      "/jepsen/w32/final",
		NewValue: []byte("converged"),
		Quorum:   paxosv1.WriteQuorum_WRITE_QUORUM_MAJORITY,
	})
	if err != nil || !wResp.GetSuccess() {
		t.Fatalf("final write failed: resp=%+v err=%v", wResp, err)
	}
	// Verify client RPCs against restarted node 1 succeed.
	n1Read, n1Err := c.UserClient[1].Read(finalCtx, &paxosv1.ReadRequest{
		Key: "/jepsen/w32/final", Quorum: paxosv1.ReadQuorum_READ_QUORUM_MAJORITY,
	})
	if n1Err != nil || string(n1Read.GetValue()) != "converged" {
		t.Fatalf("restarted node 1 failed to read converged value: resp=%+v err=%v", n1Read, n1Err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for i, n := range c.Nodes {
		for {
			sCtx, sCancel := context.WithTimeout(context.Background(), 3*time.Second)
			sErr := n.Cell.SyncKeysQuorum(sCtx, paxos.QuorumMajority, "/jepsen/w32/final", "/jepsen/w32/_lockable", lockPath)
			sCancel()
			val, _, _, _, _ := n.Store.GetKVEntry("/jepsen/w32/final")
			outerVal, _, _, _, _ := n.Store.GetKVEntry("/jepsen/w32/_lockable")
			innerVal, _, _, _, _ := n.Store.GetKVEntry(lockPath)
			if sErr == nil && string(val) == "converged" && len(outerVal) == 0 && len(innerVal) == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d failed to converge: final=%q outer=%q inner=%q err=%v", i, val, outerVal, innerVal, sErr)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
