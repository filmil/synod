// SPDX-License-Identifier: Apache-2.0

package userapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

type mockPeer struct {
	agentID     string
	kvEntries   map[string]*paxosv1.GetKVEntryResponse
	prepareResp *paxosv1.PromiseResponse
	acceptResp  *paxosv1.AcceptedResponse
	syncFn      func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error)
	getFn       func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error)
	prepareFn   func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error)
	acceptFn    func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error)
	err         error
	mu          sync.Mutex
}

func (m *mockPeer) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	if m.prepareFn != nil {
		return m.prepareFn(ctx, req)
	}
	if m.err != nil {
		return nil, m.err
	}
	if m.prepareResp != nil {
		return m.prepareResp, nil
	}
	return &paxosv1.PromiseResponse{Promised: true, AgentId: m.agentID}, nil
}

func (m *mockPeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	if m.acceptFn != nil {
		return m.acceptFn(ctx, req)
	}
	if m.err != nil {
		return nil, m.err
	}
	if m.acceptResp != nil {
		return m.acceptResp, nil
	}
	return &paxosv1.AcceptedResponse{Accepted: true, AgentId: m.agentID}, nil
}

func (m *mockPeer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	return &paxosv1.JoinClusterResponse{Success: true}, nil
}

func (m *mockPeer) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	if m.syncFn != nil {
		return m.syncFn(ctx, req)
	}
	if m.err != nil {
		return nil, m.err
	}
	return &paxosv1.SyncResponse{AgentId: m.agentID}, nil
}

func (m *mockPeer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	if m.getFn != nil {
		return m.getFn(ctx, req)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	if resp, ok := m.kvEntries[req.Key]; ok {
		cp := &paxosv1.GetKVEntryResponse{
			Key:     resp.Key,
			Value:   resp.Value,
			Type:    resp.Type,
			Version: resp.Version,
		}
		if cp.Key == "" {
			cp.Key = req.Key
		}
		if cp.Version > 0 && cp.Type == "" {
			if req.Key == constants.PeersKey {
				cp.Type = "membership"
			} else {
				cp.Type = "data"
			}
		}
		return cp, nil
	}
	return &paxosv1.GetKVEntryResponse{Key: req.Key}, nil
}

func (m *mockPeer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &paxosv1.PingResponse{AgentId: m.agentID}, nil
}

func (m *mockPeer) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	return &paxosv1.GetPeerEndpointsResponse{}, nil
}

func (m *mockPeer) AgentID() string {
	return m.agentID
}

func (m *mockPeer) Close() error {
	return nil
}

func setupTest(t *testing.T) (*UserAPI, *state.Store, func()) {
	tmpDir, err := os.MkdirTemp("", "userapi-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	store, err := state.NewStore(tmpDir)
	if err != nil {
		os.RemoveAll(tmpDir)
		t.Fatalf("failed to create store: %v", err)
	}

	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		os.RemoveAll(tmpDir)
		t.Fatalf("failed to initialize agent ID: %v", err)
	}
	acceptor := paxos.NewAcceptor(agentID, nil, store)
	cell := paxos.NewCell(agentID, store, nil, acceptor, nil, "localhost:50051", "http://localhost:8080")
	api := New(cell)

	cleanup := func() {
		store.Close()
		os.RemoveAll(tmpDir)
	}

	return api, store, cleanup
}

func TestUserAPI_Read(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/test/key"
	value := []byte("test-value")
	version := uint64(1)

	if err := store.CommitKV(key, value, "data", version); err != nil {
		t.Fatalf("failed to commit kv: %v", err)
	}

	ctx := context.Background()

	// 1. Local Read
	resp, err := api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_LOCAL)
	if err != nil {
		t.Errorf("Local Read failed: %v", err)
	}
	if string(resp.Value) != string(value) {
		t.Errorf("Expected value %s, got %s", value, resp.Value)
	}

	// 2. Majority Read
	peer1 := &mockPeer{
		agentID: "peer-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			key: {Value: value, Version: version},
		},
	}
	peer2 := &mockPeer{
		agentID: "peer-2",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			key: {Value: []byte("different"), Version: version},
		},
	}

	// Add peers to store so they are not wiped by refreshPeers
	store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "Peer1", GRPCAddr: "localhost:1111"})
	store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "Peer2", GRPCAddr: "localhost:2222"})

	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	// Total nodes: 3 (self + 2 peers). Majority is 2.
	// Self (matches) + Peer 1 (matches) = 2 matches. Should succeed.
	resp, err = api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err != nil {
		t.Errorf("Majority Read failed: %v", err)
	}
	if string(resp.Value) != string(value) {
		t.Errorf("Expected value %s, got %s", value, resp.Value)
	}

	// 3. All Read
	// Peer 2 does not match, so "All" should fail.
	_, err = api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_ALL)
	if err == nil {
		t.Error("Expected All Read to fail, but it succeeded")
	}

	// Make Peer 2 match
	peer2.kvEntries[key] = &paxosv1.GetKVEntryResponse{Value: value, Version: version}
	resp, err = api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_ALL)
	if err != nil {
		t.Errorf("All Read failed: %v", err)
	}
	if string(resp.Value) != string(value) {
		t.Errorf("Expected value %s, got %s", value, resp.Value)
	}
}

func TestUserAPI_Read_NoMatch(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/test/key"
	value := []byte("test-value")
	version := uint64(1)

	if err := store.CommitKV(key, value, "data", version); err != nil {
		t.Fatalf("failed to commit kv: %v", err)
	}

	ctx := context.Background()

	peer1 := &mockPeer{
		agentID: "peer-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			key: {Value: []byte("different"), Version: version},
		},
	}
	peer2 := &mockPeer{
		agentID: "peer-2",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			key: {Value: []byte("different-again"), Version: version},
		},
	}
	store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "Peer1", GRPCAddr: "localhost:1111"})
	store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "Peer2", GRPCAddr: "localhost:2222"})

	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	// Total nodes: 3. Majority: 2. Matches: 1 (self). Should fail.
	_, err := api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err == nil {
		t.Error("Expected Majority Read to fail when no majority matches")
	}
}

func TestUserAPI_CompareAndWrite(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/test/key"
	oldValue := []byte("old-value")
	newValue := []byte("new-value")
	version := uint64(1)

	if err := store.CommitKV(key, oldValue, "data", version); err != nil {
		t.Fatalf("failed to commit kv: %v", err)
	}

	ctx := context.Background()

	// CAS success
	resp, err := api.CompareAndWrite(ctx, key, oldValue, newValue, paxos.QuorumMajority)
	if err != nil {
		t.Fatalf("CompareAndWrite failed: %v", err)
	}
	if !resp.Success {
		t.Errorf("CompareAndWrite returned success=false: %s", resp.Message)
	}

	// CAS failure (old value mismatch)
	resp, err = api.CompareAndWrite(ctx, key, []byte("wrong-old"), []byte("even-newer"), paxos.QuorumMajority)
	if err != nil {
		t.Fatalf("CompareAndWrite failed with error: %v", err)
	}
	if resp.Success {
		t.Error("Expected CompareAndWrite to fail due to old value mismatch")
	}
}

func TestUserAPI_ReadPrefix(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	keys := []string{"/prefix/a", "/prefix/b", "/other/c"}
	for _, k := range keys {
		store.CommitKV(k, []byte("val"), "data", 1)
	}

	ctx := context.Background()
	resp, err := api.ReadPrefix(ctx, "/prefix")
	if err != nil {
		t.Fatalf("ReadPrefix failed: %v", err)
	}

	if len(resp.Entries) != 2 {
		t.Errorf("Expected 2 entries, got %d", len(resp.Entries))
	}
}

func TestUserAPI_Shutdown(t *testing.T) {
	api, _, cleanup := setupTest(t)
	defer cleanup()

	ctx := context.Background()
	resp, err := api.Shutdown(ctx, &paxosv1.ShutdownRequest{})
	if err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	if !resp.Success {
		t.Errorf("Shutdown returned success=false: %s", resp.Message)
	}

	// Wait for the async shutdown trigger
	select {
	case <-api.cell.ShutdownChan:
		// Success
	case <-time.After(2 * time.Second):
		t.Error("Timed out waiting for shutdown signal")
	}
}

func TestUserAPI_Locking(t *testing.T) {
	api, _, cleanup := setupTest(t)
	defer cleanup()

	ctx := context.Background()
	lockablePath := "/a/_lockable/b"

	// 1. Acquire Lock
	resp, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
		KeyPath:    lockablePath,
		DurationMs: 10000,
	})
	if err != nil {
		t.Fatalf("AcquireLock failed: %v", err)
	}
	if !resp.Success {
		t.Fatalf("AcquireLock returned success=false: %s", resp.Message)
	}

	// 2. Check Lock
	if err := api.CheckLocks(ctx, lockablePath); err != nil {
		t.Errorf("CheckLocks failed for owner: %v", err)
	}

	// 3. Renew Lock
	renewResp, err := api.RenewLock(ctx, &paxosv1.RenewLockRequest{
		KeyPath:    lockablePath,
		DurationMs: 20000,
	})
	if err != nil {
		t.Fatalf("RenewLock failed: %v", err)
	}
	if !renewResp.Success {
		t.Errorf("RenewLock returned success=false: %s", renewResp.Message)
	}

	// 4. Release Lock
	releaseResp, err := api.ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{
		KeyPath: lockablePath,
	})
	if err != nil {
		t.Fatalf("ReleaseLock failed: %v", err)
	}
	if !releaseResp.Success {
		t.Errorf("ReleaseLock returned success=false: %s", releaseResp.Message)
	}

	// 5. Check Lock after release (should fail)
	if err := api.CheckLocks(ctx, lockablePath); err == nil {
		t.Error("CheckLocks should have failed after release, but it succeeded")
	}
}

type blockingReadPeer struct {
	mockPeer
}

func (b *blockingReadPeer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestUserAPI_Read_BlackholedMinorityPeer(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/bh/read"
	val := []byte("ok")
	if err := store.CommitKV(key, val, "data", 1); err != nil {
		t.Fatalf("CommitKV: %v", err)
	}
	peer1 := &mockPeer{
		agentID:   "healthy-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{key: {Value: val, Version: 1}},
	}
	peer2 := &blockingReadPeer{mockPeer: mockPeer{agentID: "blackhole-2"}}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "H1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "BH2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err != nil || string(resp.GetValue()) != "ok" {
		t.Fatalf("majority Read stalled/failed under minority blackhole: resp=%+v err=%v", resp, err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("majority Read waited too long for blackholed peer: %v", elapsed)
	}

	// READ_QUORUM_ALL fails promptly once blackhole timeout hits (bounded by 1.5s or ctx).
	allCtx, allCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer allCancel()
	if _, err := api.Read(allCtx, key, paxosv1.ReadQuorum_READ_QUORUM_ALL); err == nil {
		t.Fatalf("expected READ_QUORUM_ALL to fail with blackholed peer")
	}

	// Mismatch + blackhole exits immediately when quorum becomes unreachable.
	peer1.kvEntries[key] = &paxosv1.GetKVEntryResponse{Value: []byte("other"), Version: 1}
	start = time.Now()
	if _, err := api.Read(ctx, key, paxosv1.ReadQuorum_READ_QUORUM_ALL); err == nil {
		t.Fatalf("expected READ_QUORUM_ALL mismatch+blackhole to fail")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("READ_QUORUM_ALL did not exit early when quorum became unreachable: %v", elapsed)
	}
}

func TestUserAPI_CompareAndWrite_ConcurrentDuplicateValueSingleWinner(t *testing.T) {
	for round := 0; round < 5; round++ {
		api, store, cleanup := setupTest(t)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		const workers = 4
		var wg sync.WaitGroup
		start := make(chan struct{})
		type casResult struct {
			ok  bool
			ver uint64
		}
		results := make(chan casResult, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				resp, err := api.CompareAndWrite(ctx, "/cas/dup", nil, []byte("same"), paxos.QuorumMajority)
				if err != nil {
					t.Errorf("round %d CompareAndWrite error: %v", round, err)
					results <- casResult{}
					return
				}
				results <- casResult{ok: resp.GetSuccess(), ver: resp.GetVersion()}
			}()
		}
		close(start)
		wg.Wait()
		close(results)

		wins := 0
		var winVer uint64
		for r := range results {
			if r.ok {
				wins++
				winVer = r.ver
			}
		}
		cancel()
		val, _, ver, _, err := store.GetKVEntry("/cas/dup")
		cleanup()
		if wins != 1 {
			t.Fatalf("round %d: expected exactly 1 winning CAS(\"\"->\"same\"), got %d wins", round, wins)
		}
		if winVer != 1 {
			t.Fatalf("round %d: expected winning CAS version 1, got %d", round, winVer)
		}
		if err != nil || string(val) != "same" || ver != 1 {
			t.Fatalf("round %d: expected stored unwrapped value \"same\" at v1, got val=%q ver=%d err=%v", round, string(val), ver, err)
		}
	}
}

func TestUserAPI_CompareAndWrite_DistinctValuesSingleWinner(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	candidates := []string{"val-a", "val-b", "val-c", "val-d"}
	var wg sync.WaitGroup
	start := make(chan struct{})
	type casResult struct {
		ok  bool
		val string
		ver uint64
	}
	results := make(chan casResult, len(candidates))
	for _, cand := range candidates {
		wg.Add(1)
		go func(v string) {
			defer wg.Done()
			<-start
			resp, err := api.CompareAndWrite(ctx, "/cas/distinct", nil, []byte(v), paxos.QuorumMajority)
			if err != nil {
				t.Errorf("CompareAndWrite(%s) error: %v", v, err)
				results <- casResult{}
				return
			}
			results <- casResult{ok: resp.GetSuccess(), val: v, ver: resp.GetVersion()}
		}(cand)
	}
	close(start)
	wg.Wait()
	close(results)

	var winner casResult
	wins := 0
	for r := range results {
		if r.ok {
			wins++
			winner = r
		}
	}
	if wins != 1 || winner.ver != 1 {
		t.Fatalf("expected 1 winner at v1, got wins=%d winner=%+v", wins, winner)
	}
	got, _, ver, _, err := store.GetKVEntry("/cas/distinct")
	if err != nil || string(got) != winner.val || ver != 1 {
		t.Fatalf("stored value mismatch: got=%q ver=%d err=%v, want %q v1", string(got), ver, err, winner.val)
	}
}

func TestUserAPI_CompareAndWrite_OldEqualsNewConcurrentRetry(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	if err := store.CommitKV("/cas/self", []byte("a"), "data", 1); err != nil {
		t.Fatalf("seed CommitKV: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	start := make(chan struct{})
	versions := make(chan uint64, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := api.CompareAndWrite(ctx, "/cas/self", []byte("a"), []byte("a"), paxos.QuorumMajority)
			if err != nil || !resp.GetSuccess() {
				t.Errorf("CompareAndWrite(\"a\"->\"a\") failed: resp=%+v err=%v", resp, err)
				return
			}
			versions <- resp.GetVersion()
		}()
	}
	close(start)
	wg.Wait()
	close(versions)

	seen := map[uint64]bool{}
	for v := range versions {
		seen[v] = true
	}
	if len(seen) != 2 || !seen[2] || !seen[3] {
		t.Fatalf("expected distinct sequential winning versions {2, 3}, got %v", seen)
	}
	got, _, ver, _, err := store.GetKVEntry("/cas/self")
	if err != nil || string(got) != "a" || ver != 3 {
		t.Fatalf("expected final value \"a\" at v3, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestUserAPI_CompareAndWrite_InvalidKeyFailsImmediately(t *testing.T) {
	api, _, cleanup := setupTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	resp, err := api.CompareAndWrite(ctx, "not-absolute", nil, []byte("x"), paxos.QuorumMajority)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected validation failure in response, got err=%v", err)
	}
	if resp.GetSuccess() {
		t.Fatalf("expected invalid key CompareAndWrite to fail")
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("invalid key CompareAndWrite retried instead of failing immediately: %v", elapsed)
	}
}

func TestUserAPI_CompareAndWrite_HealsInitialMismatchViaSyncQuorum(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	var syncMu sync.Mutex
	syncCalls := 0
	peer1 := &mockPeer{
		agentID: "peer-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			"/cas/heal": {Key: "/cas/heal", Value: []byte("expected"), Type: "data", Version: 1},
		},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			syncMu.Lock()
			syncCalls++
			n := syncCalls
			syncMu.Unlock()
			if n == 1 {
				// First startup SyncWithPeers misses v1 so retry mismatch SyncQuorum heals it.
				return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
			}
			return &paxosv1.SyncResponse{AgentId: "peer-1", Keys: map[string]uint64{"/cas/heal": 1}}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := api.CompareAndWrite(ctx, "/cas/heal", []byte("expected"), []byte("updated"), paxos.QuorumMajority)
	if err != nil || !resp.GetSuccess() || resp.GetVersion() != 2 {
		t.Fatalf("expected SyncQuorum-healed CAS to succeed at v2, got resp=%+v err=%v", resp, err)
	}
	got, _, ver, _, err := store.GetKVEntry("/cas/heal")
	if err != nil || string(got) != "updated" || ver != 2 {
		t.Fatalf("expected stored \"updated\" at v2, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestUserAPI_CompareAndWrite_HistoricalABA(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	if err := store.CommitKV("/cas/aba", []byte("a"), "data", 1); err != nil {
		t.Fatalf("seed v1: %v", err)
	}

	var mu sync.Mutex
	syncCalls := 0
	peer1 := &mockPeer{
		agentID: "peer-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			"/cas/aba": {Key: "/cas/aba", Value: []byte("a"), Type: "data", Version: 3},
		},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			mu.Lock()
			syncCalls++
			n := syncCalls
			mu.Unlock()
			if n == 1 {
				// Startup sync lags behind v3 so ProposeSlot(2) encounters historical "b".
				return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
			}
			return &paxosv1.SyncResponse{AgentId: "peer-1", Keys: map[string]uint64{"/cas/aba": 3}}, nil
		},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == "/cas/aba@2" {
				return &paxosv1.PromiseResponse{
					AgentId:              "peer-1",
					Promised:             true,
					HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "peer-1"},
					HighestAcceptedValue: []byte("\x00synod-slot-v1:op-prev\x00b"),
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := api.CompareAndWrite(ctx, "/cas/aba", []byte("a"), []byte("c"), paxos.QuorumMajority)
	if err != nil || !resp.GetSuccess() || resp.GetVersion() != 4 {
		t.Fatalf("expected CAS across historical ABA to succeed at v4, got resp=%+v err=%v", resp, err)
	}
	got, _, ver, _, err := store.GetKVEntry("/cas/aba")
	if err != nil || string(got) != "c" || ver != 4 {
		t.Fatalf("expected stored \"c\" at v4, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestUserAPI_CompareAndWrite_PartitionedMinorityDoesNotFalseMismatch(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	peer1 := &mockPeer{agentID: "peer-1", err: errors.New("partitioned")}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("partitioned")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()
	resp, err := api.CompareAndWrite(ctx, "/cas/part", []byte("b"), []byte("c"), paxos.QuorumMajority)
	if err != nil {
		t.Fatalf("expected error in response, got err=%v", err)
	}
	if resp.GetSuccess() {
		t.Fatalf("expected partitioned CAS to fail")
	}
	if strings.Contains(resp.GetMessage(), "old value mismatch") {
		t.Fatalf("partitioned minority returned definitive mismatch without quorum: %s", resp.GetMessage())
	}
}

func TestUserAPI_CompareAndWrite_UncertainAcceptResolvesSameSlot(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	var mu sync.Mutex
	acceptCalls := 0
	peer1 := &mockPeer{
		agentID: "peer-1",
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			mu.Lock()
			acceptCalls++
			n := acceptCalls
			mu.Unlock()
			if n == 1 {
				return nil, errors.New("transient phase2 failure")
			}
			return &paxosv1.AcceptedResponse{AgentId: "peer-1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := api.CompareAndWrite(ctx, "/cas/uncertain", nil, []byte("once"), paxos.QuorumMajority)
	if err != nil || !resp.GetSuccess() || resp.GetVersion() != 1 {
		t.Fatalf("expected uncertain Accept recovery on slot 1, got resp=%+v err=%v", resp, err)
	}
	got, _, ver, _, err := store.GetKVEntry("/cas/uncertain")
	if err != nil || string(got) != "once" || ver != 1 {
		t.Fatalf("expected stored \"once\" at v1, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestUserAPI_CompareAndWrite_RejectsPeersKey(t *testing.T) {
	api, _, cleanup := setupTest(t)
	defer cleanup()

	resp, err := api.CompareAndWrite(context.Background(), constants.PeersKey, nil, []byte("{}"), paxos.QuorumMajority)
	if err != nil {
		t.Fatalf("expected failure via response, got err=%v", err)
	}
	if resp.GetSuccess() {
		t.Fatalf("expected CompareAndWrite on %s to be rejected", constants.PeersKey)
	}
}

func TestUserAPI_CompareAndWrite_LosingPendingSlot(t *testing.T) {
	// Subcase A: losing pendingSlot to a value != oldValue returns mismatch.
	t.Run("mismatch", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var mu sync.Mutex
		acceptCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				mu.Lock()
				n := acceptCalls
				mu.Unlock()
				if n >= 1 {
					return &paxosv1.PromiseResponse{
						AgentId:              "peer-1",
						Promised:             true,
						HighestAcceptedId:    &paxosv1.ProposalID{Number: 5, AgentId: "other"},
						HighestAcceptedValue: []byte("\x00synod-slot-v1:op-other\x00different"),
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				mu.Lock()
				acceptCalls++
				n := acceptCalls
				mu.Unlock()
				if n == 1 {
					return nil, errors.New("transient phase2 failure")
				}
				return &paxosv1.AcceptedResponse{AgentId: "peer-1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			},
			kvEntries: map[string]*paxosv1.GetKVEntryResponse{
				"/cas/lose": {Key: "/cas/lose", Value: []byte("different"), Type: "data", Version: 1},
			},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "peer-1", Keys: map[string]uint64{"/cas/lose": 1}}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		resp, err := api.CompareAndWrite(context.Background(), "/cas/lose", nil, []byte("mine"), paxos.QuorumMajority)
		if err != nil || resp.GetSuccess() || !strings.Contains(resp.GetMessage(), "old value mismatch") {
			t.Fatalf("expected permanent mismatch after losing pendingSlot, got resp=%+v err=%v", resp, err)
		}
	})

	// Subcase B: losing pendingSlot to an identical-state value retries and wins slot 2.
	t.Run("same-value-retry", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		if err := store.CommitKV("/cas/lose-same", []byte("same"), "data", 1); err != nil {
			t.Fatalf("seed v1: %v", err)
		}
		var mu sync.Mutex
		acceptCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				mu.Lock()
				n := acceptCalls
				mu.Unlock()
				if n >= 1 && req.Key == "/cas/lose-same@2" {
					return &paxosv1.PromiseResponse{
						AgentId:              "peer-1",
						Promised:             true,
						HighestAcceptedId:    &paxosv1.ProposalID{Number: 5, AgentId: "other"},
						HighestAcceptedValue: []byte("\x00synod-slot-v1:op-other\x00same"),
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				mu.Lock()
				acceptCalls++
				n := acceptCalls
				mu.Unlock()
				if n == 1 {
					return nil, errors.New("transient phase2 failure")
				}
				return &paxosv1.AcceptedResponse{AgentId: "peer-1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		resp, err := api.CompareAndWrite(context.Background(), "/cas/lose-same", []byte("same"), []byte("same"), paxos.QuorumMajority)
		if err != nil || !resp.GetSuccess() || resp.GetVersion() != 3 {
			t.Fatalf("expected retry to win slot 3 after losing pendingSlot 2, got resp=%+v err=%v", resp, err)
		}
	})
}

func TestUserAPI_Read_RepairsMajorityAcceptedValueBeforeSync(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/repair/read"
	// Peer 1 accepted v1 in acceptor_state, but its kv_store is still at v0 (pre-sync).
	peer1 := &mockPeer{
		agentID: "peer-1",
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == key+"@1" {
				return &paxosv1.PromiseResponse{
					AgentId:              "peer-1",
					Promised:             true,
					HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "leader-0"},
					HighestAcceptedValue: []byte("\x00synod-slot-v1:op-1\x00committed-v1"),
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("partitioned leader")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	resp, err := api.Read(context.Background(), key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err != nil || string(resp.GetValue()) != "committed-v1" || resp.GetVersion() != 1 {
		t.Fatalf("expected Read to repair uncommitted accepted v1, got resp=%+v err=%v", resp, err)
	}
}

func TestUserAPI_CompareAndWrite_RepairsMajorityAcceptedPrecondition(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/repair/cas"
	// Peer 1 holds uncommitted v1="v1" in acceptor_state while kv_store is still empty.
	peer1 := &mockPeer{
		agentID: "peer-1",
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == key+"@1" {
				return &paxosv1.PromiseResponse{
					AgentId:              "peer-1",
					Promised:             true,
					HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "leader-0"},
					HighestAcceptedValue: []byte("\x00synod-slot-v1:op-1\x00v1"),
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("partitioned leader")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	resp, err := api.CompareAndWrite(context.Background(), key, []byte("v1"), []byte("v2"), paxos.QuorumMajority)
	if err != nil || !resp.GetSuccess() || resp.GetVersion() != 2 {
		t.Fatalf("expected CompareAndWrite to repair v1 and succeed at v2, got resp=%+v err=%v", resp, err)
	}
	got, _, ver, _, err := store.GetKVEntry(key)
	if err != nil || string(got) != "v2" || ver != 2 {
		t.Fatalf("expected stored \"v2\" at v2, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestUserAPI_CompareAndWrite_RetryLoopReadRepairHooks(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/repair/retry-hooks"
	var mu sync.Mutex
	prepCalls := 0
	peer1 := &mockPeer{
		agentID: "peer-1",
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			mu.Lock()
			prepCalls++
			n := prepCalls
			mu.Unlock()
			// Call 1 is startup ReadRepair; return empty so retry-loop pre-mismatch ReadRepair executes.
			if n >= 2 && req.Key == key+"@1" {
				return &paxosv1.PromiseResponse{
					AgentId:              "peer-1",
					Promised:             true,
					HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "leader-0"},
					HighestAcceptedValue: []byte("\x00synod-slot-v1:op-1\x00v1"),
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
		},
	}
	peer2 := &mockPeer{agentID: "peer-2", err: errors.New("partitioned leader")}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

	resp, err := api.CompareAndWrite(context.Background(), key, []byte("v1"), []byte("v2"), paxos.QuorumMajority)
	if err != nil || !resp.GetSuccess() || resp.GetVersion() != 2 {
		t.Fatalf("expected retry-loop pre-mismatch ReadRepair to heal v1 and win v2, got resp=%+v err=%v", resp, err)
	}
}

func TestUserAPI_Read_ConcurrentHigherVersionAndReadQuorumAllLagging(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	key := "/repair/conflict-and-all"
	if err := store.CommitKV(key, []byte("v1"), "data", 1); err != nil {
		t.Fatalf("seed v1: %v", err)
	}
	// Seed self's acceptor_state for v1 so any quorum intersecting self sees v1
	// accepted regardless of peer reply ordering.
	if err := store.SetAcceptedValue(key+"@1", &paxosv1.ProposalID{Number: 1, AgentId: "self"}, []byte("\x00synod-slot-v1:op-1\x00v1")); err != nil {
		t.Fatalf("seed acceptor v1: %v", err)
	}
	v1PrepareFn := func(agentID string) func(context.Context, *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
		return func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == key+"@1" {
				return &paxosv1.PromiseResponse{
					AgentId:              agentID,
					Promised:             true,
					HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "self"},
					HighestAcceptedValue: []byte("\x00synod-slot-v1:op-1\x00v1"),
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: agentID, Promised: true}, nil
		}
	}
	// Peer 1 is lagging in kv_store (v0) but accepted v1; Peer 2 already advanced to v2.
	peer1 := &mockPeer{
		agentID:   "peer-1",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{key: {Key: key, Version: 0}},
		prepareFn: v1PrepareFn("peer-1"),
	}
	peer2Advanced := &mockPeer{
		agentID:   "peer-2",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{key: {Key: key, Value: []byte("v2"), Version: 2}},
	}
	_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember(peer2Advanced.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2Advanced})

	// READ_QUORUM_MAJORITY still succeeds via {self, peer1} even though peer2 has v2.
	resp, err := api.Read(context.Background(), key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err != nil || string(resp.GetValue()) != "v1" || resp.GetVersion() != 1 {
		t.Fatalf("expected majority read to succeed despite concurrent v2 on minority peer2, got resp=%+v err=%v", resp, err)
	}

	// READ_QUORUM_ALL succeeds when both peers are lagging in kv_store yet hold accepted v1.
	// Use fresh mockPeer instances so concurrent in-flight goroutines from the prior Read cannot race.
	peer2Lagging := &mockPeer{
		agentID:   "peer-2",
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{key: {Key: key, Version: 0}},
		prepareFn: v1PrepareFn("peer-2"),
	}
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2Lagging})
	resp, err = api.Read(context.Background(), key, paxosv1.ReadQuorum_READ_QUORUM_ALL)
	if err != nil || string(resp.GetValue()) != "v1" || resp.GetVersion() != 1 {
		t.Fatalf("expected READ_QUORUM_ALL with lagging peers holding v1 to succeed, got resp=%+v err=%v", resp, err)
	}

	// READ_QUORUM_ALL fails when peer2 is unreachable.
	peer2Down := &mockPeer{
		agentID: "peer-2",
		err:     errors.New("partitioned"),
	}
	api.cell.SetPeers([]paxos.PeerClient{peer1, peer2Down})
	if _, err := api.Read(context.Background(), key, paxosv1.ReadQuorum_READ_QUORUM_ALL); err == nil {
		t.Fatalf("expected READ_QUORUM_ALL to fail with partitioned peer2")
	}
}

func TestUserAPI_AcquireLock_RollsBackOuterLockOnInnerContention(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	inner := fmt.Sprintf(`{"agent_id":"other-agent","expires_at":%d}`, time.Now().Add(30*time.Second).UnixNano())
	if err := store.CommitKV("/rb/_lockable/inner/_lockable", []byte(inner), "data", 1); err != nil {
		t.Fatalf("seed inner lock: %v", err)
	}

	resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
		KeyPath:    "/rb/_lockable/inner/_lockable/leaf",
		DurationMs: 10000,
	})
	if err != nil || resp.GetSuccess() {
		t.Fatalf("expected nested AcquireLock to fail on contended inner lock, got resp=%+v err=%v", resp, err)
	}
	if outer, _, _, _, err := store.GetKVEntry("/rb/_lockable"); err != nil || len(outer) != 0 {
		t.Fatalf("expected outer lock to be rolled back, got val=%q err=%v", string(outer), err)
	}
}

func TestUserAPI_AcquireLock_PreservesPreExistingOuterLockOnInnerContention(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	agentID, err := store.GetAgentID()
	if err != nil {
		t.Fatalf("GetAgentID: %v", err)
	}
	longExpiry := time.Now().Add(60 * time.Second).UnixNano()
	outerRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: longExpiry})
	if err := store.CommitKV("/keep/_lockable", outerRaw, "data", 1); err != nil {
		t.Fatalf("seed outer lock: %v", err)
	}
	inner := fmt.Sprintf(`{"agent_id":"other-agent","expires_at":%d}`, time.Now().Add(30*time.Second).UnixNano())
	if err := store.CommitKV("/keep/_lockable/inner/_lockable", []byte(inner), "data", 1); err != nil {
		t.Fatalf("seed inner lock: %v", err)
	}

	resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
		KeyPath:    "/keep/_lockable/inner/_lockable/leaf",
		DurationMs: 10000,
	})
	if err != nil || resp.GetSuccess() {
		t.Fatalf("expected nested AcquireLock to fail on contended inner lock, got resp=%+v err=%v", resp, err)
	}
	gotOuter, _, _, _, err := store.GetKVEntry("/keep/_lockable")
	if err != nil || len(gotOuter) == 0 {
		t.Fatalf("expected pre-existing outer lock to remain held, got val=%q err=%v", string(gotOuter), err)
	}
	var gotLock LockData
	if err := json.Unmarshal(gotOuter, &gotLock); err != nil {
		t.Fatalf("unmarshal outer lock: %v", err)
	}
	if gotLock.AgentID != agentID || gotLock.ExpiresAt < longExpiry {
		t.Fatalf("expected pre-existing outer lock owner/expiry preserved, got %+v (want expiry >= %d)", gotLock, longExpiry)
	}
}

func TestUserAPI_LockEdgeCases_FallbackCancelledDurationExpiredAndStaleLocal(t *testing.T) {
	t.Run("three-level-nested-and-fallback-with-blackhole", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		agentID, _ := store.GetAgentID()
		longExpiry := time.Now().Add(60 * time.Second).UnixNano()
		outerRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: longExpiry})
		innerRaw := []byte(fmt.Sprintf(`{"agent_id":"other-agent","expires_at":%d}`, time.Now().Add(30*time.Second).UnixNano()))
		_ = store.CommitKV("/l1/_lockable", outerRaw, "data", 1)
		_ = store.CommitKV("/l1/_lockable/l2/_lockable/l3/_lockable", innerRaw, "data", 1)

		peer1 := &mockPeer{
			agentID: "peer-1",
			kvEntries: map[string]*paxosv1.GetKVEntryResponse{
				"/l1/_lockable":                             {Key: "/l1/_lockable", Value: outerRaw, Type: "data", Version: 1},
				"/l1/_lockable/l2/_lockable/l3/_lockable":   {Key: "/l1/_lockable/l2/_lockable/l3/_lockable", Value: innerRaw, Type: "data", Version: 1},
			},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/l1/_lockable@1" {
					return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "self"}, HighestAcceptedValue: outerRaw}, nil
				}
				if req.Key == "/l1/_lockable/l2/_lockable/l3/_lockable@1" {
					return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "other"}, HighestAcceptedValue: innerRaw}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true}, nil
			},
		}
		peer2 := &blockingReadPeer{mockPeer: mockPeer{agentID: "peer-2", err: errors.New("offline")}}
		_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		// Pre-seed acceptor_state on self for seeded locks.
		_ = store.SetAcceptedValue("/l1/_lockable@1", &paxosv1.ProposalID{Number: 1, AgentId: "self"}, outerRaw)
		_ = store.SetAcceptedValue("/l1/_lockable/l2/_lockable/l3/_lockable@1", &paxosv1.ProposalID{Number: 1, AgentId: "other"}, innerRaw)

		resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
			KeyPath:    "/l1/_lockable/l2/_lockable/l3/_lockable/leaf",
			DurationMs: 10000,
		})
		if err != nil || resp.GetSuccess() {
			t.Fatalf("expected 3-level acquire to fail on contended l3, got resp=%+v err=%v", resp, err)
		}
		// l1 was pre-existing (must stay held); l2 was newly acquired (must roll back via QuorumMajority fallback).
		if l1Val, _, _, _, _ := store.GetKVEntry("/l1/_lockable"); !bytes.Equal(l1Val, outerRaw) {
			t.Fatalf("expected pre-existing l1 to remain untouched, got %q", l1Val)
		}
		if l2Val, _, _, _, _ := store.GetKVEntry("/l1/_lockable/l2/_lockable"); len(l2Val) != 0 {
			t.Fatalf("expected newly acquired l2 to be rolled back via fallback, got %q", l2Val)
		}
	})

	t.Run("rollback-does-not-clobber-concurrent-same-agent-lease-and-handles-cancelled-ctx", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		agentID, _ := store.GetAgentID()
		staleExpected, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(5 * time.Second).UnixNano()})
		newerLease, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(60 * time.Second).UnixNano()})
		_ = store.CommitKV("/same/_lockable", newerLease, "data", 1)

		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		api.rollbackAcquiredLocks(cancelledCtx, []acquiredLockEntry{{path: "/same/_lockable", expectedVal: staleExpected}})
		if got, _, _, _, _ := store.GetKVEntry("/same/_lockable"); !bytes.Equal(got, newerLease) {
			t.Fatalf("rollback clobbered concurrent lease on same agent: got %q, want %q", got, newerLease)
		}

		// Matching expectedVal IS cleared even when caller ctx is already cancelled.
		api.rollbackAcquiredLocks(cancelledCtx, []acquiredLockEntry{{path: "/same/_lockable", expectedVal: newerLease}})
		if got, _, _, _, _ := store.GetKVEntry("/same/_lockable"); len(got) != 0 {
			t.Fatalf("expected cancelled-ctx rollback to clear matching lease, got %q", got)
		}
	})

	t.Run("duration-validation-and-expired-release", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		for _, bad := range []int64{0, -10, math.MaxInt64} {
			if resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{KeyPath: "/d/_lockable/x", DurationMs: bad}); err != nil || resp.GetSuccess() {
				t.Fatalf("expected AcquireLock(DurationMs=%d) to fail cleanly, got resp=%+v err=%v", bad, resp, err)
			}
			if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{KeyPath: "/d/_lockable/x", DurationMs: bad}); err != nil || resp.GetSuccess() {
				t.Fatalf("expected RenewLock(DurationMs=%d) to fail cleanly, got resp=%+v err=%v", bad, resp, err)
			}
		}

		agentID, _ := store.GetAgentID()
		expiredRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(-10 * time.Second).UnixNano()})
		_ = store.CommitKV("/exp/_lockable", expiredRaw, "data", 1)
		relResp, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{KeyPath: "/exp/_lockable"})
		if err != nil || !relResp.GetSuccess() {
			t.Fatalf("expected ReleaseLock on expired tombstone to succeed, got resp=%+v err=%v", relResp, err)
		}
		if got, _, _, _, _ := store.GetKVEntry("/exp/_lockable"); len(got) != 0 {
			t.Fatalf("expected expired tombstone to be cleared, got %q", got)
		}
	})

	t.Run("stale-local-store-uses-quorum-read", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		agentID, _ := store.GetAgentID()
		otherRaw := []byte(fmt.Sprintf(`{"agent_id":"other-agent","expires_at":%d}`, time.Now().Add(30*time.Second).UnixNano()))
		peer1 := &mockPeer{
			agentID: "peer-1",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "peer-1", Keys: map[string]uint64{"/stale/_lockable": 1}}, nil
			},
			kvEntries: map[string]*paxosv1.GetKVEntryResponse{
				"/stale/_lockable": {Key: "/stale/_lockable", Value: otherRaw, Type: "data", Version: 1},
			},
		}
		_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		api.cell.SetPeers([]paxos.PeerClient{peer1})

		// Local SQLite is empty, yet peer-1 holds active lock by other-agent.
		if resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{KeyPath: "/stale/_lockable/x", DurationMs: 10000}); err != nil || resp.GetSuccess() {
			t.Fatalf("expected AcquireLock to observe remote lock on stale local store, got resp=%+v err=%v", resp, err)
		}
		if err := api.CheckLocks(context.Background(), "/stale/_lockable/x"); err == nil {
			t.Fatalf("expected CheckLocks to reject remote lock held by other-agent")
		}
		if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{KeyPath: "/stale/_lockable/x", DurationMs: 10000}); err != nil || resp.GetSuccess() {
			t.Fatalf("expected RenewLock to reject remote lock held by other-agent, got resp=%+v err=%v", resp, err)
		}
		// Ensure ReleaseLock syncs and does not erase other-agent's lock.
		if resp, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{KeyPath: "/stale/_lockable/x"}); err != nil || !resp.GetSuccess() {
			t.Fatalf("unexpected ReleaseLock result: resp=%+v err=%v", resp, err)
		}
		if got, _, _, _, _ := store.GetKVEntry("/stale/_lockable"); !bytes.Equal(got, otherRaw) {
			t.Fatalf("expected other-agent lock untouched after ReleaseLock, got %q (self=%s)", got, agentID)
		}
	})
}

func TestUserAPI_Read_UsesCommittedElectorateSize(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID: %v", err)
	}
	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	peersJSON := []byte(fmt.Sprintf(`{
		%q:{"short_name":"self","grpc_addr":"127.0.0.1:1"},
		"p1":{"short_name":"p1","grpc_addr":"127.0.0.1:2"},
		"p2":{"short_name":"p2","grpc_addr":"127.0.0.1:3"},
		"p3":{"short_name":"p3","grpc_addr":""},
		"p4":{"short_name":"p4","grpc_addr":""}
	}`, agentID))
	if err := store.CommitKV(constants.PeersKey, peersJSON, "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}
	if err := store.CommitKV("/electorate/k", []byte("val"), "data", 1); err != nil {
		t.Fatalf("CommitKV key: %v", err)
	}
	factoryCalls := 0
	factory := func(id, addr string) (paxos.PeerClient, error) {
		factoryCalls++
		if id == "p1" {
			return &mockPeer{
				agentID:   "p1",
				kvEntries: map[string]*paxosv1.GetKVEntryResponse{"/electorate/k": {Key: "/electorate/k", Value: []byte("val"), Version: 1}},
			}, nil
		}
		return &mockPeer{agentID: id, err: errors.New("partitioned")}, nil
	}
	cell := paxos.NewCell(agentID, store, ident, paxos.NewAcceptor(agentID, ident, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
	if factoryCalls != 2 || len(cell.GetActivePeers()) != 2 {
		t.Fatalf("expected CommitKV+NewCell to dial 2 peers (p1, p2), got calls=%d active=%d", factoryCalls, len(cell.GetActivePeers()))
	}
	api := New(cell)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := api.Read(ctx, "/electorate/k", paxosv1.ReadQuorum_READ_QUORUM_MAJORITY); err == nil {
		t.Fatalf("expected READ_QUORUM_MAJORITY to fail when only 2 of 5 committed members respond")
	}
	if _, err := api.Read(ctx, "/electorate/k", paxosv1.ReadQuorum_READ_QUORUM_ALL); err == nil {
		t.Fatalf("expected READ_QUORUM_ALL to fail with missing-endpoint committed members")
	}

	// Zero connected peers in a 3-node committed electorate must still fail READ_QUORUM_MAJORITY.
	zeroStore, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer zeroStore.Close()
	zID, _, _ := zeroStore.InitializeAgentID("")
	zIdent, _ := zeroStore.GetIdentity("")
	zPeers := []byte(fmt.Sprintf(`{%q:{"short_name":"s","grpc_addr":"127.0.0.1:1"},"a":{"short_name":"a"},"b":{"short_name":"b"}}`, zID))
	_ = zeroStore.CommitKV(constants.PeersKey, zPeers, "membership", 1)
	_ = zeroStore.CommitKV("/electorate/z", []byte("val"), "data", 1)
	zCell := paxos.NewCell(zID, zeroStore, zIdent, paxos.NewAcceptor(zID, zIdent, zeroStore), func(id, addr string) (paxos.PeerClient, error) {
		return nil, errors.New("unreachable")
	}, "127.0.0.1:1", "http://127.0.0.1:2")
	zAPI := New(zCell)
	if _, err := zAPI.Read(ctx, "/electorate/z", paxosv1.ReadQuorum_READ_QUORUM_MAJORITY); err == nil {
		t.Fatalf("expected READ_QUORUM_MAJORITY to fail with 0 connected peers in a 3-node committed electorate")
	}
}

func TestUserAPI_ReadPrefix_SyncsPeersAndChecksContext(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	var syncCalls int
	cancelInSync := false
	cancelCtx, cancelInFn := context.WithCancel(context.Background())
	peer1 := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			syncCalls++
			if cancelInSync {
				cancelInFn()
			}
			return &paxosv1.SyncResponse{
				AgentId: "peer-1",
				Keys:    map[string]uint64{"/pfx/a": 1, "/pfx/b": 1},
			}, nil
		},
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			"/pfx/a": {Key: "/pfx/a", Value: []byte("one"), Type: "data", Version: 1},
			"/pfx/b": {Key: "/pfx/b", Value: []byte("two"), Type: "data", Version: 1},
		},
	}
	_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
	api.cell.SetPeers([]paxos.PeerClient{peer1})

	resp, err := api.ReadPrefix(context.Background(), "/pfx/")
	if err != nil || len(resp.GetEntries()) != 2 {
		t.Fatalf("expected synced ReadPrefix to return 2 entries, got %+v (err=%v)", resp, err)
	}

	callsBefore := syncCalls
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := api.ReadPrefix(canceled, "/pfx/"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ReadPrefix on canceled ctx to return context.Canceled, got %v", err)
	}
	if syncCalls != callsBefore {
		t.Fatalf("expected ReadPrefix on pre-canceled ctx to skip SyncWithPeers, got %d calls", syncCalls-callsBefore)
	}

	cancelInSync = true
	if _, err := api.ReadPrefix(cancelCtx, "/pfx/"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ReadPrefix canceled during SyncWithPeers to return context.Canceled, got %v", err)
	}
}

func TestUserAPI_AcquireLock_RetriesResolveContentionAndFailsFastOnPartition(t *testing.T) {
	t.Run("RetriesContention", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var mu sync.Mutex
		prepCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/contend/_lockable@1" {
					mu.Lock()
					prepCalls++
					n := prepCalls
					mu.Unlock()
					if n <= 6 {
						return &paxosv1.PromiseResponse{
							AgentId:           "peer-1",
							Promised:          false,
							HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
						}, nil
					}
				}
				return &paxosv1.PromiseResponse{
					AgentId:           "peer-1",
					Promised:          true,
					HighestPromisedId: req.ProposalId,
				}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/contend/_lockable/item",
			DurationMs: 10_000,
		})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("expected AcquireLock to retry ErrResolveSlotContention and succeed, got resp=%+v err=%v", resp, err)
		}
		mu.Lock()
		gotCalls := prepCalls
		mu.Unlock()
		if gotCalls < 7 {
			t.Fatalf("expected at least 7 Prepare calls across retry, got %d", gotCalls)
		}
	})

	t.Run("FailsFastOnUnreachableQuorum", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var mu sync.Mutex
		prepCalls := 0
		mkOffline := func(id string) *mockPeer {
			return &mockPeer{
				agentID: id,
				prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
					mu.Lock()
					prepCalls++
					mu.Unlock()
					return nil, errors.New("offline")
				},
			}
		}
		peer1 := mkOffline("peer-1")
		peer2 := mkOffline("peer-2")
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/part/_lockable/item",
			DurationMs: 10_000,
		})
		if err == nil {
			t.Fatalf("expected AcquireLock to fail when quorum is unreachable")
		}
		if errors.Is(err, paxos.ErrResolveSlotContention) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected unwrapped unreachable-quorum error without retrying, got %v", err)
		}
		mu.Lock()
		gotCalls := prepCalls
		mu.Unlock()
		if gotCalls > 2 {
			t.Fatalf("expected at most 2 Prepare calls (1 per peer, no retry), got %d", gotCalls)
		}
	})

	t.Run("FailsFastOnPartialPartitionWithRejection", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		// 5-node QuorumMajority (need 3): self promises, p1 rejects, p2/p3 fail fast, p4 blackholes.
		var mu sync.Mutex
		p1Calls := 0
		emptySync := func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{AgentId: "ok"}, nil
		}
		peer1 := &mockPeer{
			agentID: "peer-1",
			syncFn:  emptySync,
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				mu.Lock()
				p1Calls++
				mu.Unlock()
				return &paxosv1.PromiseResponse{
					AgentId:           "peer-1",
					Promised:          false,
					HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
				}, nil
			},
		}
		peer2 := &mockPeer{
			agentID: "peer-2",
			syncFn:  emptySync,
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				return nil, errors.New("connection reset")
			},
		}
		peer3 := &mockPeer{
			agentID: "peer-3",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return nil, errors.New("connection reset")
			},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				return nil, errors.New("connection reset")
			},
		}
		peer4 := &mockPeer{
			agentID: "peer-4",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		for i, p := range []*mockPeer{peer1, peer2, peer3, peer4} {
			_ = store.AddMember(p.agentID, state.PeerInfo{ShortName: fmt.Sprintf("P%d", i+1), GRPCAddr: fmt.Sprintf("127.0.0.1:%d", i+1)})
		}
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2, peer3, peer4})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/part2/_lockable/item",
			DurationMs: 10_000,
		})
		if err == nil {
			t.Fatalf("expected AcquireLock to fail on partial partition")
		}
		if errors.Is(err, paxos.ErrResolveSlotContention) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected unwrapped non-retryable error on partial partition, got %v", err)
		}
		mu.Lock()
		gotP1Calls := p1Calls
		mu.Unlock()
		if gotP1Calls != 1 {
			t.Fatalf("expected exactly 1 Prepare call to peer-1 (no retry), got %d", gotP1Calls)
		}
	})

	t.Run("CancelsDuringContentionRetry", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var mu sync.Mutex
		syncCalls := 0
		prepCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			syncFn: func(rCtx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				mu.Lock()
				syncCalls++
				n := syncCalls
				mu.Unlock()
				if n == 2 {
					cancel()
				}
				return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
			},
			prepareFn: func(rCtx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/cancel/_lockable@1" {
					mu.Lock()
					prepCalls++
					mu.Unlock()
					return &paxosv1.PromiseResponse{
						AgentId:           "peer-1",
						Promised:          false,
						HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		_, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/cancel/_lockable/item",
			DurationMs: 10_000,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled during contention retry, got %v", err)
		}
		mu.Lock()
		gotCalls := prepCalls
		gotSync := syncCalls
		mu.Unlock()
		if gotCalls != 6 || gotSync != 2 {
			t.Fatalf("expected retry loop to stop after 6 Prepare calls and 2 Sync calls, got prep=%d sync=%d", gotCalls, gotSync)
		}
	})

	t.Run("RetriesPhase2Contention", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var mu sync.Mutex
		accCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(rCtx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/p2contend/_lockable@1" {
					return &paxosv1.PromiseResponse{
						AgentId:              "peer-1",
						Promised:             true,
						HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "other"},
						HighestAcceptedValue: []byte("\x00synod-slot-v1:op-old\x00"),
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
			acceptFn: func(rCtx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				if req.Key == "/p2contend/_lockable@1" {
					mu.Lock()
					accCalls++
					n := accCalls
					mu.Unlock()
					if n <= 6 {
						return &paxosv1.AcceptedResponse{
							AgentId:           "peer-1",
							Accepted:          false,
							HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
						}, nil
					}
				}
				return &paxosv1.AcceptedResponse{AgentId: "peer-1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		resp, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/p2contend/_lockable/item",
			DurationMs: 10_000,
		})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("expected AcquireLock to retry Phase 2 ErrResolveSlotContention and succeed, got resp=%+v err=%v", resp, err)
		}
		mu.Lock()
		gotAcc := accCalls
		mu.Unlock()
		if gotAcc < 7 {
			t.Fatalf("expected at least 7 Phase 2 Accept calls across retry, got %d", gotAcc)
		}
	})

	t.Run("ExhaustsContentionRetriesAndSurfacesSentinel", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var mu sync.Mutex
		prepCalls := 0
		peer1 := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(rCtx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/exhaust/_lockable@1" {
					mu.Lock()
					prepCalls++
					mu.Unlock()
					return &paxosv1.PromiseResponse{
						AgentId:           "peer-1",
						Promised:          false,
						HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		peer2 := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
		_ = store.AddMember(peer1.agentID, state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
		_ = store.AddMember(peer2.agentID, state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
		api.cell.SetPeers([]paxos.PeerClient{peer1, peer2})

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := api.AcquireLock(ctx, &paxosv1.AcquireLockRequest{
			KeyPath:    "/exhaust/_lockable/item",
			DurationMs: 10_000,
		})
		if !errors.Is(err, paxos.ErrResolveSlotContention) {
			t.Fatalf("expected exhausted readLockValue retries to surface ErrResolveSlotContention, got %v", err)
		}
		mu.Lock()
		gotCalls := prepCalls
		mu.Unlock()
		if gotCalls != maxReadLockContentionAttempts*6 {
			t.Fatalf("expected %d Prepare calls across %d outer attempts, got %d", maxReadLockContentionAttempts*6, maxReadLockContentionAttempts, gotCalls)
		}
	})
}

func TestUserAPI_RenewLock_FencingNoShrinkAndNestedPrevalidation(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	agentID, _ := store.GetAgentID()
	now := time.Now()

	// 0. Invalid KeyPath rejected cleanly.
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "relative/path/_lockable", DurationMs: 5_000,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("expected invalid KeyPath RenewLock rejected, got resp=%+v err=%v", resp, err)
	}
	if resp, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{
		KeyPath: "relative/path/_lockable",
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("expected invalid KeyPath ReleaseLock rejected, got resp=%+v err=%v", resp, err)
	}

	// 1. Expired lock owned by self cannot be resurrected via RenewLock.
	selfExpired, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: now.Add(-time.Second).UnixNano()})
	if err := store.CommitKV("/r/self-exp/_lockable", selfExpired, "data", 1); err != nil {
		t.Fatalf("seed self-exp: %v", err)
	}
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "/r/self-exp/_lockable", DurationMs: 10_000,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("expected expired owner RenewLock rejected, got resp=%+v err=%v", resp, err)
	}

	// 2. Expired lock owned by foreign agent cannot be stolen via RenewLock.
	foreignExpired, _ := json.Marshal(LockData{AgentID: "other-agent", ExpiresAt: now.Add(-time.Second).UnixNano()})
	if err := store.CommitKV("/r/foreign-exp/_lockable", foreignExpired, "data", 1); err != nil {
		t.Fatalf("seed foreign-exp: %v", err)
	}
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "/r/foreign-exp/_lockable", DurationMs: 10_000,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("expected foreign expired RenewLock rejected, got resp=%+v err=%v", resp, err)
	}

	// 3. Nested RenewLock pre-validates inner segment before extending outer.
	outerPath := "/r/outer/_lockable"
	innerPath := outerPath + "/inner/_lockable"
	outerExpiry := now.Add(5 * time.Second).UnixNano()
	outerRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: outerExpiry})
	innerForeign, _ := json.Marshal(LockData{AgentID: "other-agent", ExpiresAt: now.Add(10 * time.Second).UnixNano()})
	_ = store.CommitKV(outerPath, outerRaw, "data", 1)
	_ = store.CommitKV(innerPath, innerForeign, "data", 1)
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: innerPath + "/res", DurationMs: 20_000,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("expected nested RenewLock with foreign inner lock to fail, got resp=%+v err=%v", resp, err)
	}
	if gotOuter, _, ver, _, _ := store.GetKVEntry(outerPath); ver != 1 || !bytes.Equal(gotOuter, outerRaw) {
		t.Fatalf("expected outer lock untouched when inner lock failed pre-validation, got ver=%d raw=%q", ver, gotOuter)
	}

	// 4. Shorter RenewLock never shrinks an active lease.
	longExpiry := now.Add(30 * time.Second).UnixNano()
	longRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: longExpiry})
	_ = store.CommitKV("/r/long/_lockable", longRaw, "data", 1)
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "/r/long/_lockable", DurationMs: 2_000,
	}); err != nil || !resp.GetSuccess() {
		t.Fatalf("expected shorter active RenewLock to succeed idempotently, got resp=%+v err=%v", resp, err)
	}
	if gotRaw, _, ver, _, _ := store.GetKVEntry("/r/long/_lockable"); ver != 1 || !bytes.Equal(gotRaw, longRaw) {
		t.Fatalf("expected longer active lease untouched (no CAS shrink), got ver=%d raw=%q", ver, gotRaw)
	}

	// 5. Concurrent same-agent renewal mismatch succeeds idempotently when active expiry >= requested.
	concNow := time.Now()
	shortExpiry := concNow.Add(10 * time.Second).UnixNano()
	shortRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: shortExpiry})
	_ = store.CommitKV("/r/conc/_lockable", shortRaw, "data", 1)
	renewedExpiry := concNow.Add(60 * time.Second).UnixNano()
	renewedRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: renewedExpiry})
	var raceMu sync.Mutex
	raceOnce := false
	peer := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
		},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			raceMu.Lock()
			if !raceOnce {
				raceOnce = true
				_ = store.CommitKV("/r/conc/_lockable", renewedRaw, "data", 2)
			}
			raceMu.Unlock()
			return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
	api.cell.SetPeers([]paxos.PeerClient{peer})
	// Force CAS old-value mismatch via a local bump before accept.
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "/r/conc/_lockable", DurationMs: 20_000,
	}); err != nil || !resp.GetSuccess() {
		t.Fatalf("expected concurrent same-agent RenewLock to succeed idempotently, got resp=%+v err=%v", resp, err)
	}
	raceMu.Lock()
	triggered := raceOnce
	raceMu.Unlock()
	if !triggered {
		t.Fatalf("expected concurrent CAS race hook to fire")
	}
	if gotRaw, _, ver, _, _ := store.GetKVEntry("/r/conc/_lockable"); ver != 2 || !bytes.Equal(gotRaw, renewedRaw) {
		t.Fatalf("expected concurrent v2 renewed lease preserved, got ver=%d raw=%q", ver, gotRaw)
	}

	// 6. Concurrent same-agent renewal with shorter expiry retries CAS against new value.
	shorterNow := time.Now()
	s1Raw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: shorterNow.Add(5 * time.Second).UnixNano()})
	s2Raw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: shorterNow.Add(8 * time.Second).UnixNano()})
	_ = store.CommitKV("/r/conc2/_lockable", s1Raw, "data", 1)
	var s2Mu sync.Mutex
	s2Done := false
	peer.prepareFn = func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
		s2Mu.Lock()
		if !s2Done && strings.HasPrefix(req.Key, "/r/conc2/_lockable@") {
			s2Done = true
			_ = store.CommitKV("/r/conc2/_lockable", s2Raw, "data", 2)
		}
		s2Mu.Unlock()
		return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
	}
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath: "/r/conc2/_lockable", DurationMs: 25_000,
	}); err != nil || !resp.GetSuccess() {
		t.Fatalf("expected concurrent shorter-expiry RenewLock retry to succeed, got resp=%+v err=%v", resp, err)
	}
	if _, _, ver, _, _ := store.GetKVEntry("/r/conc2/_lockable"); ver != 3 {
		t.Fatalf("expected retried renewal to commit v3, got %d", ver)
	}
}

func TestUserAPI_ReleaseLock_FallsBackToQuorumMajorityOnMinorityFault(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	agentID, _ := store.GetAgentID()
	outerPath := "/rel/outer/_lockable"
	innerPath := outerPath + "/inner/_lockable"
	lockRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(20 * time.Second).UnixNano()})
	_ = store.CommitKV(outerPath, lockRaw, "data", 1)
	_ = store.CommitKV(innerPath, lockRaw, "data", 1)

	healthy := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
		},
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			outerPath: {Key: outerPath, Value: lockRaw, Type: "data", Version: 1},
			innerPath: {Key: innerPath, Value: lockRaw, Type: "data", Version: 1},
		},
	}
	blackholed := &blockingReadPeer{
		mockPeer: mockPeer{
			agentID: "peer-2",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		},
	}
	_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:1"})
	_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:2"})
	api.cell.SetPeers([]paxos.PeerClient{healthy, blackholed})

	// Check preferMajority deterministically: once QuorumAll fails on a minority
	// fault, releaseSingleLock returns preferMajority=true for outer segments.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	preferMaj, relResp, err := api.releaseSingleLock(ctx, innerPath, agentID, false)
	if err != nil || relResp != nil || !preferMaj {
		t.Fatalf("expected inner releaseSingleLock to fall back and return preferMajority=true, got preferMaj=%v resp=%+v err=%v", preferMaj, relResp, err)
	}
	preferMaj2, relResp2, err2 := api.releaseSingleLock(ctx, outerPath, agentID, preferMaj)
	if err2 != nil || relResp2 != nil || !preferMaj2 {
		t.Fatalf("expected outer releaseSingleLock with preferMajority=true to succeed, got preferMaj=%v resp=%+v err=%v", preferMaj2, relResp2, err2)
	}
	for _, p := range []string{outerPath, innerPath} {
		if got, _, _, del, _ := store.GetKVEntry(p); !del || len(got) != 0 {
			t.Fatalf("expected lock %s cleared, got val=%q del=%v", p, got, del)
		}
	}
	// Verify foreign takeover or concurrent renewal during QuorumAll fallback
	// returns success without deleting the new lease.
	takeoverPath := "/rel/takeover/_lockable"
	selfOld, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(20 * time.Second).UnixNano()})
	otherNew, _ := json.Marshal(LockData{AgentID: "other-holder", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
	_ = store.CommitKV(takeoverPath, selfOld, "data", 1)
	healthy.mu.Lock()
	healthy.kvEntries[takeoverPath] = &paxosv1.GetKVEntryResponse{Key: takeoverPath, Value: selfOld, Type: "data", Version: 1}
	healthy.mu.Unlock()
	var tkOnce sync.Once
	healthy.prepareFn = func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
		if strings.HasPrefix(req.Key, takeoverPath+"@") {
			tkOnce.Do(func() {
				_ = store.CommitKV(takeoverPath, otherNew, "data", 2)
				healthy.mu.Lock()
				healthy.kvEntries[takeoverPath] = &paxosv1.GetKVEntryResponse{Key: takeoverPath, Value: otherNew, Type: "data", Version: 2}
				healthy.mu.Unlock()
			})
		}
		return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
	}
	tkCtx, tkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer tkCancel()
	if tkResp, tkErr := api.ReleaseLock(tkCtx, &paxosv1.ReleaseLockRequest{KeyPath: takeoverPath}); tkErr != nil || !tkResp.GetSuccess() {
		t.Fatalf("expected foreign takeover during ReleaseLock fallback to succeed cleanly, got resp=%+v err=%v", tkResp, tkErr)
	}
	if got, _, ver, _, _ := store.GetKVEntry(takeoverPath); ver != 2 || !bytes.Equal(got, otherNew) {
		t.Fatalf("expected foreign holder lease untouched, got ver=%d val=%q", ver, got)
	}
}

func TestUserAPI_PreSideEffectLockBoundsAndCorruptLockData(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	var syncCalls int32
	peer := &mockPeer{
		agentID:   "peer-1",
		kvEntries: make(map[string]*paxosv1.GetKVEntryResponse),
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			atomic.AddInt32(&syncCalls, 1)
			return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
		},
	}
	api.cell.SetPeers([]paxos.PeerClient{peer})

	// Read with invalid key fails before SyncWithPeers.
	if _, err := api.Read(context.Background(), "relative", paxosv1.ReadQuorum_READ_QUORUM_LOCAL); err == nil {
		t.Fatalf("expected Read(relative) to fail")
	}
	if _, err := api.Read(context.Background(), "/bad/\x1b[31mred", paxosv1.ReadQuorum_READ_QUORUM_MAJORITY); err == nil {
		t.Fatalf("expected Read(ANSI) to fail")
	}
	if got := atomic.LoadInt32(&syncCalls); got != 0 {
		t.Fatalf("expected zero SyncWithPeers calls on invalid Read keys, got %d", got)
	}

	// AcquireLock rejects invalid/traversal keys before touching outer _lockable segment.
	for _, badPath := range []string{"/pre/_lockable/../escape", "relative", "/bad/\u202e/_lockable"} {
		resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
			KeyPath:    badPath,
			DurationMs: 10_000,
		})
		if err != nil || resp.GetSuccess() {
			t.Fatalf("AcquireLock(%q) = (resp=%+v, err=%v), want Success=false", badPath, resp, err)
		}
	}
	if val, _, ver, _, _ := store.GetKVEntry("/pre/_lockable"); ver != 0 || len(val) != 0 {
		t.Fatalf("AcquireLock mutated /pre/_lockable before rejecting '..', ver=%d val=%q", ver, val)
	}

	// DurationMs > 24h rejected by AcquireLock and RenewLock.
	overMaxMs := int64(24*time.Hour/time.Millisecond) + 1
	if resp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
		KeyPath:    "/dur/_lockable/k",
		DurationMs: overMaxMs,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("AcquireLock(over max) = (%+v, %v), want Success=false", resp, err)
	}
	if resp, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
		KeyPath:    "/dur/_lockable/k",
		DurationMs: overMaxMs,
	}); err != nil || resp.GetSuccess() {
		t.Fatalf("RenewLock(over max) = (%+v, %v), want Success=false", resp, err)
	}

	// Corrupt/unknown-field/trailing-token/far-future LockData fails closed across all lock ops.
	farFuture := time.Now().Add(48 * time.Hour).UnixNano()
	goodExp := time.Now().Add(time.Minute).UnixNano()
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"unknown", fmt.Sprintf(`{"agent_id":"other","expires_at":%d,"extra":true}`, goodExp)},
		{"trailing", fmt.Sprintf(`{"agent_id":"other","expires_at":%d}{}`, goodExp)},
		{"far_future", fmt.Sprintf(`{"agent_id":"other","expires_at":%d}`, farFuture)},
		{"garbage", `{not-json`},
	} {
		lockPath := "/corrupt/" + tc.name + "/_lockable"
		if err := store.CommitKV(lockPath, []byte(tc.raw), "data", 1); err != nil {
			t.Fatalf("CommitKV(%s): %v", lockPath, err)
		}
		peer.mu.Lock()
		peer.kvEntries[lockPath] = &paxosv1.GetKVEntryResponse{
			Key: lockPath, Value: []byte(tc.raw), Type: "data", Version: 1,
		}
		peer.mu.Unlock()
		if acq, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
			KeyPath: lockPath + "/x", DurationMs: 5_000,
		}); err != nil || acq.GetSuccess() {
			t.Fatalf("AcquireLock(%s) unexpectedly succeeded: resp=%+v err=%v", tc.name, acq, err)
		}
		if rel, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{
			KeyPath: lockPath + "/x",
		}); err != nil || rel.GetSuccess() {
			t.Fatalf("ReleaseLock(%s) unexpectedly succeeded: resp=%+v err=%v", tc.name, rel, err)
		}
		if ren, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
			KeyPath: lockPath + "/x", DurationMs: 5_000,
		}); err != nil || ren.GetSuccess() {
			t.Fatalf("RenewLock(%s) unexpectedly succeeded: resp=%+v err=%v", tc.name, ren, err)
		}
		if err := api.CheckLocks(context.Background(), lockPath+"/x"); err == nil {
			t.Fatalf("CheckLocks(%s) unexpectedly succeeded", tc.name)
		}
		if got, _, ver, _, _ := store.GetKVEntry(lockPath); ver != 1 || string(got) != tc.raw {
			t.Fatalf("corrupt lock %s mutated: ver=%d val=%q", tc.name, ver, got)
		}
	}
}

func TestUserAPI_CompareAndWriteRejectsLockRecordKeys(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	var syncCalls int32
	peer := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			atomic.AddInt32(&syncCalls, 1)
			return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
		},
	}
	api.cell.SetPeers([]paxos.PeerClient{peer})

	for _, lk := range []string{"/_lockable", "/a/_lockable", "/a/_lockable/b/_lockable"} {
		resp, err := api.CompareAndWrite(context.Background(), lk, nil, []byte("evil"), paxos.QuorumMajority)
		if err != nil || resp.GetSuccess() {
			t.Fatalf("CompareAndWrite(%q) = (%+v, %v), want Success=false", lk, resp, err)
		}
	}
	if got := atomic.LoadInt32(&syncCalls); got != 0 {
		t.Fatalf("expected zero SyncWithPeers calls for rejected lock-record CAS, got %d", got)
	}
	if _, _, ver, _, _ := store.GetKVEntry("/a/_lockable"); ver != 0 {
		t.Fatalf("expected /a/_lockable untouched, got ver=%d", ver)
	}

	// Trailing-slash child path beneath an active foreign lock must be refused.
	foreignRaw, _ := json.Marshal(LockData{AgentID: "other-agent", ExpiresAt: time.Now().Add(time.Minute).UnixNano()})
	if err := store.CommitKV("/a/_lockable", foreignRaw, "data", 1); err != nil {
		t.Fatalf("CommitKV foreign lock: %v", err)
	}
	if resp, err := api.CompareAndWrite(context.Background(), "/a/_lockable/", nil, []byte("bypass"), paxos.QuorumMajority); err != nil || resp.GetSuccess() {
		t.Fatalf("expected trailing-slash CompareAndWrite beneath foreign lock to fail, got (%+v, %v)", resp, err)
	}

	// Internal lock lifecycle still succeeds on root /_lockable and nested lock keys.
	for _, keyPath := range []string{"/_lockable/item", "/nest/_lockable/sub/_lockable/item"} {
		if acq, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
			KeyPath: keyPath, DurationMs: 30_000,
		}); err != nil || !acq.GetSuccess() {
			t.Fatalf("AcquireLock(%q) failed: (%+v, %v)", keyPath, acq, err)
		}
		if ren, err := api.RenewLock(context.Background(), &paxosv1.RenewLockRequest{
			KeyPath: keyPath, DurationMs: 60_000,
		}); err != nil || !ren.GetSuccess() {
			t.Fatalf("RenewLock(%q) failed: (%+v, %v)", keyPath, ren, err)
		}
		if rel, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{
			KeyPath: keyPath,
		}); err != nil || !rel.GetSuccess() {
			t.Fatalf("ReleaseLock(%q) failed: (%+v, %v)", keyPath, rel, err)
		}
	}
}

func TestUserAPI_ReadAuthenticatesAndIgnoresMismatchedKeyOrType(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()
	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID: %v", err)
	}
	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	cell := paxos.NewCell(agentID, store, ident, paxos.NewAcceptor(agentID, ident, store), nil, "127.0.0.1:50051", "http://127.0.0.1:8080")
	api := New(cell)

	if err := store.CommitKV("/read/target", []byte("good"), "data", 1); err != nil {
		t.Fatalf("CommitKV: %v", err)
	}

	var sawValidSig atomic.Bool
	cases := []struct {
		name string
		key  string
		resp *paxosv1.GetKVEntryResponse
	}{
		{"cross_key", "/read/target", &paxosv1.GetKVEntryResponse{Key: "/other/key", Value: []byte("good"), Type: "data", Version: 1}},
		{"empty_key_v1", "/read/target", &paxosv1.GetKVEntryResponse{Key: "", Value: []byte("good"), Type: "data", Version: 1}},
		{"wrong_type_membership_on_data", "/read/target", &paxosv1.GetKVEntryResponse{Key: "/read/target", Value: []byte("good"), Type: "membership", Version: 1}},
		{"empty_type_v1", "/read/target", &paxosv1.GetKVEntryResponse{Key: "/read/target", Value: []byte("good"), Type: "", Version: 1}},
		{"v0_non_empty_type_on_absent", "/absent/k", &paxosv1.GetKVEntryResponse{Key: "/absent/k", Value: nil, Type: "membership", Version: 0}},
		{"v0_non_empty_value_on_absent", "/absent/k", &paxosv1.GetKVEntryResponse{Key: "/absent/k", Value: []byte("phantom"), Type: "", Version: 0}},
		{"wrong_type_data_on_peers", constants.PeersKey, &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: []byte(`{}`), Type: "data", Version: 1}},
	}
	if err := store.CommitKV(constants.PeersKey, []byte(`{}`), "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}
	// Test each mismatch in a 2-node cluster (majority=2, self=1) so a single
	// peer bypassing the filter would falsely satisfy quorum.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := &mockPeer{
				agentID: "peer-1",
				getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
					if verified, signerID, _, vErr := identity.VerifyAuthenticatedSender(req); vErr == nil && verified && signerID == agentID {
						sawValidSig.Store(true)
					}
					return tc.resp, nil
				},
			}
			api.cell.SetPeers([]paxos.PeerClient{peer})
			if resp, err := api.Read(context.Background(), tc.key, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY); err == nil {
				t.Fatalf("expected READ_QUORUM_MAJORITY(%s) to reject mismatched response, got %+v", tc.name, resp)
			}
		})
	}
	if !sawValidSig.Load() {
		t.Fatalf("expected UserAPI.Read to sign outgoing GetKVEntryRequest with agent identity %s", agentID)
	}
}

func TestUserAPI_SingleKeyOperationsSkipUnrelatedHotKeys(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	peersRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"peer-1": {ShortName: "P1", GRPCAddr: "127.0.0.1:44001"},
	})
	var mu sync.Mutex
	var getKeys []string
	var hotFetches atomic.Int32
	peer := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{
				AgentId: "peer-1",
				Keys: map[string]uint64{
					constants.PeersKey: 1,
					"/target/k":        1,
					"/hot/1":           99,
					"/hot/2":           100,
				},
			}, nil
		},
		getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
			mu.Lock()
			getKeys = append(getKeys, req.Key)
			mu.Unlock()
			if strings.HasPrefix(req.Key, "/hot/") {
				hotFetches.Add(1)
			}
			if req.Key == constants.PeersKey {
				return &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: peersRaw, Type: "membership", Version: 1}, nil
			}
			return &paxosv1.GetKVEntryResponse{Key: req.Key, Value: []byte("v1"), Type: "data", Version: 1}, nil
		},
	}
	api.cell.SetPeers([]paxos.PeerClient{peer})

	if resp, err := api.Read(context.Background(), "/target/k", paxosv1.ReadQuorum_READ_QUORUM_MAJORITY); err != nil || string(resp.GetValue()) != "v1" {
		t.Fatalf("Read(/target/k) failed: resp=%+v err=%v", resp, err)
	}
	if hotFetches.Load() != 0 {
		t.Fatalf("expected Read(/target/k) to skip unrelated hot keys, got %d fetches", hotFetches.Load())
	}
	mu.Lock()
	readOrder := append([]string(nil), getKeys...)
	getKeys = nil
	mu.Unlock()
	if len(readOrder) == 0 || readOrder[0] != constants.PeersKey {
		t.Fatalf("expected Read to catch up %s first, got %v", constants.PeersKey, readOrder)
	}

	casResp, err := api.CompareAndWrite(context.Background(), "/target/k", []byte("v1"), []byte("v2"), paxos.QuorumMajority)
	if err != nil || !casResp.GetSuccess() || casResp.GetVersion() != 2 {
		t.Fatalf("CompareAndWrite(/target/k) failed: resp=%+v err=%v", casResp, err)
	}
	if hotFetches.Load() != 0 {
		t.Fatalf("expected CompareAndWrite(/target/k) to skip unrelated hot keys, got %d fetches", hotFetches.Load())
	}

	// ReadPrefix keeps full-store SyncWithPeers.
	if _, err := api.ReadPrefix(context.Background(), "/target/"); err != nil {
		t.Fatalf("ReadPrefix failed: %v", err)
	}
	if hotFetches.Load() == 0 {
		t.Fatalf("expected ReadPrefix to perform full sync including /hot/* keys")
	}
	_ = store
}

func TestUserAPI_OpportunisticQuorumAllFallsBackImmediatelyOnOfflinePeer(t *testing.T) {
	api, store, cleanup := setupTest(t)
	defer cleanup()

	agentID, _ := store.GetAgentID()
	lockPath := "/fast/_lockable"
	lockRaw, _ := json.Marshal(LockData{AgentID: agentID, ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
	if err := store.CommitKV(lockPath, lockRaw, "data", 1); err != nil {
		t.Fatalf("CommitKV lock: %v", err)
	}
	healthy := &mockPeer{
		agentID: "peer-1",
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
		},
		kvEntries: map[string]*paxosv1.GetKVEntryResponse{
			lockPath: {Key: lockPath, Value: lockRaw, Type: "data", Version: 1},
		},
	}
	var prepMu sync.Mutex
	preparesBySlot := make(map[string]int)
	offline := &mockPeer{
		agentID: "peer-2",
		err:     errors.New("transient failure"),
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return nil, errors.New("transient failure")
		},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			prepMu.Lock()
			preparesBySlot[req.Key]++
			prepMu.Unlock()
			return nil, errors.New("transient failure")
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return nil, errors.New("transient failure")
		},
	}
	_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:44101"})
	_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:44102"})
	api.cell.SetPeers([]paxos.PeerClient{healthy, offline})

	start := time.Now()
	relResp, err := api.ReleaseLock(context.Background(), &paxosv1.ReleaseLockRequest{KeyPath: lockPath})
	elapsed := time.Since(start)
	if err != nil || !relResp.GetSuccess() {
		t.Fatalf("ReleaseLock with fast-failing minority failed: resp=%+v err=%v", relResp, err)
	}
	if elapsed >= 1200*time.Millisecond {
		t.Fatalf("expected ReleaseLock to fall back without 1500ms QuorumAll retry spin, took %v", elapsed)
	}
	// Expect at most 5 Prepares on lockPath@2: 2 readLockValue ReadRepairs,
	// 1 QuorumAll ProposeSlot (no upfront ReadRepair in compareAndWriteOnce),
	// and 1 QuorumMajority ReadRepair+ProposeSlot.
	prepMu.Lock()
	relSlotPreps := preparesBySlot[lockPath+"@2"]
	prepMu.Unlock()
	if relSlotPreps > 5 {
		t.Fatalf("expected single-shot QuorumAll attempt without retry spin on %s@2, got %d prepares", lockPath, relSlotPreps)
	}
	if val, _, _, del, _ := store.GetKVEntry(lockPath); !del || len(val) != 0 {
		t.Fatalf("expected %s cleared, got val=%q del=%v", lockPath, val, del)
	}

	// AcquireLock rollback also falls back immediately on fast-failing minority.
	rbOuter := "/rb/_lockable"
	rbInner := rbOuter + "/inner/_lockable"
	foreignRaw, _ := json.Marshal(LockData{AgentID: "other-agent", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
	if err := store.CommitKV(rbInner, foreignRaw, "data", 1); err != nil {
		t.Fatalf("CommitKV rbInner: %v", err)
	}
	healthy.mu.Lock()
	healthy.kvEntries[rbInner] = &paxosv1.GetKVEntryResponse{Key: rbInner, Value: foreignRaw, Type: "data", Version: 1}
	healthy.mu.Unlock()

	prepMu.Lock()
	clear(preparesBySlot)
	prepMu.Unlock()
	rbStart := time.Now()
	acqResp, err := api.AcquireLock(context.Background(), &paxosv1.AcquireLockRequest{
		KeyPath:    rbInner + "/leaf",
		DurationMs: 15_000,
	})
	rbElapsed := time.Since(rbStart)
	if err != nil || acqResp.GetSuccess() {
		t.Fatalf("expected nested AcquireLock to fail on contended inner lock, got resp=%+v err=%v", acqResp, err)
	}
	if rbElapsed >= 1400*time.Millisecond {
		t.Fatalf("expected AcquireLock rollback to fall back without 1500ms QuorumAll spin, took %v", rbElapsed)
	}
	prepMu.Lock()
	rbSlotPreps := preparesBySlot[rbOuter+"@2"]
	prepMu.Unlock()
	if rbSlotPreps > 6 {
		t.Fatalf("expected single-shot QuorumAll rollback without retry spin on %s@2, got %d prepares", rbOuter, rbSlotPreps)
	}
	if val, _, _, _, _ := store.GetKVEntry(rbOuter); len(val) != 0 {
		t.Fatalf("expected rolled-back outer lock %s cleared, got %q", rbOuter, val)
	}
}

func TestUserAPI_CompareAndWriteOnce_ResolveSlotAndLockNormalization(t *testing.T) {
	t.Run("resolve-slot-won-true", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		healthy := &mockPeer{agentID: "peer-1"}
		var offlineAccepts atomic.Int32
		offline := &mockPeer{
			agentID: "peer-2",
			err:     errors.New("transient failure"),
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				// Succeed in Phase 1 so ProposeSlot reaches Phase 2 and becomes uncertain.
				return &paxosv1.PromiseResponse{AgentId: "peer-2", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				offlineAccepts.Add(1)
				return nil, errors.New("lost phase 2")
			},
		}
		_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:44201"})
		_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:44202"})
		api.cell.SetPeers([]paxos.PeerClient{healthy, offline})

		resp, err := api.compareAndWriteOnce(context.Background(), "/once/won", nil, []byte("mine"), paxos.QuorumAll, false)
		if err != nil || !resp.GetSuccess() || resp.GetVersion() != 1 {
			t.Fatalf("expected ResolveSlot(QuorumMajority) to report win, got resp=%+v err=%v", resp, err)
		}
		// 1 Accept from ProposeSlot(QuorumAll) + 1 fan-out Accept from ResolveSlot(QuorumMajority).
		if got := offlineAccepts.Load(); got < 1 || got > 2 {
			t.Fatalf("expected 1-2 Phase 2 Accept attempts on offline peer, got %d", got)
		}
	})

	t.Run("resolve-slot-won-false-no-extra-sync", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var syncCalls atomic.Int32
		stolenVal := append([]byte("\x00synod-slot-v1:other-op\x00"), []byte("stolen")...)
		healthy := &mockPeer{
			agentID: "peer-1",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				syncCalls.Add(1)
				return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
			},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.Key == "/once/lose@1" && req.ProposalId.Number >= 2 {
					return &paxosv1.PromiseResponse{
						AgentId:              "peer-1",
						Promised:             true,
						HighestPromisedId:    &paxosv1.ProposalID{Number: req.ProposalId.Number, AgentId: "other"},
						HighestAcceptedId:    &paxosv1.ProposalID{Number: req.ProposalId.Number, AgentId: "other"},
						HighestAcceptedValue: stolenVal,
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		offline := &mockPeer{
			agentID: "peer-2",
			err:     errors.New("transient failure"),
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.ProposalId.Number >= 2 {
					return nil, errors.New("offline during resolve")
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-2", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				return nil, errors.New("lost phase 2")
			},
		}
		_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:44203"})
		_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:44204"})
		api.cell.SetPeers([]paxos.PeerClient{healthy, offline})

		resp, err := api.compareAndWriteOnce(context.Background(), "/once/lose", nil, []byte("mine"), paxos.QuorumAll, false)
		if err != nil || resp.GetSuccess() || !strings.Contains(resp.GetMessage(), "old value mismatch") {
			t.Fatalf("expected ResolveSlot loss to report old value mismatch, got resp=%+v err=%v", resp, err)
		}
		if got := syncCalls.Load(); got != 0 {
			t.Fatalf("expected 0 redundant SyncKeysQuorum calls after ResolveSlot loss, got %d", got)
		}
	})

	t.Run("resolve-slot-error-and-canceled-ctx", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		var healthyPrepares atomic.Int32
		healthy := &mockPeer{
			agentID: "peer-1",
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if healthyPrepares.Add(1) >= 2 {
					return nil, errors.New("peer-1 died during resolve")
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-1", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		offline := &mockPeer{
			agentID: "peer-2",
			err:     errors.New("offline"),
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if req.ProposalId.Number >= 2 {
					return nil, errors.New("offline during resolve")
				}
				return &paxosv1.PromiseResponse{AgentId: "peer-2", Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				return nil, errors.New("lost phase 2")
			},
		}
		_ = store.AddMember("peer-1", state.PeerInfo{ShortName: "P1", GRPCAddr: "127.0.0.1:44205"})
		_ = store.AddMember("peer-2", state.PeerInfo{ShortName: "P2", GRPCAddr: "127.0.0.1:44206"})
		api.cell.SetPeers([]paxos.PeerClient{healthy, offline})

		resp, err := api.compareAndWriteOnce(context.Background(), "/once/rerr", nil, []byte("mine"), paxos.QuorumAll, false)
		if err != nil || resp.GetSuccess() || !strings.Contains(resp.GetMessage(), "Phase 1") {
			t.Fatalf("expected ResolveSlot failure surfaced, got resp=%+v err=%v", resp, err)
		}

		// Canceled context exits before calling ResolveSlot.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		before := healthyPrepares.Load()
		cResp, cErr := api.compareAndWriteOnce(canceledCtx, "/once/canceled", nil, []byte("mine"), paxos.QuorumAll, false)
		if cErr != nil || cResp.GetSuccess() || !strings.Contains(cResp.GetMessage(), context.Canceled.Error()) {
			t.Fatalf("expected canceled ctx to fail cleanly, got resp=%+v err=%v", cResp, cErr)
		}
		if healthyPrepares.Load() != before {
			t.Fatalf("expected canceled ctx to skip ResolveSlot/Prepare")
		}
	})

	t.Run("lock-normalization-and-mismatch-checks-before-sync", func(t *testing.T) {
		api, store, cleanup := setupTest(t)
		defer cleanup()

		foreignRaw, _ := json.Marshal(LockData{AgentID: "other-agent", ExpiresAt: time.Now().Add(time.Minute).UnixNano()})
		_ = store.CommitKV("/norm/_lockable", foreignRaw, "data", 1)
		_ = store.CommitKV("/norm/_lockable/item", []byte("cur"), "data", 1)

		var syncCalls atomic.Int32
		peer := &mockPeer{
			agentID: "peer-1",
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				syncCalls.Add(1)
				return &paxosv1.SyncResponse{AgentId: "peer-1"}, nil
			},
			kvEntries: map[string]*paxosv1.GetKVEntryResponse{
				"/norm/_lockable": {Key: "/norm/_lockable", Value: foreignRaw, Type: "data", Version: 1},
			},
		}
		api.cell.SetPeers([]paxos.PeerClient{peer})
		api.cell.SetLockChecker(func(ctx context.Context, key string) error {
			return api.CheckLocks(ctx, key)
		})

		// Matching oldValue: Cell.ProposeSlot returns ErrWriteRefusedByLockPolicy,
		// normalized to "lock check failed: ...".
		matchResp, err := api.compareAndWriteOnce(context.Background(), "/norm/_lockable/item", []byte("cur"), []byte("new"), paxos.QuorumMajority, false)
		if err != nil || matchResp.GetSuccess() || !strings.Contains(matchResp.GetMessage(), "lock check failed") || !strings.Contains(matchResp.GetMessage(), paxos.ErrWriteRefusedByLockPolicy.Error()) {
			t.Fatalf("expected normalized lock check error on matching path, got resp=%+v err=%v", matchResp, err)
		}

		// Mismatched oldValue: CheckLocks must run BEFORE SyncKeysQuorum/ReadRepair.
		beforeSync := syncCalls.Load()
		misResp, err := api.compareAndWriteOnce(context.Background(), "/norm/_lockable/item", []byte("stale"), []byte("new"), paxos.QuorumMajority, false)
		if err != nil || misResp.GetSuccess() || !strings.Contains(misResp.GetMessage(), "lock check failed") {
			t.Fatalf("expected lock check error on mismatch branch, got resp=%+v err=%v", misResp, err)
		}
		// Only CheckLocks's readLockValue should sync (1 Sync on /norm/_lockable),
		// never an extra SyncKeysQuorum on /norm/_lockable/item.
		if got := syncCalls.Load() - beforeSync; got > 1 {
			t.Fatalf("expected CheckLocks to reject before mismatch SyncKeysQuorum, got %d sync calls", got)
		}
	})
}
