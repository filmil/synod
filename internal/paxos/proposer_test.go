// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

type mockPeer struct {
	agentID     string
	prepareResp *paxosv1.PromiseResponse
	acceptResp  *paxosv1.AcceptedResponse
	err         error
	mu          sync.Mutex
	calls       []string
}

func (m *mockPeer) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "Prepare")
	if m.err != nil {
		return nil, m.err
	}
	if m.prepareResp != nil {
		return m.prepareResp, nil
	}
	return &paxosv1.PromiseResponse{Promised: true, AgentId: m.agentID}, nil
}

func (m *mockPeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "Accept")
	if m.err != nil {
		return nil, m.err
	}
	if m.acceptResp != nil {
		return m.acceptResp, nil
	}
	return &paxosv1.AcceptedResponse{Accepted: true, AgentId: m.agentID}, nil
}

func (m *mockPeer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	return nil, nil
}

func (m *mockPeer) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	return nil, nil
}

func (m *mockPeer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	return nil, nil
}

func (m *mockPeer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &paxosv1.PingResponse{
		AgentId:  m.agentID,
		Nonce:    req.Nonce,
		HostPort: "localhost:1234",
		HttpUrl:  "http://localhost:1234",
	}, nil
}

func (m *mockPeer) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	return &paxosv1.GetPeerEndpointsResponse{
		Endpoints: make(map[string]*paxosv1.EndpointInfo),
	}, nil
}
func (m *mockPeer) AgentID() string {
	return m.agentID
}

func (m *mockPeer) Close() error {
	return nil
}

func TestProposer_Success(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "proposer-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "proposer-agent"
	acceptor := NewAcceptor(agentID, nil, store)

	// Setup 2 mock peers to make a total of 3 agents (quorum = 2)
	peers := []PeerClient{
		&mockPeer{
			agentID:     "peer-1",
			prepareResp: &paxosv1.PromiseResponse{Promised: true, AgentId: "peer-1"},
			acceptResp:  &paxosv1.AcceptedResponse{Accepted: true, AgentId: "peer-1"},
		},
		&mockPeer{
			agentID:     "peer-2",
			prepareResp: &paxosv1.PromiseResponse{Promised: true, AgentId: "peer-2"},
			acceptResp:  &paxosv1.AcceptedResponse{Accepted: true, AgentId: "peer-2"},
		},
	}

	p := NewProposer(agentID, nil, peers, acceptor)
	ctx := context.Background()

	_, err = p.Propose(ctx, "/test/key", []byte("consensus-value"), QuorumMajority)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}
}

func TestProposer_NoQuorum(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "proposer-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)
	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "proposer-agent"
	acceptor := NewAcceptor(agentID, nil, store)

	// Peers return failure or no promise
	peers := []PeerClient{
		&mockPeer{
			agentID:     "peer-1",
			prepareResp: &paxosv1.PromiseResponse{Promised: false, AgentId: "peer-1"},
		},
		&mockPeer{
			agentID:     "peer-2",
			prepareResp: &paxosv1.PromiseResponse{Promised: false, AgentId: "peer-2"},
		},
	}

	p := NewProposer(agentID, nil, peers, acceptor)
	ctx := context.Background()

	_, err = p.Propose(ctx, "/test/key", []byte("val"), QuorumMajority)
	if err == nil {
		t.Fatalf("Expected Propose to fail due to lack of quorum")
	}
}

func TestProposer_FastForwardNextNum(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "proposer-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)
	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "proposer-agent"
	acceptor := NewAcceptor(agentID, nil, store)

	// Peers reject with a higher Promised ID
	peers := []PeerClient{
		&mockPeer{
			agentID: "peer-1",
			prepareResp: &paxosv1.PromiseResponse{
				Promised: false,
				AgentId:  "peer-1",
				HighestPromisedId: &paxosv1.ProposalID{
					Number:  42,
					AgentId: "other-agent",
				},
			},
		},
		&mockPeer{
			agentID: "peer-2",
			prepareResp: &paxosv1.PromiseResponse{
				Promised: false,
				AgentId:  "peer-2",
				HighestPromisedId: &paxosv1.ProposalID{
					Number:  15,
					AgentId: "another-agent",
				},
			},
		},
	}

	p := NewProposer(agentID, nil, peers, acceptor)
	ctx := context.Background()

	// Initial nextNum is 1
	if p.nextNum != 1 {
		t.Fatalf("Expected initial nextNum to be 1, got %d", p.nextNum)
	}

	_, err = p.Propose(ctx, "/test/key", []byte("val"), QuorumMajority)

	// Phase 1 should fail because peer-1 rejected and quorum is 2
	if err == nil {
		t.Fatalf("Expected Propose to fail due to lack of quorum")
	}

	// But nextNum should be fast-forwarded to 43 (highest Promised ID seen + 1)
	if p.nextNum != 43 {
		t.Fatalf("Expected nextNum to fast-forward to 43, got %d", p.nextNum)
	}
}

func TestProposer_SetPeersPreservesNextNum(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)
	p := NewProposer("proposer-agent", nil, nil, acceptor)
	p.fastForwardNextNum(41, "test")
	if p.nextNum != 42 {
		t.Fatalf("expected nextNum=42, got %d", p.nextNum)
	}

	callerSlice := []PeerClient{&mockPeer{agentID: "peer-1"}}
	p.SetPeers(callerSlice)
	// Mutating the caller's slice must not alias Proposer's internal peer slice.
	callerSlice[0] = nil
	if p.nextNum != 42 {
		t.Fatalf("SetPeers reset nextNum to %d, want 42", p.nextNum)
	}
	if len(p.peers) != 1 || p.peers[0] == nil {
		t.Fatalf("SetPeers aliased caller slice: %+v", p.peers)
	}

	// Verify concurrent SetPeers + Propose works cleanly (also safe under -race).
	peer := &mockPeer{agentID: "peer-1"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10; i++ {
			p.SetPeers([]PeerClient{peer})
		}
	}()
	if _, err := p.Propose(context.Background(), "/setpeers/k", []byte("v"), QuorumMajority); err != nil {
		<-done
		t.Fatalf("Propose during SetPeers failed: %v", err)
	}
	<-done
	if p.nextNum <= 42 {
		t.Fatalf("expected nextNum to advance past 42, got %d", p.nextNum)
	}
}

type blackholePeer struct {
	mockPeer
}

func (b *blackholePeer) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (b *blackholePeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestProposer_BlackholedMinorityPeerDoesNotStallQuorum(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)
	peers := []PeerClient{
		&mockPeer{agentID: "healthy-1"},
		&blackholePeer{mockPeer: mockPeer{agentID: "blackhole-2"}},
	}
	p := NewProposer("proposer-agent", nil, peers, acceptor)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := p.Propose(ctx, "/bh/key", []byte("alive"), QuorumMajority); err != nil {
		t.Fatalf("Propose stalled/failed with blackholed minority peer: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Propose waited too long for blackholed minority peer: %v", elapsed)
	}
}

type slowAcceptPeer struct {
	mockPeer
	accepted chan struct{}
}

func (s *slowAcceptPeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	select {
	case <-time.After(120 * time.Millisecond):
		close(s.accepted)
		return &paxosv1.AcceptedResponse{Accepted: true, AgentId: s.agentID}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestProposer_SlowHealthyPeerStillReceivesAccept(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	slow := &slowAcceptPeer{
		mockPeer: mockPeer{agentID: "slow-2"},
		accepted: make(chan struct{}),
	}
	acceptor := NewAcceptor("proposer-agent", nil, store)
	p := NewProposer("proposer-agent", nil, []PeerClient{&mockPeer{agentID: "fast-1"}, slow}, acceptor)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := p.Propose(ctx, "/slow/key", []byte("replicated"), QuorumMajority); err != nil {
		t.Fatalf("Propose failed: %v", err)
	}
	select {
	case <-slow.accepted:
	case <-time.After(time.Second):
		t.Fatalf("slow healthy peer Accept was cancelled instead of completing asynchronously")
	}
}

func TestProposer_QuorumAllBlackholeBounded(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)
	p := NewProposer("proposer-agent", nil, []PeerClient{&blackholePeer{mockPeer: mockPeer{agentID: "bh-1"}}}, acceptor)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := p.Propose(ctx, "/bh/all", []byte("v"), QuorumAll); err == nil {
		t.Fatalf("expected QuorumAll with blackholed peer to fail")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("QuorumAll failed to respect shorter ctx deadline: %v", elapsed)
	}
}

func TestProposer_EarlyUnreachableQuorumExits(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)
	bh := &blackholePeer{mockPeer: mockPeer{agentID: "bh-1"}}

	// Phase 1 early exit: QuorumAll with one immediate error + one blackholed peer.
	p1 := NewProposer("proposer-agent", nil, []PeerClient{&mockPeer{agentID: "fail-1", err: context.Canceled}, bh}, acceptor)
	start := time.Now()
	if _, err := p1.Propose(context.Background(), "/early/p1", []byte("v"), QuorumAll); err == nil {
		t.Fatalf("expected Phase 1 failure")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("sendPrepare waited instead of exiting on unreachable quorum: %v", elapsed)
	}

	// Phase 2 early exit: QuorumAll with one immediate Accept rejection + one blackholed peer.
	p2 := NewProposer("proposer-agent", nil, []PeerClient{
		&mockPeer{agentID: "rej-1", acceptResp: &paxosv1.AcceptedResponse{AgentId: "rej-1", Accepted: false}},
		bh,
	}, acceptor)
	// sendPrepare blocks on bh in QuorumAll, so exercise sendAccept directly.
	start = time.Now()
	accepts, _, _ := p2.sendAccept(context.Background(), p2.peers, "/early/p2", &paxosv1.ProposalID{Number: 1, AgentId: "proposer-agent"}, []byte("v"), "n1", 3)
	if len(accepts) >= 3 {
		t.Fatalf("expected Phase 2 not to reach quorum, got %d", len(accepts))
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("sendAccept waited instead of exiting on unreachable quorum: %v", elapsed)
	}

	// Pre-loop unreachable quorum: local acceptor already rejects under QuorumAll,
	// so neither sendPrepare nor sendAccept should dispatch RPCs to bh.
	if err := store.SetPromisedID("/early/preloop", &paxosv1.ProposalID{Number: 99, AgentId: "high"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	countedBH := &hookPeer{
		mockPeer: mockPeer{agentID: "bh-counted"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			t.Errorf("sendPrepare unexpectedly called peer when quorum was already unreachable")
			<-ctx.Done()
			return nil, ctx.Err()
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			t.Errorf("sendAccept unexpectedly called peer when quorum was already unreachable")
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	p3 := NewProposer("proposer-agent", nil, []PeerClient{countedBH}, acceptor)
	if _, err := p3.Propose(context.Background(), "/early/preloop", []byte("v"), QuorumAll); err == nil {
		t.Fatalf("expected pre-loop Phase 1 rejection")
	}
	if acc, _, _ := p3.sendAccept(context.Background(), p3.peers, "/early/preloop", &paxosv1.ProposalID{Number: 1, AgentId: "proposer-agent"}, []byte("v"), "n2", 2); len(acc) != 0 {
		t.Fatalf("expected 0 accepts on pre-loop rejection, got %d", len(acc))
	}
}

func TestProposer_ResolveSlot_UndecidedAndPreemptionRetry(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)

	// 1. Undecided slot (highestID == nil across quorum) returns (false, nil, nil).
	pUndecided := NewProposer("proposer-agent", nil, []PeerClient{&mockPeer{agentID: "p1"}}, acceptor)
	decided, val, err := pUndecided.resolveSlot(context.Background(), "/res/empty", QuorumMajority)
	if err != nil || decided || val != nil {
		t.Fatalf("expected undecided slot (false, nil, nil), got decided=%v val=%q err=%v", decided, val, err)
	}

	// 2. Phase 1 rejection triggers jittered fast-forward retry (asserting proposal number > 4)
	// and selects the highest accepted ballot across differing promises.
	prepCalls := 0
	var secondPropNum uint64
	retriedPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			prepCalls++
			if prepCalls == 1 {
				return &paxosv1.PromiseResponse{
					AgentId:           "p1",
					Promised:          false,
					HighestPromisedId: &paxosv1.ProposalID{Number: 4, AgentId: "other"},
				}, nil
			}
			secondPropNum = req.ProposalId.Number
			return &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 4, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-win", []byte("repaired")),
			}, nil
		},
	}
	offline := &mockPeer{agentID: "p2", err: context.Canceled}
	pRetry := NewProposer("proposer-agent", nil, []PeerClient{retriedPeer, offline}, acceptor)
	decided, val, err = pRetry.resolveSlot(context.Background(), "/res/retry", QuorumMajority)
	if err != nil || !decided || prepCalls < 2 || secondPropNum <= 4 {
		t.Fatalf("expected fast-forwarded resolveSlot retry (>4), got decided=%v prepCalls=%d secondPropNum=%d err=%v", decided, prepCalls, secondPropNum, err)
	}
	if _, payload := unwrapSlotValue(val); string(payload) != "repaired" {
		t.Fatalf("expected repaired payload \"repaired\", got %q", payload)
	}

	// 3. HighestAcceptedId selection across multiple differing accepted promises.
	if err := store.SetAcceptedValue("/res/pick", &paxosv1.ProposalID{Number: 2, AgentId: "a"}, wrapSlotValue("op-low", []byte("low"))); err != nil {
		t.Fatalf("SetAcceptedValue: %v", err)
	}
	highPeer := &mockPeer{
		agentID: "p1",
		prepareResp: &paxosv1.PromiseResponse{
			AgentId:              "p1",
			Promised:             true,
			HighestAcceptedId:    &paxosv1.ProposalID{Number: 6, AgentId: "z"},
			HighestAcceptedValue: wrapSlotValue("op-high", []byte("high")),
		},
	}
	pPick := NewProposer("proposer-agent", nil, []PeerClient{highPeer, offline}, acceptor)
	if decided, got, err := pPick.resolveSlot(context.Background(), "/res/pick", QuorumMajority); err != nil || !decided {
		t.Fatalf("resolveSlot pick failed: decided=%v err=%v", decided, err)
	} else if _, payload := unwrapSlotValue(got); string(payload) != "high" {
		t.Fatalf("expected highest ballot payload \"high\", got %q", payload)
	}

	// 4. Phase 2 rejection triggers jittered retry and succeeds on attempt 2.
	accCalls := 0
	p2Retry := &hookPeer{
		mockPeer: mockPeer{
			agentID: "p1",
			prepareResp: &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-2", []byte("v2")),
			},
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			accCalls++
			if accCalls == 1 {
				return &paxosv1.AcceptedResponse{
					AgentId:           "p1",
					Accepted:          false,
					HighestPromisedId: &paxosv1.ProposalID{Number: 7, AgentId: "other"},
				}, nil
			}
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pAccRetry := NewProposer("proposer-agent", nil, []PeerClient{p2Retry, offline}, acceptor)
	if decided, got, err := pAccRetry.resolveSlot(context.Background(), "/res/acc-retry", QuorumMajority); err != nil || !decided || accCalls != 2 {
		t.Fatalf("expected Phase 2 rejection retry to succeed on attempt 2, got decided=%v accCalls=%d err=%v", decided, accCalls, err)
	} else if _, payload := unwrapSlotValue(got); string(payload) != "v2" {
		t.Fatalf("expected \"v2\", got %q", payload)
	}

	// 5. Exhausting maxAttempts (3) on persistent Phase 1 rejections returns error.
	exhaustCalls := 0
	alwaysReject := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			exhaustCalls++
			return &paxosv1.PromiseResponse{
				AgentId:           "p1",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	pExhaust := NewProposer("proposer-agent", nil, []PeerClient{alwaysReject, offline}, acceptor)
	if _, _, err := pExhaust.resolveSlot(context.Background(), "/res/exhaust", QuorumMajority); err == nil || exhaustCalls != 3 {
		t.Fatalf("expected 3 attempts before failing, got calls=%d err=%v", exhaustCalls, err)
	}

	// 6. Unreachable quorum (offline peer fails before rejectOne finishes under QuorumAll) fails immediately without retrying.
	var unreachMu sync.Mutex
	unreachCalls := 0
	rejectOne := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			unreachMu.Lock()
			unreachCalls++
			unreachMu.Unlock()
			time.Sleep(25 * time.Millisecond)
			return &paxosv1.PromiseResponse{
				AgentId:           "p1",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	pUnreach := NewProposer("proposer-agent", nil, []PeerClient{rejectOne, offline}, acceptor)
	_, _, err = pUnreach.resolveSlot(context.Background(), "/res/unreach", QuorumAll)
	unreachMu.Lock()
	gotUnreachCalls := unreachCalls
	unreachMu.Unlock()
	if err == nil || gotUnreachCalls > 1 {
		t.Fatalf("expected immediate failure (<=1 call) when QuorumAll is unreachable, got calls=%d err=%v", gotUnreachCalls, err)
	}

	// 7. Zero-rejection failure fails in 1 attempt.
	noRej := NewProposer("proposer-agent", nil, []PeerClient{offline, &mockPeer{agentID: "p3", err: context.Canceled}}, acceptor)
	if _, _, err := noRej.resolveSlot(context.Background(), "/res/norej", QuorumMajority); err == nil {
		t.Fatalf("expected error on zero-rejection Phase 1 failure")
	}

	// 8. Context cancellation during sleepJitter returns ctx.Err().
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancelling := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			time.AfterFunc(3*time.Millisecond, cancel)
			return &paxosv1.PromiseResponse{
				AgentId:           "p1",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	pCancel := NewProposer("proposer-agent", nil, []PeerClient{cancelling}, acceptor)
	if _, _, err := pCancel.resolveSlot(ctxCancel, "/res/cancel", QuorumMajority); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled during jitter sleep, got %v", err)
	}
	if _, _, err := pCancel.resolveSlot(ctxCancel, "/res/cancel-pre", QuorumMajority); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on pre-cancelled context, got %v", err)
	}
}
