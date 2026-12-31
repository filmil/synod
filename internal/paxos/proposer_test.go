// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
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
	if pr, _, _ := p3.sendPrepare(context.Background(), p3.peers, "/early/preloop", &paxosv1.ProposalID{Number: 1, AgentId: "proposer-agent"}, "n2", 2); len(pr) != 0 {
		t.Fatalf("expected 0 promises on pre-loop rejection, got %d", len(pr))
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

	// 5. Exhausting maxResolveSlotAttempts (6) on persistent Phase 1 rejections wraps ErrResolveSlotContention.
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
	if _, _, err := pExhaust.resolveSlot(context.Background(), "/res/exhaust", QuorumMajority); err == nil || exhaustCalls != maxResolveSlotAttempts {
		t.Fatalf("expected %d attempts before failing, got calls=%d err=%v", maxResolveSlotAttempts, exhaustCalls, err)
	} else if !errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("expected Phase 1 contention exhaustion to wrap ErrResolveSlotContention, got %v", err)
	}

	// 5b. Exhausting maxResolveSlotAttempts (6) on persistent Phase 2 rejections wraps ErrResolveSlotContention.
	p2ExhaustCalls := 0
	alwaysRejectAccept := &hookPeer{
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
			p2ExhaustCalls++
			return &paxosv1.AcceptedResponse{
				AgentId:           "p1",
				Accepted:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	p2Exhaust := NewProposer("proposer-agent", nil, []PeerClient{alwaysRejectAccept, offline}, acceptor)
	if _, _, err := p2Exhaust.resolveSlot(context.Background(), "/res/exhaust-p2", QuorumMajority); err == nil || p2ExhaustCalls != maxResolveSlotAttempts {
		t.Fatalf("expected %d Phase 2 attempts before failing, got calls=%d err=%v", maxResolveSlotAttempts, p2ExhaustCalls, err)
	} else if !errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("expected Phase 2 contention exhaustion to wrap ErrResolveSlotContention, got %v", err)
	}

	// 5c. Exponential jitter bounds and cap for resolveSlotBackoff.
	bounds := []struct {
		attempt int
		lo, hi  time.Duration
	}{
		{-1, 12 * time.Millisecond, 38 * time.Millisecond},
		{0, 12 * time.Millisecond, 38 * time.Millisecond},
		{1, 25 * time.Millisecond, 75 * time.Millisecond},
		{4, 200 * time.Millisecond, 600 * time.Millisecond},
		{7, 200 * time.Millisecond, 600 * time.Millisecond},
	}
	for _, b := range bounds {
		for i := 0; i < 20; i++ {
			d := resolveSlotBackoff(b.attempt)
			if d < b.lo || d > b.hi {
				t.Fatalf("resolveSlotBackoff(%d) = %v, want in [%v, %v]", b.attempt, d, b.lo, b.hi)
			}
		}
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
	if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("unreachable quorum must not wrap ErrResolveSlotContention, got %v", err)
	}

	// 6b. Reverse ordering (fast rejection before offline peer errors under QuorumAll) fails in 1 attempt without ErrResolveSlotContention.
	var revMu sync.Mutex
	revCalls := 0
	revRejDone := make(chan struct{})
	var revRejOnce sync.Once
	fastReject := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			revMu.Lock()
			revCalls++
			revMu.Unlock()
			revRejOnce.Do(func() { close(revRejDone) })
			return &paxosv1.PromiseResponse{
				AgentId:           "p1",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	slowOffline := &hookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			select {
			case <-revRejDone:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, errors.New("offline")
		},
	}
	pRev := NewProposer("proposer-agent", nil, []PeerClient{fastReject, slowOffline}, acceptor)
	_, _, err = pRev.resolveSlot(context.Background(), "/res/unreach-rev", QuorumAll)
	revMu.Lock()
	gotRevCalls := revCalls
	revMu.Unlock()
	if err == nil || gotRevCalls != 1 {
		t.Fatalf("expected 1 attempt on reverse-ordered QuorumAll partition, got calls=%d err=%v", gotRevCalls, err)
	} else if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("reverse-ordered QuorumAll partition must not wrap ErrResolveSlotContention, got %v", err)
	}

	// 6c. Partial partition in Phase 1 (5-node QuorumMajority: self promises, p1 rejects, p2/p3 error fast, p4 blackholes)
	// exits early without waiting for p4 and without wrapping ErrResolveSlotContention.
	var partCalls int
	var partMu sync.Mutex
	partReject := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			partMu.Lock()
			partCalls++
			partMu.Unlock()
			return &paxosv1.PromiseResponse{
				AgentId:           "p1",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	fastErr1 := &hookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return nil, errors.New("connection reset")
		},
	}
	fastErr2 := &hookPeer{
		mockPeer: mockPeer{agentID: "p3"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return nil, errors.New("connection reset")
		},
	}
	blackholePeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p4"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	pPart := NewProposer("proposer-agent", nil, []PeerClient{partReject, fastErr1, fastErr2, blackholePeer}, acceptor)
	partCtx, partCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _, err = pPart.resolveSlot(partCtx, "/res/unreach-part", QuorumMajority)
	partCancel()
	partMu.Lock()
	gotPartCalls := partCalls
	partMu.Unlock()
	if err == nil || gotPartCalls != 1 {
		t.Fatalf("expected 1 attempt on partial Phase 1 partition, got calls=%d err=%v", gotPartCalls, err)
	}
	if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("partial Phase 1 partition must not wrap ErrResolveSlotContention, got %v", err)
	}

	// 6d. Phase 2 unreachable quorum under QuorumAll (1 accept rejection + 1 offline peer) fails in 1 attempt without ErrResolveSlotContention.
	var p2UnreachMu sync.Mutex
	p2UnreachCalls := 0
	p2RejDone := make(chan struct{})
	var p2RejOnce sync.Once
	p2RejectOnce := &hookPeer{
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
			p2UnreachMu.Lock()
			p2UnreachCalls++
			p2UnreachMu.Unlock()
			p2RejOnce.Do(func() { close(p2RejDone) })
			return &paxosv1.AcceptedResponse{
				AgentId:           "p1",
				Accepted:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
			}, nil
		},
	}
	p2AllOffline := &hookPeer{
		mockPeer: mockPeer{
			agentID: "p2",
			prepareResp: &paxosv1.PromiseResponse{
				AgentId:  "p2",
				Promised: true,
			},
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			select {
			case <-p2RejDone:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, errors.New("offline in phase 2")
		},
	}
	p2Unreach := NewProposer("proposer-agent", nil, []PeerClient{p2RejectOnce, p2AllOffline}, acceptor)
	_, _, err = p2Unreach.resolveSlot(context.Background(), "/res/unreach-p2", QuorumAll)
	p2UnreachMu.Lock()
	gotP2UnreachCalls := p2UnreachCalls
	p2UnreachMu.Unlock()
	if err == nil || gotP2UnreachCalls != 1 {
		t.Fatalf("expected 1 attempt on unreachable Phase 2 QuorumAll, got calls=%d err=%v", gotP2UnreachCalls, err)
	} else if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("unreachable Phase 2 QuorumAll must not wrap ErrResolveSlotContention, got %v", err)
	}

	// 6e. Phase 2 partial partition under QuorumMajority (local rejects Accept, peer1 errors fast, peer2 blackholes) exits without ErrResolveSlotContention.
	var p2PartCalls int
	var p2PartMu sync.Mutex
	p2Bumped := make(chan struct{})
	var p2BumpedOnce sync.Once
	p2BumpSelf := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if err := store.SetPromisedID(req.Key, &paxosv1.ProposalID{Number: req.ProposalId.Number + 50, AgentId: "other"}); err != nil {
				return nil, err
			}
			p2BumpedOnce.Do(func() { close(p2Bumped) })
			return &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-1", []byte("v1")),
			}, nil
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			p2PartMu.Lock()
			p2PartCalls++
			p2PartMu.Unlock()
			return nil, errors.New("connection reset in phase 2")
		},
	}
	p2BH := &hookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			select {
			case <-p2Bumped:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &paxosv1.PromiseResponse{
				AgentId:              "p2",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-1", []byte("v1")),
			}, nil
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	p2Part := NewProposer("proposer-agent", nil, []PeerClient{p2BumpSelf, p2BH}, acceptor)
	p2PartCtx, p2PartCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _, err = p2Part.resolveSlot(p2PartCtx, "/res/unreach-p2-part", QuorumMajority)
	p2PartCancel()
	p2PartMu.Lock()
	gotP2PartCalls := p2PartCalls
	p2PartMu.Unlock()
	if err == nil || gotP2PartCalls != 1 {
		t.Fatalf("expected 1 attempt on partial Phase 2 partition, got calls=%d err=%v", gotP2PartCalls, err)
	}
	if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("partial Phase 2 partition must not wrap ErrResolveSlotContention, got %v", err)
	}

	// 7. Zero-rejection failure fails in 1 attempt and does not wrap ErrResolveSlotContention.
	noRej := NewProposer("proposer-agent", nil, []PeerClient{offline, &mockPeer{agentID: "p3", err: context.Canceled}}, acceptor)
	if _, _, err := noRej.resolveSlot(context.Background(), "/res/norej", QuorumMajority); err == nil {
		t.Fatalf("expected error on zero-rejection Phase 1 failure")
	} else if errors.Is(err, ErrResolveSlotContention) {
		t.Fatalf("zero-rejection failure must not wrap ErrResolveSlotContention, got %v", err)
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

	// 9. Local acceptor promisedID fast-forwards nextNum before attempt 0 (and is skipped when selfExcluded).
	if err := store.SetPromisedID("/res/ff", &paxosv1.ProposalID{Number: 9, AgentId: "other"}); err != nil {
		t.Fatalf("SetPromisedID /res/ff: %v", err)
	}
	var ffMu sync.Mutex
	var ffFirst uint64
	ffPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			ffMu.Lock()
			if ffFirst == 0 {
				ffFirst = req.ProposalId.Number
			}
			ffMu.Unlock()
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pFF := NewProposer("proposer-agent", nil, []PeerClient{ffPeer}, acceptor)
	// Reset nextNum after construction to isolate per-slot promisedID fast-forward
	// from store-wide MaxAcceptorProposalNumber seeding populated by earlier subtests.
	pFF.nextNum = 1
	if _, _, err := pFF.resolveSlot(context.Background(), "/res/ff", QuorumMajority); err != nil {
		t.Fatalf("resolveSlot /res/ff failed: %v", err)
	}
	ffMu.Lock()
	gotFF := ffFirst
	ffMu.Unlock()
	if gotFF != 10 {
		t.Fatalf("expected first Prepare ProposalId.Number == 10 from local promisedID=9, got %d", gotFF)
	}

	var exMu sync.Mutex
	var exFirst uint64
	exPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			exMu.Lock()
			if exFirst == 0 {
				exFirst = req.ProposalId.Number
			}
			exMu.Unlock()
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pEx := NewProposer("proposer-agent", nil, []PeerClient{exPeer}, acceptor)
	pEx.nextNum = 1
	pEx.setSelfExcluded(true)
	pEx.SetElectorate([]PeerClient{exPeer}, 1)
	if _, _, err := pEx.resolveSlot(context.Background(), "/res/ff", QuorumMajority); err != nil {
		t.Fatalf("resolveSlot selfExcluded failed: %v", err)
	}
	exMu.Lock()
	gotEx := exFirst
	exMu.Unlock()
	if gotEx != 1 {
		t.Fatalf("expected selfExcluded Proposer to skip local promisedID fast-forward and send 1, got %d", gotEx)
	}

	// 10. Reachable contention retries under QuorumAll (all healthy, slow peer replies after fast rejection).
	var qaMu sync.Mutex
	qaCalls := 0
	qaFastRej := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			qaMu.Lock()
			qaCalls++
			n := qaCalls
			qaMu.Unlock()
			if n == 1 {
				return &paxosv1.PromiseResponse{
					AgentId:           "p1",
					Promised:          false,
					HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
				}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	qaSlowHealthy := &hookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			time.Sleep(15 * time.Millisecond)
			return &paxosv1.PromiseResponse{AgentId: "p2", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pQA := NewProposer("proposer-agent", nil, []PeerClient{qaFastRej, qaSlowHealthy}, acceptor)
	if _, _, err := pQA.resolveSlot(context.Background(), "/res/qa-retry", QuorumAll); err != nil {
		t.Fatalf("expected QuorumAll contention retry to succeed after waiting for slow healthy peer, got err=%v", err)
	}
	qaMu.Lock()
	gotQACalls := qaCalls
	qaMu.Unlock()
	if gotQACalls < 2 {
		t.Fatalf("expected QuorumAll contention retry to execute >=2 attempts, got %d", gotQACalls)
	}

	// 11. Reachable contention retries on even-sized 4-node QuorumMajority (required=3, 2 fast rejections + 1 slow healthy peer).
	var evMu sync.Mutex
	evCalls := [2]int{}
	makeEvenRej := func(idx int, id string) *hookPeer {
		return &hookPeer{
			mockPeer: mockPeer{agentID: id},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				evMu.Lock()
				evCalls[idx]++
				n := evCalls[idx]
				evMu.Unlock()
				if n == 1 {
					return &paxosv1.PromiseResponse{
						AgentId:           id,
						Promised:          false,
						HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"},
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: id, Promised: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
	}
	evSlow := &hookPeer{
		mockPeer: mockPeer{agentID: "p3"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			time.Sleep(15 * time.Millisecond)
			return &paxosv1.PromiseResponse{AgentId: "p3", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pEven := NewProposer("proposer-agent", nil, []PeerClient{makeEvenRej(0, "p1"), makeEvenRej(1, "p2"), evSlow}, acceptor)
	if _, _, err := pEven.resolveSlot(context.Background(), "/res/even-retry", QuorumMajority); err != nil {
		t.Fatalf("expected 4-node QuorumMajority contention retry to succeed, got %v", err)
	}
	evMu.Lock()
	c0, c1 := evCalls[0], evCalls[1]
	evMu.Unlock()
	if c0 < 2 || c1 < 2 {
		t.Fatalf("expected 4-node QuorumMajority contention retry to run >=2 attempts, got calls=[%d,%d]", c0, c1)
	}

	// 12. Phase 2 reachable contention with 1 fast-error offline peer (self rejects Accept after concurrent bump, p1 replies slowly after 15ms).
	var p2rMu sync.Mutex
	p2rAccCalls := 0
	p2rPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			p2rMu.Lock()
			first := p2rAccCalls == 0
			p2rMu.Unlock()
			if first {
				if err := store.SetPromisedID(req.Key, &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "other"}); err != nil {
					return nil, err
				}
			}
			return &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-1", []byte("repaired-p2")),
			}, nil
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			p2rMu.Lock()
			p2rAccCalls++
			n := p2rAccCalls
			p2rMu.Unlock()
			if n == 1 {
				time.Sleep(15 * time.Millisecond)
			}
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	p2rOffline := &mockPeer{agentID: "p2", err: errors.New("offline")}
	p2r := NewProposer("proposer-agent", nil, []PeerClient{p2rPeer, p2rOffline}, acceptor)
	if decided, got, err := p2r.resolveSlot(context.Background(), "/res/p2-slow-reach", QuorumMajority); err != nil || !decided {
		t.Fatalf("expected Phase 2 contention retry with 1 offline peer to succeed, got decided=%v err=%v", decided, err)
	} else if _, payload := unwrapSlotValue(got); string(payload) != "repaired-p2" {
		t.Fatalf("expected repaired-p2, got %q", payload)
	}
	p2rMu.Lock()
	gotP2R := p2rAccCalls
	p2rMu.Unlock()
	if gotP2R < 2 {
		t.Fatalf("expected >=2 Phase 2 attempts after waiting for slow peer, got %d", gotP2R)
	}
}

func TestProposer_SameSlotSerializationAndLocalFastForward(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("proposer-agent", nil, store)

	// 1. Propose fast-forwards ProposalId.Number past local promisedID (skipped when selfExcluded).
	if err := store.SetPromisedID("/ser/ff", &paxosv1.ProposalID{Number: 11, AgentId: "other"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	var ffMu sync.Mutex
	var ffNum uint64
	ffPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			ffMu.Lock()
			if ffNum == 0 {
				ffNum = req.ProposalId.Number
			}
			ffMu.Unlock()
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pFF := NewProposer("proposer-agent", nil, []PeerClient{ffPeer}, acceptor)
	if _, err := pFF.Propose(context.Background(), "/ser/ff", []byte("v"), QuorumMajority); err != nil {
		t.Fatalf("Propose /ser/ff failed: %v", err)
	}
	ffMu.Lock()
	gotFF := ffNum
	ffMu.Unlock()
	if gotFF != 12 {
		t.Fatalf("expected Propose to fast-forward past local promisedID=11 to 12, got %d", gotFF)
	}

	var exMu sync.Mutex
	var exNum uint64
	exPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			exMu.Lock()
			if exNum == 0 {
				exNum = req.ProposalId.Number
			}
			exMu.Unlock()
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pEx := NewProposer("proposer-agent", nil, []PeerClient{exPeer}, acceptor)
	// Reset nextNum after construction to isolate the per-slot !selfExcluded guard
	// from store-wide MaxAcceptorProposalNumber seeding.
	pEx.nextNum = 1
	pEx.setSelfExcluded(true)
	pEx.SetElectorate([]PeerClient{exPeer}, 1)
	if _, err := pEx.Propose(context.Background(), "/ser/ff", []byte("v"), QuorumMajority); err != nil {
		t.Fatalf("Propose selfExcluded failed: %v", err)
	}
	exMu.Lock()
	gotEx := exNum
	exMu.Unlock()
	if gotEx != 1 {
		t.Fatalf("expected selfExcluded Propose to skip local fast-forward and send 1, got %d", gotEx)
	}

	// 2. Concurrent Propose and resolveSlot on the same slot serialize without overlap;
	// distinct slots execute concurrently; canceled waiter cleans up slotLocks.
	var (
		inflightMu    sync.Mutex
		sameActive    int
		maxSameActive int
	)
	enteredA := make(chan struct{}, 4)
	releaseA := make(chan struct{})
	var releaseAOnce sync.Once
	enteredB := make(chan struct{}, 1)
	serPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == "/ser/same" {
				inflightMu.Lock()
				sameActive++
				if sameActive > maxSameActive {
					maxSameActive = sameActive
				}
				inflightMu.Unlock()
				select {
				case enteredA <- struct{}{}:
				default:
				}
				select {
				case <-releaseA:
				case <-ctx.Done():
					inflightMu.Lock()
					sameActive--
					inflightMu.Unlock()
					return nil, ctx.Err()
				}
				inflightMu.Lock()
				sameActive--
				inflightMu.Unlock()
			}
			if req.Key == "/ser/other" {
				select {
				case enteredB <- struct{}{}:
				default:
				}
			}
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestPromisedId: req.ProposalId}, nil
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	pSer := NewProposer("proposer-agent", nil, []PeerClient{serPeer}, acceptor)
	errCh := make(chan error, 3)

	go func() {
		_, err := pSer.Propose(context.Background(), "/ser/same", []byte("one"), QuorumMajority)
		errCh <- err
	}()
	<-enteredA

	// Distinct key must proceed immediately while /ser/same is held.
	otherDone := make(chan error, 1)
	go func() {
		_, err := pSer.Propose(context.Background(), "/ser/other", []byte("two"), QuorumMajority)
		otherDone <- err
	}()
	select {
	case <-enteredB:
	case <-time.After(2 * time.Second):
		releaseAOnce.Do(func() { close(releaseA) })
		t.Fatalf("distinct key /ser/other was blocked by /ser/same lock")
	}
	if err := <-otherDone; err != nil {
		releaseAOnce.Do(func() { close(releaseA) })
		t.Fatalf("Propose /ser/other failed: %v", err)
	}

	// Pre-canceled context returns context.Canceled immediately without leaking slotLocks.
	preCanceled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	if _, err := pSer.acquireSlot(preCanceled, "/ser/same"); !errors.Is(err, context.Canceled) {
		releaseAOnce.Do(func() { close(releaseA) })
		t.Fatalf("expected context.Canceled for pre-canceled acquireSlot, got %v", err)
	}

	// Timed-out waiter on /ser/same exits promptly with context.DeadlineExceeded.
	cancelCtx, cancelWait := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelWait()
	if _, _, err := pSer.resolveSlot(cancelCtx, "/ser/same", QuorumMajority); !errors.Is(err, context.DeadlineExceeded) {
		releaseAOnce.Do(func() { close(releaseA) })
		t.Fatalf("expected DeadlineExceeded waiting on busy slot, got %v", err)
	}

	// Concurrent Propose and resolveSlot on /ser/same wait cleanly until holder finishes.
	go func() {
		_, err := pSer.Propose(context.Background(), "/ser/same", []byte("one-b"), QuorumMajority)
		errCh <- err
	}()
	go func() {
		_, _, err := pSer.resolveSlot(context.Background(), "/ser/same", QuorumMajority)
		errCh <- err
	}()
	waitDeadline := time.Now().Add(2 * time.Second)
	for {
		pSer.slotMu.Lock()
		refs := 0
		if e := pSer.slotLocks["/ser/same"]; e != nil {
			refs = e.refs
		}
		pSer.slotMu.Unlock()
		if refs >= 3 {
			break
		}
		if time.Now().After(waitDeadline) {
			releaseAOnce.Do(func() { close(releaseA) })
			t.Fatalf("timed out waiting for concurrent Propose and resolveSlot to queue on /ser/same (refs=%d)", refs)
		}
		time.Sleep(2 * time.Millisecond)
	}
	releaseAOnce.Do(func() { close(releaseA) })

	for i := 0; i < 3; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("serialized same-slot call %d failed: %v", i, err)
		}
	}
	inflightMu.Lock()
	gotMax := maxSameActive
	inflightMu.Unlock()
	if gotMax != 1 {
		t.Fatalf("same-slot Prepare overlapped: maxSameActive=%d, want 1", gotMax)
	}
	pSer.slotMu.Lock()
	remainingLocks := len(pSer.slotLocks)
	pSer.slotMu.Unlock()
	if remainingLocks != 0 {
		t.Fatalf("expected pSer.slotLocks to be empty after release, got %d", remainingLocks)
	}
}

func TestProposer_SeedsNextNumFromStoreAndPreemptionGrace(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	if err := store.SetPromisedID("/seed/k@1", &paxosv1.ProposalID{Number: 29, AgentId: "a"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	acceptor := NewAcceptor("self", nil, store)

	// NewProposer seeds nextNum strictly above persisted max (30).
	p := NewProposer("self", nil, []PeerClient{&mockPeer{agentID: "p1"}}, acceptor)
	if p.nextNum != 30 {
		t.Fatalf("expected seeded nextNum=30, got %d", p.nextNum)
	}

	// Phase 1 higher-ballot rejection exits on contentionReachGraceTimeout
	// (~500ms) instead of stalling for maxPaxosRoundTimeout (1500ms) on a blackhole.
	bhPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "bh"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	rejPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "rej"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return &paxosv1.PromiseResponse{
				AgentId:           "rej",
				Promised:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 50, AgentId: "other"},
			}, nil
		},
	}
	p.SetPeers([]PeerClient{rejPeer, bhPeer})

	p1Start := time.Now()
	p1Prom, p1Rej, _ := p.sendPrepareWithReachability(context.Background(), []PeerClient{rejPeer, bhPeer}, "/grace/p1@1", &paxosv1.ProposalID{Number: 30, AgentId: "self"}, "n1", 2, false)
	if elapsed := time.Since(p1Start); len(p1Prom) != 1 || len(p1Rej) != 1 || elapsed < 400*time.Millisecond || elapsed >= 1200*time.Millisecond {
		t.Fatalf("sendPrepareWithReachability remote preemption grace mismatch: prom=%d rej=%d elapsed=%v", len(p1Prom), len(p1Rej), elapsed)
	}

	// Pre-loop branch: local acceptor higher-ballot rejection starts grace timer too.
	if err := store.SetPromisedID("/grace/local@1", &paxosv1.ProposalID{Number: 90, AgentId: "other"}); err != nil {
		t.Fatalf("SetPromisedID /grace/local@1: %v", err)
	}
	locStart := time.Now()
	locProm, locRej, _ := p.sendPrepareWithReachability(context.Background(), []PeerClient{bhPeer}, "/grace/local@1", &paxosv1.ProposalID{Number: 31, AgentId: "self"}, "n2", 2, true)
	if elapsed := time.Since(locStart); len(locProm) != 0 || len(locRej) != 1 || elapsed < 400*time.Millisecond || elapsed >= 1200*time.Millisecond {
		t.Fatalf("sendPrepareWithReachability local preemption grace mismatch: prom=%d rej=%d elapsed=%v", len(locProm), len(locRej), elapsed)
	}

	// Negative case: rejection with HighestPromisedId <= id must NOT trigger grace timer.
	nonHigherRej := &hookPeer{
		mockPeer: mockPeer{agentID: "eq-rej"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return &paxosv1.PromiseResponse{
				AgentId:           "eq-rej",
				Promised:          false,
				HighestPromisedId: req.ProposalId,
			}, nil
		},
	}
	negCtx, negCancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer negCancel()
	negStart := time.Now()
	_, negRej, _ := p.sendPrepareWithReachability(negCtx, []PeerClient{nonHigherRej, bhPeer}, "/grace/neg@1", &paxosv1.ProposalID{Number: 95, AgentId: "self"}, "n3", 2, false)
	if elapsed := time.Since(negStart); len(negRej) != 1 || elapsed < 700*time.Millisecond {
		t.Fatalf("expected non-higher rejection not to trigger 500ms grace timer, got rej=%d elapsed=%v", len(negRej), elapsed)
	}
}

func TestProposer_DeferredSelfCountedInResolveSlotAndSendAcceptTracked(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acc := NewAcceptor("self", nil, store)
	p := NewProposer("self", nil, nil, acc)

	// 1. 3-node resolveSlot on a guarded _lockable slot: 1 peer rejects Phase 2,
	// 1 peer is offline. Deferred self must be counted as a live voter so
	// resolveSlot classifies this as ErrResolveSlotContention (not partition).
	var acceptCalls int
	rejPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return &paxosv1.PromiseResponse{
				AgentId:              "peer-1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "peer-1"},
				HighestAcceptedValue: wrapAuthorSlotValue("fresh", "peer-1", "op-1", []byte("v")),
				HighestPromisedId:    req.ProposalId,
			}, nil
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			acceptCalls++
			return &paxosv1.AcceptedResponse{
				AgentId:           "peer-1",
				Accepted:          false,
				HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: "peer-1"},
			}, nil
		},
	}
	offlinePeer := &mockPeer{agentID: "peer-2", err: errors.New("offline")}
	p.SetPeers([]PeerClient{rejPeer, offlinePeer})

	_, _, rErr := p.resolveSlot(context.Background(), "/defer/_lockable@1", QuorumMajority)
	if !errors.Is(rErr, ErrResolveSlotContention) {
		t.Fatalf("expected ErrResolveSlotContention with deferred self voter, got %v", rErr)
	}
	if acceptCalls < maxResolveSlotAttempts {
		t.Fatalf("expected %d resolveSlot retry attempts, got %d", maxResolveSlotAttempts, acceptCalls)
	}

	// 2. 5-node sendAcceptTracked on a guarded _lockable slot (required=3):
	// 2 peer rejections + 1 error + 1 slow peer. Counting deferred self gives
	// responded=3 >= required immediately without waiting for 500ms grace timer.
	makeRej := func(id string) PeerClient {
		return &hookPeer{
			mockPeer: mockPeer{agentID: id},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				return &paxosv1.AcceptedResponse{
					AgentId:           id,
					Accepted:          false,
					HighestPromisedId: &paxosv1.ProposalID{Number: req.ProposalId.Number + 1, AgentId: id},
				}, nil
			},
		}
	}
	slowPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "slow"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			select {
			case <-time.After(1 * time.Second):
				return &paxosv1.AcceptedResponse{AgentId: "slow", Accepted: false}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	errPeer := &mockPeer{agentID: "err", err: errors.New("down")}
	peers5 := []PeerClient{makeRej("r1"), makeRej("r2"), errPeer, slowPeer}
	p.SetPeers(peers5)

	start := time.Now()
	accepts, rejections, selfDeferred, _ := p.sendAcceptTracked(
		context.Background(),
		peers5,
		"/defer5/_lockable@1",
		&paxosv1.ProposalID{Number: 100, AgentId: "self"},
		wrapAuthorSlotValue("fresh", "self", "op-5", []byte("v")),
		"n-5",
		3,
		true,
	)
	if elapsed := time.Since(start); len(accepts) != 0 || len(rejections) != 2 || !selfDeferred || elapsed >= 300*time.Millisecond {
		t.Fatalf("sendAcceptTracked deferred self early-exit mismatch: accepts=%d rej=%d selfDeferred=%v elapsed=%v",
			len(accepts), len(rejections), selfDeferred, elapsed)
	}
}

func TestProposer_GuardedPrepareUsesCommittedElectorateSize(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acc := NewAcceptor("self", nil, store)
	p := NewProposer("self", nil, nil, acc)

	for _, slotKey := range []string{"/_internal/peers@2", "/locked/_lockable/k@1"} {
		t.Run(slotKey, func(t *testing.T) {
			// Electorate is 5, while only 3 peers are connected (4 voters total).
			// With 2 fast empty promises (self + p1), 1 fast orphan (p2), and 1 slow
			// empty promise (p3 at 100ms < syncStragglerGraceTimeout):
			// buggy total=4 sees 4-2=2 < 3 and exits early at 3 promises without
			// polling p3; fixed total=5 sees 5-2=3 >= 3 and waits for p3 so the
			// 4th promise yields 5-3=2 < 3 (a true Quorum Unchosen Certificate).
			emptyFast := func(id string) PeerClient {
				return &hookPeer{
					mockPeer: mockPeer{agentID: id},
					prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
						return &paxosv1.PromiseResponse{AgentId: id, Promised: true, HighestPromisedId: req.ProposalId}, nil
					},
				}
			}
			orphanPeer := &hookPeer{
				mockPeer: mockPeer{agentID: "p2-orphan"},
				prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
					return &paxosv1.PromiseResponse{
						AgentId:              "p2-orphan",
						Promised:             true,
						HighestPromisedId:    req.ProposalId,
						HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "p2-orphan"},
						HighestAcceptedValue: wrapAuthorSlotValue("fresh", "p2-orphan", "op-z", []byte("ZOMBIE")),
					}, nil
				},
			}
			var p3Returned atomic.Bool
			slowEmpty := &hookPeer{
				mockPeer: mockPeer{agentID: "p3-slow"},
				prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
					select {
					case <-time.After(40 * time.Millisecond):
						p3Returned.Store(true)
						return &paxosv1.PromiseResponse{AgentId: "p3-slow", Promised: true, HighestPromisedId: req.ProposalId}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			peers := []PeerClient{emptyFast("p1"), orphanPeer, slowEmpty}
			p.SetElectorate(peers, 5)
			proms, _, _ := p.sendPrepareWithReachability(context.Background(), peers, slotKey, &paxosv1.ProposalID{Number: 10, AgentId: "self"}, "n-el", 3, false)
			if len(proms) != 4 || !p3Returned.Load() {
				t.Fatalf("expected guarded Prepare to wait for 4th voter under 5-node electorate, got proms=%d p3Returned=%v", len(proms), p3Returned.Load())
			}
			if !hasUnchosenCertificate(proms, 5) {
				t.Fatalf("expected 5-node Quorum Unchosen Certificate after 4th empty promise")
			}

			// If the 4th voter times out before replying, only 3 promises exist (2 empty),
			// which must NOT form a 5-node Quorum Unchosen Certificate.
			timeoutPeer := &hookPeer{
				mockPeer: mockPeer{agentID: "p3-timeout"},
				prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			tPeers := []PeerClient{emptyFast("p1"), orphanPeer, timeoutPeer}
			p.SetElectorate(tPeers, 5)
			tProms, _, _ := p.sendPrepareWithReachability(context.Background(), tPeers, slotKey, &paxosv1.ProposalID{Number: 11, AgentId: "self"}, "n-to", 3, false)
			if len(tProms) != 3 || hasUnchosenCertificate(tProms, 5) {
				t.Fatalf("expected 4th-voter timeout to leave 3 promises without unchosen certificate, got len=%d", len(tProms))
			}

			// With selfExcluded=true and electorateSize=5, 4 connected peers still use
			// electorate total 5 (not 4).
			p.setSelfExcluded(true)
			exPeers := []PeerClient{emptyFast("p1"), emptyFast("p2"), orphanPeer, slowEmpty}
			p.SetElectorate(exPeers, 5)
			p3Returned.Store(false)
			exProms, _, _ := p.sendPrepareWithReachability(context.Background(), exPeers, slotKey, &paxosv1.ProposalID{Number: 12, AgentId: "self"}, "n-ex", 3, false)
			p.setSelfExcluded(false)
			if len(exProms) != 4 || !p3Returned.Load() || !hasUnchosenCertificate(exProms, 5) {
				t.Fatalf("expected selfExcluded guarded Prepare to poll 4th peer under total=5, got proms=%d p3Returned=%v", len(exProms), p3Returned.Load())
			}
		})
	}
}

func TestProposer_DeferredAcceptSelfGetsFreshRoundBudget(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	acceptor := NewAcceptor("self", nil, store)
	var observedRem atomic.Int64
	acceptor.SetValidator(func(ctx context.Context, req *paxosv1.AcceptRequest) error {
		dl, ok := ctx.Deadline()
		if !ok {
			return fmt.Errorf("missing deadline on deferred acceptSelf ctx")
		}
		observedRem.Store(int64(time.Until(dl)))
		select {
		case <-time.After(250 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	slowAcceptPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			select {
			case <-time.After(1250 * time.Millisecond):
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	offlinePeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return nil, errors.New("offline")
		},
	}
	p := NewProposer("self", nil, []PeerClient{slowAcceptPeer, offlinePeer}, acceptor)
	// Caller context has ample budget (5s); remote rpcCtx only has ~250ms left
	// when p1 accepts, so deferred acceptSelf must receive a fresh 1500ms budget.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	accepts, _, selfDeferred, _ := p.sendAcceptTracked(
		ctx,
		[]PeerClient{slowAcceptPeer, offlinePeer},
		"/res/_lockable@1",
		&paxosv1.ProposalID{Number: 1, AgentId: "self"},
		wrapAuthorSlotValue("fresh", "self", "op-1", []byte("{}")),
		"n-fresh",
		2,
		false,
	)
	if len(accepts) != 2 || selfDeferred {
		t.Fatalf("expected deferred acceptSelf to succeed with fresh round budget, got accepts=%d selfDeferred=%v rem=%v",
			len(accepts), selfDeferred, time.Duration(observedRem.Load()))
	}
	if rem := time.Duration(observedRem.Load()); rem < time.Second {
		t.Fatalf("expected deferred acceptSelf deadline >=1s, got %v", rem)
	}

	// When caller ctx itself is tight (550ms with 400ms peer delay and 300ms
	// validator), deferred acceptSelf must be entered with ~150ms left, inherit
	// caller ctx cancellation, and fail closed without accepting locally.
	observedRem.Store(0)
	tightPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			select {
			case <-time.After(400 * time.Millisecond):
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	tightCtx, tightCancel := context.WithTimeout(context.Background(), 550*time.Millisecond)
	defer tightCancel()
	accepts2, _, _, _ := p.sendAcceptTracked(
		tightCtx,
		[]PeerClient{tightPeer, offlinePeer},
		"/res/_lockable@2",
		&paxosv1.ProposalID{Number: 2, AgentId: "self"},
		wrapAuthorSlotValue("fresh", "self", "op-2", []byte("{}")),
		"n-tight",
		2,
		false,
	)
	rem2 := time.Duration(observedRem.Load())
	if rem2 <= 0 || rem2 > 250*time.Millisecond {
		t.Fatalf("expected tight caller ctx to reach deferred acceptSelf with (0, 250ms], got %v", rem2)
	}
	if len(accepts2) >= 2 {
		t.Fatalf("expected tight caller ctx to fail closed on deferred acceptSelf, got accepts=%d rem=%v",
			len(accepts2), rem2)
	}
	if _, aID, _, err := store.GetAcceptorState("/res/_lockable@2"); err != nil || aID != nil {
		t.Fatalf("expected local acceptor_state /res/_lockable@2 unaccepted on tight caller ctx, got aID=%+v err=%v", aID, err)
	}
}
