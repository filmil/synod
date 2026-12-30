// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

func TestCell_ProposeRemoval(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "cell-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "agent-1"
	acceptor := NewAcceptor(agentID, nil, store)

	// Pre-populate membership
	peerID := "peer-to-remove"
	peerInfo := state.PeerInfo{ShortName: "Peer"}
	peersMap := map[string]state.PeerInfo{
		agentID: {ShortName: "Self"},
		peerID:  peerInfo,
	}
	peersData, _ := json.Marshal(peersMap)
	if err := store.CommitKV(constants.PeersKey, peersData, "membership", 1); err != nil {
		t.Fatalf("failed to set initial peers: %v", err)
	}
	if err := store.AddMember(agentID, peersMap[agentID]); err != nil {
		t.Fatalf("failed to add self to membership: %v", err)
	}
	if err := store.AddMember(peerID, state.PeerInfo{ShortName: "Peer 1", GRPCAddr: "localhost:1234"}); err != nil {
		t.Fatalf("failed to add peer to membership: %v", err)
	}

	cell := NewCell(agentID, store, nil, acceptor, nil, "localhost:50051", "http://localhost:8080")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := cell.ProposeRemoval(ctx, peerID); err != nil {
		t.Fatalf("ProposeRemoval failed: %v", err)
	}

	// Verify peer is removed from DB
	members, err := store.GetMembers()
	if err != nil {
		t.Fatalf("Failed to get members: %v", err)
	}
	if _, ok := members[peerID]; ok {
		t.Errorf("Peer %s was not removed from DB", peerID)
	}

	// Verify /_internal/peers KV is updated
	val, _, _, _, err := store.GetKVEntry(constants.PeersKey)
	if err != nil {
		t.Fatalf("Failed to get KV entry: %v", err)
	}
	var updatedPeers map[string]state.PeerInfo
	json.Unmarshal(val, &updatedPeers)
	if _, ok := updatedPeers[peerID]; ok {
		t.Errorf("Peer %s was not removed from KV store", peerID)
	}
}

func TestCell_PingPeers(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "cell-ping-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "agent-1"
	acceptor := NewAcceptor(agentID, nil, store)

	// Pre-populate membership with a responsive and an unresponsive peer
	peer1ID := "responsive-peer"
	peer2ID := "unresponsive-peer"

	peersMap := map[string]state.PeerInfo{
		agentID: {ShortName: "Self"},
		peer1ID: {ShortName: "Peer1", GRPCAddr: "localhost:1111"},
		peer2ID: {ShortName: "Peer2", GRPCAddr: "localhost:2222"},
	}
	peersData, _ := json.Marshal(peersMap)
	store.CommitKV(constants.PeersKey, peersData, "membership", 1)
	store.AddMember(agentID, peersMap[agentID])
	store.AddMember(peer1ID, peersMap[peer1ID])
	store.AddMember(peer2ID, peersMap[peer2ID])

	peer1 := &mockPeer{
		agentID: peer1ID,
		// Ping success by default (err is nil)
	}
	peer2 := &mockPeer{
		agentID: peer2ID,
		err:     context.DeadlineExceeded, // Ping failure
	}

	factory := func(id, addr string) (PeerClient, error) {
		if id == peer1ID {
			return peer1, nil
		}
		if id == peer2ID {
			return peer2, nil
		}
		return nil, nil
	}

	cell := NewCell(agentID, store, nil, acceptor, factory, "localhost:50051", "http://localhost:8080")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cell.PingPeers(ctx)

	// After PingPeers, peer2ID should be proposed for removal.
	// We check if peer2ID is gone from the database.
	members, _ := store.GetMembers()
	if _, ok := members[peer2ID]; ok {
		t.Errorf("Unresponsive peer %s was not removed from DB", peer2ID)
	}
	if _, ok := members[peer1ID]; !ok {
		t.Errorf("Responsive peer %s was incorrectly removed from DB", peer1ID)
	}
}

func TestCell_Propose_LockCheckerError(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "cell-lock-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "agent-1"
	acceptor := NewAcceptor(agentID, nil, store)

	cell := NewCell(agentID, store, nil, acceptor, nil, "localhost:50051", "http://localhost:8080")

	// Set a lock checker that always returns an error
	mockErr := fmt.Errorf("mock lock error")
	callCount := 0
	cell.SetLockChecker(func(ctx context.Context, key string) error {
		callCount++
		return mockErr
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err = cell.Propose(ctx, "/test-key", []byte("test-value"), QuorumMajority)
	if err == nil {
		t.Fatalf("expected error from Propose due to lock checker, got nil")
	}

	expectedErrMsg := "write refused by lock policy"
	if !strings.Contains(err.Error(), expectedErrMsg) {
		t.Errorf("expected error containing %q, got: %v", expectedErrMsg, err)
	}

	if !errors.Is(err, mockErr) {
		t.Errorf("expected error to wrap mockErr, got: %v", err)
	}

	if callCount != 1 {
		t.Errorf("expected lock checker to be called exactly once, got %d. This indicates backoff.Permanent is not preventing retries.", callCount)
	}
}

func TestCell_SetSelfAddress(t *testing.T) {
	tmpDir := t.TempDir()

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "agent-1"
	acceptor := NewAcceptor(agentID, nil, store)

	cell := NewCell(agentID, store, nil, acceptor, nil, "initial-grpc", "initial-http")

	// Verify initial state
	if cell.selfGRPCAddr != "initial-grpc" {
		t.Errorf("expected initial grpc addr 'initial-grpc', got %q", cell.selfGRPCAddr)
	}
	if cell.selfHTTPURL != "initial-http" {
		t.Errorf("expected initial http url 'initial-http', got %q", cell.selfHTTPURL)
	}

	newGRPC := "new-grpc:50051"
	newHTTP := "http://new-http:8080"
	cell.SetSelfAddress(newGRPC, newHTTP)

	// Verify updated state
	if cell.selfGRPCAddr != newGRPC {
		t.Errorf("expected updated grpc addr %q, got %q", newGRPC, cell.selfGRPCAddr)
	}
	if cell.selfHTTPURL != newHTTP {
		t.Errorf("expected updated http url %q, got %q", newHTTP, cell.selfHTTPURL)
	}
}

type kvResponsePeer struct {
	mockPeer
	kvResp *paxosv1.GetKVEntryResponse
}

func (p *kvResponsePeer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	return p.kvResp, nil
}

func TestCell_CatchUpAppliesEmptyValueDeletion(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	if err := store.CommitKV("/foo/_lockable", []byte(`{"agent_id":"a"}`), "data", 1); err != nil {
		t.Fatalf("seed lock v1: %v", err)
	}

	acceptor := NewAcceptor("agent-1", nil, store)
	cell := NewCell("agent-1", store, nil, acceptor, nil, "localhost:50051", "http://localhost:8080")
	peer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		// Proto3 unmarshals an empty bytes field as nil.
		kvResp: &paxosv1.GetKVEntryResponse{
			Key:     "/foo/_lockable",
			Value:   nil,
			Type:    "data",
			Version: 2,
		},
	}

	cell.CatchUp(context.Background(), peer, "/foo/_lockable")

	val, _, ver, del, err := store.GetKVEntry("/foo/_lockable")
	if err != nil || !del || ver != 2 || len(val) != 0 {
		t.Fatalf("CatchUp dropped empty-value deletion: val=%q ver=%d del=%v err=%v", string(val), ver, del, err)
	}
	if _, aID, _, err := store.GetAcceptorState("/foo/_lockable@2"); err != nil || aID == nil || aID.Number != 0 {
		t.Fatalf("expected CatchUp to record synthetic ballot 0 acceptor state on /foo/_lockable@2, got aID=%+v err=%v", aID, err)
	}

	// Stale CatchUp (v1 <= local v2) must not regress kv_store or acceptor_state.
	stalePeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "stale-peer"},
		kvResp: &paxosv1.GetKVEntryResponse{
			Key:     "/foo/_lockable",
			Value:   []byte(`{"agent_id":"stale"}`),
			Type:    "data",
			Version: 1,
		},
	}
	cell.CatchUp(context.Background(), stalePeer, "/foo/_lockable")
	if val, _, ver, del, err = store.GetKVEntry("/foo/_lockable"); err != nil || !del || ver != 2 || len(val) != 0 {
		t.Fatalf("stale CatchUp regressed kv_store: val=%q ver=%d del=%v err=%v", string(val), ver, del, err)
	}
	if _, aID, _, err := store.GetAcceptorState("/foo/_lockable@2"); err != nil || aID == nil || aID.Number != 0 {
		t.Fatalf("stale CatchUp regressed acceptor state: aID=%+v err=%v", aID, err)
	}

	// Stale membership CatchUp must not regress store.members.
	v2Peers, _ := json.Marshal(map[string]state.PeerInfo{"a2": {ShortName: "V2"}})
	v1Peers, _ := json.Marshal(map[string]state.PeerInfo{"a1": {ShortName: "V1"}})
	if err := store.CommitKV(constants.PeersKey, v2Peers, "membership", 2); err != nil {
		t.Fatalf("seed peers v2: %v", err)
	}
	staleMembershipPeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "stale-peer"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: v1Peers, Type: "membership", Version: 1},
	}
	cell.CatchUp(context.Background(), staleMembershipPeer, constants.PeersKey)
	if m, _ := store.GetMembers(); len(m) != 1 || m["a2"].ShortName != "V2" {
		t.Fatalf("stale membership CatchUp regressed members: %+v", m)
	}

	// Version 0 with empty value represents an absent entry and must emit no commit or watch event.
	ch, unsub := store.Subscribe("/absent")
	defer unsub()
	peerAbsent := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/absent", Value: nil, Version: 0},
	}
	cell.CatchUp(context.Background(), peerAbsent, "/absent")
	if _, _, ver, del, err := store.GetKVEntry("/absent"); err != nil || ver != 0 || del {
		t.Fatalf("expected absent key to stay untouched, got ver=%d del=%v err=%v", ver, del, err)
	}
	select {
	case ev := <-ch:
		t.Fatalf("unexpected watch event for absent CatchUp: %+v", ev)
	default:
	}
}

func TestSlotEnvelope_RoundTripAndMagicCollision(t *testing.T) {
	payloads := [][]byte{
		nil,
		{},
		[]byte("plain"),
		[]byte(slotEnvelopeMagic + "spoofed-op\x00user-bytes"),
		[]byte(slotEnvelopeMagic + "no-nul"),
	}
	for _, opID := range []string{"", "op-123"} {
		for _, payload := range payloads {
			gotOp, gotPayload := unwrapSlotValue(wrapSlotValue(opID, payload))
			if gotOp != opID {
				t.Fatalf("opID mismatch for payload %q: got %q, want %q", payload, gotOp, opID)
			}
			if !bytes.Equal(gotPayload, payload) {
				t.Fatalf("payload corrupted for opID=%q: got %q, want %q", opID, gotPayload, payload)
			}
		}
	}
}

func TestCell_ProposeSlotAndResolveSlot_PermanentValidationErrors(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	ctx := context.Background()

	cases := []struct {
		name string
		key  string
		ver  uint64
		opID string
	}{
		{"invalid key", "relative", 1, "op-1"},
		{"peers key", constants.PeersKey, 1, "op-1"},
		{"zero version", "/k", 0, "op-1"},
		{"empty opID", "/k", 1, ""},
		{"nul in opID", "/k", 1, "op\x00spoof"},
	}
	for _, tc := range cases {
		if _, _, err := cell.ProposeSlot(ctx, tc.key, tc.ver, tc.opID, []byte("v"), QuorumMajority); !backoff.IsPermanent(err) {
			t.Fatalf("ProposeSlot(%s): expected permanent error, got %v", tc.name, err)
		}
		if _, err := cell.ResolveSlot(ctx, tc.key, tc.ver, tc.opID, []byte("v"), QuorumMajority); !backoff.IsPermanent(err) {
			t.Fatalf("ResolveSlot(%s): expected permanent error, got %v", tc.name, err)
		}
	}
	if err := cell.Propose(ctx, constants.PeersKey, []byte("{}"), QuorumMajority); err == nil || backoff.IsPermanent(err) {
		t.Fatalf("Propose(PeersKey): expected unwrapped error outside bo.Retry, got %v", err)
	}
}

func TestCell_ResolveSlot_LosingLocalAcceptPlusCatchUp(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	// Local acceptor accepted op-lose at ballot 1, while peer-b holds winning op-win at ballot 2.
	if err := store.SetAcceptedValue("/k@1", &paxosv1.ProposalID{Number: 1, AgentId: "a"}, wrapSlotValue("op-lose", []byte("vA"))); err != nil {
		t.Fatalf("SetAcceptedValue: %v", err)
	}

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	// Both peerB and peerC represent the winning majority for op-win at ballot 2.
	winPromise := func(id string) *paxosv1.PromiseResponse {
		return &paxosv1.PromiseResponse{
			AgentId:              id,
			Promised:             true,
			HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "b"},
			HighestAcceptedValue: wrapSlotValue("op-win", []byte("vB")),
		}
	}
	peerB := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-b", prepareResp: winPromise("peer-b")},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/k", Value: []byte("vB"), Type: "data", Version: 1},
	}
	peerC := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-c", prepareResp: winPromise("peer-c")},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/k", Value: []byte("vB"), Type: "data", Version: 1},
	}
	cell.CatchUp(context.Background(), peerC, "/k")
	cell.SetPeers([]PeerClient{peerB, peerC})

	won, err := cell.ResolveSlot(context.Background(), "/k", 1, "op-lose", []byte("vA"), QuorumMajority)
	if err != nil {
		t.Fatalf("ResolveSlot error: %v", err)
	}
	if won {
		t.Fatalf("expected losing local op-lose NOT to report win after consensus chose op-win")
	}
	got, _, ver, _, err := store.GetKVEntry("/k")
	if err != nil || string(got) != "vB" || ver != 1 {
		t.Fatalf("expected committed value \"vB\" v1, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestCell_ResolveSlot_RemoteWinPlusCatchUpZeroBallot(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	spoofedPayload := []byte(slotEnvelopeMagic + "spoof\x00v5")
	peerC := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-c"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/k", Value: spoofedPayload, Type: "data", Version: 5},
	}
	// CatchUp stores synthetic ballot 0 with an empty-opID envelope so real ballot 2 wins.
	cell.CatchUp(context.Background(), peerC, "/k")
	if _, aID, accRaw, err := store.GetAcceptorState("/k@5"); err != nil || aID == nil || aID.Number != 0 {
		t.Fatalf("expected CatchUp synthetic ballot 0, got aID=%+v err=%v", aID, err)
	} else if gotOp, gotVal := unwrapSlotValue(accRaw); gotOp != "" || !bytes.Equal(gotVal, spoofedPayload) {
		t.Fatalf("CatchUp corrupted magic-prefix payload: op=%q val=%q", gotOp, gotVal)
	}

	// Force quorum strictly through {self (ballot 0), peerB (ballot 2)}.
	peerC.err = errors.New("offline after catchup")
	peerB := &mockPeer{
		agentID: "peer-b",
		prepareResp: &paxosv1.PromiseResponse{
			AgentId:              "peer-b",
			Promised:             true,
			HighestAcceptedId:    &paxosv1.ProposalID{Number: 2, AgentId: "b"},
			HighestAcceptedValue: wrapSlotValue("op-win", spoofedPayload),
		},
	}
	cell.SetPeers([]PeerClient{peerB, peerC})

	won, err := cell.ResolveSlot(context.Background(), "/k", 5, "op-win", spoofedPayload, QuorumMajority)
	if err != nil {
		t.Fatalf("ResolveSlot error: %v", err)
	}
	if !won {
		t.Fatalf("expected real ballot 2 op-win to outrank CatchUp ballot 0 and report win")
	}
	got, _, ver, _, err := store.GetKVEntry("/k")
	if err != nil || !bytes.Equal(got, spoofedPayload) || ver != 5 {
		t.Fatalf("expected unwrapped magic-prefix payload at v5, got val=%q ver=%d err=%v", got, ver, err)
	}
}

type hookPeer struct {
	mockPeer
	prepareFn func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error)
	acceptFn  func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error)
}

func (h *hookPeer) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	if h.prepareFn != nil {
		return h.prepareFn(ctx, req)
	}
	return h.mockPeer.Prepare(ctx, req)
}

func (h *hookPeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	if h.acceptFn != nil {
		return h.acceptFn(ctx, req)
	}
	return h.mockPeer.Accept(ctx, req)
}

func TestCell_ProposeSlot_UncertainFlagsAndPendingSlotRecovery(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	ctx := context.Background()

	// 1. Phase 1 failure returns uncertain=false.
	failP1 := &mockPeer{agentID: "p1", err: errors.New("p1 down")}
	failP2 := &mockPeer{agentID: "p2", err: errors.New("p2 down")}
	cell.SetPeers([]PeerClient{failP1, failP2})
	if won, uncertain, err := cell.ProposeSlot(ctx, "/u/p1", 1, "op-1", []byte("v"), QuorumMajority); err == nil || won || uncertain {
		t.Fatalf("expected Phase 1 failure to return (false, false, err), got (%v, %v, %v)", won, uncertain, err)
	}

	// 2. Phase 2 failure after adopting another opID returns uncertain=false.
	adopted := &hookPeer{
		mockPeer: mockPeer{
			agentID: "p1",
			prepareResp: &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-other", []byte("other")),
			},
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return nil, errors.New("accept lost")
		},
	}
	cell.SetPeers([]PeerClient{adopted, failP2})
	if won, uncertain, err := cell.ProposeSlot(ctx, "/u/adopt", 1, "op-self", []byte("v"), QuorumMajority); err == nil || won || uncertain {
		t.Fatalf("expected adopted-value Phase 2 failure to return (false, false, err), got (%v, %v, %v)", won, uncertain, err)
	}

	// 3. Phase 2 failure carrying own opID returns uncertain=true.
	failAccept := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return nil, errors.New("accept timeout")
		},
	}
	cell.SetPeers([]PeerClient{failAccept, failP2})
	if won, uncertain, err := cell.ProposeSlot(ctx, "/u/own", 1, "op-self", []byte("v"), QuorumMajority); err == nil || won || !uncertain {
		t.Fatalf("expected own-value Phase 2 failure to return (false, true, err), got (%v, %v, %v)", won, uncertain, err)
	}

	// 4. End-to-end Cell.Propose recovers uncertain pendingSlot via ResolveSlot on slot 1.
	acceptCalls := 0
	flaky := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			acceptCalls++
			if acceptCalls == 1 {
				return nil, errors.New("first accept dropped")
			}
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	cell.SetPeers([]PeerClient{flaky, failP2})
	if err := cell.Propose(ctx, "/u/recover", []byte("once"), QuorumMajority); err != nil {
		t.Fatalf("Cell.Propose failed to recover pendingSlot: %v", err)
	}
	got, _, ver, _, err := store.GetKVEntry("/u/recover")
	if err != nil || string(got) != "once" || ver != 1 {
		t.Fatalf("expected recovered value \"once\" at v1, got val=%q ver=%d err=%v", string(got), ver, err)
	}
}

func TestCell_CatchUpZeroBallotAsSoleAcceptedAndMembershipUnwrapped(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	peerC := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-c"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/k", Value: []byte("caught"), Type: "data", Version: 3},
	}
	cell.CatchUp(context.Background(), peerC, "/k")

	// Quorum contains only local synthetic ballot 0 and an empty peer promise.
	cell.SetPeers([]PeerClient{&mockPeer{agentID: "peer-empty"}})
	chosen, err := cell.proposer.Propose(context.Background(), "/k@3", wrapSlotValue("op-new", []byte("new")), QuorumMajority)
	if err != nil {
		t.Fatalf("Propose error: %v", err)
	}
	if _, gotPayload := unwrapSlotValue(chosen); string(gotPayload) != "caught" {
		t.Fatalf("expected Phase 1 to adopt sole synthetic ballot 0 value \"caught\", got %q", gotPayload)
	}

	// Membership CatchUp must store raw unwrapped JSON on constants.PeersKey@v.
	rawPeers := []byte(`{"agent-a":{"short_name":"a","grpc_addr":"127.0.0.1:1","http_url":"http://127.0.0.1:2"}}`)
	peerM := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-m"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: rawPeers, Type: "membership", Version: 2},
	}
	cell.CatchUp(context.Background(), peerM, constants.PeersKey)
	_, _, accRaw, err := store.GetAcceptorState(constants.PeersKey + "@2")
	if err != nil || !bytes.Equal(accRaw, rawPeers) {
		t.Fatalf("expected unwrapped membership payload in acceptor_state, got %q (err=%v)", accRaw, err)
	}
}

func TestCell_ProposeSlot_CommitKVFailureUncertainFlag(t *testing.T) {
	// Case 1: winning opID with CommitKV failure returns uncertain=true.
	store1, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	cell1 := NewCell("agent-a", store1, nil, NewAcceptor("agent-a", nil, store1), nil, "localhost:1", "http://localhost:2")
	peer1 := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			_ = store1.Close()
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	cell1.SetPeers([]PeerClient{peer1})
	if won, uncertain, err := cell1.ProposeSlot(context.Background(), "/c/win", 1, "op-win", []byte("v"), QuorumMajority); err == nil || won || !uncertain {
		t.Fatalf("expected (false, true, err) on CommitKV failure after win, got (%v, %v, %v)", won, uncertain, err)
	}

	// Case 2: competing opID with CommitKV failure returns uncertain=false.
	store2, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	cell2 := NewCell("agent-a", store2, nil, NewAcceptor("agent-a", nil, store2), nil, "localhost:1", "http://localhost:2")
	peer2 := &hookPeer{
		mockPeer: mockPeer{
			agentID: "p1",
			prepareResp: &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
				HighestAcceptedValue: wrapSlotValue("op-other", []byte("other")),
			},
		},
		acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			_ = store2.Close()
			return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
		},
	}
	cell2.SetPeers([]PeerClient{peer2})
	if won, uncertain, err := cell2.ProposeSlot(context.Background(), "/c/lose", 1, "op-self", []byte("v"), QuorumMajority); err == nil || won || uncertain {
		t.Fatalf("expected (false, false, err) on CommitKV failure after loss, got (%v, %v, %v)", won, uncertain, err)
	}
}

func TestCell_ResolveSlot_LockPolicyOnFreshVsAcceptedSlot(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	lockErr := errors.New("locked by other")
	cell.SetLockChecker(func(ctx context.Context, key string) error {
		return lockErr
	})

	// Fresh slot (highestID == nil): lock policy blocks fresh Phase 2 Accept.
	cell.SetPeers([]PeerClient{&mockPeer{agentID: "p1"}})
	if _, err := cell.ResolveSlot(context.Background(), "/l/fresh", 1, "op-1", []byte("v"), QuorumMajority); !backoff.IsPermanent(err) || !errors.Is(err, lockErr) {
		t.Fatalf("expected permanent lock refusal on fresh slot, got %v", err)
	}

	// Already-accepted slot (highestID != nil): completes P2c despite lock checker.
	peerAccepted := &mockPeer{
		agentID: "p1",
		prepareResp: &paxosv1.PromiseResponse{
			AgentId:              "p1",
			Promised:             true,
			HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "other"},
			HighestAcceptedValue: wrapSlotValue("op-prev", []byte("prev")),
		},
	}
	cell.SetPeers([]PeerClient{peerAccepted})
	won, err := cell.ResolveSlot(context.Background(), "/l/accepted", 1, "op-prev", []byte("prev"), QuorumMajority)
	if err != nil || !won {
		t.Fatalf("expected ResolveSlot to complete already-accepted P2c value, got won=%v err=%v", won, err)
	}
}

type syncHookPeer struct {
	mockPeer
	syncFn func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error)
	getFn  func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error)
}

func (s *syncHookPeer) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	if s.syncFn != nil {
		return s.syncFn(ctx, req)
	}
	return &paxosv1.SyncResponse{AgentId: s.agentID}, nil
}

func (s *syncHookPeer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	if s.getFn != nil {
		return s.getFn(ctx, req)
	}
	return &paxosv1.GetKVEntryResponse{}, nil
}

func TestCell_SyncQuorumAndSyncKeyQuorum(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	_ = store.AddMember("p1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
	_ = store.AddMember("p2", state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})

	// p1 succeeds on /target but errors on unrelated /other; p2 is offline.
	p1 := &syncHookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{
				AgentId: "p1",
				Keys:    map[string]uint64{"/target": 1, "/other": 1},
			}, nil
		},
		getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
			if req.Key == "/other" {
				return nil, errors.New("unrelated key error")
			}
			return &paxosv1.GetKVEntryResponse{Key: "/target", Value: []byte("ok"), Type: "data", Version: 1}, nil
		},
	}
	p2 := &syncHookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return nil, errors.New("offline")
		},
	}
	cell.SetPeers([]PeerClient{p1, p2})

	if err := cell.SyncQuorum(context.Background(), QuorumMajority); err == nil {
		t.Fatalf("expected SyncQuorum to fail when /other catchUp fails on only reachable peer")
	}
	if err := cell.SyncKeyQuorum(context.Background(), "/target", QuorumMajority); err != nil {
		t.Fatalf("expected SyncKeyQuorum(/target) to ignore unrelated /other error, got %v", err)
	}
	if err := cell.SyncKeyQuorum(context.Background(), "/target", QuorumAll); err == nil {
		t.Fatalf("expected SyncKeyQuorum(QuorumAll) to fail with offline p2")
	}

	// ctx expiring while waiting on a blackholed minority peer must still return nil once majority synced.
	p1Healthy := &syncHookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return &paxosv1.SyncResponse{AgentId: "p1"}, nil
		},
	}
	p2Blackhole := &syncHookPeer{
		mockPeer: mockPeer{agentID: "p2"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	cell.SetPeers([]PeerClient{p1Healthy, p2Blackhole})
	shortCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := cell.SyncKeyQuorum(shortCtx, "/target", QuorumMajority); err != nil {
		t.Fatalf("expected SyncKeyQuorum to return nil once majority synced despite ctx deadline on minority, got %v", err)
	}
}

func TestCell_ReadRepairAndVerifyAcceptedSlotQuorum(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
	ctx := context.Background()

	// Invalid key fails permanently.
	if _, err := cell.ReadRepair(ctx, "invalid", QuorumMajority); !backoff.IsPermanent(err) {
		t.Fatalf("expected permanent error for invalid key in ReadRepair, got %v", err)
	}
	if _, err := cell.VerifyAcceptedSlotQuorum(ctx, "invalid", 1, []byte("x"), QuorumMajority); !backoff.IsPermanent(err) {
		t.Fatalf("expected permanent error for invalid key in VerifyAcceptedSlotQuorum, got %v", err)
	}

	// Multi-slot ReadRepair commits /rr@1 and /rr@2 and stops at undecided /rr@3.
	multiPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			switch req.Key {
			case "/rr@1":
				return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "p1"}, HighestAcceptedValue: wrapSlotValue("op-1", []byte("one"))}, nil
			case "/rr@2":
				return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 2, AgentId: "p1"}, HighestAcceptedValue: wrapSlotValue("op-2", []byte("two"))}, nil
			default:
				return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true}, nil
			}
		},
	}
	cell.SetPeers([]PeerClient{multiPeer})
	ver, err := cell.ReadRepair(ctx, "/rr", QuorumMajority)
	if err != nil || ver != 2 {
		t.Fatalf("expected multi-slot ReadRepair to reach v2, got ver=%d err=%v", ver, err)
	}
	if got, _, gVer, _, _ := store.GetKVEntry("/rr"); string(got) != "two" || gVer != 2 {
		t.Fatalf("expected repaired \"two\" at v2, got %q v%d", got, gVer)
	}

	// Exceeding maxReadRepairSlots (32) returns an error and the last committed version (32).
	endlessPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "p1"}, HighestAcceptedValue: wrapSlotValue("op-x", []byte("x"))}, nil
		},
	}
	cell.SetPeers([]PeerClient{endlessPeer})
	if ver, err := cell.ReadRepair(ctx, "/cap", QuorumMajority); err == nil || ver != 32 {
		t.Fatalf("expected ReadRepair cap error at v32, got ver=%d err=%v", ver, err)
	}

	// constants.PeersKey repair commits with type "membership".
	rawPeers := []byte(`{"agent-a":{"short_name":"a","grpc_addr":"127.0.0.1:1","http_url":"http://127.0.0.1:2"}}`)
	memPeer := &hookPeer{
		mockPeer: mockPeer{agentID: "p1"},
		prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
			if req.Key == constants.PeersKey+"@1" {
				return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "p1"}, HighestAcceptedValue: rawPeers}, nil
			}
			return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true}, nil
		},
	}
	cell.SetPeers([]PeerClient{memPeer})
	if ver, err := cell.ReadRepair(ctx, constants.PeersKey, QuorumMajority); err != nil || ver != 1 {
		t.Fatalf("expected PeersKey ReadRepair to reach v1, got ver=%d err=%v", ver, err)
	}
	if _, typ, _, _, _ := store.GetKVEntry(constants.PeersKey); typ != "membership" {
		t.Fatalf("expected PeersKey type \"membership\", got %q", typ)
	}

	// VerifyAcceptedSlotQuorum false/error paths.
	cell.SetPeers([]PeerClient{multiPeer})
	if ok, err := cell.VerifyAcceptedSlotQuorum(ctx, "/rr", 0, []byte("two"), QuorumMajority); err != nil || ok {
		t.Fatalf("expected (false, nil) for version 0, got (%v, %v)", ok, err)
	}
	if ok, err := cell.VerifyAcceptedSlotQuorum(ctx, "/rr", 3, []byte("two"), QuorumMajority); err != nil || ok {
		t.Fatalf("expected (false, nil) for undecided slot 3, got (%v, %v)", ok, err)
	}
	if ok, err := cell.VerifyAcceptedSlotQuorum(ctx, "/rr", 2, []byte("wrong"), QuorumMajority); err != nil || ok {
		t.Fatalf("expected (false, nil) for payload mismatch, got (%v, %v)", ok, err)
	}
	if ok, err := cell.VerifyAcceptedSlotQuorum(ctx, "/rr", 2, []byte("two"), QuorumMajority); err != nil || !ok {
		t.Fatalf("expected (true, nil) for matching slot 2, got (%v, %v)", ok, err)
	}
	offline := &mockPeer{agentID: "p-off", err: errors.New("offline")}
	cell.SetPeers([]PeerClient{offline})
	if ok, err := cell.VerifyAcceptedSlotQuorum(ctx, "/rr", 2, []byte("two"), QuorumAll); err == nil || ok {
		t.Fatalf("expected (false, err) when quorum unreachable, got (%v, %v)", ok, err)
	}
}

func TestCell_SyncQuorum_GraceCutoffAndStragglerDrain(t *testing.T) {
	t.Run("CancelsBlackholeAfterGrace", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
		_ = store.AddMember("p1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		_ = store.AddMember("p2-bh", state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
		p1 := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "p1"}, nil
			},
		}
		bhCanceled := make(chan struct{})
		p2 := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p2-bh"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				<-ctx.Done()
				close(bhCanceled)
				return nil, ctx.Err()
			},
		}
		cell.SetPeers([]PeerClient{p1, p2})

		start := time.Now()
		if err := cell.SyncQuorum(context.Background(), QuorumMajority); err != nil {
			t.Fatalf("SyncQuorum failed with healthy majority: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1000*time.Millisecond {
			t.Fatalf("SyncQuorum waited %v instead of honoring 250ms post-quorum grace", elapsed)
		}
		select {
		case <-bhCanceled:
		case <-time.After(time.Second):
			t.Fatalf("blackholed Sync RPC was not canceled on grace expiry")
		}
	})

	t.Run("DrainsBufferedStragglerAfterCatchUp", func(t *testing.T) {
		for round := 0; round < 5; round++ {
			store, err := state.NewStore(t.TempDir())
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
			for _, id := range []string{"p1", "p2", "p3-slow-catchup", "p4-buffered"} {
				_ = store.AddMember(id, state.PeerInfo{ShortName: id, GRPCAddr: "localhost:1"})
			}
			fast := func(id string) *syncHookPeer {
				return &syncHookPeer{
					mockPeer: mockPeer{agentID: id},
					syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
						return &paxosv1.SyncResponse{AgentId: id}, nil
					},
				}
			}
			p3CatchUpStarted := make(chan struct{})
			p3 := &syncHookPeer{
				mockPeer: mockPeer{agentID: "p3-slow-catchup"},
				syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					return &paxosv1.SyncResponse{AgentId: "p3-slow-catchup", Keys: map[string]uint64{"/slow": 1}}, nil
				},
				getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
					close(p3CatchUpStarted)
					time.Sleep(320 * time.Millisecond)
					return &paxosv1.GetKVEntryResponse{Key: "/slow", Value: []byte("slow"), Type: "data", Version: 1}, nil
				},
			}
			p4 := &syncHookPeer{
				mockPeer: mockPeer{agentID: "p4-buffered"},
				syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					select {
					case <-p3CatchUpStarted:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return &paxosv1.SyncResponse{AgentId: "p4-buffered", Keys: map[string]uint64{"/buffered": 1}}, nil
				},
				getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
					return &paxosv1.GetKVEntryResponse{Key: "/buffered", Value: []byte("ok"), Type: "data", Version: 1}, nil
				},
			}
			cell.SetPeers([]PeerClient{fast("p1"), fast("p2"), p3, p4})
			if err := cell.SyncQuorum(context.Background(), QuorumMajority); err != nil {
				store.Close()
				t.Fatalf("round %d SyncQuorum failed: %v", round, err)
			}
			got, _, ver, _, err := store.GetKVEntry("/buffered")
			store.Close()
			if err != nil || string(got) != "ok" || ver != 1 {
				t.Fatalf("round %d dropped buffered straggler /buffered: val=%q ver=%d err=%v", round, string(got), ver, err)
			}
		}
	})

	t.Run("PreservesContextErrorBeforeQuorum", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
		_ = store.AddMember("p1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		_ = store.AddMember("p2", state.PeerInfo{ShortName: "P2", GRPCAddr: "localhost:2"})
		ctx, cancel := context.WithCancel(context.Background())
		waitPeer := func(id string) *syncHookPeer {
			return &syncHookPeer{
				mockPeer: mockPeer{agentID: id},
				syncFn: func(rpcCtx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					cancel()
					<-rpcCtx.Done()
					return nil, rpcCtx.Err()
				},
			}
		}
		cell.SetPeers([]PeerClient{waitPeer("p1"), waitPeer("p2")})
		if err := cell.SyncQuorum(ctx, QuorumMajority); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected wrapped context.Canceled error, got %v", err)
		}
	})

	t.Run("AllowsCatchUpAbove500ms", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		cell := NewCell("agent-a", store, nil, NewAcceptor("agent-a", nil, store), nil, "localhost:1", "http://localhost:2")
		_ = store.AddMember("p1", state.PeerInfo{ShortName: "P1", GRPCAddr: "localhost:1"})
		p1 := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "p1", Keys: map[string]uint64{"/slow650": 1}}, nil
			},
			getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
				select {
				case <-time.After(650 * time.Millisecond):
					return &paxosv1.GetKVEntryResponse{Key: "/slow650", Value: []byte("ok"), Type: "data", Version: 1}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}
		cell.SetPeers([]PeerClient{p1})
		if err := cell.SyncKeyQuorum(context.Background(), "/slow650", QuorumMajority); err != nil {
			t.Fatalf("expected 650ms catchUp to succeed under 1500ms timeout, got %v", err)
		}
		if got, _, ver, _, err := store.GetKVEntry("/slow650"); err != nil || string(got) != "ok" || ver != 1 {
			t.Fatalf("expected /slow650=ok v1, got val=%q ver=%d err=%v", string(got), ver, err)
		}
	})
}

func TestCell_ElectorateSizingAndMissingEndpoints(t *testing.T) {
	t.Run("FreshBootstrapIgnoresUncommittedTrustedCerts", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		// Simulate loadTrustedCerts adding uncommitted peers before initial bootstrap.
		_ = store.AddMember("trusted-1", state.PeerInfo{ShortName: "Trusted1"})
		_ = store.AddMember("trusted-2", state.PeerInfo{ShortName: "Trusted2"})
		factory := func(id, addr string) (PeerClient, error) {
			return &mockPeer{agentID: id, err: errors.New("unreachable")}, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
		if got := cell.VotingMemberCount(); got != 1 {
			t.Fatalf("expected fresh uncommitted cluster VotingMemberCount=1, got %d", got)
		}
		if err := cell.ProposeMembership(context.Background(), "self", state.PeerInfo{ShortName: "Self", GRPCAddr: "127.0.0.1:1"}); err != nil {
			t.Fatalf("expected fresh 1-node bootstrap to succeed, got %v", err)
		}
	})

	t.Run("MissingEndpointsDoNotShrinkQuorum", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		members := map[string]state.PeerInfo{
			"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "P1", GRPCAddr: "127.0.0.1:2"},
			"p2":   {ShortName: "P2", GRPCAddr: "127.0.0.1:3"},
			"p3":   {ShortName: "P3", GRPCAddr: ""},
			"p4":   {ShortName: "P4", GRPCAddr: ""},
		}
		raw, _ := json.Marshal(members)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV peers: %v", err)
		}
		factoryCalls := 0
		factory := func(id, addr string) (PeerClient, error) {
			factoryCalls++
			if id == "p1" {
				return &mockPeer{agentID: id}, nil
			}
			return &mockPeer{agentID: id, err: errors.New("partitioned")}, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
		peers, total, selfVoter, err := cell.ActivePeersSnapshot(context.Background())
		if err != nil || total != 5 || len(peers) != 2 || !selfVoter || factoryCalls != 2 {
			t.Fatalf("expected total=5 len(peers)=2 selfVoter=true factoryCalls=2, got total=%d len=%d selfVoter=%v calls=%d err=%v",
				total, len(peers), selfVoter, factoryCalls, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if _, _, err := cell.ProposeSlot(ctx, "/k", 1, "op-1", []byte("minority"), QuorumMajority); err == nil {
			t.Fatalf("expected 2-of-5 proposal to fail when quorum is 3")
		}
	})

	t.Run("SyncQuorumFailsWithZeroPeersWhenElectorateGtOne", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		members := map[string]state.PeerInfo{
			"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "P1", GRPCAddr: ""},
			"p2":   {ShortName: "P2", GRPCAddr: ""},
		}
		raw, _ := json.Marshal(members)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV peers: %v", err)
		}
		factory := func(id, addr string) (PeerClient, error) {
			return &mockPeer{agentID: id}, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
		if err := cell.SyncQuorum(context.Background(), QuorumMajority); err == nil {
			t.Fatalf("expected SyncQuorum to fail with 0 connected peers in a 3-node committed electorate")
		}
	})

	t.Run("FailedDialDoesNotShrinkQuorumAndQuorumAllEnforced", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		members := map[string]state.PeerInfo{
			"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "P1", GRPCAddr: "127.0.0.1:2"},
			"p2":   {ShortName: "P2", GRPCAddr: "127.0.0.1:3"},
		}
		raw, _ := json.Marshal(members)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV peers: %v", err)
		}
		dialedP2 := false
		factory := func(id, addr string) (PeerClient, error) {
			if id == "p2" {
				dialedP2 = true
				return nil, errors.New("dial failed")
			}
			return &mockPeer{agentID: id}, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
		if got := cell.VotingMemberCount(); got != 3 || !dialedP2 {
			t.Fatalf("expected VotingMemberCount=3 and dialedP2=true, got %d, %v", got, dialedP2)
		}
		if _, _, err := cell.ProposeSlot(context.Background(), "/qa", 1, "op-all", []byte("v"), QuorumAll); err == nil {
			t.Fatalf("expected QuorumAll to fail when p2 dial failed")
		}
	})

	t.Run("ManualPeersUntouchedByRefreshPeers", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		cell.SetPeers([]PeerClient{&mockPeer{agentID: "manual-1"}})
		cell.refreshPeers(context.Background())
		peers, total, selfVoter, err := cell.ActivePeersSnapshot(context.Background())
		if err != nil || len(peers) != 1 || total != 2 || !selfVoter {
			t.Fatalf("expected manualPeers to survive refreshPeers (len=1, total=2, selfVoter=true), got len=%d total=%d selfVoter=%v err=%v",
				len(peers), total, selfVoter, err)
		}
	})

	t.Run("SyncQuorumRefreshesPostNewCellMembershipExpansion", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		factoryCalls := 0
		factory := func(id, addr string) (PeerClient, error) {
			factoryCalls++
			return &mockPeer{agentID: id, err: errors.New("offline")}, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:1", "http://127.0.0.1:2")
		expanded := map[string]state.PeerInfo{
			"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "P1", GRPCAddr: "127.0.0.1:2"},
			"p2":   {ShortName: "P2", GRPCAddr: "127.0.0.1:3"},
		}
		raw, _ := json.Marshal(expanded)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV expanded peers: %v", err)
		}
		if err := cell.SyncQuorum(context.Background(), QuorumMajority); err == nil {
			t.Fatalf("expected SyncQuorum to fail after membership expanded to 3 offline nodes")
		}
		if factoryCalls != 2 {
			t.Fatalf("expected SyncQuorum ensurePeers to dial 2 new peers, got %d", factoryCalls)
		}
	})

	t.Run("EvictedSelfExcludedFromVoting", func(t *testing.T) {
		// Case 1: evicted from 1-node {p1} where p1 is missing-endpoint -> cannot self-commit.
		s1, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer s1.Close()
		raw1, _ := json.Marshal(map[string]state.PeerInfo{"p1": {ShortName: "P1", GRPCAddr: ""}})
		if err := s1.CommitKV(constants.PeersKey, raw1, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		c1 := NewCell("evicted", s1, nil, NewAcceptor("evicted", nil, s1), func(id, addr string) (PeerClient, error) {
			return &mockPeer{agentID: id}, nil
		}, "127.0.0.1:1", "http://127.0.0.1:2")
		if _, total, selfVoter, err := c1.ActivePeersSnapshot(context.Background()); err != nil || total != 1 || selfVoter {
			t.Fatalf("expected evicted node snapshot (total=1, selfVoter=false), got total=%d selfVoter=%v err=%v", total, selfVoter, err)
		}
		if _, _, err := c1.ProposeSlot(context.Background(), "/ev1", 1, "op-1", []byte("v"), QuorumMajority); err == nil {
			t.Fatalf("evicted node unexpectedly committed against 1-node electorate with 0 real peers")
		}
		if err := c1.SyncQuorum(context.Background(), QuorumMajority); err == nil {
			t.Fatalf("evicted node unexpectedly passed SyncQuorum with 0 real peers")
		}

		// Case 2: evicted from 2-node {p1, p2} where only p1 responds -> 1/2 fails QuorumMajority and QuorumAll.
		s2, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer s2.Close()
		raw2, _ := json.Marshal(map[string]state.PeerInfo{
			"p1": {ShortName: "P1", GRPCAddr: "127.0.0.1:2"},
			"p2": {ShortName: "P2", GRPCAddr: ""},
		})
		if err := s2.CommitKV(constants.PeersKey, raw2, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		c2 := NewCell("evicted", s2, nil, NewAcceptor("evicted", nil, s2), func(id, addr string) (PeerClient, error) {
			return &mockPeer{agentID: id}, nil
		}, "127.0.0.1:1", "http://127.0.0.1:2")
		if _, _, err := c2.ProposeSlot(context.Background(), "/ev2", 1, "op-2", []byte("v"), QuorumMajority); err == nil {
			t.Fatalf("evicted node + 1 of 2 real members unexpectedly committed QuorumMajority")
		}
		if _, _, err := c2.ProposeSlot(context.Background(), "/ev2", 1, "op-2", []byte("v"), QuorumAll); err == nil {
			t.Fatalf("evicted node + 1 of 2 real members unexpectedly committed QuorumAll")
		}
	})

	t.Run("ElectorateStoreErrorFailsClosedAndPreCanceledSyncErrors", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), func(id, addr string) (PeerClient, error) {
			return &mockPeer{agentID: id}, nil
		}, "127.0.0.1:1", "http://127.0.0.1:2")

		// Pre-canceled SyncQuorum must return context error instead of nil.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := cell.SyncQuorum(canceledCtx, QuorumMajority); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected SyncQuorum on canceled ctx to wrap context.Canceled, got %v", err)
		}

		// Closed store makes committedElectorateSize fail closed rather than assuming 1-node quorum.
		_ = store.Close()
		if _, _, _, err := cell.ActivePeersSnapshot(context.Background()); err == nil {
			t.Fatalf("expected ActivePeersSnapshot to fail closed when store read fails")
		}
		if got := cell.VotingMemberCount(); got != 0 {
			t.Fatalf("expected VotingMemberCount=0 when electorate is unavailable, got %d", got)
		}
	})
}

func TestCell_MembershipPoisonedOrphanAndDeferredSelfAccept(t *testing.T) {
	t.Run("DeferredSelfAcceptPreventsLocalPoisoning", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		initial := map[string]state.PeerInfo{
			"self": {ShortName: "self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:2"},
			"p2":   {ShortName: "p2", GRPCAddr: "127.0.0.1:3"},
		}
		raw, _ := json.Marshal(initial)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		p1Bridge := &hookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: false, HighestPromisedId: req.ProposalId}, nil
			},
		}
		p2Cut := &mockPeer{agentID: "p2", err: errors.New("cut")}
		cell.SetPeers([]PeerClient{p1Bridge, p2Cut})

		rmCtx, rmCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer rmCancel()
		if err := cell.ProposeRemoval(rmCtx, "p2"); err == nil {
			t.Fatalf("expected bridge-rejected removal to fail")
		}
		if _, accID, accVal, err := store.GetAcceptorState(constants.PeersKey + "@2"); err != nil || accID != nil || len(accVal) != 0 {
			t.Fatalf("expected local acceptor_state on %s@2 to remain unpoisoned, got accID=%+v val=%q err=%v",
				constants.PeersKey, accID, string(accVal), err)
		}
	})

	t.Run("UnchosenCertificateDiscardsPoisonedOrphan3NodeAnd5Node", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			peerCount int
		}{
			{"3Node", 2},
			{"5Node", 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store, err := state.NewStore(t.TempDir())
				if err != nil {
					t.Fatalf("NewStore: %v", err)
				}
				defer store.Close()

				members := map[string]state.PeerInfo{
					"self": {ShortName: "self", GRPCAddr: "127.0.0.1:1"},
				}
				for i := 1; i <= tc.peerCount; i++ {
					id := fmt.Sprintf("p%d", i)
					members[id] = state.PeerInfo{ShortName: id, GRPCAddr: fmt.Sprintf("127.0.0.1:%d", 10+i)}
				}
				raw, _ := json.Marshal(members)
				if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
					t.Fatalf("CommitKV: %v", err)
				}
				poisoned := map[string]state.PeerInfo{}
				for k, v := range members {
					if k != "p1" {
						poisoned[k] = v
					}
				}
				poisonRaw, _ := json.Marshal(poisoned)
				if err := store.SetAcceptedValue(constants.PeersKey+"@2", &paxosv1.ProposalID{Number: 1, AgentId: "rogue"}, wrapSlotValue("op-poison", poisonRaw)); err != nil {
					t.Fatalf("seed poisoned orphan: %v", err)
				}

				cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
				var peers []PeerClient
				for i := 1; i <= tc.peerCount; i++ {
					peers = append(peers, &mockPeer{agentID: fmt.Sprintf("p%d", i)})
				}
				cell.SetPeers(peers)

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				newInfo := state.PeerInfo{ShortName: "newbie", GRPCAddr: "127.0.0.1:99"}
				if err := cell.ProposeMembership(ctx, "newbie", newInfo); err != nil {
					t.Fatalf("expected unchosen certificate to discard poisoned orphan and admit newbie, got %v", err)
				}
				gotMembers, _ := store.GetMembers()
				if _, ok := gotMembers["newbie"]; !ok {
					t.Fatalf("expected newbie in members after recovery: %+v", gotMembers)
				}
				if _, ok := gotMembers["p1"]; !ok {
					t.Fatalf("expected reachable p1 preserved after recovery: %+v", gotMembers)
				}
			})
		}
	})

	t.Run("ShortNameCollisionPermanentAndPendingSlotRecovery", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		initial := map[string]state.PeerInfo{
			"self": {ShortName: "taken", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:2"},
		}
		raw, _ := json.Marshal(initial)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		cell.SetPeers([]PeerClient{&mockPeer{agentID: "p1"}})

		if err := cell.ProposeMembership(context.Background(), "other", state.PeerInfo{ShortName: "taken"}); !backoff.IsPermanent(err) {
			t.Fatalf("expected permanent error for duplicate short name, got %v", err)
		}

		// First Accept fails transiently -> retry resolves pendingSlot (slot 2) cleanly.
		accepts := 0
		flaky := &hookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				accepts++
				if accepts == 1 {
					return nil, errors.New("lost accept")
				}
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		cell.SetPeers([]PeerClient{flaky})
		if err := cell.ProposeMembership(context.Background(), "p2", state.PeerInfo{ShortName: "p2", GRPCAddr: "127.0.0.1:3"}); err != nil {
			t.Fatalf("expected pendingSlot membership recovery to succeed, got %v", err)
		}
		if _, _, ver, _, _ := store.GetKVEntry(constants.PeersKey); ver != 2 {
			t.Fatalf("expected recovered membership at version 2, got %d", ver)
		}
	})

	t.Run("QuorumAllDoesNotDiscardMajorityCommittedMembershipAndValidateAcceptUnwraps", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		members := map[string]state.PeerInfo{
			"self": {ShortName: "self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:2"},
			"p2":   {ShortName: "p2", GRPCAddr: "127.0.0.1:3"},
		}
		raw, _ := json.Marshal(members)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		withoutP1, _ := json.Marshal(map[string]state.PeerInfo{
			"self": members["self"],
			"p2":   members["p2"],
		})
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		// validateAccept must unwrap slot envelopes as well as accept unwrapped JSON.
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId: "self", Key: constants.PeersKey + "@2", Value: wrapSlotValue("op-1", raw),
		}); err != nil {
			t.Fatalf("validateAccept failed on wrapped valid map: %v", err)
		}
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId: "self", Key: constants.PeersKey + "@2", Value: raw,
		}); err != nil {
			t.Fatalf("validateAccept failed on unwrapped valid map: %v", err)
		}

		// Under QuorumAll, 1 empty promise + 2 accepted (majority!) MUST NOT trigger unchosen discard.
		if err := store.SetAcceptedValue(constants.PeersKey+"@2", &paxosv1.ProposalID{Number: 1, AgentId: "p1"}, wrapSlotValue("op-maj", withoutP1)); err != nil {
			t.Fatalf("SetAcceptedValue: %v", err)
		}
		cell.proposer.SetAdoptValidator(func(ctx context.Context, key string, val []byte) error {
			return errors.New("rejected by validator")
		})
		if cell.proposer.isProvablyUnchosenRejectedMembership(context.Background(), constants.PeersKey+"@2", withoutP1, []*paxosv1.PromiseResponse{
			{Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "p1"}},
			{Promised: true, HighestAcceptedId: &paxosv1.ProposalID{Number: 1, AgentId: "p1"}},
			{Promised: true, HighestAcceptedId: nil},
		}, 3) {
			t.Fatalf("QuorumAll / majority-committed membership slot must NOT be discarded with only 1 empty promise out of 3")
		}
	})

	t.Run("PendingSlotCompetingWinnerAdvancesToNextSlotAndNoRollback", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		initial := map[string]state.PeerInfo{
			"self": {ShortName: "self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:2"},
		}
		raw, _ := json.Marshal(initial)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		competing := map[string]state.PeerInfo{
			"self":  initial["self"],
			"p1":    initial["p1"],
			"other": {ShortName: "other", GRPCAddr: "127.0.0.1:4"},
		}
		competingRaw, _ := json.Marshal(competing)
		acceptCalls := 0
		p1 := &hookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			prepareFn: func(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
				if acceptCalls == 1 && req.Key == constants.PeersKey+"@2" {
					return &paxosv1.PromiseResponse{
						AgentId:              "p1",
						Promised:             true,
						HighestAcceptedId:    &paxosv1.ProposalID{Number: 9, AgentId: "other"},
						HighestAcceptedValue: wrapSlotValue("op-other", competingRaw),
					}, nil
				}
				return &paxosv1.PromiseResponse{AgentId: "p1", Promised: true}, nil
			},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				acceptCalls++
				if acceptCalls == 1 {
					return nil, errors.New("lost accept response")
				}
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: true, HighestPromisedId: req.ProposalId}, nil
			},
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		cell.SetPeers([]PeerClient{p1})
		if err := cell.ProposeMembership(context.Background(), "p2", state.PeerInfo{ShortName: "p2", GRPCAddr: "127.0.0.1:3"}); err != nil {
			t.Fatalf("expected ProposeMembership to recover competing slot 2 and commit slot 3, got %v", err)
		}
		gotMembers, _ := store.GetMembers()
		if _, ok := gotMembers["other"]; !ok {
			t.Fatalf("expected competing winner 'other' preserved in members: %+v", gotMembers)
		}
		if _, ok := gotMembers["p2"]; !ok {
			t.Fatalf("expected 'p2' admitted on slot 3: %+v", gotMembers)
		}
		if _, _, ver, _, _ := store.GetKVEntry(constants.PeersKey); ver != 3 {
			t.Fatalf("expected final membership version 3, got %d", ver)
		}
	})

	t.Run("PingPeersSkipsRemovalWhenParentContextCanceled", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		members := map[string]state.PeerInfo{
			"self": {ShortName: "self", GRPCAddr: "127.0.0.1:1"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:2"},
		}
		raw, _ := json.Marshal(members)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
			t.Fatalf("CommitKV: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), func(id, addr string) (PeerClient, error) {
			return &syncHookPeer{
				mockPeer: mockPeer{agentID: id, err: context.Canceled},
			}, nil
		}, "127.0.0.1:1", "http://127.0.0.1:2")
		cancel()
		cell.PingPeers(ctx)
		if got, _ := store.GetMembers(); len(got) != 2 {
			t.Fatalf("expected PingPeers with canceled ctx not to remove p1, got members=%+v", got)
		}
	})
}

type rejoinMockPeer struct {
	syncHookPeer
	joinFn  func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error)
	closeFn func() error
}

func (r *rejoinMockPeer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	if r.joinFn != nil {
		return r.joinFn(ctx, req)
	}
	return &paxosv1.JoinClusterResponse{AgentId: r.agentID, Success: true}, nil
}

func (r *rejoinMockPeer) Close() error {
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

func TestCell_CheckAndRejoin_ViaJoinClusterAndShortNameCollision(t *testing.T) {
	t.Run("FailoverNameCollisionAndVotingRestore", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		if err := store.SetShortName("PendingName"); err != nil {
			t.Fatalf("SetShortName: %v", err)
		}
		// Local store still thinks self is a member at v1, while p2 holds v2 evicting self.
		v1Raw, _ := json.Marshal(map[string]state.PeerInfo{
			"self": {ShortName: "PendingName", GRPCAddr: "127.0.0.1:10"},
			"p1":   {ShortName: "TakenName", GRPCAddr: "127.0.0.1:11"},
			"p2":   {ShortName: "p2", GRPCAddr: "127.0.0.1:12"},
		})
		if err := store.CommitKV(constants.PeersKey, v1Raw, "membership", 1); err != nil {
			t.Fatalf("seed v1 peers: %v", err)
		}

		evictedRaw, _ := json.Marshal(map[string]state.PeerInfo{
			"p1": {ShortName: "TakenName", GRPCAddr: "127.0.0.1:11"},
			"p2": {ShortName: "p2", GRPCAddr: "127.0.0.1:12"},
		})
		rejoined := false
		var seenReq *paxosv1.JoinClusterRequest
		var p2Names []string
		p1JoinCalls := 0
		p1 := &rejoinMockPeer{
			syncHookPeer: syncHookPeer{
				mockPeer: mockPeer{agentID: "p1"},
				syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					return nil, errors.New("p1 offline")
				},
			},
			joinFn: func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
				p1JoinCalls++
				return nil, errors.New("p1 unreachable")
			},
		}
		p2 := &rejoinMockPeer{
			syncHookPeer: syncHookPeer{
				mockPeer: mockPeer{agentID: "p2"},
				syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					ver := uint64(2)
					if rejoined {
						ver = 3
					}
					return &paxosv1.SyncResponse{AgentId: "p2", Keys: map[string]uint64{constants.PeersKey: ver}}, nil
				},
				getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
					if !rejoined {
						return &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: evictedRaw, Type: "membership", Version: 2}, nil
					}
					v3Raw, _ := json.Marshal(map[string]state.PeerInfo{
						"self": {ShortName: p2Names[len(p2Names)-1], GRPCAddr: "127.0.0.1:10"},
						"p1":   {ShortName: "TakenName", GRPCAddr: "127.0.0.1:11"},
						"p2":   {ShortName: "p2", GRPCAddr: "127.0.0.1:12"},
					})
					return &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: v3Raw, Type: "membership", Version: 3}, nil
				},
			},
			joinFn: func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
				seenReq = req
				p2Names = append(p2Names, req.GetShortName())
				if len(p2Names) == 1 {
					return &paxosv1.JoinClusterResponse{AgentId: "p2", Success: false, Message: "name rejected: already taken"}, nil
				}
				rejoined = true
				return &paxosv1.JoinClusterResponse{AgentId: "p2", Success: true, Message: "Join accepted"}, nil
			},
		}

		factory := func(id, addr string) (PeerClient, error) {
			if id == "p1" {
				return p1, nil
			}
			return p2, nil
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:10", "http://127.0.0.1:20")
		cell.SetSelfInfo(state.PeerInfo{ShortName: "PendingName", GRPCAddr: "127.0.0.1:10", HTTPURL: "http://127.0.0.1:20"})

		if err := cell.CheckAndRejoin(context.Background()); err != nil {
			t.Fatalf("CheckAndRejoin failed: %v", err)
		}
		if p1JoinCalls != 1 {
			t.Fatalf("expected sorted failover to try p1 before p2, got p1JoinCalls=%d", p1JoinCalls)
		}
		if len(p2Names) != 2 || p2Names[0] == "PendingName" || p2Names[0] == "TakenName" || p2Names[1] == p2Names[0] {
			t.Fatalf("expected fresh non-colliding short-name retry, got p2Names=%v", p2Names)
		}
		if seenReq == nil || seenReq.GetAgentId() != "self" || seenReq.GetHostPort() != "127.0.0.1:10" || seenReq.GetHttpUrl() != "http://127.0.0.1:20" {
			t.Fatalf("unexpected JoinClusterRequest fields: %+v", seenReq)
		}
		if gotSN, err := store.GetShortName(); err != nil || gotSN != p2Names[1] {
			t.Fatalf("expected persisted short name %q, got %q (err=%v)", p2Names[1], gotSN, err)
		}
		if _, total, selfVoter, err := cell.ActivePeersSnapshot(context.Background()); err != nil || total != 3 || !selfVoter {
			t.Fatalf("expected rejoined voting member snapshot (total=3, selfVoter=true), got total=%d selfVoter=%v err=%v", total, selfVoter, err)
		}
	})

	t.Run("ShutdownNoOpAndCancelAndNonNameRejection", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		evictedRaw, _ := json.Marshal(map[string]state.PeerInfo{
			"p1": {ShortName: "p1", GRPCAddr: "127.0.0.1:11"},
		})
		if err := store.CommitKV(constants.PeersKey, evictedRaw, "membership", 1); err != nil {
			t.Fatalf("seed evicted peers: %v", err)
		}

		syncCalls, joinCalls := 0, 0
		p1 := &rejoinMockPeer{
			syncHookPeer: syncHookPeer{
				mockPeer: mockPeer{agentID: "p1"},
				syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
					syncCalls++
					return &paxosv1.SyncResponse{AgentId: "p1"}, nil
				},
			},
			joinFn: func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
				joinCalls++
				return &paxosv1.JoinClusterResponse{AgentId: "p1", Success: false, Message: "permission denied"}, nil
			},
		}
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), func(id, addr string) (PeerClient, error) {
			return p1, nil
		}, "127.0.0.1:10", "http://127.0.0.1:20")

		// Pre-canceled context returns context.Canceled without calling peers.
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := cell.CheckAndRejoin(canceled); !errors.Is(err, context.Canceled) || syncCalls != 0 || joinCalls != 0 {
			t.Fatalf("expected pre-canceled CheckAndRejoin to abort immediately, got err=%v sync=%d join=%d", err, syncCalls, joinCalls)
		}

		// Non-name rejection fails without retrying alternate short names.
		if err := cell.CheckAndRejoin(context.Background()); err == nil || joinCalls != 1 {
			t.Fatalf("expected single JoinCluster attempt on non-name rejection, got err=%v joinCalls=%d", err, joinCalls)
		}

		// Evicted cell with TriggerShutdown performs zero sync or JoinCluster calls.
		syncCalls, joinCalls = 0, 0
		cell.TriggerShutdown()
		if err := cell.CheckAndRejoin(context.Background()); err != nil || syncCalls != 0 || joinCalls != 0 {
			t.Fatalf("expected shutting-down evicted cell to skip sync/join, got err=%v sync=%d join=%d", err, syncCalls, joinCalls)
		}
	})
}
