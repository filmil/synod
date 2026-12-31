// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/validate"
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
	syncFn   func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error)
	getFn    func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error)
	acceptFn func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error)
}

func (s *syncHookPeer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	if s.acceptFn != nil {
		return s.acceptFn(ctx, req)
	}
	return s.mockPeer.Accept(ctx, req)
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
	return &paxosv1.GetKVEntryResponse{Key: req.Key}, nil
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

func TestCell_ZombieLockHolderFencedOnFreshAcceptAndUnchosenOrphan(t *testing.T) {
	t.Run("V2EnvelopeRoundTripAndAdoptionRewrite", func(t *testing.T) {
		payloads := [][]byte{
			nil,
			{},
			[]byte("data"),
			[]byte(slotEnvelopeMagic + slotEnvelopeV2SubPrefix + "fresh\x01spoof\x01op\x00inner"),
			[]byte(slotEnvelopeMagic + "op\x00inner"),
		}
		for _, p := range payloads {
			wrapped := wrapAuthorSlotValue("fresh", "agent-a", "op-1", p)
			mode, author, op, got, isV2 := unwrapSlotEnvelope(wrapped)
			if !isV2 || mode != "fresh" || author != "agent-a" || op != "op-1" || !bytes.Equal(got, p) {
				t.Fatalf("v2 round-trip mismatch for %q: mode=%q author=%q op=%q got=%q isV2=%v", p, mode, author, op, got, isV2)
			}
			// Pre-v2 legacy parser scanning to the first NUL must recover payload identically.
			if !bytes.HasPrefix(wrapped, []byte(slotEnvelopeMagic)) {
				t.Fatalf("v2 envelope missing legacy v1 magic prefix: %q", wrapped)
			}
			rest := wrapped[len(slotEnvelopeMagic):]
			sep := bytes.IndexByte(rest, 0)
			if sep < 0 || !bytes.Equal(rest[sep+1:], p) {
				t.Fatalf("legacy v1 parser failed to extract payload %q from v2 envelope %q", p, wrapped)
			}
			adopted := markSlotEnvelopeAdopted(wrapped)
			aMode, aAuthor, aOp, aGot, aV2 := unwrapSlotEnvelope(adopted)
			if !aV2 || aMode != "p2c" || aAuthor != "agent-a" || aOp != "op-1" || !bytes.Equal(aGot, p) {
				t.Fatalf("markSlotEnvelopeAdopted mismatch: mode=%q author=%q op=%q got=%q isV2=%v", aMode, aAuthor, aOp, aGot, aV2)
			}
		}
		nulWrapped := wrapAuthorSlotValue("fr\x00esh", "ag\x01ent", "op\x001\x01", []byte("safe"))
		if nMode, nAuthor, nOp, nGot, nV2 := unwrapSlotEnvelope(nulWrapped); !nV2 || nMode != "fresh" || nAuthor != "agent" || nOp != "op1" || string(nGot) != "safe" {
			t.Fatalf("expected delimiter-sanitized v2 envelope, got mode=%q author=%q op=%q got=%q isV2=%v", nMode, nAuthor, nOp, nGot, nV2)
		}
		for _, bad := range []string{"/a//_lockable", "/a/_lockable", "a/_lockable/reg"} {
			if got := ancestorLockPaths(bad); len(got) != 0 {
				t.Fatalf("ancestorLockPaths(%q) = %v, want empty", bad, got)
			}
		}
		if got := ancestorLockPaths("/a/_lockable/"); len(got) != 1 || got[0] != "/a/_lockable" {
			t.Fatalf("ancestorLockPaths(/a/_lockable/) = %v, want [/a/_lockable]", got)
		}
		if got := ancestorLockPaths("/a/_lockable/b/_lockable"); len(got) != 1 || got[0] != "/a/_lockable" {
			t.Fatalf("ancestorLockPaths(/a/_lockable/b/_lockable) = %v, want [/a/_lockable]", got)
		}
	})

	t.Run("ValidateAcceptRejectsDelayedFreshButAllowsP2CAndV1", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		lockPath := "/z/_lockable"
		dataKey := lockPath + "/reg"
		slotKey := dataKey + "@1"
		holder1Raw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
		if err := store.CommitKV(lockPath, holder1Raw, "data", 1); err != nil {
			t.Fatalf("seed holder-1 lock: %v", err)
		}
		cell := NewCell("holder-1", store, nil, NewAcceptor("holder-1", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		cell.SetLockChecker(func(ctx context.Context, key string) error { return nil })

		// Delayed fresh v2 Accept from ex-holder-0 must be rejected.
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    "ex-holder-0",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"},
			Key:        slotKey,
			Value:      wrapAuthorSlotValue("fresh", "ex-holder-0", "op-z", []byte("zombie")),
		}); err == nil {
			t.Fatalf("expected validateAccept to reject delayed fresh Accept from ex-holder-0")
		}

		// Fresh v2 Accept from active holder-1 must pass.
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    "holder-1",
			ProposalId: &paxosv1.ProposalID{Number: 2, AgentId: "holder-1"},
			Key:        slotKey,
			Value:      wrapAuthorSlotValue("fresh", "holder-1", "op-1", []byte("legit")),
		}); err != nil {
			t.Fatalf("expected validateAccept to allow fresh Accept from active holder-1, got %v", err)
		}

		// P2c adoption and legacy v1 envelopes must pass unconditionally (Paxos P2c).
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    "ex-holder-0",
			ProposalId: &paxosv1.ProposalID{Number: 3, AgentId: "ex-holder-0"},
			Key:        slotKey,
			Value:      wrapAuthorSlotValue("p2c", "ex-holder-0", "op-old", []byte("committed")),
		}); err != nil {
			t.Fatalf("expected validateAccept to allow p2c Accept, got %v", err)
		}
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    "ex-holder-0",
			ProposalId: &paxosv1.ProposalID{Number: 4, AgentId: "ex-holder-0"},
			Key:        slotKey,
			Value:      wrapSlotValue("op-v1", []byte("legacy")),
		}); err != nil {
			t.Fatalf("expected validateAccept to allow legacy v1 Accept, got %v", err)
		}
	})

	t.Run("ResolveSlotDiscardsUnchosenExpiredOrphanButPreservesMajorityAndCatchUp", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		lockPath := "/zo/_lockable"
		dataKey := lockPath + "/reg"
		slotKey := dataKey + "@1"
		holder1Raw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
		_ = store.CommitKV(lockPath, holder1Raw, "data", 1)

		// Seed 1-of-3 local orphan from expired ex-holder-0.
		if err := store.SetAcceptedValue(slotKey, &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"}, wrapAuthorSlotValue("fresh", "ex-holder-0", "op-z", []byte("zombie"))); err != nil {
			t.Fatalf("seed orphan: %v", err)
		}
		cell := NewCell("ex-holder-0", store, nil, NewAcceptor("ex-holder-0", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		lockErr := errors.New("lock held by holder-1")
		cell.SetLockChecker(func(ctx context.Context, key string) error { return lockErr })
		cell.SetPeers([]PeerClient{&syncHookPeer{mockPeer: mockPeer{agentID: "p1"}}, &syncHookPeer{mockPeer: mockPeer{agentID: "p2"}}})

		if won, err := cell.ResolveSlot(context.Background(), dataKey, 1, "op-z", []byte("zombie"), QuorumMajority); !backoff.IsPermanent(err) || won {
			t.Fatalf("expected 1-of-3 expired-holder orphan to be discarded and blocked by lock checker, got won=%v err=%v", won, err)
		}
		// Even after a subsequent minority fault (p2 offline), the scrubbed orphan must not resurrect.
		cell.SetPeers([]PeerClient{&syncHookPeer{mockPeer: mockPeer{agentID: "p1"}}, &mockPeer{agentID: "p2", err: errors.New("offline")}})
		if decided, _, rErr := cell.proposer.resolveSlot(context.Background(), slotKey, QuorumMajority); rErr != nil || decided {
			t.Fatalf("expected scrubbed orphan to stay undecided under subsequent minority fault, got decided=%v err=%v", decided, rErr)
		}

		// 2-of-3 majority-accepted value MUST still be preserved despite expired lock.
		majKey := lockPath + "/maj"
		majSlot := majKey + "@1"
		majVal := wrapAuthorSlotValue("fresh", "ex-holder-0", "op-maj", []byte("committed"))
		_ = store.SetAcceptedValue(majSlot, &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"}, majVal)
		p1Maj := &mockPeer{
			agentID: "p1",
			prepareResp: &paxosv1.PromiseResponse{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"},
				HighestAcceptedValue: majVal,
			},
		}
		cell.SetPeers([]PeerClient{p1Maj, &mockPeer{agentID: "p2"}})
		if won, err := cell.ResolveSlot(context.Background(), majKey, 1, "op-maj", []byte("committed"), QuorumMajority); err != nil || !won {
			t.Fatalf("expected 2-of-3 majority-accepted value preserved via P2c, got won=%v err=%v", won, err)
		}

		// Synthetic CatchUp ballot 0 must never be discarded by unchosen certificate.
		cuKey := lockPath + "/cu"
		cuSlot := cuKey + "@1"
		_ = store.SetAcceptedValue(cuSlot, &paxosv1.ProposalID{Number: 0, AgentId: "p1"}, wrapAuthorSlotValue("p2c", "", "", []byte("caught")))
		cell.SetPeers([]PeerClient{&mockPeer{agentID: "p1"}, &mockPeer{agentID: "p2"}})
		if won, err := cell.ResolveSlot(context.Background(), cuKey, 1, "op-other", []byte("other"), QuorumMajority); err != nil || won {
			t.Fatalf("expected CatchUp ballot 0 preserved (won=false, err=nil), got won=%v err=%v", won, err)
		}
		if got, _, _, _, _ := store.GetKVEntry(cuKey); string(got) != "caught" {
			t.Fatalf("expected CatchUp value \"caught\", got %q", got)
		}
	})

	t.Run("StaleLocalLeaseRefreshedAndTimeoutFailOpenOnAdoptAndNoP2CLaundering", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		outerLock := "/n/_lockable"
		innerLock := outerLock + "/inner/_lockable"
		dataKey := innerLock + "/reg"
		slotKey := dataKey + "@1"
		// Local minority replica still has stale unexpired lease for ex-holder-0.
		staleRaw, _ := json.Marshal(lockLeaseRecord{AgentID: "ex-holder-0", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
		_ = store.CommitKV(outerLock, staleRaw, "data", 1)
		_ = store.CommitKV(innerLock, staleRaw, "data", 1)

		// Peer p1 reflects QuorumMajority release (empty tombstone v2) on innerLock.
		p1Released := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "p1", Keys: map[string]uint64{innerLock: 2}}, nil
			},
			getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
				if req.Key == innerLock {
					return &paxosv1.GetKVEntryResponse{Key: innerLock, Value: nil, Type: "data", Version: 2}, nil
				}
				return &paxosv1.GetKVEntryResponse{Key: req.Key}, nil
			},
		}
		cell := NewCell("holder-1", store, nil, NewAcceptor("holder-1", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		cell.SetLockChecker(func(ctx context.Context, key string) error { return nil })
		cell.SetPeers([]PeerClient{p1Released})

		// validateAccept must refresh innerLock via SyncKeyQuorum and reject ex-holder-0's delayed fresh Accept.
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    "ex-holder-0",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"},
			Key:        slotKey,
			Value:      wrapAuthorSlotValue("fresh", "ex-holder-0", "op-z", []byte("zombie")),
		}); err == nil {
			t.Fatalf("expected validateAccept to refresh stale local nested lock and reject ex-holder-0")
		}

		// Transient SyncKeyQuorum failure in validateAdopt must NOT falsely discard an active holder's orphan.
		_ = store.CommitKV(innerLock, staleRaw, "data", 3)
		timeoutPeer := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return nil, context.DeadlineExceeded
			},
		}
		cell.SetPeers([]PeerClient{timeoutPeer, &mockPeer{agentID: "p2", err: context.DeadlineExceeded}})
		if err := cell.validateAdopt(context.Background(), slotKey, &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"}, wrapAuthorSlotValue("fresh", "ex-holder-0", "op-ok", []byte("ok"))); err != nil {
			t.Fatalf("expected validateAdopt to fail open on transient sync timeout, got %v", err)
		}

		// Provably-unchosen "fresh" orphan whose author lease is still active must NOT be laundered into "p2c".
		// Seed the 1-of-3 orphan locally so Phase 1 deterministically observes it alongside two empty promises.
		seenCh := make(chan []byte, 2)
		recordAccept := func(agentID string) func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
			return func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				seenCh <- req.Value
				return &paxosv1.AcceptedResponse{AgentId: agentID, Accepted: true, HighestPromisedId: req.ProposalId}, nil
			}
		}
		p1Active := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			acceptFn: recordAccept("p1"),
		}
		p2Empty := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p2"},
			acceptFn: recordAccept("p2"),
		}
		activeStore, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore active: %v", err)
		}
		defer activeStore.Close()
		_ = activeStore.CommitKV(outerLock, staleRaw, "data", 1)
		_ = activeStore.CommitKV(innerLock, staleRaw, "data", 1)
		_ = activeStore.SetAcceptedValue(slotKey, &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"}, wrapAuthorSlotValue("fresh", "ex-holder-0", "op-1", []byte("v1")))
		activeCell := NewCell("ex-holder-0", activeStore, nil, NewAcceptor("ex-holder-0", nil, activeStore), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		activeCell.SetLockChecker(func(ctx context.Context, key string) error { return nil })
		activeCell.SetPeers([]PeerClient{p1Active, p2Empty})
		if _, _, err := activeCell.proposer.resolveSlot(context.Background(), slotKey, QuorumMajority); err != nil {
			t.Fatalf("resolveSlot on unchosen active-lease orphan failed: %v", err)
		}
		var seenAcceptVal []byte
		select {
		case seenAcceptVal = <-seenCh:
		default:
			t.Fatalf("expected at least one remote Accept carrying the surviving unchosen orphan")
		}
		if mode, _, _, _, isV2 := unwrapSlotEnvelope(seenAcceptVal); !isV2 || mode != "fresh" {
			t.Fatalf("expected unchosen surviving value to remain tagged \"fresh\" (not laundered to \"p2c\"), got mode=%q isV2=%v", mode, isV2)
		}

		// Nested outer-lock transient sync failure must NOT skip verifying innerLock in validateAdopt.
		holder1Raw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: time.Now().Add(30 * time.Second).UnixNano()})
		var p1SyncCalls, p2SyncCalls atomic.Int32
		p1Nested := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				if p1SyncCalls.Add(1) == 1 {
					return nil, context.DeadlineExceeded
				}
				return &paxosv1.SyncResponse{AgentId: "p1", Keys: map[string]uint64{innerLock: 4}}, nil
			},
			getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
				if req.Key == innerLock {
					return &paxosv1.GetKVEntryResponse{Key: innerLock, Value: holder1Raw, Type: "data", Version: 4}, nil
				}
				return &paxosv1.GetKVEntryResponse{Key: req.Key}, nil
			},
		}
		p2Nested := &syncHookPeer{
			mockPeer: mockPeer{agentID: "p2"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				if p2SyncCalls.Add(1) == 1 {
					return nil, context.DeadlineExceeded
				}
				return &paxosv1.SyncResponse{AgentId: "p2"}, nil
			},
		}
		cell.SetPeers([]PeerClient{p1Nested, p2Nested})
		if err := cell.validateAdopt(context.Background(), slotKey, &paxosv1.ProposalID{Number: 1, AgentId: "ex-holder-0"}, wrapAuthorSlotValue("fresh", "ex-holder-0", "op-z", []byte("zombie"))); err == nil {
			t.Fatalf("expected validateAdopt to continue past outerLock sync timeout and reject ex-holder-0 on innerLock")
		}

		// 5-node cluster with unchosen certificate (3 empty + 2 non-empty): rejecting higher-ballot
		// expired "fresh" orphan must fall back to the lower-ballot CatchUp/p2c promise.
		committedVal := wrapAuthorSlotValue("p2c", "holder-1", "op-c", []byte("committed-5n"))
		promises5 := []*paxosv1.PromiseResponse{
			{AgentId: "self", Promised: true},
			{AgentId: "p3", Promised: true},
			{AgentId: "p4", Promised: true},
			{
				AgentId:              "p1",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 0, AgentId: "p1"},
				HighestAcceptedValue: committedVal,
			},
			{
				AgentId:              "p2",
				Promised:             true,
				HighestAcceptedId:    &paxosv1.ProposalID{Number: 9, AgentId: "ex-holder-0"},
				HighestAcceptedValue: wrapAuthorSlotValue("fresh", "ex-holder-0", "op-z", []byte("zombie")),
			},
		}
		gotID, gotVal, needScrub := cell.proposer.selectSurvivingAdoptedValue(context.Background(), slotKey, promises5, 5)
		if gotID == nil || gotID.GetNumber() != 0 || needScrub {
			t.Fatalf("expected fallback to CatchUp ballot 0 in 5-node unchosen certificate (needScrub=false), got id=%+v needScrub=%v", gotID, needScrub)
		}
		if _, gotPayload := unwrapSlotValue(gotVal); string(gotPayload) != "committed-5n" {
			t.Fatalf("expected fallback payload %q, got %q", "committed-5n", string(gotPayload))
		}
	})

	t.Run("ProposeSlotBeforeFreshAcceptAndDeferSelfAccept", func(t *testing.T) {
		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()

		lockPath := "/bf/_lockable"
		dataKey := lockPath + "/reg"
		slotKey := dataKey + "@1"
		cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:1", "http://127.0.0.1:2")
		checks := 0
		lockErr := errors.New("lease expired during Phase 1")
		cell.SetLockChecker(func(ctx context.Context, key string) error {
			checks++
			if checks >= 2 {
				return lockErr
			}
			return nil
		})
		var acceptCalled atomic.Bool
		p1 := &hookPeer{
			mockPeer: mockPeer{agentID: "p1"},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				acceptCalled.Store(true)
				return &paxosv1.AcceptedResponse{AgentId: "p1", Accepted: false, HighestPromisedId: req.ProposalId}, nil
			},
		}
		p2 := &hookPeer{
			mockPeer: mockPeer{agentID: "p2"},
			acceptFn: func(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
				acceptCalled.Store(true)
				return &paxosv1.AcceptedResponse{AgentId: "p2", Accepted: false, HighestPromisedId: req.ProposalId}, nil
			},
		}
		cell.SetPeers([]PeerClient{p1, p2})
		if won, uncertain, err := cell.ProposeSlot(context.Background(), "/unlocked/k", 1, "op\x01bad", []byte("v"), QuorumMajority); !backoff.IsPermanent(err) || won || uncertain {
			t.Fatalf("expected unlocked ProposeSlot to reject opID with SOH delimiter permanently, got won=%v uncertain=%v err=%v", won, uncertain, err)
		}
		// Transient lockChecker errors must remain retryable (not wrapped in backoff.Permanent).
		cell.SetLockChecker(func(ctx context.Context, key string) error {
			return fmt.Errorf("failed to read lock at %s: %w", lockPath, context.DeadlineExceeded)
		})
		if won, uncertain, err := cell.ProposeSlot(context.Background(), dataKey, 1, "op-trans", []byte("v"), QuorumMajority); err == nil || backoff.IsPermanent(err) || won || uncertain {
			t.Fatalf("expected transient lockChecker error to remain retryable, got won=%v uncertain=%v err=%v", won, uncertain, err)
		}
		// Verify beforeFreshAccept runs after Phase 1 Prepare and aborts Phase 2 permanently.
		checks = 0
		cell.SetLockChecker(func(ctx context.Context, key string) error {
			checks++
			if checks >= 2 {
				return lockErr
			}
			return nil
		})
		p1.mu.Lock()
		p1.calls = nil
		p1.mu.Unlock()
		p2.mu.Lock()
		p2.calls = nil
		p2.mu.Unlock()
		if won, uncertain, err := cell.ProposeSlot(context.Background(), dataKey, 1, "op-exp", []byte("v"), QuorumMajority); !backoff.IsPermanent(err) || won || uncertain || acceptCalled.Load() {
			t.Fatalf("expected beforeFreshAccept to abort Phase 2 permanently, got won=%v uncertain=%v acceptCalled=%v err=%v", won, uncertain, acceptCalled.Load(), err)
		}
		var gotCalls []string
		p1.mu.Lock()
		gotCalls = append(gotCalls, p1.calls...)
		p1.mu.Unlock()
		p2.mu.Lock()
		gotCalls = append(gotCalls, p2.calls...)
		p2.mu.Unlock()
		if len(gotCalls) == 0 {
			t.Fatalf("expected at least one Phase 1 Prepare before beforeFreshAccept abort, got calls=[]")
		}
		for _, c := range gotCalls {
			if c != "Prepare" {
				t.Fatalf("expected only Phase 1 Prepare calls before beforeFreshAccept abort, got calls=%v", gotCalls)
			}
		}

		// deferSelfAccept keeps local acceptor_state unpoisoned when remote peers reject.
		cell.SetLockChecker(func(ctx context.Context, key string) error { return nil })
		p2Cut := &mockPeer{agentID: "p2", err: errors.New("cut")}
		cell.SetPeers([]PeerClient{p1, p2Cut})
		if _, _, err := cell.ProposeSlot(context.Background(), dataKey, 2, "op-rej", []byte("v"), QuorumMajority); err == nil {
			t.Fatalf("expected rejected Phase 2 to fail")
		}
		if _, accID, _, _ := store.GetAcceptorState(dataKey + "@2"); accID != nil {
			t.Fatalf("expected local acceptor_state on %s@2 unpoisoned due to deferSelfAccept, got %+v", dataKey, accID)
		}
		_ = slotKey
	})
}

type endpointsPeer struct {
	mockPeer
	resp *paxosv1.GetPeerEndpointsResponse
}

func (e *endpointsPeer) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	return e.resp, nil
}

func TestCell_EndpointValidationAndSyncMissingEndpoints(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	peers := map[string]state.PeerInfo{
		"self": {ShortName: "self", GRPCAddr: "127.0.0.1:50001", HTTPURL: "http://127.0.0.1:18001"},
		"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:50002", HTTPURL: "http://127.0.0.1:18002"},
		"miss": {ShortName: "miss", GRPCAddr: "", HTTPURL: ""},
	}
	raw, err := json.Marshal(peers)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}
	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:50001", "http://127.0.0.1:18001")

	// UpdatePeerEndpoint preserves existing HTTPURL when httpURL is omitted.
	cell.UpdatePeerEndpoint("p1", "127.0.0.1:50012", "")
	members, _ := store.GetMembers()
	if got := members["p1"]; got.GRPCAddr != "127.0.0.1:50012" || got.HTTPURL != "http://127.0.0.1:18002" {
		t.Fatalf("expected UpdatePeerEndpoint to preserve HTTPURL, got %+v", got)
	}

	// UpdatePeerEndpoint rejects colliding gRPC and HTTP endpoints (including loopback aliases).
	cell.UpdatePeerEndpoint("p1", "localhost:50001", "http://127.0.0.1:18002")
	cell.UpdatePeerEndpoint("p1", "127.0.0.1:50012", "http://localhost:18001")
	members, _ = store.GetMembers()
	if got := members["p1"]; got.GRPCAddr != "127.0.0.1:50012" || got.HTTPURL != "http://127.0.0.1:18002" {
		t.Fatalf("colliding UpdatePeerEndpoint mutated membership: %+v", got)
	}

	// validateMembershipAccept rejects non-canonical endpoints and duplicate/aliased HTTPURLs.
	for _, tc := range []struct {
		name string
		mapV map[string]state.PeerInfo
	}{
		{"non-canonical grpc", map[string]state.PeerInfo{"self": {ShortName: "self", GRPCAddr: "[::ffff:127.0.0.1]:50001"}}},
		{"non-canonical http", map[string]state.PeerInfo{"self": {ShortName: "self", GRPCAddr: "127.0.0.1:50001", HTTPURL: "http://127.0.0.1:18001/"}}},
		{"aliased http", map[string]state.PeerInfo{
			"self": {ShortName: "self", GRPCAddr: "127.0.0.1:50001", HTTPURL: "http://127.0.0.1:18001"},
			"p1":   {ShortName: "p1", GRPCAddr: "127.0.0.1:50012", HTTPURL: "http://localhost:18001"},
		}},
	} {
		b, _ := json.Marshal(tc.mapV)
		if err := cell.validateMembershipAccept(context.Background(), "self", b); err == nil {
			t.Errorf("validateMembershipAccept(%s) succeeded, want error", tc.name)
		}
	}

	// syncMissingEndpoints ignores non-member IDs, nil entries, invalid addresses, and colliding addresses.
	epPeer := &endpointsPeer{
		mockPeer: mockPeer{agentID: "p1"},
		resp: &paxosv1.GetPeerEndpointsResponse{
			Endpoints: map[string]*paxosv1.EndpointInfo{
				"unknown-peer": {HostPort: "127.0.0.1:50099"},
				"miss":         nil,
			},
		},
	}
	cell.SetPeers([]PeerClient{epPeer})
	syncCtx, syncCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer syncCancel()
	cell.syncMissingEndpoints(syncCtx)
	cell.mu.Lock()
	missCount := cell.missedEndpointCount["miss"]
	cell.mu.Unlock()
	if missCount != 1 {
		t.Fatalf("expected missedEndpointCount[miss] == 1 after unknown/nil EndpointInfo, got %d", missCount)
	}
	members, _ = store.GetMembers()
	if _, ok := members["unknown-peer"]; ok {
		t.Fatalf("syncMissingEndpoints unexpectedly added unknown-peer")
	}

	// Peer certificate canonicalization (PEM->DER), ID binding, and static expiry independence.
	idA, err := identity.Generate("cert-a")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	idB, err := identity.Generate("cert-b")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	pemA := identity.MarshalCertificate(idA.Certificate)
	if err := cell.ProposeMembership(context.Background(), idA.AgentID(), state.PeerInfo{
		ShortName: "cert-a", GRPCAddr: "127.0.0.1:50021", Certificate: pemA,
	}); err != nil {
		t.Fatalf("ProposeMembership with valid PEM cert failed: %v", err)
	}
	members, _ = store.GetMembers()
	if !bytes.Equal(members[idA.AgentID()].Certificate, idA.Certificate.Raw) {
		t.Fatalf("expected ProposeMembership to canonicalize PEM cert to DER")
	}
	if err := cell.ProposeMembership(context.Background(), idA.AgentID(), state.PeerInfo{
		ShortName: "cert-a", GRPCAddr: "127.0.0.1:50021", Certificate: idB.Certificate.Raw,
	}); err == nil {
		t.Fatalf("expected ProposeMembership to reject mismatched certificate agent_id")
	}
	pemMap, _ := json.Marshal(map[string]state.PeerInfo{
		idA.AgentID(): {ShortName: "cert-a", GRPCAddr: "127.0.0.1:50021", Certificate: pemA},
	})
	if err := cell.validateMembershipAccept(context.Background(), "self", pemMap); err == nil {
		t.Fatalf("expected validateMembershipAccept to reject non-canonical PEM certificate bytes")
	}
	priv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	expTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(77), Subject: pkix.Name{CommonName: "exp-peer"},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(-time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature,
	}
	expDER, _ := x509.CreateCertificate(rand.Reader, expTmpl, expTmpl, &priv.PublicKey, priv)
	expCert, _ := x509.ParseCertificate(expDER)
	expID := (&identity.Identity{Certificate: expCert}).AgentID()
	expMembers, _ := store.GetMembers()
	expMembers[expID] = state.PeerInfo{ShortName: "exp-peer", GRPCAddr: "127.0.0.1:50022", Certificate: expDER}
	expMap, _ := json.Marshal(expMembers)
	if err := cell.validateMembershipAccept(context.Background(), "self", expMap); err != nil {
		t.Fatalf("expected static validateMembershipAccept to tolerate already-expired cert across replays, got %v", err)
	}
	if err := cell.ProposeMembership(context.Background(), expID, state.PeerInfo{
		ShortName: "exp-peer", GRPCAddr: "127.0.0.1:50022", Certificate: expDER,
	}); err == nil {
		t.Fatalf("expected ProposeMembership to reject newly proposed expired cert")
	}
}

func TestCell_StrictJSONTokenAndLockLeaseInvariants(t *testing.T) {
	dir := t.TempDir()
	store, err := state.NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	peers := map[string]state.PeerInfo{
		"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:50001"},
		"p1":   {ShortName: "Peer1", GRPCAddr: "127.0.0.1:50002"},
	}
	raw, _ := json.Marshal(peers)
	if err := store.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}
	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:50001", "")

	// Invalid opID tokens rejected before any consensus work.
	for _, badOp := range []string{"", "-op", ".op", "op.", "a..b", "op with space", "op\x00x", "op\x1bx"} {
		if _, _, err := cell.ProposeSlot(context.Background(), "/tok/k", 1, badOp, []byte("v"), QuorumMajority); err == nil {
			t.Errorf("ProposeSlot(%q) succeeded, want error", badOp)
		}
		if _, err := cell.ResolveSlot(context.Background(), "/tok/k", 1, badOp, []byte("v"), QuorumMajority); err == nil {
			t.Errorf("ResolveSlot(%q) succeeded, want error", badOp)
		}
	}

	// hasLocalActiveLock rejects unknown-field, trailing-token, and far-future leases.
	farFuture := time.Now().Add(48 * time.Hour).UnixNano()
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"unknown_field", fmt.Sprintf(`{"agent_id":"self","expires_at":%d,"extra":1}`, time.Now().Add(time.Minute).UnixNano())},
		{"trailing_token", fmt.Sprintf(`{"agent_id":"self","expires_at":%d}{}`, time.Now().Add(time.Minute).UnixNano())},
		{"far_future", fmt.Sprintf(`{"agent_id":"self","expires_at":%d}`, farFuture)},
		{"pre_floor", `{"agent_id":"self","expires_at":1}`},
	} {
		lockKey := "/strict/" + tc.name + "/_lockable"
		if err := store.CommitKV(lockKey, []byte(tc.raw), "data", 1); err != nil {
			t.Fatalf("CommitKV(%s): %v", lockKey, err)
		}
		if cell.hasLocalActiveLock(lockKey, "self") {
			t.Errorf("hasLocalActiveLock(%s) returned true for %s", tc.name, tc.raw)
		}
	}

	// ProposeMembership rejects invalid agent_id and short_name before consensus.
	if err := cell.ProposeMembership(context.Background(), "-bad", state.PeerInfo{
		ShortName: "Valid", GRPCAddr: "127.0.0.1:50031",
	}); err == nil {
		t.Fatalf("expected ProposeMembership to reject invalid agent_id")
	}
	for _, badSN := range []string{"ansi\x1b[31mname", "a.b", "bidi\u202ex"} {
		if err := cell.ProposeMembership(context.Background(), "valid-id", state.PeerInfo{
			ShortName: badSN, GRPCAddr: "127.0.0.1:50031",
		}); err == nil {
			t.Errorf("expected ProposeMembership to reject ShortName %q", badSN)
		}
	}

	// Strict JSON enforcement on membership accept and local membership apply.
	corruptPeers := []byte(`{"self":{"short_name":"Self","extra":true}}`)
	if err := cell.validateMembershipAccept(context.Background(), "self", corruptPeers); err == nil {
		t.Fatalf("expected validateMembershipAccept to reject unknown field in peers map")
	}
	cell.ApplyMembershipChange(corruptPeers)
	membersAfter, mErr := store.GetMembers()
	if mErr != nil || len(membersAfter) != 2 || membersAfter["self"].ShortName != "Self" || membersAfter["p1"].ShortName != "Peer1" {
		t.Fatalf("expected ApplyMembershipChange to preserve existing members on corrupt payload, got members=%+v err=%v", membersAfter, mErr)
	}

	// Close store (EXCLUSIVE locking_mode), corrupt /_internal/peers directly in
	// SQLite, and confirm state.NewStore fails closed on reload.
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(dir, "paxos.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := db.Exec("UPDATE kv_store SET value = ? WHERE key = ?", corruptPeers, constants.PeersKey); err != nil {
		db.Close()
		t.Fatalf("corrupt peers UPDATE: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	if reopened, rErr := state.NewStore(dir); rErr == nil {
		reopened.Close()
		t.Fatalf("expected state.NewStore to fail closed on corrupt /_internal/peers")
	}
}

func TestCell_LockRecordFencingAndTrailingSlash(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("holder-1", store, nil, NewAcceptor("holder-1", nil, store), nil, "127.0.0.1:50001", "")
	if err := cell.Propose(context.Background(), "/rec/_lockable", []byte("x"), QuorumMajority); err == nil {
		t.Fatalf("expected Cell.Propose to reject _lockable lock-record key")
	}

	called := false
	custom := func(ctx context.Context, key string) error { called = true; return nil }
	cell.SetDefaultLockChecker(custom)
	cell.SetDefaultLockChecker(func(ctx context.Context, key string) error { return errors.New("should-not-override") })
	if err := cell.getLockChecker()(context.Background(), "/k"); err != nil || !called {
		t.Fatalf("expected SetDefaultLockChecker to set only when nil, called=%v err=%v", called, err)
	}

	lockKey := "/rec/_lockable"
	now := time.Now()
	holder1Raw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: now.Add(30 * time.Second).UnixNano()})
	otherRaw, _ := json.Marshal(lockLeaseRecord{AgentID: "other-2", ExpiresAt: now.Add(30 * time.Second).UnixNano()})
	expiredRaw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: now.Add(-10 * time.Second).UnixNano()})
	if err := store.CommitKV(lockKey, holder1Raw, "data", 1); err != nil {
		t.Fatalf("CommitKV lock: %v", err)
	}

	// Trailing-slash key under active lock must be rejected for non-holder.
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "other-2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-2"},
		Key:        lockKey + "/@1",
		Value:      wrapAuthorSlotValue("fresh", "other-2", "op-ts", []byte("bypass")),
	}); err == nil {
		t.Fatalf("expected validateAccept to reject trailing-slash key from non-holder")
	}

	// Lock-record slot itself rejects non-holder delete/overwrite and corrupt/foreign/expired payloads.
	badAccepts := []struct {
		name   string
		sender string
		val    []byte
	}{
		{"non_holder_delete", "other-2", []byte{}},
		{"non_holder_steal", "other-2", otherRaw},
		{"holder_corrupt_payload", "holder-1", []byte("{bad")},
		{"holder_foreign_agent_payload", "holder-1", otherRaw},
		{"holder_expired_payload", "holder-1", expiredRaw},
	}
	for _, tc := range badAccepts {
		if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
			AgentId:    tc.sender,
			ProposalId: &paxosv1.ProposalID{Number: 2, AgentId: tc.sender},
			Key:        lockKey + "@2",
			Value:      wrapAuthorSlotValue("fresh", tc.sender, "op-bad", tc.val),
		}); err == nil {
			t.Errorf("validateAccept(%s) unexpectedly succeeded", tc.name)
		}
		if err := cell.validateAdopt(context.Background(), lockKey+"@2", &paxosv1.ProposalID{Number: 2, AgentId: tc.sender}, wrapAuthorSlotValue("fresh", tc.sender, "op-bad", tc.val)); err == nil {
			t.Errorf("validateAdopt(%s) unexpectedly succeeded", tc.name)
		}
	}

	// Own renewal and release succeed; p2c adoption succeeds.
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "holder-1",
		ProposalId: &paxosv1.ProposalID{Number: 2, AgentId: "holder-1"},
		Key:        lockKey + "@2",
		Value:      wrapAuthorSlotValue("fresh", "holder-1", "op-ren", holder1Raw),
	}); err != nil {
		t.Fatalf("expected holder renewal Accept to succeed, got %v", err)
	}
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "holder-1",
		ProposalId: &paxosv1.ProposalID{Number: 2, AgentId: "holder-1"},
		Key:        lockKey + "@2",
		Value:      wrapAuthorSlotValue("fresh", "holder-1", "op-rel", []byte{}),
	}); err != nil {
		t.Fatalf("expected holder release Accept to succeed, got %v", err)
	}
	if err := cell.validateAdopt(context.Background(), lockKey+"@2", &paxosv1.ProposalID{Number: 2, AgentId: "other-2"}, wrapAuthorSlotValue("p2c", "other-2", "op-p2c", otherRaw)); err != nil {
		t.Fatalf("expected p2c lock-record adopt to succeed, got %v", err)
	}

	// Expired foreign lock may be taken over; corrupt existing lock fails closed.
	if err := store.CommitKV(lockKey, expiredRaw, "data", 2); err != nil {
		t.Fatalf("CommitKV expired: %v", err)
	}
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "other-2",
		ProposalId: &paxosv1.ProposalID{Number: 3, AgentId: "other-2"},
		Key:        lockKey + "@3",
		Value:      wrapAuthorSlotValue("fresh", "other-2", "op-take", otherRaw),
	}); err != nil {
		t.Fatalf("expected expired lock takeover Accept to succeed, got %v", err)
	}
	if err := store.CommitKV(lockKey, []byte("{corrupt"), "data", 3); err != nil {
		t.Fatalf("CommitKV corrupt: %v", err)
	}
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "other-2",
		ProposalId: &paxosv1.ProposalID{Number: 4, AgentId: "other-2"},
		Key:        lockKey + "@4",
		Value:      wrapAuthorSlotValue("fresh", "other-2", "op-c", otherRaw),
	}); err == nil {
		t.Fatalf("expected corrupt existing lock record to fail closed")
	}
}

func TestCell_LockRecordPeerSyncNestedAndCanceledContext(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	now := time.Now()
	outerLock := "/n/_lockable"
	innerLock := outerLock + "/b/_lockable"
	holder1Raw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: now.Add(30 * time.Second).UnixNano()})
	otherRaw, _ := json.Marshal(lockLeaseRecord{AgentID: "other-2", ExpiresAt: now.Add(30 * time.Second).UnixNano()})
	expiredRaw, _ := json.Marshal(lockLeaseRecord{AgentID: "holder-1", ExpiresAt: now.Add(-10 * time.Second).UnixNano()})

	// Seed stale local holder-1 lease while peer has newer other-2 lease.
	if err := store.CommitKV(outerLock, holder1Raw, "data", 1); err != nil {
		t.Fatalf("CommitKV outer: %v", err)
	}
	if err := store.CommitKV(innerLock, holder1Raw, "data", 1); err != nil {
		t.Fatalf("CommitKV inner: %v", err)
	}

	var syncFail atomic.Bool
	peer := &syncHookPeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			if syncFail.Load() {
				return nil, errors.New("partitioned")
			}
			return &paxosv1.SyncResponse{
				AgentId: "peer-1",
				Keys:    map[string]uint64{outerLock: 1, innerLock: 2},
			}, nil
		},
		getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
			if req.Key == innerLock {
				return &paxosv1.GetKVEntryResponse{Key: innerLock, Value: otherRaw, Type: "data", Version: 2}, nil
			}
			return &paxosv1.GetKVEntryResponse{Key: req.Key, Value: holder1Raw, Type: "data", Version: 1}, nil
		},
	}

	cell := NewCell("holder-1", store, nil, NewAcceptor("holder-1", nil, store), nil, "127.0.0.1:50001", "")
	cell.SetLockChecker(func(ctx context.Context, key string) error { return nil })
	cell.SetPeers([]PeerClient{peer})

	// Nested lock record: outer lock held by holder-1, but peer refresh pulls
	// newer innerLock held by other-2 -> validateAccept must reject.
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "holder-1",
		ProposalId: &paxosv1.ProposalID{Number: 3, AgentId: "holder-1"},
		Key:        innerLock + "@3",
		Value:      wrapAuthorSlotValue("fresh", "holder-1", "op-nested", holder1Raw),
	}); err == nil {
		t.Fatalf("expected validateAccept to refresh innerLock from peer and reject foreign holder")
	}

	// Sync error fails closed on validateAccept even with local unexpired lease.
	syncFail.Store(true)
	if err := cell.validateAccept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "holder-1",
		ProposalId: &paxosv1.ProposalID{Number: 2, AgentId: "holder-1"},
		Key:        outerLock + "@2",
		Value:      wrapAuthorSlotValue("fresh", "holder-1", "op-sync-fail", holder1Raw),
	}); err == nil {
		t.Fatalf("expected validateAccept to fail closed when peer SyncKeyQuorum fails")
	}

	// Canceled context in verifyLockRecordMutation (failOpenOnSyncErr=true)
	// must still validate local state and proposed payload instead of returning nil.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cell.verifyLockRecordMutation(canceledCtx, innerLock, "holder-1", holder1Raw, true); err == nil {
		t.Fatalf("expected canceled verifyLockRecordMutation to still reject active foreign lease")
	}
	if err := cell.verifyLockRecordMutation(canceledCtx, outerLock, "holder-1", expiredRaw, true); err == nil {
		t.Fatalf("expected canceled verifyLockRecordMutation to still reject expired proposed lease")
	}
	if err := cell.verifyLockRecordMutation(canceledCtx, outerLock, "holder-1", otherRaw, true); err == nil || !strings.Contains(err.Error(), "author") {
		t.Fatalf("expected author mismatch error on canceled ctx, got %v", err)
	}
	if err := cell.verifyLockRecordMutation(canceledCtx, outerLock, "holder-1", holder1Raw, true); err != nil {
		t.Fatalf("expected valid local+payload check on canceled ctx to pass, got %v", err)
	}
}

type closeTrackPeer struct {
	syncHookPeer
	addr       string
	closed     atomic.Bool
	closeCount atomic.Int32
	closeErr   error
	pingFn     func(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error)
}

func (p *closeTrackPeer) Close() error {
	p.closed.Store(true)
	p.closeCount.Add(1)
	return p.closeErr
}

func (p *closeTrackPeer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	if p.pingFn != nil {
		return p.pingFn(ctx, req)
	}
	return &paxosv1.PingResponse{AgentId: p.agentID, Nonce: req.Nonce, HostPort: p.addr}, nil
}

func TestCell_EndpointRotationRedialsAndClosesStaleClients(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	var dialedAddrs []string
	clients := make(map[string]*closeTrackPeer)
	var failDial atomic.Bool
	factory := func(id, addr string) (PeerClient, error) {
		dialedAddrs = append(dialedAddrs, addr)
		if failDial.Load() {
			return nil, errors.New("dial failed")
		}
		p := &closeTrackPeer{syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: id}}, addr: addr}
		clients[addr] = p
		return p, nil
	}

	commitPeers := func(ver uint64, addr string) {
		raw, _ := json.Marshal(map[string]state.PeerInfo{
			"self":   {ShortName: "self", GRPCAddr: "127.0.0.1:41000"},
			"peer-1": {ShortName: "p1", GRPCAddr: addr},
		})
		if err := store.CommitKV(constants.PeersKey, raw, "membership", ver); err != nil {
			t.Fatalf("CommitKV v%d: %v", ver, err)
		}
	}

	commitPeers(1, "127.0.0.1:41001")
	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:41000", "http://127.0.0.1:18080")

	// Initial refresh dials 41001; repeat refresh reuses without redialing.
	cell.refreshPeers(context.Background())
	cell.refreshPeers(context.Background())
	if len(dialedAddrs) != 1 || dialedAddrs[0] != "127.0.0.1:41001" {
		t.Fatalf("unexpected initial/repeat dials (want single dial): %v", dialedAddrs)
	}
	c1 := clients["127.0.0.1:41001"]
	if c1.closed.Load() {
		t.Fatalf("expected active client c1 to stay open")
	}

	// pingNode with a rotated target address must bypass stale cached c1.
	if err := cell.pingNode(context.Background(), "peer-1", state.PeerInfo{ShortName: "p1", GRPCAddr: "127.0.0.1:41009"}); err != nil {
		t.Fatalf("pingNode rotated addr failed: %v", err)
	}
	if len(dialedAddrs) != 2 || dialedAddrs[1] != "127.0.0.1:41009" || !clients["127.0.0.1:41009"].closed.Load() {
		t.Fatalf("expected pingNode to dial temp client for rotated addr and close it, dials=%v", dialedAddrs)
	}

	// Rotating GRPCAddr in membership redials 41002 and closes stale c1.
	commitPeers(2, "127.0.0.1:41002")
	cell.refreshPeers(context.Background())
	c2 := clients["127.0.0.1:41002"]
	if c2 == nil || !c1.closed.Load() || c2.closed.Load() {
		t.Fatalf("expected c1 closed and c2 active after rotation: c1.closed=%v c2=%v", c1.closed.Load(), c2)
	}

	// Redial failure on next rotation closes stale c2.
	failDial.Store(true)
	commitPeers(3, "127.0.0.1:41003")
	cell.refreshPeers(context.Background())
	if !c2.closed.Load() || len(cell.GetActivePeers()) != 0 {
		t.Fatalf("expected c2 closed and 0 active peers after failed redial")
	}

	// Clearing GRPCAddr closes the cached client.
	failDial.Store(false)
	commitPeers(4, "127.0.0.1:41004")
	cell.refreshPeers(context.Background())
	c4 := clients["127.0.0.1:41004"]
	commitPeers(5, "")
	cell.refreshPeers(context.Background())
	if c4 == nil || !c4.closed.Load() || len(cell.GetActivePeers()) != 0 {
		t.Fatalf("expected c4 closed when GRPCAddr cleared")
	}

	// CheckAndRejoin clears invalid selfInfo.ShortName and ignores invalid
	// store.GetShortName() values before rejoining, and bypasses stale cached clients.
	rejoinDir := t.TempDir()
	rStore, err := state.NewStore(rejoinDir)
	if err != nil {
		t.Fatalf("NewStore rejoin: %v", err)
	}
	_ = rStore.Close()
	rawDB, err := sql.Open("sqlite3", filepath.Join(rejoinDir, "paxos.db"))
	if err != nil {
		t.Fatalf("sql.Open rejoin: %v", err)
	}
	if _, err := rawDB.Exec("INSERT INTO agent_info (key, value) VALUES ('short_name', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", "store\x1bbad"); err != nil {
		rawDB.Close()
		t.Fatalf("seed invalid short_name: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("rawDB.Close: %v", err)
	}
	rStore, err = state.NewStore(rejoinDir)
	if err != nil {
		t.Fatalf("reopen rStore: %v", err)
	}
	defer rStore.Close()

	evictedRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"peer-1": {ShortName: "p1", GRPCAddr: "127.0.0.1:41005"},
	})
	if err := rStore.CommitKV(constants.PeersKey, evictedRaw, "membership", 6); err != nil {
		t.Fatalf("CommitKV evicted: %v", err)
	}
	var seenSN string
	var staleJoinCalled atomic.Bool
	stalePeer := &rejoinMockPeer{
		syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: "peer-1"}},
		joinFn: func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
			staleJoinCalled.Store(true)
			return &paxosv1.JoinClusterResponse{AgentId: "peer-1", Success: false, Message: "stale"}, nil
		},
	}
	rPeer := &rejoinMockPeer{
		syncHookPeer: syncHookPeer{
			mockPeer: mockPeer{agentID: "peer-1"},
			syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
				return &paxosv1.SyncResponse{AgentId: "peer-1", Keys: map[string]uint64{constants.PeersKey: 6}}, nil
			},
			getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
				return &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: evictedRaw, Type: "membership", Version: 6}, nil
			},
		},
		joinFn: func(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
			seenSN = req.GetShortName()
			return &paxosv1.JoinClusterResponse{AgentId: "peer-1", Success: false, Message: "stop"}, nil
		},
	}
	rCell := NewCell("self", rStore, nil, NewAcceptor("self", nil, rStore), func(id, addr string) (PeerClient, error) {
		return rPeer, nil
	}, "127.0.0.1:41000", "http://127.0.0.1:18080")
	rCell.mu.Lock()
	rCell.peers["peer-1"] = stalePeer
	rCell.peerAddrs["peer-1"] = "127.0.0.1:41999"
	rCell.mu.Unlock()
	rCell.SetSelfInfo(state.PeerInfo{ShortName: "bad\x1bname", GRPCAddr: "127.0.0.1:41000", HTTPURL: "http://127.0.0.1:18080"})
	_ = rCell.CheckAndRejoin(context.Background())
	if staleJoinCalled.Load() {
		t.Fatalf("expected CheckAndRejoin to bypass stale cached client")
	}
	if seenSN == "" || seenSN == "bad\x1bname" || seenSN == "store\x1bbad" || seenSN == "PendingName" || validate.ValidateShortName(seenSN) != nil {
		t.Fatalf("expected CheckAndRejoin to replace invalid ShortName with valid name, got %q", seenSN)
	}

	// SetPeers sets manualPeers=true so pingNode reuses the registered client without dialing.
	var manualPingCalled atomic.Bool
	manualPeer := &closeTrackPeer{
		syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: "manual-1"}},
		pingFn: func(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
			manualPingCalled.Store(true)
			return &paxosv1.PingResponse{AgentId: "manual-1", Nonce: req.Nonce}, nil
		},
	}
	cell.SetPeers([]PeerClient{manualPeer})
	dialsBefore := len(dialedAddrs)
	if err := cell.pingNode(context.Background(), "manual-1", state.PeerInfo{ShortName: "m1", GRPCAddr: "127.0.0.1:49999"}); err != nil {
		t.Fatalf("manual pingNode failed: %v", err)
	}
	if !manualPingCalled.Load() || len(dialedAddrs) != dialsBefore {
		t.Fatalf("expected SetPeers manual client reused without dialing, ping=%v dials=%d->%d", manualPingCalled.Load(), dialsBefore, len(dialedAddrs))
	}
}

func TestCell_CatchUpKeyTypeBindingAndPreWriteValidation(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:50001", "")
	// Seed known membership so we can confirm hijack attempts leave it intact.
	origPeersRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"self": {ShortName: "Self", GRPCAddr: "127.0.0.1:50001"},
	})
	if err := store.CommitKV(constants.PeersKey, origPeersRaw, "membership", 1); err != nil {
		t.Fatalf("seed peers: %v", err)
	}

	// 1. Cross-key response substitution rejected without writing store or acceptor_state.
	subPeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/public/k", Value: []byte("spoof"), Type: "data", Version: 2},
	}
	if err := cell.catchUp(context.Background(), subPeer, "/target/k"); err == nil {
		t.Fatalf("expected catchUp to reject cross-key substitution")
	}
	if _, _, ver, _, _ := store.GetKVEntry("/target/k"); ver != 0 {
		t.Fatalf("expected /target/k untouched, got ver=%d", ver)
	}

	// 2. Type="membership" on non-PeersKey rejected without mutating store.members.
	evilPeersRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"attacker": {ShortName: "Evil", GRPCAddr: "127.0.0.1:59999"},
	})
	hijackPeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/evil/k", Value: evilPeersRaw, Type: "membership", Version: 3},
	}
	if err := cell.catchUp(context.Background(), hijackPeer, "/evil/k"); err == nil {
		t.Fatalf("expected catchUp to reject Type=membership on non-PeersKey")
	}
	if m, _ := store.GetMembers(); len(m) != 1 || m["attacker"].ShortName != "" {
		t.Fatalf("expected store.members untouched after hijack attempt, got %+v", m)
	}
	if _, _, ver, _, _ := store.GetKVEntry("/evil/k"); ver != 0 {
		t.Fatalf("expected /evil/k uncommitted after hijack attempt, got ver=%d", ver)
	}
	if pID, aID, aVal, err := store.GetAcceptorState("/evil/k@3"); err != nil || pID != nil || aID != nil || len(aVal) != 0 {
		t.Fatalf("expected /evil/k@3 acceptor_state clean after hijack attempt, got p=%+v a=%+v v=%q err=%v", pID, aID, aVal, err)
	}

	// 3. Type="data" on PeersKey rejected.
	wrongTypePeers := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: origPeersRaw, Type: "data", Version: 2},
	}
	if err := cell.catchUp(context.Background(), wrongTypePeers, constants.PeersKey); err == nil {
		t.Fatalf("expected catchUp to reject Type=data on PeersKey")
	}

	// 4. Version-0 response carrying value, type, or empty key rejected; nil/invalid key rejected.
	v0Bad := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/v0/k", Value: []byte("phantom"), Type: "data", Version: 0},
	}
	if err := cell.catchUp(context.Background(), v0Bad, "/v0/k"); err == nil {
		t.Fatalf("expected catchUp to reject non-empty version-0 response")
	}
	v0EmptyKey := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "", Version: 0},
	}
	if err := cell.catchUp(context.Background(), v0EmptyKey, "/v0/k"); err == nil {
		t.Fatalf("expected catchUp to reject version-0 response with empty key")
	}
	nilPeer := &kvResponsePeer{mockPeer: mockPeer{agentID: "peer-1"}, kvResp: nil}
	if err := cell.catchUp(context.Background(), nilPeer, "/nil/k"); err == nil {
		t.Fatalf("expected catchUp to reject nil response")
	}
	if err := cell.catchUp(context.Background(), nilPeer, "relative"); err == nil {
		t.Fatalf("expected catchUp to reject invalid key")
	}

	// 5. Corrupt PeersKey payload fails atomically without writing acceptor_state.
	corruptPeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: []byte("{corrupt"), Type: "membership", Version: 99},
	}
	if err := cell.catchUp(context.Background(), corruptPeer, constants.PeersKey); err == nil {
		t.Fatalf("expected catchUp to reject corrupt PeersKey payload")
	}
	if pID, aID, aVal, err := store.GetAcceptorState(constants.PeersKey + "@99"); err != nil || pID != nil || aID != nil || len(aVal) != 0 {
		t.Fatalf("expected acceptor_state /_internal/peers@99 clean after failed CommitKV, got p=%+v a=%+v v=%q err=%v", pID, aID, aVal, err)
	}

	// 6. Happy-path catchUp commits kv_store and seeds acceptor_state atomically;
	// stale catchUp leaves acceptor_state untouched.
	okPeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-ok"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/ok/k", Value: []byte("good"), Type: "data", Version: 2},
	}
	if err := cell.catchUp(context.Background(), okPeer, "/ok/k"); err != nil {
		t.Fatalf("expected happy-path catchUp to succeed, got %v", err)
	}
	if got, valType, ver, _, err := store.GetKVEntry("/ok/k"); err != nil || ver != 2 || valType != "data" || string(got) != "good" {
		t.Fatalf("unexpected kv_store after happy-path catchUp: got=%q type=%q ver=%d err=%v", got, valType, ver, err)
	}
	if _, aID, _, err := store.GetAcceptorState("/ok/k@2"); err != nil || aID == nil || aID.Number != 0 || aID.AgentId != "peer-ok" {
		t.Fatalf("expected synthetic ballot 0 seeded on /ok/k@2, got aID=%+v err=%v", aID, err)
	}
	stalePeer := &kvResponsePeer{
		mockPeer: mockPeer{agentID: "peer-stale"},
		kvResp:   &paxosv1.GetKVEntryResponse{Key: "/ok/k", Value: []byte("stale"), Type: "data", Version: 2},
	}
	if err := cell.catchUp(context.Background(), stalePeer, "/ok/k"); err != nil {
		t.Fatalf("expected stale catchUp to no-op cleanly, got %v", err)
	}
	if _, aID, _, err := store.GetAcceptorState("/ok/k@2"); err != nil || aID == nil || aID.AgentId != "peer-ok" {
		t.Fatalf("expected stale catchUp not to overwrite acceptor_state, got aID=%+v err=%v", aID, err)
	}
}

func TestCell_CloseAndPostCloseInvariants(t *testing.T) {
	// 1. Nil receiver is a safe no-op.
	var nilCell *Cell
	if err := nilCell.Close(); err != nil {
		t.Fatalf("expected nil Cell.Close() = nil, got %v", err)
	}

	// 2. Close joins peer errors, closes each peer exactly once, and is idempotent.
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	errP1 := errors.New("close p1 failed")
	errP2 := errors.New("close p2 failed")
	rawPeers, _ := json.Marshal(map[string]state.PeerInfo{
		"self":   {ShortName: "self", GRPCAddr: "127.0.0.1:42000"},
		"peer-1": {ShortName: "p1", GRPCAddr: "127.0.0.1:42001"},
		"peer-2": {ShortName: "p2", GRPCAddr: "127.0.0.1:42002"},
	})
	if err := store.CommitKV(constants.PeersKey, rawPeers, "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}

	var dialCount atomic.Int32
	var clientsMu sync.Mutex
	clients := make(map[string]*closeTrackPeer)
	factory := func(id, addr string) (PeerClient, error) {
		dialCount.Add(1)
		p := &closeTrackPeer{
			syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: id}},
			addr:         addr,
		}
		if id == "peer-1" {
			p.closeErr = errP1
		} else if id == "peer-2" {
			p.closeErr = errP2
		}
		clientsMu.Lock()
		clients[id] = p
		clientsMu.Unlock()
		return p, nil
	}

	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), factory, "127.0.0.1:42000", "http://127.0.0.1:18200")
	if got := len(cell.GetActivePeers()); got != 2 {
		t.Fatalf("expected 2 active peers before Close, got %d", got)
	}
	closeErr := cell.Close()
	if !errors.Is(closeErr, errP1) || !errors.Is(closeErr, errP2) {
		t.Fatalf("expected joined close errors (p1, p2), got %v", closeErr)
	}
	if err := cell.Close(); err != nil {
		t.Fatalf("expected second Close() to return nil, got %v", err)
	}
	for id, p := range clients {
		if got := p.closeCount.Load(); got != 1 {
			t.Fatalf("expected peer %s closed exactly once, got %d", id, got)
		}
	}
	if got := len(cell.GetActivePeers()); got != 0 {
		t.Fatalf("expected 0 active peers after Close, got %d", got)
	}
	cell.proposer.mu.Lock()
	propPeerCount := len(cell.proposer.peers)
	cell.proposer.mu.Unlock()
	if propPeerCount != 0 {
		t.Fatalf("expected proposer peers cleared after Close, got %d", propPeerCount)
	}

	// 2b. Closing a cell whose peers were installed via SetPeers closes them.
	mStore, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore manual: %v", err)
	}
	defer mStore.Close()
	mPeer := &closeTrackPeer{syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: "manual-1"}}}
	mCell := NewCell("self", mStore, nil, NewAcceptor("self", nil, mStore), nil, "127.0.0.1:42010", "")
	mCell.SetPeers([]PeerClient{mPeer})
	if err := mCell.Close(); err != nil {
		t.Fatalf("mCell.Close: %v", err)
	}
	if got := mPeer.closeCount.Load(); got != 1 {
		t.Fatalf("expected manual peer closed once, got %d", got)
	}
	mCell.proposer.mu.Lock()
	mPropPeers := len(mCell.proposer.peers)
	mCell.proposer.mu.Unlock()
	if mPropPeers != 0 {
		t.Fatalf("expected mCell proposer peers cleared, got %d", mPropPeers)
	}

	// 3. Post-Close calls neither dial peerFactory nor retain peers.
	dialsAfterClose := dialCount.Load()
	cell.refreshPeers(context.Background())
	if err := cell.ensurePeers(context.Background()); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected ensurePeers after Close to return closed error, got %v", err)
	}
	if _, _, _, err := cell.ActivePeersSnapshot(context.Background()); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected ActivePeersSnapshot after Close to return closed error, got %v", err)
	}
	if err := cell.pingNode(context.Background(), "peer-1", state.PeerInfo{ShortName: "p1", GRPCAddr: "127.0.0.1:42001"}); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected pingNode after Close to return closed error, got %v", err)
	}
	evictedRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"peer-1": {ShortName: "p1", GRPCAddr: "127.0.0.1:42001"},
	})
	if err := store.CommitKV(constants.PeersKey, evictedRaw, "membership", 2); err != nil {
		t.Fatalf("CommitKV evicted: %v", err)
	}
	if err := cell.CheckAndRejoin(context.Background()); err != nil {
		t.Fatalf("expected CheckAndRejoin after Close to return nil, got %v", err)
	}
	// CheckAndRejoin also returns nil cleanly after both cell.Close() and store.Close().
	csStore, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore closed-store: %v", err)
	}
	csCell := NewCell("self", csStore, nil, NewAcceptor("self", nil, csStore), factory, "127.0.0.1:42020", "")
	_ = csCell.Close()
	_ = csStore.Close()
	if err := csCell.CheckAndRejoin(context.Background()); err != nil {
		t.Fatalf("expected CheckAndRejoin after cell+store Close to return nil, got %v", err)
	}
	cell.SetPeers([]PeerClient{&closeTrackPeer{syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: "peer-x"}}}})
	if got := len(cell.GetActivePeers()); got != 0 {
		t.Fatalf("expected SetPeers after Close to be ignored, got %d active peers", got)
	}
	if got := dialCount.Load(); got != dialsAfterClose {
		t.Fatalf("expected zero dials after Close, got %d -> %d", dialsAfterClose, got)
	}

	// 4. Deterministic barrier overlap: in-flight refreshPeers + concurrent
	// Close, Close, pingNode, CheckAndRejoin, SetPeers, and ActivePeersSnapshot.
	rStore, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore race: %v", err)
	}
	defer rStore.Close()
	if err := rStore.CommitKV(constants.PeersKey, rawPeers, "membership", 1); err != nil {
		t.Fatalf("CommitKV race peers: %v", err)
	}
	inFactory := make(chan struct{})
	releaseFactory := make(chan struct{})
	var factoryOnce sync.Once
	var spawnedMu sync.Mutex
	var spawned []*closeTrackPeer
	raceFactory := func(id, addr string) (PeerClient, error) {
		p := &closeTrackPeer{
			syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: id}},
			addr:         addr,
			pingFn: func(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
				return &paxosv1.PingResponse{AgentId: id, Nonce: req.Nonce}, nil
			},
		}
		spawnedMu.Lock()
		spawned = append(spawned, p)
		spawnedMu.Unlock()
		factoryOnce.Do(func() {
			close(inFactory)
			<-releaseFactory
		})
		return p, nil
	}
	raceCell := NewCell("self", rStore, nil, NewAcceptor("self", nil, rStore), nil, "127.0.0.1:42000", "http://127.0.0.1:18200")
	raceCell.peerFactory = raceFactory

	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		raceCell.refreshPeers(context.Background())
	}()
	<-inFactory

	var closeStarted atomic.Bool
	var closeFinished atomic.Bool
	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		defer wg.Done()
		closeStarted.Store(true)
		_ = raceCell.Close()
		closeFinished.Store(true)
	}()
	go func() {
		defer wg.Done()
		// Wait until Close has been initiated, then exercise second concurrent Close.
		for !closeStarted.Load() {
			time.Sleep(time.Millisecond)
		}
		_ = raceCell.Close()
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			_ = raceCell.pingNode(context.Background(), "peer-1", state.PeerInfo{ShortName: "p1", GRPCAddr: "127.0.0.1:42001"})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			_ = raceCell.CheckAndRejoin(context.Background())
			raceCell.SetPeers([]PeerClient{&closeTrackPeer{syncHookPeer: syncHookPeer{mockPeer: mockPeer{agentID: "peer-late"}}}})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			after := closeFinished.Load()
			_, _, _, snapErr := raceCell.ActivePeersSnapshot(context.Background())
			if after && (snapErr == nil || !strings.Contains(snapErr.Error(), "closed")) {
				t.Errorf("ActivePeersSnapshot after Close returned err=%v, want closed", snapErr)
			}
		}
	}()
	// Let Close mark c.closed while refreshPeers is blocked in peerFactory, then release.
	time.Sleep(15 * time.Millisecond)
	close(releaseFactory)
	<-refreshDone
	wg.Wait()

	if _, _, _, err := raceCell.ActivePeersSnapshot(context.Background()); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected raceCell to report closed after concurrent Close, got %v", err)
	}
	if got := len(raceCell.GetActivePeers()); got != 0 {
		t.Fatalf("expected raceCell to have 0 active peers after concurrent Close, got %d", got)
	}
	spawnedMu.Lock()
	defer spawnedMu.Unlock()
	for _, p := range spawned {
		if got := p.closeCount.Load(); got != 1 {
			t.Fatalf("expected every peer created during concurrent refresh/Close to be closed once, peer=%s count=%d", p.agentID, got)
		}
	}
}

func TestCell_SyncKeysQuorum_ValidationDedupOrderingAndIsolation(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	cell := NewCell("self", store, nil, NewAcceptor("self", nil, store), nil, "127.0.0.1:43000", "")
	peersRaw, _ := json.Marshal(map[string]state.PeerInfo{
		"self":   {ShortName: "self", GRPCAddr: "127.0.0.1:43000"},
		"peer-1": {ShortName: "p1", GRPCAddr: "127.0.0.1:43001"},
	})

	var syncCalls atomic.Int32
	var mu sync.Mutex
	var fetchedOrder []string
	peer := &syncHookPeer{
		mockPeer: mockPeer{agentID: "peer-1"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			syncCalls.Add(1)
			return &paxosv1.SyncResponse{
				AgentId: "peer-1",
				Keys: map[string]uint64{
					constants.PeersKey: 1,
					"/target/k":        1,
					"/hot/unrelated":   50,
				},
			}, nil
		},
		getFn: func(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
			mu.Lock()
			fetchedOrder = append(fetchedOrder, req.Key)
			mu.Unlock()
			if req.Key == constants.PeersKey {
				return &paxosv1.GetKVEntryResponse{Key: constants.PeersKey, Value: peersRaw, Type: "membership", Version: 1}, nil
			}
			return &paxosv1.GetKVEntryResponse{Key: req.Key, Value: []byte("v1"), Type: "data", Version: 1}, nil
		},
	}
	cell.SetPeers([]PeerClient{peer})

	// Empty keys and invalid second key must fail permanently before any Sync RPC.
	if err := cell.SyncKeysQuorum(context.Background(), QuorumMajority); err == nil || !backoff.IsPermanent(err) {
		t.Fatalf("expected permanent error for empty keys, got %v", err)
	}
	if err := cell.SyncKeysQuorum(context.Background(), QuorumMajority, constants.PeersKey, "relative"); err == nil || !backoff.IsPermanent(err) {
		t.Fatalf("expected permanent error for invalid second key, got %v", err)
	}
	if got := syncCalls.Load(); got != 0 {
		t.Fatalf("expected 0 Sync RPCs on validation failure, got %d", got)
	}

	// Dedup preserves caller order (PeersKey before /target/k) and skips unrelated hot keys.
	if err := cell.SyncKeysQuorum(context.Background(), QuorumMajority, constants.PeersKey, "/target/k", constants.PeersKey, "/target/k"); err != nil {
		t.Fatalf("SyncKeysQuorum failed: %v", err)
	}
	mu.Lock()
	order := append([]string(nil), fetchedOrder...)
	fetchedOrder = nil
	mu.Unlock()
	if len(order) != 2 || order[0] != constants.PeersKey || order[1] != "/target/k" {
		t.Fatalf("expected ordered dedup fetch [%s /target/k], got %v", constants.PeersKey, order)
	}

	// Full-store SyncQuorum also catches up PeersKey before remaining keys.
	store2, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore2: %v", err)
	}
	defer store2.Close()
	cell2 := NewCell("self", store2, nil, NewAcceptor("self", nil, store2), nil, "127.0.0.1:43010", "")
	cell2.SetPeers([]PeerClient{peer})
	if err := cell2.SyncQuorum(context.Background(), QuorumMajority); err != nil {
		t.Fatalf("SyncQuorum failed: %v", err)
	}
	mu.Lock()
	fullOrder := append([]string(nil), fetchedOrder...)
	mu.Unlock()
	if len(fullOrder) != 3 || fullOrder[0] != constants.PeersKey {
		t.Fatalf("expected full SyncQuorum to fetch %s first across 3 keys, got %v", constants.PeersKey, fullOrder)
	}

	// Reversed caller order ["/target/k", PeersKey] is preserved.
	store3, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore3: %v", err)
	}
	defer store3.Close()
	cell3 := NewCell("self", store3, nil, NewAcceptor("self", nil, store3), nil, "127.0.0.1:43020", "")
	cell3.SetPeers([]PeerClient{peer})
	mu.Lock()
	fetchedOrder = nil
	mu.Unlock()
	if err := cell3.SyncKeysQuorum(context.Background(), QuorumMajority, "/target/k", constants.PeersKey); err != nil {
		t.Fatalf("SyncKeysQuorum reversed order failed: %v", err)
	}
	mu.Lock()
	revOrder := append([]string(nil), fetchedOrder...)
	mu.Unlock()
	if len(revOrder) != 2 || revOrder[0] != "/target/k" || revOrder[1] != constants.PeersKey {
		t.Fatalf("expected reversed order [/target/k %s], got %v", constants.PeersKey, revOrder)
	}

	// 3-node cluster (QuorumMajority=2 != QuorumAll=3): 1 offline peer passes
	// QuorumMajority and fails QuorumAll.
	offline := &syncHookPeer{
		mockPeer: mockPeer{agentID: "peer-2"},
		syncFn: func(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
			return nil, errors.New("offline")
		},
	}
	cell3.SetPeers([]PeerClient{peer, offline})
	if err := cell3.SyncKeysQuorum(context.Background(), QuorumMajority, "/target/k"); err != nil {
		t.Fatalf("expected 3-node QuorumMajority with 1 offline peer to succeed, got %v", err)
	}
	if err := cell3.SyncKeysQuorum(context.Background(), QuorumAll, "/target/k"); err == nil {
		t.Fatalf("expected 3-node QuorumAll with 1 offline peer to fail")
	}

	// HasLockChecker checks nil receiver, unset, and set states.
	var nilCell *Cell
	if nilCell.HasLockChecker() {
		t.Fatalf("expected nil Cell.HasLockChecker() = false")
	}
	if cell3.HasLockChecker() {
		t.Fatalf("expected unset Cell.HasLockChecker() = false")
	}
	cell3.SetLockChecker(func(ctx context.Context, key string) error { return nil })
	if !cell3.HasLockChecker() {
		t.Fatalf("expected configured Cell.HasLockChecker() = true")
	}
}
