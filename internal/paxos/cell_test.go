// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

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
	if _, aID, _, err := store.GetAcceptorState("/foo/_lockable@2"); err != nil || aID == nil || aID.Number != 2 {
		t.Fatalf("expected CatchUp to record acceptor state on /foo/_lockable@2, got aID=%+v err=%v", aID, err)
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
	if _, aID, _, err := store.GetAcceptorState("/foo/_lockable@2"); err != nil || aID == nil || aID.Number != 2 {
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
