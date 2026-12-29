// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

func TestAcceptor(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "paxos-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	store, err := state.NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	agentID := "test-agent"
	a := NewAcceptor(agentID, nil, store)
	ctx := context.Background()

	// Initial prepare
	req1 := &paxosv1.PrepareRequest{
		AgentId:    "other-agent",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "a"},
		Key:        "/test/key",
	}
	resp1, err := a.Prepare(ctx, req1)
	if err != nil {
		t.Errorf("Prepare failed: %v", err)
	}
	if !resp1.Promised {
		t.Errorf("Expected Promised=true")
	}
	if resp1.AgentId != agentID {
		t.Errorf("Expected AgentId=%s, got %s", agentID, resp1.AgentId)
	}

	// Prepare with lower ID should fail
	req2 := &paxosv1.PrepareRequest{
		AgentId:    "other-agent",
		ProposalId: &paxosv1.ProposalID{Number: 0, AgentId: "a"},
		Key:        "/test/key",
	}
	resp2, err := a.Prepare(ctx, req2)
	if err != nil {
		t.Errorf("Prepare failed: %v", err)
	}
	if resp2.Promised {
		t.Errorf("Expected Promised=false for lower ID")
	}
	if resp2.AgentId != agentID {
		t.Errorf("Expected AgentId=%s, got %s", agentID, resp2.AgentId)
	}

	// Accept with promised ID should succeed
	val := []byte("hello")
	req3 := &paxosv1.AcceptRequest{
		AgentId:    "other-agent",
		ProposalId: req1.ProposalId,
		Key:        "/test/key",
		Value:      val,
	}
	resp3, err := a.Accept(ctx, req3)
	if err != nil {
		t.Errorf("Accept failed: %v", err)
	}
	if !resp3.Accepted {
		t.Errorf("Expected Accepted=true")
	}
	if resp3.AgentId != agentID {
		t.Errorf("Expected AgentId=%s, got %s", agentID, resp3.AgentId)
	}
}

func TestAcceptor_ValidatorRejectionSignsResponse(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	ident, err := identity.Generate("acceptor-node")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	agentID := ident.AgentID()
	a := NewAcceptor(agentID, ident, store)
	a.SetValidator(func(ctx context.Context, req *paxosv1.AcceptRequest) error {
		return errors.New("rejected by validator")
	})

	resp, err := a.Accept(context.Background(), &paxosv1.AcceptRequest{
		AgentId:    "other-agent",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-agent"},
		Key:        "/val/key@1",
		Value:      []byte("v"),
	})
	if err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}
	if resp.GetAccepted() {
		t.Fatalf("expected validator-rejected Accept to return Accepted=false")
	}
	verified, signerID, _, vErr := identity.VerifyAuthenticatedSender(resp)
	if vErr != nil || !verified || signerID != agentID {
		t.Fatalf("expected signed validator rejection from %s, got verified=%v signer=%q err=%v", agentID, verified, signerID, vErr)
	}
}

func TestAcceptor_DuplicateBallotRejectsEquivocatingValue(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	ident, err := identity.Generate("acceptor-eq")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	agentID := ident.AgentID()
	a := NewAcceptor(agentID, ident, store)
	ctx := context.Background()
	propID := &paxosv1.ProposalID{Number: 7, AgentId: "proposer-a"}

	pResp, err := a.Prepare(ctx, &paxosv1.PrepareRequest{
		AgentId:    "proposer-a",
		ProposalId: propID,
		Key:        "/eq/key@1",
	})
	if err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare failed: resp=%+v err=%v", pResp, err)
	}
	aResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    "proposer-a",
		ProposalId: propID,
		Key:        "/eq/key@1",
		Value:      []byte("first"),
	})
	if err != nil || !aResp.GetAccepted() {
		t.Fatalf("initial Accept failed: resp=%+v err=%v", aResp, err)
	}
	dupResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    "proposer-a",
		ProposalId: propID,
		Key:        "/eq/key@1",
		Value:      []byte("first"),
	})
	if err != nil || !dupResp.GetAccepted() {
		t.Fatalf("idempotent duplicate Accept failed: resp=%+v err=%v", dupResp, err)
	}
	eqResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId:    "proposer-a",
		ProposalId: propID,
		Key:        "/eq/key@1",
		Value:      []byte("evil"),
	})
	if err != nil {
		t.Fatalf("equivocating Accept returned error: %v", err)
	}
	if eqResp.GetAccepted() {
		t.Fatalf("expected equivocating Accept with same ProposalID to be rejected")
	}
	if verified, signerID, _, vErr := identity.VerifyAuthenticatedSender(eqResp); vErr != nil || !verified || signerID != agentID {
		t.Fatalf("expected signed equivocation rejection from %s, got verified=%v signer=%q err=%v", agentID, verified, signerID, vErr)
	}
	if _, gotA, gotVal, err := store.GetAcceptorState("/eq/key@1"); err != nil || gotA == nil || gotA.Number != 7 || string(gotVal) != "first" {
		t.Fatalf("expected accepted value to stay \"first\", got accepted=%+v val=%q err=%v", gotA, string(gotVal), err)
	}
}
