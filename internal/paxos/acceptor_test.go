// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"errors"
	"math"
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

func TestAcceptor_BallotZeroNilAndMalformedInputBounds(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	ident, err := identity.Generate("acceptor-bounds")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	a := NewAcceptor(ident.AgentID(), ident, store)
	var validatorCalls int
	a.SetValidator(func(ctx context.Context, req *paxosv1.AcceptRequest) error {
		validatorCalls++
		return nil
	})
	ctx := context.Background()

	// Nil request and nil/overflow/malformed fields return error without panicking.
	if _, err := a.Prepare(ctx, nil); err == nil {
		t.Fatalf("expected Prepare(nil) error")
	}
	if _, err := a.Accept(ctx, nil); err == nil {
		t.Fatalf("expected Accept(nil) error")
	}
	// Seed a promised slot so nil ProposalId would previously panic inside isGreater.
	if err := store.SetPromisedID("/promised/slot@1", &paxosv1.ProposalID{Number: 5, AgentId: "other"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	badReqs := []struct {
		name string
		key  string
		ag   string
		n    string
		pid  *paxosv1.ProposalID
	}{
		{"nil_pid_unpromised", "/fresh/slot@1", "p1", "n1", nil},
		{"nil_pid_promised", "/promised/slot@1", "p1", "n1", nil},
		{"overflow_pid", "/fresh/slot@1", "p1", "n1", &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1, AgentId: "p1"}},
		{"bad_agent_id", "/fresh/slot@1", "-bad", "n1", &paxosv1.ProposalID{Number: 1, AgentId: "p1"}},
		{"bad_pid_agent_id", "/fresh/slot@1", "p1", "n1", &paxosv1.ProposalID{Number: 1, AgentId: "bad\x1b"}},
		{"bad_nonce", "/fresh/slot@1", "p1", "bad\x1bnonce", &paxosv1.ProposalID{Number: 1, AgentId: "p1"}},
		{"bad_slot_key", "relative@1", "p1", "n1", &paxosv1.ProposalID{Number: 1, AgentId: "p1"}},
	}
	for _, tc := range badReqs {
		if _, err := a.Prepare(ctx, &paxosv1.PrepareRequest{AgentId: tc.ag, Key: tc.key, Nonce: tc.n, ProposalId: tc.pid}); err == nil {
			t.Errorf("Prepare(%s) unexpectedly succeeded", tc.name)
		}
		if _, err := a.Accept(ctx, &paxosv1.AcceptRequest{AgentId: tc.ag, Key: tc.key, Nonce: tc.n, ProposalId: tc.pid, Value: []byte("v")}); err == nil {
			t.Errorf("Accept(%s) unexpectedly succeeded", tc.name)
		}
	}

	// Wire ballot 0 on an unpromised slot returns Promised=false / Accepted=false, err=nil.
	p0, err := a.Prepare(ctx, &paxosv1.PrepareRequest{
		AgentId: "p1", Key: "/zero/slot@1", ProposalId: &paxosv1.ProposalID{Number: 0, AgentId: "p1"}, Nonce: "n0",
	})
	if err != nil || p0.GetPromised() {
		t.Fatalf("Prepare(ballot=0) = (%+v, %v), want Promised=false, nil", p0, err)
	}
	a0, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId: "p1", Key: "/zero/slot@1", ProposalId: &paxosv1.ProposalID{Number: 0, AgentId: "p1"}, Nonce: "n0", Value: []byte("v"),
	})
	if err != nil || a0.GetAccepted() {
		t.Fatalf("Accept(ballot=0) = (%+v, %v), want Accepted=false, nil", a0, err)
	}
	if gotP, gotA, gotV, err := store.GetAcceptorState("/zero/slot@1"); err != nil || gotP != nil || gotA != nil || len(gotV) != 0 {
		t.Fatalf("expected ballot-0 Prepare/Accept to persist no state, got p=%+v a=%+v v=%q err=%v", gotP, gotA, gotV, err)
	}

	// Nil-left-operand helpers must not panic on either nil or non-nil right operands.
	five := &paxosv1.ProposalID{Number: 5, AgentId: "other"}
	if isGreater(nil, nil) || isGreater(nil, five) {
		t.Fatalf("expected isGreater(nil, *) to be false")
	}
	if !isGreaterEqual(nil, nil) || isGreaterEqual(nil, five) {
		t.Fatalf("expected isGreaterEqual(nil, nil)=true and isGreaterEqual(nil, non-nil)=false")
	}

	// Stale ballot Accept and equivocating Accept must never invoke a.validator.
	staleResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId: "p1", Key: "/promised/slot@1", ProposalId: &paxosv1.ProposalID{Number: 4, AgentId: "p1"}, Nonce: "n4", Value: []byte("stale"),
	})
	if err != nil || staleResp.GetAccepted() {
		t.Fatalf("Accept(stale) = (%+v, %v), want Accepted=false, nil", staleResp, err)
	}
	if validatorCalls != 0 {
		t.Fatalf("expected validator not called for ballot-0 or stale Accept, got %d calls", validatorCalls)
	}

	// Accept valid ballot 5, then verify equivocating ballot 5 skips validator too.
	okResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId: "other", Key: "/promised/slot@1", ProposalId: &paxosv1.ProposalID{Number: 5, AgentId: "other"}, Nonce: "n5", Value: []byte("chosen"),
	})
	if err != nil || !okResp.GetAccepted() || validatorCalls != 1 {
		t.Fatalf("Accept(valid 5) = (%+v, %v) validatorCalls=%d", okResp, err, validatorCalls)
	}
	eqResp, err := a.Accept(ctx, &paxosv1.AcceptRequest{
		AgentId: "other", Key: "/promised/slot@1", ProposalId: &paxosv1.ProposalID{Number: 5, AgentId: "other"}, Nonce: "n5b", Value: []byte("equiv"),
	})
	if err != nil || eqResp.GetAccepted() || validatorCalls != 1 {
		t.Fatalf("Accept(equiv 5) = (%+v, %v) validatorCalls=%d, want rejected without validator call", eqResp, err, validatorCalls)
	}
}
