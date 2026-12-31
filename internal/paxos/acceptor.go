// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"

	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Acceptor handles the receiving end of the Paxos protocol, promising and accepting proposals.
type Acceptor struct {
	agentID   string
	ident     *identity.Identity
	store     *state.Store
	validator func(ctx context.Context, req *paxosv1.AcceptRequest) error
	mu        sync.Mutex
}

// NewAcceptor creates and returns a new Acceptor.
// agentID is the ID of the acceptor, and store is the database to use.
func NewAcceptor(agentID string, ident *identity.Identity, store *state.Store) *Acceptor {
	return &Acceptor{
		agentID: agentID,
		ident:   ident,
		store:   store,
	}
}

// SetValidator configures a validation hook for AcceptRequests.
func (a *Acceptor) SetValidator(v func(ctx context.Context, req *paxosv1.AcceptRequest) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.validator = v
}

func (a *Acceptor) promisedID(key string) (*paxosv1.ProposalID, error) {
	if a == nil || a.store == nil {
		return nil, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	promisedID, _, _, err := a.store.GetAcceptorState(key)
	return promisedID, err
}

func (a *Acceptor) maxProposalNumber() (uint64, error) {
	if a == nil || a.store == nil {
		return 0, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.store.MaxAcceptorProposalNumber()
}

func validateProposalRequest(agentID, key, nonce string, propID *paxosv1.ProposalID) error {
	if propID == nil {
		return fmt.Errorf("proposal_id is required")
	}
	if propID.Number > math.MaxInt64 {
		return fmt.Errorf("proposal_id.number %d exceeds int64 range", propID.Number)
	}
	if agentID != "" {
		if err := validate.ValidateIdentifier(agentID); err != nil {
			return fmt.Errorf("invalid agent_id: %w", err)
		}
	}
	if propID.AgentId != "" {
		if err := validate.ValidateIdentifier(propID.AgentId); err != nil {
			return fmt.Errorf("invalid proposal_id.agent_id: %w", err)
		}
	}
	if nonce != "" {
		if err := validate.ValidateToken(nonce); err != nil {
			return fmt.Errorf("invalid nonce: %w", err)
		}
	}
	return state.ValidateSlotKey(key)
}

// Prepare processes a PrepareRequest (Phase 1a) and determines whether to issue a promise (Phase 1b).
func (a *Acceptor) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("prepare request is required")
	}
	if err := validateProposalRequest(req.AgentId, req.Key, req.Nonce, req.ProposalId); err != nil {
		return nil, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	glog.Infof("Acceptor(%s): Prepare request from %s for key %s, proposal %v, nonce %s",
		a.agentID, req.AgentId, req.Key, req.ProposalId, req.Nonce)

	promisedID, acceptedID, acceptedValue, err := a.store.GetAcceptorState(req.Key)
	if err != nil {
		return nil, fmt.Errorf("failed to get acceptor state: %w", err)
	}

	var resp *paxosv1.PromiseResponse
	if req.ProposalId.Number > 0 && isGreater(req.ProposalId, promisedID) {
		glog.Infof("Acceptor(%s): Promised key %s to proposal %v", a.agentID, req.Key, req.ProposalId)
		resp = &paxosv1.PromiseResponse{
			AgentId:              a.agentID,
			Promised:             true,
			HighestAcceptedId:    acceptedID,
			HighestAcceptedValue: acceptedValue,
			HighestPromisedId:    req.ProposalId,
		}
		a.ident.Authenticate(resp)
		if reqBytes, respBytes, ok := a.marshalLogPair("Prepare", req, resp); ok {
			if err := a.store.SetPromisedIDAndLog(req.Key, req.ProposalId, "Prepare", req.AgentId, a.agentID, reqBytes, respBytes); err != nil {
				return nil, fmt.Errorf("failed to set promised ID: %w", err)
			}
		} else if err := a.store.SetPromisedID(req.Key, req.ProposalId); err != nil {
			return nil, fmt.Errorf("failed to set promised ID: %w", err)
		}
		return resp, nil
	}

	glog.Warningf("Acceptor(%s): Rejected Prepare for key %s: proposal %v <= promised %v",
		a.agentID, req.Key, req.ProposalId, promisedID)
	resp = &paxosv1.PromiseResponse{
		AgentId:           a.agentID,
		Promised:          false,
		HighestPromisedId: promisedID,
	}
	a.ident.Authenticate(resp)
	a.logMessage("Prepare", req.AgentId, req, resp)
	return resp, nil
}

// Accept processes an AcceptRequest (Phase 2a) and determines whether to accept the proposed value (Phase 2b).
func (a *Acceptor) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("accept request is required")
	}
	if err := validateProposalRequest(req.AgentId, req.Key, req.Nonce, req.ProposalId); err != nil {
		return nil, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	glog.Infof("Acceptor(%s): Accept request from %s for key %s, proposal %v, nonce %s",
		a.agentID, req.AgentId, req.Key, req.ProposalId, req.Nonce)

	promisedID, acceptedID, acceptedValue, err := a.store.GetAcceptorState(req.Key)
	if err != nil {
		return nil, fmt.Errorf("failed to get acceptor state: %w", err)
	}

	var resp *paxosv1.AcceptedResponse

	// Reject ballot 0 or stale ballots before running external validators (which
	// may issue network RPCs).
	if req.ProposalId.Number == 0 || !isGreaterEqual(req.ProposalId, promisedID) {
		glog.Warningf("Acceptor(%s): Rejected Accept for key %s: proposal %v < promised %v",
			a.agentID, req.Key, req.ProposalId, promisedID)
		resp = &paxosv1.AcceptedResponse{
			AgentId:           a.agentID,
			Accepted:          false,
			HighestPromisedId: promisedID,
		}
		a.ident.Authenticate(resp)
		a.logMessage("Accept", req.AgentId, req, resp)
		return resp, nil
	}

	// Refuse equivocating Accept requests carrying the same ProposalID as an
	// already-accepted ballot but a different value (Paxos P2b) before running
	// external validators.
	if isEqual(req.ProposalId, acceptedID) && !bytes.Equal(req.Value, acceptedValue) {
		glog.Warningf("Acceptor(%s): Rejected equivocating Accept for key %s: proposal %v already accepted different value",
			a.agentID, req.Key, req.ProposalId)
		resp = &paxosv1.AcceptedResponse{
			AgentId:           a.agentID,
			Accepted:          false,
			HighestPromisedId: promisedID,
		}
		a.ident.Authenticate(resp)
		a.logMessage("Accept", req.AgentId, req, resp)
		return resp, nil
	}

	// Execute external validation hook if present.
	if a.validator != nil {
		if err := a.validator(ctx, req); err != nil {
			glog.Warningf("Acceptor(%s): Validator rejected Accept for key %s: %v", a.agentID, req.Key, err)
			resp = &paxosv1.AcceptedResponse{
				AgentId:           a.agentID,
				Accepted:          false,
				HighestPromisedId: promisedID,
			}
			a.ident.Authenticate(resp)
			a.logMessage("Accept", req.AgentId, req, resp)
			return resp, nil
		}
	}

	glog.Infof("Acceptor(%s): Accepted proposal %v for key %s", a.agentID, req.ProposalId, req.Key)
	resp = &paxosv1.AcceptedResponse{
		AgentId:           a.agentID,
		Accepted:          true,
		HighestPromisedId: req.ProposalId,
	}
	a.ident.Authenticate(resp)
	if reqBytes, respBytes, ok := a.marshalLogPair("Accept", req, resp); ok {
		if err := a.store.SetAcceptedValueAndLog(req.Key, req.ProposalId, req.Value, "Accept", req.AgentId, a.agentID, reqBytes, respBytes); err != nil {
			return nil, fmt.Errorf("failed to set accepted value: %w", err)
		}
	} else if err := a.store.SetAcceptedValue(req.Key, req.ProposalId, req.Value); err != nil {
		return nil, fmt.Errorf("failed to set accepted value: %w", err)
	}
	return resp, nil
}

func (a *Acceptor) marshalLogPair(msgType string, req, resp proto.Message) ([]byte, []byte, bool) {
	opts := protojson.MarshalOptions{UseProtoNames: true}
	reqBytes, err := opts.Marshal(req)
	if err != nil {
		glog.Errorf("Acceptor(%s): Failed to marshal %s request: %v", a.agentID, msgType, err)
		return nil, nil, false
	}
	respBytes, err := opts.Marshal(resp)
	if err != nil {
		glog.Errorf("Acceptor(%s): Failed to marshal %s response: %v", a.agentID, msgType, err)
		return nil, nil, false
	}
	return reqBytes, respBytes, true
}

func (a *Acceptor) logMessage(msgType, sender string, req, resp proto.Message) {
	reqBytes, respBytes, ok := a.marshalLogPair(msgType, req, resp)
	if !ok {
		return
	}
	if err := a.store.LogMessage(msgType, sender, a.agentID, reqBytes, respBytes); err != nil {
		glog.Errorf("Acceptor(%s): Failed to log %s message: %v", a.agentID, msgType, err)
	}
}

func isGreater(a, b *paxosv1.ProposalID) bool {
	if a == nil {
		return false
	}
	if b == nil {
		return true
	}
	if a.Number > b.Number {
		return true
	}
	if a.Number < b.Number {
		return false
	}
	return a.AgentId > b.AgentId
}

func isGreaterEqual(a, b *paxosv1.ProposalID) bool {
	if a == nil {
		return b == nil
	}
	if b == nil {
		return true
	}
	if a.Number > b.Number {
		return true
	}
	if a.Number < b.Number {
		return false
	}
	return a.AgentId >= b.AgentId
}

func isEqual(a, b *paxosv1.ProposalID) bool {
	return a != nil && b != nil && a.Number == b.Number && a.AgentId == b.AgentId
}
