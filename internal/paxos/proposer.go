// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/filmil/synod/internal/identity"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"github.com/google/uuid"
)

// Proposer coordinates the proposal process for the Paxos protocol across the cluster.
type Proposer struct {
	agentID        string
	ident          *identity.Identity
	peers          []PeerClient
	electorateSize int
	selfExcluded   bool
	acceptor       *Acceptor
	mu             sync.Mutex
	nextNum        uint64
}

// NewProposer constructs a new Proposer.
func NewProposer(agentID string, ident *identity.Identity, peers []PeerClient, acceptor *Acceptor) *Proposer {
	return &Proposer{
		agentID:        agentID,
		ident:          ident,
		peers:          peers,
		electorateSize: len(peers) + 1,
		acceptor:       acceptor,
		nextNum:        1,
	}
}

// QuorumType indicates the required level of agreement for a successful proposal.
type QuorumType int

const (
	// QuorumMajority requires consensus from >50% of nodes.
	QuorumMajority QuorumType = iota
	// QuorumAll requires consensus from 100% of nodes.
	QuorumAll
)

// SetPeers atomically replaces the proposer's peer slice without resetting its
// monotonically increasing proposal counter, sizing the electorate to
// len(peers)+1.
func (p *Proposer) SetPeers(peers []PeerClient) {
	p.SetElectorate(peers, len(peers)+1)
}

func (p *Proposer) setSelfExcluded(excluded bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.selfExcluded = excluded
}

// SetElectorate atomically replaces the proposer's connected peer slice and
// voting electorate size without resetting its monotonically increasing
// proposal counter. When self participates in voting, electorateSize is clamped
// to at least len(peers)+1; when self is excluded (evicted), it is clamped to
// at least len(peers).
func (p *Proposer) SetElectorate(peers []PeerClient, electorateSize int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.peers = append([]PeerClient(nil), peers...)
	minTotal := len(peers) + 1
	if p.selfExcluded {
		minTotal = len(peers)
	}
	if electorateSize > minTotal {
		minTotal = electorateSize
	}
	p.electorateSize = minTotal
}

func (p *Proposer) totalLocked(peers []PeerClient) int {
	total := len(peers) + 1
	if p.selfExcluded {
		total = len(peers)
	}
	if p.electorateSize > total {
		return p.electorateSize
	}
	return total
}

// Propose executes the full Paxos protocol (Phase 1 and Phase 2) to establish consensus on a value for a key.
func (p *Proposer) Propose(ctx context.Context, key string, value []byte, qt QuorumType) ([]byte, error) {
	chosen, _, err := p.proposeTracked(ctx, key, value, nil, nil, qt)
	return chosen, err
}

func (p *Proposer) proposeTracked(ctx context.Context, key string, proposed []byte, isOwn func([]byte) bool, beforeFreshAccept func() error, qt QuorumType) ([]byte, bool, error) {
	p.mu.Lock()
	proposalID := &paxosv1.ProposalID{
		Number:  p.nextNum,
		AgentId: p.agentID,
	}
	p.nextNum++
	peers := append([]PeerClient(nil), p.peers...)
	total := p.totalLocked(peers)
	p.mu.Unlock()

	nonce := uuid.New().String()
	glog.Infof("Proposer(%s): Starting proposal for key %s, proposal %v, nonce %s, quorum %v",
		p.agentID, key, proposalID, nonce, qt)

	required := requiredForTotal(total, qt)

	// Phase 1: Prepare
	promises, rejections, _ := p.sendPrepare(ctx, peers, key, proposalID, nonce, required)

	// Fast-forward our proposal number to be strictly greater than any promised number we saw
	var highestPromised uint64
	for _, resp := range promises {
		if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
			highestPromised = resp.HighestPromisedId.Number
		}
	}
	for _, resp := range rejections {
		if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
			highestPromised = resp.HighestPromisedId.Number
		}
	}
	p.fastForwardNextNum(highestPromised, "promises")

	if len(promises) < required {
		glog.Warningf("Proposer(%s): Phase 1 failed for key %s: no quorum (got %d, need %d)", p.agentID, key, len(promises), required)
		// Phase 1 carries no value, so our proposal cannot have been accepted.
		return nil, false, fmt.Errorf("failed to reach quorum in Phase 1 (Prepare): got %d, need %d", len(promises), required)
	}

	// Pick the value from the highest accepted proposal
	value := proposed
	var highestID *paxosv1.ProposalID
	for _, promise := range promises {
		if promise.HighestAcceptedId != nil {
			if isGreater(promise.HighestAcceptedId, highestID) {
				highestID = promise.HighestAcceptedId
				value = promise.HighestAcceptedValue
			}
		}
	}
	if highestID == nil && beforeFreshAccept != nil {
		if err := beforeFreshAccept(); err != nil {
			return nil, false, err
		}
	}
	sentOwn := isOwn != nil && isOwn(value)

	// Phase 2: Accept
	accepts, acceptRejections, _ := p.sendAccept(ctx, peers, key, proposalID, value, nonce, required)

	highestPromised = 0
	for _, resp := range accepts {
		if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
			highestPromised = resp.HighestPromisedId.Number
		}
	}
	for _, resp := range acceptRejections {
		if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
			highestPromised = resp.HighestPromisedId.Number
		}
	}
	p.fastForwardNextNum(highestPromised, "accept rejections")

	if len(accepts) < required {
		glog.Warningf("Proposer(%s): Phase 2 failed for key %s: no quorum (got %d, need %d)", p.agentID, key, len(accepts), required)
		return nil, sentOwn, fmt.Errorf("failed to reach quorum in Phase 2 (Accept): got %d, need %d", len(accepts), required)
	}

	glog.Infof("Proposer(%s): Consensus reached for key %s", p.agentID, key)
	return value, false, nil
}

func (p *Proposer) resolveSlot(ctx context.Context, key string, qt QuorumType) (bool, []byte, error) {
	const maxAttempts = 3
	sleepJitter := func() error {
		d := 10*time.Millisecond + time.Duration(rand.Intn(20))*time.Millisecond
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return false, nil, ctx.Err()
		}
		p.mu.Lock()
		proposalID := &paxosv1.ProposalID{
			Number:  p.nextNum,
			AgentId: p.agentID,
		}
		p.nextNum++
		peers := append([]PeerClient(nil), p.peers...)
		total := p.totalLocked(peers)
		selfExcluded := p.selfExcluded
		p.mu.Unlock()

		nonce := uuid.New().String()
		required := requiredForTotal(total, qt)
		connectedVotes := len(peers) + 1
		if selfExcluded {
			connectedVotes = len(peers)
		}

		promises, rejections, errCount := p.sendPrepare(ctx, peers, key, proposalID, nonce, required)
		var highestPromised uint64
		for _, resp := range promises {
			if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
				highestPromised = resp.HighestPromisedId.Number
			}
		}
		for _, resp := range rejections {
			if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
				highestPromised = resp.HighestPromisedId.Number
			}
		}
		p.fastForwardNextNum(highestPromised, "resolve promises")

		if len(promises) < required {
			if ctx.Err() != nil {
				return false, nil, ctx.Err()
			}
			// Only count connected voters (not undialed/missing members, which never increment errCount).
			if len(rejections) > 0 && connectedVotes-errCount >= required && attempt < maxAttempts-1 {
				if err := sleepJitter(); err != nil {
					return false, nil, err
				}
				continue
			}
			return false, nil, fmt.Errorf("failed to reach quorum in Phase 1 (Prepare) while resolving %s: got %d, need %d", key, len(promises), required)
		}

		var highestID *paxosv1.ProposalID
		var highestVal []byte
		for _, promise := range promises {
			if promise.HighestAcceptedId != nil && isGreater(promise.HighestAcceptedId, highestID) {
				highestID = promise.HighestAcceptedId
				highestVal = promise.HighestAcceptedValue
			}
		}
		if highestID == nil {
			return false, nil, nil
		}

		accepts, acceptRejections, accErrCount := p.sendAccept(ctx, peers, key, proposalID, highestVal, nonce, required)
		highestPromised = 0
		for _, resp := range accepts {
			if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
				highestPromised = resp.HighestPromisedId.Number
			}
		}
		for _, resp := range acceptRejections {
			if resp.HighestPromisedId != nil && resp.HighestPromisedId.Number > highestPromised {
				highestPromised = resp.HighestPromisedId.Number
			}
		}
		p.fastForwardNextNum(highestPromised, "resolve accept rejections")

		if len(accepts) < required {
			if ctx.Err() != nil {
				return false, nil, ctx.Err()
			}
			if len(acceptRejections) > 0 && connectedVotes-accErrCount >= required && attempt < maxAttempts-1 {
				if err := sleepJitter(); err != nil {
					return false, nil, err
				}
				continue
			}
			return false, nil, fmt.Errorf("failed to reach quorum in Phase 2 (Accept) while resolving %s: got %d, need %d", key, len(accepts), required)
		}
		return true, highestVal, nil
	}
}

func (p *Proposer) fastForwardNextNum(highestPromised uint64, phase string) {
	if highestPromised == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if highestPromised >= uint64(math.MaxInt64) {
		glog.Warningf("Proposer(%s): Observed proposal number %d at/above int64 max; clamping nextNum", p.agentID, highestPromised)
		return
	}
	if highestPromised >= p.nextNum {
		p.nextNum = highestPromised + 1
		glog.Infof("Proposer(%s): Fast-forwarded next proposal number to %d based on observed %s", p.agentID, p.nextNum, phase)
	}
}

func requiredForTotal(total int, qt QuorumType) int {
	if qt == QuorumAll {
		return total
	}
	return total/2 + 1
}

func requiredWithPeers(peers []PeerClient, qt QuorumType) int {
	return requiredForTotal(len(peers)+1, qt)
}

func (p *Proposer) required(qt QuorumType) int {
	p.mu.Lock()
	total := p.totalLocked(p.peers)
	p.mu.Unlock()
	return requiredForTotal(total, qt)
}

func (p *Proposer) quorum() int {
	return p.required(QuorumMajority)
}

const maxPaxosRoundTimeout = 1500 * time.Millisecond

func (p *Proposer) sendPrepare(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, nonce string, required int) ([]*paxosv1.PromiseResponse, []*paxosv1.PromiseResponse, int) {
	if ctx.Err() != nil {
		return nil, nil, 0
	}
	var promises []*paxosv1.PromiseResponse
	var rejections []*paxosv1.PromiseResponse
	errCount := 0

	req := &paxosv1.PrepareRequest{
		AgentId:    p.agentID,
		ProposalId: id,
		Key:        key,
		Nonce:      nonce,
	}

	p.ident.Authenticate(req)

	p.mu.Lock()
	selfExcluded := p.selfExcluded
	p.mu.Unlock()

	// Prepare self only when self is a voting member of the committed electorate.
	if !selfExcluded {
		resp, err := p.acceptor.Prepare(ctx, req)
		if err == nil && resp != nil {
			if resp.Promised {
				promises = append(promises, resp)
			} else {
				rejections = append(rejections, resp)
			}
		} else {
			errCount++
		}
	}
	if len(promises) >= required || len(peers) == 0 {
		return promises, rejections, errCount
	}
	if len(promises)+len(peers) < required {
		return promises, rejections, errCount
	}

	rpcCtx, cancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)
	defer cancel()

	type prepareResult struct {
		resp *paxosv1.PromiseResponse
		err  error
	}
	ch := make(chan prepareResult, len(peers))
	for _, peer := range peers {
		go func(pc PeerClient) {
			r, e := pc.Prepare(rpcCtx, req)
			if e != nil && rpcCtx.Err() == nil {
				glog.V(2).Infof("Prepare failed for peer %s: %v", pc.AgentID(), e)
			}
			ch <- prepareResult{resp: r, err: e}
		}(peer)
	}

	for remaining := len(peers); remaining > 0; remaining-- {
		select {
		case res := <-ch:
			if res.err == nil && res.resp != nil {
				if res.resp.Promised {
					promises = append(promises, res.resp)
					if len(promises) >= required {
						return promises, rejections, errCount
					}
				} else {
					rejections = append(rejections, res.resp)
				}
			} else {
				errCount++
			}
			if len(promises)+remaining-1 < required {
				return promises, rejections, errCount
			}
		case <-rpcCtx.Done():
			return promises, rejections, errCount
		}
	}
	return promises, rejections, errCount
}

func (p *Proposer) sendAccept(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, value []byte, nonce string, required int) ([]*paxosv1.AcceptedResponse, []*paxosv1.AcceptedResponse, int) {
	if ctx.Err() != nil {
		return nil, nil, 0
	}
	var accepts []*paxosv1.AcceptedResponse
	var rejections []*paxosv1.AcceptedResponse
	errCount := 0

	req := &paxosv1.AcceptRequest{
		AgentId:    p.agentID,
		ProposalId: id,
		Key:        key,
		Value:      value,
		Nonce:      nonce,
	}

	p.ident.Authenticate(req)

	p.mu.Lock()
	selfExcluded := p.selfExcluded
	p.mu.Unlock()

	// Accept self only when self is a voting member of the committed electorate.
	if !selfExcluded {
		resp, err := p.acceptor.Accept(ctx, req)
		if err == nil && resp != nil {
			if resp.Accepted {
				accepts = append(accepts, resp)
			} else {
				rejections = append(rejections, resp)
			}
		} else {
			errCount++
		}
	}
	if len(accepts) >= required || len(peers) == 0 {
		return accepts, rejections, errCount
	}
	if len(accepts)+len(peers) < required {
		return accepts, rejections, errCount
	}

	// Do not cancel remaining healthy Accept RPCs immediately on reaching quorum;
	// let them finish asynchronously up to maxPaxosRoundTimeout so slower replicas
	// stay replicated instead of systematically falling behind.
	rpcCtx, cancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)

	type acceptResult struct {
		resp *paxosv1.AcceptedResponse
		err  error
	}
	ch := make(chan acceptResult, len(peers))
	for _, peer := range peers {
		go func(pc PeerClient) {
			r, e := pc.Accept(rpcCtx, req)
			if e != nil && rpcCtx.Err() == nil {
				glog.V(2).Infof("Accept failed for peer %s: %v", pc.AgentID(), e)
			}
			ch <- acceptResult{resp: r, err: e}
		}(peer)
	}

	drained := false
	defer func() {
		if drained {
			cancel()
		}
	}()

	for remaining := len(peers); remaining > 0; remaining-- {
		select {
		case res := <-ch:
			if res.err == nil && res.resp != nil {
				if res.resp.Accepted {
					accepts = append(accepts, res.resp)
					if len(accepts) >= required {
						left := remaining - 1
						if left == 0 {
							drained = true
						} else {
							go func(n int) {
								defer cancel()
								for i := 0; i < n; i++ {
									select {
									case <-ch:
									case <-rpcCtx.Done():
										return
									}
								}
							}(left)
						}
						return accepts, rejections, errCount
					}
				} else {
					rejections = append(rejections, res.resp)
				}
			} else {
				errCount++
			}
			if len(accepts)+remaining-1 < required {
				drained = true
				return accepts, rejections, errCount
			}
		case <-rpcCtx.Done():
			drained = true
			return accepts, rejections, errCount
		}
	}
	drained = true
	return accepts, rejections, errCount
}
