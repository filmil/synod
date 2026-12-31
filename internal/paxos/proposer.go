// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"github.com/google/uuid"
)

type slotLock struct {
	ch   chan struct{}
	refs int
}

// Proposer coordinates the proposal process for the Paxos protocol across the cluster.
type Proposer struct {
	agentID        string
	ident          *identity.Identity
	peers          []PeerClient
	electorateSize int
	selfExcluded   bool
	acceptor       *Acceptor
	adoptValidator func(ctx context.Context, key string, acceptedID *paxosv1.ProposalID, val []byte) error
	mu             sync.Mutex
	nextNum        uint64
	slotMu         sync.Mutex
	slotLocks      map[string]*slotLock
}

func (p *Proposer) acquireSlot(ctx context.Context, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.slotMu.Lock()
	if p.slotLocks == nil {
		p.slotLocks = make(map[string]*slotLock)
	}
	entry, ok := p.slotLocks[key]
	if !ok {
		entry = &slotLock{ch: make(chan struct{}, 1)}
		entry.ch <- struct{}{}
		p.slotLocks[key] = entry
	}
	entry.refs++
	p.slotMu.Unlock()

	select {
	case <-entry.ch:
		if err := ctx.Err(); err != nil {
			entry.ch <- struct{}{}
			p.slotMu.Lock()
			entry.refs--
			if entry.refs == 0 {
				delete(p.slotLocks, key)
			}
			p.slotMu.Unlock()
			return nil, err
		}
		var once sync.Once
		return func() {
			once.Do(func() {
				entry.ch <- struct{}{}
				p.slotMu.Lock()
				entry.refs--
				if entry.refs == 0 {
					delete(p.slotLocks, key)
				}
				p.slotMu.Unlock()
			})
		}, nil
	case <-ctx.Done():
		p.slotMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(p.slotLocks, key)
		}
		p.slotMu.Unlock()
		return nil, ctx.Err()
	}
}

// SetAdoptValidator configures an optional validation callback consulted for
// guarded slots in both proposeTracked and resolveSlot before adopting a value
// returned by Phase 1. Returning a non-nil error does not unconditionally block
// adoption; the value is discarded only if Phase 1 promises also form a Paxos
// Quorum Unchosen Certificate (fewer than majority acceptors could have
// accepted any ballot prior to this round). Callbacks must not re-entrantly
// invoke Propose or ResolveSlot on the same slot key, because the per-slot
// serialization lock is held for the duration of the round.
// Parameters:
//   - v: validation callback returning non-nil if val fails slot validation.
func (p *Proposer) SetAdoptValidator(v func(ctx context.Context, key string, val []byte) error) {
	if v == nil {
		p.SetSlotAdoptValidator(nil)
		return
	}
	p.SetSlotAdoptValidator(func(ctx context.Context, key string, _ *paxosv1.ProposalID, val []byte) error {
		return v(ctx, key, val)
	})
}

// SetSlotAdoptValidator configures an optional validation callback receiving
// the Phase 1 accepted ProposalID alongside the slot key and value before
// adopting a provably-unchosen value on guarded (membership or lock-protected)
// slots. Callbacks must not re-entrantly invoke Propose or ResolveSlot on the
// same slot key.
//
// Parameters:
//   - v: validation callback returning non-nil if adopting val should be
//     rejected when Phase 1 forms a Quorum Unchosen Certificate.
func (p *Proposer) SetSlotAdoptValidator(v func(ctx context.Context, key string, acceptedID *paxosv1.ProposalID, val []byte) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.adoptValidator = v
}

func isMembershipSlot(key string) bool {
	return strings.HasPrefix(key, constants.PeersKey+"@")
}

func (p *Proposer) isProvablyUnchosenRejectedMembership(ctx context.Context, key string, val []byte, promises []*paxosv1.PromiseResponse, total int) bool {
	return p.isProvablyUnchosenRejectedSlot(ctx, key, nil, val, promises, total)
}

// hasUnchosenCertificate reports whether Phase 1 promises prove no value could
// have been accepted by a majority quorum prior to this round.
//
// Parameters:
//   - promises: positive Phase 1 PromiseResponse messages gathered so far.
//   - total: voting electorate size (must be > 0).
//
// Returns true if total > 0 and fewer than total/2+1 voters could hold a prior
// accepted value.
func hasUnchosenCertificate(promises []*paxosv1.PromiseResponse, total int) bool {
	if total <= 0 {
		return false
	}
	majority := total/2 + 1
	emptyPromises := 0
	for _, pr := range promises {
		if pr.HighestAcceptedId == nil {
			emptyPromises++
		}
	}
	return total-emptyPromises < majority
}

func (p *Proposer) selectSurvivingAdoptedValue(
	ctx context.Context,
	key string,
	promises []*paxosv1.PromiseResponse,
	total int,
) (*paxosv1.ProposalID, []byte, bool) {
	var candidates []*paxosv1.PromiseResponse
	for _, pr := range promises {
		if pr.HighestAcceptedId != nil {
			candidates = append(candidates, pr)
		}
	}
	if len(candidates) == 0 {
		return nil, nil, false
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return isGreater(candidates[i].HighestAcceptedId, candidates[j].HighestAcceptedId)
	})
	unchosen := hasUnchosenCertificate(promises, total)
	discardedAny := false
	for _, cand := range candidates {
		if isScrubbedSlotEnvelope(cand.HighestAcceptedValue) {
			return nil, nil, false
		}
		if p.isProvablyUnchosenRejectedSlot(ctx, key, cand.HighestAcceptedId, cand.HighestAcceptedValue, promises, total) {
			glog.Warningf("Proposer(%s): Discarding provably unchosen rejected orphan (ballot %d/%s) on %s",
				p.agentID, cand.HighestAcceptedId.GetNumber(), cand.HighestAcceptedId.GetAgentId(), key)
			discardedAny = true
			continue
		}
		val := cand.HighestAcceptedValue
		if !unchosen {
			val = markSlotEnvelopeAdopted(val)
		}
		return cand.HighestAcceptedId, val, false
	}
	return nil, nil, discardedAny
}

func (p *Proposer) scrubDiscardedOrphan(ctx context.Context, peers []PeerClient, key string, proposalID *paxosv1.ProposalID, nonce string, required int) {
	if ctx.Err() != nil {
		return
	}
	_, _, _ = p.sendAcceptWithReachability(ctx, peers, key, proposalID, wrapScrubbedSlotValue(), nonce, required, true)
}

func (p *Proposer) isProvablyUnchosenRejectedSlot(ctx context.Context, key string, acceptedID *paxosv1.ProposalID, val []byte, promises []*paxosv1.PromiseResponse, total int) bool {
	if !isGuardedSlot(key) || total <= 0 || ctx.Err() != nil || isScrubbedSlotEnvelope(val) {
		return false
	}
	if !isMembershipSlot(key) {
		if acceptedID != nil && acceptedID.GetNumber() == 0 {
			return false
		}
		if mode, _, _, _, isV2 := unwrapSlotEnvelope(val); isV2 && mode == "p2c" {
			return false
		}
	}
	// Check the unchosen certificate against majority (the smallest quorum that
	// could have committed a slot) BEFORE calling adoptValidator to avoid
	// needless network RPCs on committed slots and prevent QuorumAll callers
	// from falsely discarding majority-committed values.
	if !hasUnchosenCertificate(promises, total) {
		return false
	}
	p.mu.Lock()
	av := p.adoptValidator
	p.mu.Unlock()
	if av == nil {
		return false
	}
	err := av(ctx, key, acceptedID, val)
	if ctx.Err() != nil {
		return false
	}
	return err != nil
}

// NewProposer constructs a new Proposer, seeding nextNum strictly above any
// proposal number persisted in acceptor's backing store so crash-restarted
// nodes avoid regressing to ballot 1 (capped below math.MaxInt64). If querying
// acceptor_state fails, it logs a warning and falls back to nextNum = 1; only
// proposal numbers persisted locally are seeded (unpersisted in-memory
// fast-forwards are not preserved).
func NewProposer(agentID string, ident *identity.Identity, peers []PeerClient, acceptor *Acceptor) *Proposer {
	p := &Proposer{
		agentID:        agentID,
		ident:          ident,
		peers:          peers,
		electorateSize: len(peers) + 1,
		acceptor:       acceptor,
		nextNum:        1,
	}
	if acceptor != nil {
		if maxNum, err := acceptor.maxProposalNumber(); err != nil {
			glog.Warningf("Proposer(%s): Failed to seed nextNum from persisted acceptor state: %v", agentID, err)
		} else if maxNum > 0 {
			p.fastForwardNextNum(maxNum, "persisted acceptor state")
		}
	}
	return p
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
	unlockSlot, err := p.acquireSlot(ctx, key)
	if err != nil {
		return nil, false, err
	}
	defer unlockSlot()

	p.mu.Lock()
	initSelfExcluded := p.selfExcluded
	p.mu.Unlock()
	if !initSelfExcluded && p.acceptor != nil {
		if promisedID, err := p.acceptor.promisedID(key); err == nil && promisedID != nil {
			p.fastForwardNextNum(promisedID.Number, "local acceptor state")
		}
	}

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
	promises, rejections, _ := p.sendPrepareForElectorate(ctx, peers, key, proposalID, nonce, required, total, false)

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

	// Pick the highest-ballot surviving accepted proposal (falling back to
	// lower-ballot promises if higher-ballot unchosen orphans are rejected).
	// Only promote a surviving value to un-fenceable "p2c" when Phase 1 did NOT
	// form a Quorum Unchosen Certificate; otherwise keep it tagged "fresh" so
	// acceptors can still fence it if Phase 2 stalls past lease expiry.
	highestID, adoptedVal, needScrub := p.selectSurvivingAdoptedValue(ctx, key, promises, total)
	value := proposed
	if highestID != nil {
		value = adoptedVal
	}
	if highestID == nil && beforeFreshAccept != nil {
		if err := beforeFreshAccept(); err != nil {
			if needScrub {
				p.scrubDiscardedOrphan(ctx, peers, key, proposalID, nonce, required)
			}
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

// ErrResolveSlotContention indicates that slot resolution received replies from
// at least a quorum of acceptors (waiting up to 500ms for in-flight peers when
// an early rejection arrives) but exhausted retry attempts due to concurrent
// ballot preemption (Phase 1 or Phase 2 rejections). Callers may retry with
// outer contention backoff, whereas unreachable-quorum errors do not wrap this
// sentinel and should fail fast.
var ErrResolveSlotContention = errors.New("paxos slot resolution preempted by concurrent ballot contention")

const (
	maxResolveSlotAttempts      = 6
	contentionReachGraceTimeout = 500 * time.Millisecond
)

func resolveSlotBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	shift := min(attempt, 4)
	base := min(25*time.Millisecond<<shift, 400*time.Millisecond)
	half := int64(base) / 2
	span := int64(base) + 1
	return time.Duration(half + rand.Int63n(span))
}

func (p *Proposer) resolveSlot(ctx context.Context, key string, qt QuorumType) (bool, []byte, error) {
	unlockSlot, err := p.acquireSlot(ctx, key)
	if err != nil {
		return false, nil, err
	}
	defer unlockSlot()

	sleepJitter := func(attempt int) error {
		d := resolveSlotBackoff(attempt)
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	p.mu.Lock()
	initSelfExcluded := p.selfExcluded
	p.mu.Unlock()
	if !initSelfExcluded && p.acceptor != nil {
		if promisedID, err := p.acceptor.promisedID(key); err == nil && promisedID != nil {
			p.fastForwardNextNum(promisedID.Number, "resolve local acceptor state")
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
		p.mu.Unlock()

		nonce := uuid.New().String()
		required := requiredForTotal(total, qt)

		promises, rejections, _ := p.sendPrepareForElectorate(ctx, peers, key, proposalID, nonce, required, total, true)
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
			// Require observed replies from at least a quorum of voters so an early
			// exit with an in-flight/blackholed peer never misclassifies a partial
			// partition as ballot contention.
			if len(rejections) > 0 && len(promises)+len(rejections) >= required {
				if attempt < maxResolveSlotAttempts-1 {
					if err := sleepJitter(attempt); err != nil {
						return false, nil, err
					}
					continue
				}
				return false, nil, fmt.Errorf("failed to reach quorum in Phase 1 (Prepare) while resolving %s: got %d, need %d (%w)", key, len(promises), required, ErrResolveSlotContention)
			}
			return false, nil, fmt.Errorf("failed to reach quorum in Phase 1 (Prepare) while resolving %s: got %d, need %d", key, len(promises), required)
		}

		highestID, highestVal, needScrub := p.selectSurvivingAdoptedValue(ctx, key, promises, total)
		if highestID == nil {
			if needScrub {
				p.scrubDiscardedOrphan(ctx, peers, key, proposalID, nonce, required)
			}
			return false, nil, nil
		}

		accepts, acceptRejections, selfDeferred, _ := p.sendAcceptTracked(ctx, peers, key, proposalID, highestVal, nonce, required, true)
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
			responded := len(accepts) + len(acceptRejections)
			if selfDeferred {
				// Self is a live local voter whose Accept was deferred on a
				// guarded slot to avoid poisoning acceptor_state.
				responded++
			}
			if len(acceptRejections) > 0 && responded >= required {
				if attempt < maxResolveSlotAttempts-1 {
					if err := sleepJitter(attempt); err != nil {
						return false, nil, err
					}
					continue
				}
				return false, nil, fmt.Errorf("failed to reach quorum in Phase 2 (Accept) while resolving %s: got %d, need %d (%w)", key, len(accepts), required, ErrResolveSlotContention)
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
	return p.sendPrepareWithReachability(ctx, peers, key, id, nonce, required, false)
}

func hasHigherPromised(highest, cur *paxosv1.ProposalID) bool {
	return highest != nil && isGreater(highest, cur)
}

func (p *Proposer) sendPrepareWithReachability(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, nonce string, required int, confirmReachable bool) ([]*paxosv1.PromiseResponse, []*paxosv1.PromiseResponse, int) {
	p.mu.Lock()
	total := p.totalLocked(peers)
	p.mu.Unlock()
	return p.sendPrepareForElectorate(ctx, peers, key, id, nonce, required, total, confirmReachable)
}

func (p *Proposer) sendPrepareForElectorate(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, nonce string, required, electorateTotal int, confirmReachable bool) ([]*paxosv1.PromiseResponse, []*paxosv1.PromiseResponse, int) {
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
	if !confirmReachable && len(promises)+len(peers) < required {
		return promises, rejections, errCount
	}
	if confirmReachable && len(promises)+len(rejections)+len(peers) < required {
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

	pollAllGuarded := isGuardedSlot(key)
	emptyPromises := 0
	for _, pr := range promises {
		if pr.HighestAcceptedId == nil {
			emptyPromises++
		}
	}
	var graceTimer *time.Timer
	var graceC <-chan time.Time
	defer func() {
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()
	if confirmReachable && len(rejections) > 0 && len(promises)+len(peers) < required {
		graceTimer = time.NewTimer(contentionReachGraceTimeout)
		graceC = graceTimer.C
	} else if len(rejections) > 0 && len(peers) > 0 && hasHigherPromised(rejections[0].HighestPromisedId, id) {
		graceTimer = time.NewTimer(contentionReachGraceTimeout)
		graceC = graceTimer.C
	}

	for remaining := len(peers); remaining > 0; remaining-- {
		var res prepareResult
		if ctx.Err() != nil {
			return promises, rejections, errCount
		}
		select {
		case res = <-ch:
		default:
			select {
			case res = <-ch:
			case <-graceC:
				return promises, rejections, errCount
			case <-rpcCtx.Done():
				return promises, rejections, errCount
			}
		}
		if res.err == nil && res.resp != nil {
			if res.resp.Promised {
				promises = append(promises, res.resp)
				if res.resp.HighestAcceptedId == nil {
					emptyPromises++
				}
				if len(promises) >= required {
					// Return immediately if not a guarded slot, if a majority
					// already returned accepted values, or if empty promises
					// already prove no prior value could have been chosen.
					// Use the committed electorate size (never shrinking below
					// connected voters) so partial peer maps cannot form a
					// false Quorum Unchosen Certificate.
					total := len(peers) + 1
					if selfExcluded {
						total = len(peers)
					}
					if electorateTotal > total {
						total = electorateTotal
					}
					majority := total/2 + 1
					acceptedCount := len(promises) - emptyPromises
					if !pollAllGuarded || acceptedCount >= majority || total-emptyPromises < majority {
						return promises, rejections, errCount
					}
					if graceTimer == nil && remaining > 1 {
						graceTimer = time.NewTimer(syncStragglerGraceTimeout)
						graceC = graceTimer.C
					}
				}
			} else {
				rejections = append(rejections, res.resp)
				if graceTimer == nil && remaining > 1 && hasHigherPromised(res.resp.HighestPromisedId, id) {
					graceTimer = time.NewTimer(contentionReachGraceTimeout)
					graceC = graceTimer.C
				}
			}
		} else {
			errCount++
		}
		if len(promises)+remaining-1 < required {
			if !confirmReachable || len(rejections) == 0 {
				return promises, rejections, errCount
			}
			responded := len(promises) + len(rejections)
			if responded >= required || responded+remaining-1 < required {
				return promises, rejections, errCount
			}
			if graceTimer == nil && remaining > 1 {
				graceTimer = time.NewTimer(contentionReachGraceTimeout)
				graceC = graceTimer.C
			}
		}
	}
	return promises, rejections, errCount
}

func (p *Proposer) sendAccept(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, value []byte, nonce string, required int) ([]*paxosv1.AcceptedResponse, []*paxosv1.AcceptedResponse, int) {
	return p.sendAcceptWithReachability(ctx, peers, key, id, value, nonce, required, false)
}

func (p *Proposer) sendAcceptWithReachability(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, value []byte, nonce string, required int, confirmReachable bool) ([]*paxosv1.AcceptedResponse, []*paxosv1.AcceptedResponse, int) {
	accepts, rejections, _, errCount := p.sendAcceptTracked(ctx, peers, key, id, value, nonce, required, confirmReachable)
	return accepts, rejections, errCount
}

func (p *Proposer) sendAcceptTracked(ctx context.Context, peers []PeerClient, key string, id *paxosv1.ProposalID, value []byte, nonce string, required int, confirmReachable bool) ([]*paxosv1.AcceptedResponse, []*paxosv1.AcceptedResponse, bool, int) {
	if ctx.Err() != nil {
		return nil, nil, false, 0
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

	// Defer local Accept on guarded (membership and lock-protected) slots when
	// remote peers are needed so an asymmetrically cut node never poisons its
	// own acceptor_state with an unchosen orphan that peers reject.
	deferSelfAccept := isGuardedSlot(key) && required > 1 && !selfExcluded && len(peers) > 0 && !isScrubbedSlotEnvelope(value)
	selfAttempted := false
	acceptSelf := func(acceptCtx context.Context) {
		if selfAttempted || selfExcluded {
			return
		}
		selfAttempted = true
		resp, err := p.acceptor.Accept(acceptCtx, req)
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

	if !deferSelfAccept {
		acceptSelf(ctx)
	}
	if len(accepts) >= required || len(peers) == 0 {
		return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
	}
	maxPossible := len(accepts) + len(peers)
	if deferSelfAccept {
		maxPossible++
	}
	if !confirmReachable && maxPossible < required {
		return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
	}
	if confirmReachable && maxPossible+len(rejections) < required {
		return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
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

	var graceTimer *time.Timer
	var graceC <-chan time.Time
	defer func() {
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()
	if confirmReachable && len(rejections) > 0 && maxPossible < required {
		graceTimer = time.NewTimer(contentionReachGraceTimeout)
		graceC = graceTimer.C
	}

	drained := false
	defer func() {
		if drained {
			cancel()
		}
	}()

	for remaining := len(peers); remaining > 0; remaining-- {
		var res acceptResult
		select {
		case res = <-ch:
		default:
			select {
			case res = <-ch:
			case <-graceC:
				drained = true
				return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
			case <-rpcCtx.Done():
				drained = true
				return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
			}
		}
		if res.err == nil && res.resp != nil {
			if res.resp.Accepted {
				accepts = append(accepts, res.resp)
				if deferSelfAccept && !selfAttempted && len(accepts)+1 >= required {
					// Give deferred local validation a fresh round budget derived
					// from caller ctx so slow remote peers cannot starve it; this
					// intentionally bounds worst-case sendAcceptTracked duration
					// at 2 * maxPaxosRoundTimeout when caller ctx permits.
					selfCtx, selfCancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)
					acceptSelf(selfCtx)
					selfCancel()
				}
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
					return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
				}
			} else {
				rejections = append(rejections, res.resp)
			}
		} else {
			errCount++
		}
		remPossible := len(accepts) + remaining - 1
		if deferSelfAccept && !selfAttempted {
			remPossible++
		}
		if remPossible < required {
			if !confirmReachable || len(rejections) == 0 {
				drained = true
				return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
			}
			responded := len(accepts) + len(rejections)
			if deferSelfAccept && !selfAttempted {
				// Count deferred self as a live local voter so contention checks
				// do not wait for contentionReachGraceTimeout unnecessarily.
				responded++
			}
			maxReachable := responded + remaining - 1
			if responded >= required || maxReachable < required {
				drained = true
				return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
			}
			if graceTimer == nil && remaining > 1 {
				graceTimer = time.NewTimer(contentionReachGraceTimeout)
				graceC = graceTimer.C
			}
		}
	}
	drained = true
	return accepts, rejections, deferSelfAccept && !selfAttempted, errCount
}
