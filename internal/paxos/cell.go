// SPDX-License-Identifier: Apache-2.0

package paxos

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/filmil/synod/internal/constants"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/names"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// MembershipChange describes a cluster membership change.
type MembershipChange struct {
	// Action is the type of change (e.g. "add", "remove").
	Action string `json:"action"`
	// AgentID is the ID of the agent being changed.
	AgentID string `json:"agent_id"`
	// Address is the address of the agent being added.
	Address string `json:"address"`
}

// PeerClient represents an interface for communicating with a remote Paxos peer.
type PeerClient interface {
	// Prepare sends a PrepareRequest to the remote peer.
	Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error)
	// Accept sends an AcceptRequest to the remote peer.
	Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error)
	// JoinCluster requests the remote peer to allow this agent to join the cluster.
	JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error)
	// Sync synchronizes data with the remote peer.
	Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error)
	// GetKVEntry retrieves a key-value entry from the remote peer.
	GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error)
	// Ping sends a PingRequest to check if the peer is alive.
	Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error)
	// GetPeerEndpoints fetches endpoint information from the peer.
	GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error)
	// AgentID returns the ID of the remote peer.
	AgentID() string
	// Close terminates the connection to the peer.
	Close() error
}

// PeerFactory creates a PeerClient given an agent ID and address.
type PeerFactory func(agentID, address string) (PeerClient, error)

// ConnectionInfo encapsulates network connection details for an agent.
type ConnectionInfo struct {
	// GRPCAddr is the host:port for gRPC communication.
	GRPCAddr string
	// HTTPURL is the base URL for the agent's HTTP dashboard.
	HTTPURL string
}

// Cell coordinates the Paxos consensus process for this agent, managing
// communication with peers, handling proposals, and maintaining state.
type Cell struct {
	agentID  string
	store    *state.Store
	ident    *identity.Identity
	acceptor *Acceptor
	proposer *Proposer

	refreshMu         sync.Mutex
	rejoinMu          sync.Mutex
	mu                sync.Mutex
	peers             map[string]PeerClient
	peerAddrs         map[string]string
	peerFactory       PeerFactory
	manualPeers       bool
	closed            bool
	electorateSize    int
	selfExcluded      bool
	electorateUnknown bool

	selfGRPCAddr string
	selfHTTPURL  string

	// Optional hook for lock checking during Propose
	lockChecker func(ctx context.Context, key string) error

	ShutdownChan        chan struct{}
	shuttingDown        bool
	selfInfo            state.PeerInfo
	missedEndpointCount map[string]int
}

func NewCell(agentID string, store *state.Store, ident *identity.Identity, acceptor *Acceptor, factory PeerFactory, selfGRPCAddr, selfHTTPURL string) *Cell {
	c := &Cell{
		agentID:             agentID,
		store:               store,
		ident:               ident,
		acceptor:            acceptor,
		peers:               make(map[string]PeerClient),
		peerAddrs:           make(map[string]string),
		peerFactory:         factory,
		electorateSize:      1,
		selfGRPCAddr:        selfGRPCAddr,
		selfHTTPURL:         selfHTTPURL,
		ShutdownChan:        make(chan struct{}),
		proposer:            NewProposer(agentID, ident, []PeerClient{}, acceptor),
		missedEndpointCount: make(map[string]int),
	}
	c.acceptor.SetValidator(c.validateAccept)
	c.proposer.SetSlotAdoptValidator(c.validateAdopt)
	if factory != nil {
		c.refreshPeers(context.Background())
	}
	return c
}

func parseVersionedSlotKey(slotKey string) (string, bool) {
	idx := strings.LastIndexByte(slotKey, '@')
	if idx <= 0 || idx >= len(slotKey)-1 || !strings.HasPrefix(slotKey, "/") {
		return "", false
	}
	for i := idx + 1; i < len(slotKey); i++ {
		if slotKey[i] < '0' || slotKey[i] > '9' {
			return "", false
		}
	}
	return slotKey[:idx], true
}

func ancestorLockPaths(key string) []string {
	return validate.LockPathsForKey(key, false)
}

func parseGuardedLockSlot(slotKey string) (dataKey string, ancestorLocks []string, isLockRecord bool, ok bool) {
	dataKey, ok = parseVersionedSlotKey(slotKey)
	if !ok || dataKey == constants.PeersKey {
		return "", nil, false, false
	}
	ancestorLocks = ancestorLockPaths(dataKey)
	isLockRecord = validate.IsLockRecordKey(dataKey)
	if len(ancestorLocks) == 0 && !isLockRecord {
		return "", nil, false, false
	}
	return dataKey, ancestorLocks, isLockRecord, true
}

// parseLockProtectedSlot parses any lock-protected data slot or _lockable
// lock-record slot. For top-level _lockable records (e.g. "/res/_lockable@1"),
// ok is true and ancestorLocks is empty.
func parseLockProtectedSlot(slotKey string) (string, []string, bool) {
	dataKey, ancestorLocks, _, ok := parseGuardedLockSlot(slotKey)
	if !ok {
		return "", nil, false
	}
	return dataKey, ancestorLocks, true
}

func isLockProtectedSlot(slotKey string) bool {
	_, _, ok := parseLockProtectedSlot(slotKey)
	return ok
}

// isGuardedSlot reports whether slotKey is a membership or lock-protected
// consensus slot that requires Quorum Unchosen Certificate polling, orphan
// adoption checks, and deferred self-acceptance.
func isGuardedSlot(slotKey string) bool {
	return isMembershipSlot(slotKey) || isLockProtectedSlot(slotKey)
}

// lockLeaseRecord mirrors userapi.LockData (internal/userapi imports paxos, so
// internal/paxos cannot import userapi without creating a cycle).
type lockLeaseRecord struct {
	AgentID   string `json:"agent_id"`
	ExpiresAt int64  `json:"expires_at"`
}

func (c *Cell) hasLocalActiveLock(lockPath, holder string) bool {
	raw, _, _, deleted, err := c.store.GetKVEntry(lockPath)
	if err != nil || deleted || len(raw) == 0 {
		return false
	}
	now := time.Now()
	agentID, expiresAt, err := validate.DecodeLockLease(raw, now)
	if err != nil {
		return false
	}
	return agentID == holder && expiresAt > now.UnixNano()
}

// verifyActiveLockHolder checks that holder holds an unexpired lease on every
// path in lockPaths. When peers are connected, it always refreshes each lock
// key via bounded SyncKeyQuorum (using maxPaxosRoundTimeout, capped by ctx) so
// a lagging minority replica holding a stale unexpired lease after a
// QuorumMajority release/takeover cannot bypass fencing.
//
// Parameters:
//   - ctx: parent context bounding each SyncKeyQuorum RPC.
//   - lockPaths: ancestor _lockable paths guarding the target key.
//   - holder: agent ID required to hold an active lease on every lock path.
//   - failOpenOnSyncErr: when true (used by validateAdopt), skips only the
//     failing lock path on a transient SyncKeyQuorum error and continues
//     checking remaining ancestor locks unless ctx is canceled; when false
//     (used by validateAccept), fails closed on any sync error.
//
// Returns nil if every lock path is confirmed active for holder (or skipped
// under failOpenOnSyncErr), and a non-nil error otherwise.
func (c *Cell) verifyActiveLockHolder(ctx context.Context, lockPaths []string, holder string, failOpenOnSyncErr bool) error {
	hasPeers := len(c.GetActivePeers()) > 0
	for _, lockPath := range lockPaths {
		if hasPeers {
			if ctx.Err() != nil {
				if failOpenOnSyncErr {
					return nil
				}
				return fmt.Errorf("lock verification canceled for %s: %w", lockPath, ctx.Err())
			}
			syncCtx, syncCancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)
			syncErr := c.SyncKeyQuorum(syncCtx, lockPath, QuorumMajority)
			syncCancel()
			if syncErr != nil {
				if failOpenOnSyncErr {
					if ctx.Err() != nil {
						return nil
					}
					continue
				}
				if !c.hasLocalActiveLock(lockPath, holder) {
					return fmt.Errorf("unable to confirm active lock %s for %s: %w", lockPath, holder, syncErr)
				}
				// Even with a local unexpired entry, fail closed on Accept when
				// quorum refresh could not confirm the lock was not released.
				return fmt.Errorf("unable to refresh lock %s against majority for %s: %w", lockPath, holder, syncErr)
			}
		}
		if !c.hasLocalActiveLock(lockPath, holder) {
			return fmt.Errorf("%s does not hold active lock %s", holder, lockPath)
		}
	}
	return nil
}

// Authenticate signs msg using this cell's configured identity when c,
// c.ident, and msg are non-nil. It is a no-op otherwise.
//
// Parameters:
//   - msg: protobuf RPC message to authenticate in place.
func (c *Cell) Authenticate(msg proto.Message) {
	if c == nil || c.ident == nil || msg == nil {
		return
	}
	c.ident.Authenticate(msg)
}

// validateAndCanonicalizePeerMap delegates to state.ValidatePeersMap so state
// and paxos enforce a single shared membership invariant validator.
func validateAndCanonicalizePeerMap(peers map[string]state.PeerInfo) error {
	return state.ValidatePeersMap(peers)
}

func (c *Cell) validateMembershipAccept(ctx context.Context, reqAgentID string, rawVal []byte) error {
	if isScrubbedSlotEnvelope(rawVal) {
		return nil
	}
	_, payload := unwrapSlotValue(rawVal)
	newPeers, err := state.ParsePeersMap(payload)
	if err != nil {
		return fmt.Errorf("failed to parse proposed peers: %w", err)
	}
	if err := validateAndCanonicalizePeerMap(newPeers); err != nil {
		return err
	}

	members, err := c.store.GetMembers()
	if err != nil {
		return fmt.Errorf("failed to read current peers: %w", err)
	}

	// Check if any peer is being removed
	for currID, currInfo := range members {
		if _, ok := newPeers[currID]; !ok {
			// currID is being removed.
			// If the proposal comes from the node being removed (voluntary shutdown), allow it.
			if currID == reqAgentID {
				continue
			}

			// Otherwise, verify if it's truly unreachable
			glog.Infof("Cell(%s): Validating removal of peer %s proposed by %s", c.agentID, currID, reqAgentID)
			if err := c.pingNode(ctx, currID, currInfo); err == nil {
				return fmt.Errorf("refusing removal of reachable peer %s", currID)
			} else {
				glog.Infof("Cell(%s): Peer %s confirmed unreachable (%v), allowing removal", c.agentID, currID, err)
			}
		}
	}
	return nil
}

func (c *Cell) verifyLockRecordMutation(ctx context.Context, lockKey, holder string, payload []byte, failOpenOnSyncErr bool) error {
	if len(c.GetActivePeers()) > 0 {
		if ctx.Err() != nil {
			if !failOpenOnSyncErr {
				return fmt.Errorf("lock record verification canceled for %s: %w", lockKey, ctx.Err())
			}
		} else {
			syncCtx, syncCancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)
			syncErr := c.SyncKeyQuorum(syncCtx, lockKey, QuorumMajority)
			syncCancel()
			if syncErr != nil && !failOpenOnSyncErr {
				return fmt.Errorf("unable to refresh lock record %s against majority for %s: %w", lockKey, holder, syncErr)
			}
		}
	}
	now := time.Now()
	curRaw, _, _, deleted, err := c.store.GetKVEntry(lockKey)
	if err != nil {
		return fmt.Errorf("failed to read lock record %s: %w", lockKey, err)
	}
	if !deleted && len(curRaw) > 0 {
		curHolder, curExp, dErr := validate.DecodeLockLease(curRaw, now)
		if dErr != nil {
			return fmt.Errorf("corrupt existing lock record at %s: %w", lockKey, dErr)
		}
		if curExp > now.UnixNano() && curHolder != holder {
			return fmt.Errorf("lock record %s actively held by %s", lockKey, curHolder)
		}
	}
	if len(payload) > 0 {
		propHolder, propExp, dErr := validate.DecodeLockLease(payload, now)
		if dErr != nil {
			return fmt.Errorf("invalid proposed lock record at %s: %w", lockKey, dErr)
		}
		if propHolder != holder {
			return fmt.Errorf("proposed lock record %s agent_id %q does not match author %q", lockKey, propHolder, holder)
		}
		if propExp <= now.UnixNano() {
			return fmt.Errorf("proposed lock record %s is already expired", lockKey)
		}
	}
	return nil
}

func (c *Cell) validateAdopt(ctx context.Context, key string, acceptedID *paxosv1.ProposalID, val []byte) error {
	if isScrubbedSlotEnvelope(val) {
		return nil
	}
	if strings.HasPrefix(key, constants.PeersKey+"@") {
		return c.validateMembershipAccept(ctx, c.agentID, val)
	}
	if c.getLockChecker() == nil {
		return nil
	}
	dataKey, lockPaths, isLockRecord, ok := parseGuardedLockSlot(key)
	if !ok {
		return nil
	}
	mode, authorID, _, payload, isV2 := unwrapSlotEnvelope(val)
	if isV2 && mode == "p2c" {
		return nil
	}
	if authorID == "" && acceptedID != nil && acceptedID.GetNumber() > 0 {
		authorID = acceptedID.GetAgentId()
	}
	if authorID == "" {
		return nil
	}
	if len(lockPaths) > 0 {
		if err := c.verifyActiveLockHolder(ctx, lockPaths, authorID, true); err != nil {
			return fmt.Errorf("refusing unchosen orphan adoption on %s: %w", dataKey, err)
		}
	}
	if isLockRecord {
		if err := c.verifyLockRecordMutation(ctx, dataKey, authorID, payload, true); err != nil {
			return fmt.Errorf("refusing unchosen lock-record orphan adoption on %s: %w", dataKey, err)
		}
	}
	return nil
}

func (c *Cell) validateAccept(ctx context.Context, req *paxosv1.AcceptRequest) error {
	if strings.HasPrefix(req.Key, constants.PeersKey+"@") {
		return c.validateMembershipAccept(ctx, req.AgentId, req.Value)
	}
	if c.getLockChecker() == nil {
		return nil
	}
	dataKey, lockPaths, isLockRecord, ok := parseGuardedLockSlot(req.Key)
	if !ok {
		return nil
	}
	mode, authorID, _, payload, isV2 := unwrapSlotEnvelope(req.Value)
	// Never block Phase-1-adopted P2c writes or legacy v1 envelopes on Accept
	// (preserving Paxos P2c safety for ReadRepair and ResolveSlot).
	if !isV2 || mode != "fresh" {
		return nil
	}
	if _, curAccID, curAccVal, err := c.store.GetAcceptorState(req.Key); err == nil &&
		isEqual(req.ProposalId, curAccID) && bytes.Equal(req.Value, curAccVal) {
		return nil
	}
	holder := authorID
	if holder == "" {
		holder = req.AgentId
	}
	if len(lockPaths) > 0 {
		if err := c.verifyActiveLockHolder(ctx, lockPaths, holder, false); err != nil {
			return fmt.Errorf("refusing fresh Accept on %s: %w", dataKey, err)
		}
	}
	if isLockRecord {
		if err := c.verifyLockRecordMutation(ctx, dataKey, holder, payload, false); err != nil {
			return fmt.Errorf("refusing fresh lock-record Accept on %s: %w", dataKey, err)
		}
	}
	return nil
}

func (c *Cell) pingNode(ctx context.Context, id string, info state.PeerInfo) error {
	if id == c.agentID {
		return nil
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return fmt.Errorf("cell is closed")
	}
	client, ok := c.peers[id]
	if ok && !c.manualPeers && (info.GRPCAddr == "" || c.peerAddrs[id] != info.GRPCAddr) {
		client = nil
		ok = false
	}
	c.mu.Unlock()

	var tempClient bool
	if !ok {
		if c.peerFactory == nil || info.GRPCAddr == "" {
			return fmt.Errorf("cannot ping node: no factory or address")
		}
		var err error
		client, err = c.peerFactory(id, info.GRPCAddr)
		if err != nil {
			return err
		}
		tempClient = true
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			_ = client.Close()
			return fmt.Errorf("cell is closed")
		}
	}
	if tempClient {
		defer client.Close()
	}

	pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	selfGRPCAddr, selfHTTPURL := c.selfEndpoints()
	nonce := uuid.New().String()
	req := &paxosv1.PingRequest{
		AgentId:  c.agentID,
		Nonce:    nonce,
		HostPort: selfGRPCAddr,
		HttpUrl:  selfHTTPURL,
	}

	c.Authenticate(req)

	_, err := client.Ping(pingCtx, req)
	return err
}

func (c *Cell) SetSelfInfo(info state.PeerInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.selfInfo = info
}

func (c *Cell) TriggerShutdown() {
	c.mu.Lock()
	if c.shuttingDown {
		c.mu.Unlock()
		return
	}
	c.shuttingDown = true
	c.mu.Unlock()
	close(c.ShutdownChan)
}

func startLoop(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				fn(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (c *Cell) StartSelfCheckLoop(ctx context.Context, interval time.Duration) {
	startLoop(ctx, interval, c.checkAndRejoin)
}

func (c *Cell) checkAndRejoin(ctx context.Context) {
	if err := c.CheckAndRejoin(ctx); err != nil {
		glog.Errorf("Cell(%s): Auto-rejoin failed: %v", c.agentID, err)
	}
}

func (c *Cell) isShuttingDown() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.shuttingDown
}

// CheckAndRejoin synchronizes cluster membership from peers and, if this node
// was evicted from /_internal/peers, rejoins by sending an authenticated
// JoinClusterRequest to an active committed member instead of proposing
// directly (which non-members are denied with PermissionDenied). After a
// successful JoinCluster, it catches up /_internal/peers, refreshes peer
// connections so selfExcluded clears immediately, and performs a best-effort
// sync and repair. Concurrent calls are serialized.
//
// Parameters:
//   - ctx: context bounding membership sync, JoinCluster, and refresh RPCs.
//
// Returns nil if this node is shutting down, is confirmed to be a member, or
// rejoined successfully; otherwise returns an error describing why membership
// verification or rejoin did not complete so callers can retry.
func (c *Cell) CheckAndRejoin(ctx context.Context) error {
	c.rejoinMu.Lock()
	defer c.rejoinMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.shuttingDown || c.closed {
		c.mu.Unlock()
		return nil
	}
	selfInfo := c.selfInfo
	peerFactory := c.peerFactory
	manualPeers := c.manualPeers
	selfGRPCAddr := c.selfGRPCAddr
	selfHTTPURL := c.selfHTTPURL
	c.mu.Unlock()

	var syncErr error
	if peerFactory != nil && !manualPeers {
		syncCtx, syncCancel := context.WithTimeout(ctx, 3*time.Second)
		syncErr = c.SyncKeyQuorum(syncCtx, constants.PeersKey, QuorumMajority)
		syncCancel()
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.isShuttingDown() {
			return nil
		}
		c.refreshPeers(ctx)
	}

	members, err := c.store.GetMembers()
	if err != nil {
		return fmt.Errorf("failed to get members for self check: %w", err)
	}
	if _, ok := members[c.agentID]; ok {
		return syncErr
	}
	if c.isShuttingDown() {
		return nil
	}

	if selfInfo.GRPCAddr == "" {
		selfInfo.GRPCAddr = selfGRPCAddr
	}
	if selfInfo.HTTPURL == "" {
		selfInfo.HTTPURL = selfHTTPURL
	}
	if validate.ValidateShortName(selfInfo.ShortName) != nil {
		selfInfo.ShortName = ""
	}
	if selfInfo.ShortName == "" || selfInfo.ShortName == "PendingName" {
		if sn, snErr := c.store.GetShortName(); snErr == nil && sn != "" && sn != "PendingName" && validate.ValidateShortName(sn) == nil {
			selfInfo.ShortName = sn
		} else {
			selfInfo.ShortName = ""
		}
	}
	if len(selfInfo.Certificate) == 0 && c.ident != nil && c.ident.Certificate != nil {
		selfInfo.Certificate = c.ident.Certificate.Raw
	}

	// Fall back to direct ProposeMembership when the committed peer set is
	// empty, no peerFactory is configured, or manualPeers is true.
	if len(members) == 0 || peerFactory == nil || manualPeers {
		glog.Warningf("Cell(%s): Agent not found in peer set; proposing auto-rejoin directly.", c.agentID)
		return c.ProposeMembership(ctx, c.agentID, selfInfo)
	}

	takenNames := make(map[string]bool, len(members))
	var candidateIDs []string
	for id, info := range members {
		if info.ShortName != "" {
			takenNames[info.ShortName] = true
		}
		if id != c.agentID && info.GRPCAddr != "" {
			candidateIDs = append(candidateIDs, id)
		}
	}
	sort.Strings(candidateIDs)
	if len(candidateIDs) == 0 {
		return fmt.Errorf("agent %s evicted and no member has a gRPC address to rejoin", c.agentID)
	}

	pickFreshName := func(attempt int, tried map[string]bool) string {
		for offset := 0; offset < 64; offset++ {
			var name string
			if offset < 26 {
				name = names.GenerateForIndex(len(members) + attempt + offset)
			} else {
				name = names.Generate()
			}
			if name != "" && name != "PendingName" && !takenNames[name] && !tried[name] && validate.ValidateShortName(name) == nil {
				return name
			}
		}
		return fmt.Sprintf("node-%s", uuid.NewString()[:8])
	}

	glog.Warningf("Cell(%s): Agent not found in peer set! Rejoining via authenticated JoinCluster.", c.agentID)
	const maxNameAttempts = 3
	triedNames := make(map[string]bool)
	candidateName := selfInfo.ShortName
	if candidateName == "" || takenNames[candidateName] {
		candidateName = pickFreshName(0, triedNames)
	}

	var lastErr error
	for _, peerID := range candidateIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.isShuttingDown() {
			return nil
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil
		}
		client, ok := c.peers[peerID]
		if ok && !c.manualPeers && (members[peerID].GRPCAddr == "" || c.peerAddrs[peerID] != members[peerID].GRPCAddr) {
			client = nil
			ok = false
		}
		c.mu.Unlock()
		tempClient := false
		if !ok {
			var dialErr error
			client, dialErr = peerFactory(peerID, members[peerID].GRPCAddr)
			if dialErr != nil {
				lastErr = fmt.Errorf("dial %s: %w", peerID, dialErr)
				continue
			}
			tempClient = true
			c.mu.Lock()
			closed := c.closed
			c.mu.Unlock()
			if closed {
				_ = client.Close()
				return nil
			}
		}

		joined := false
		for attempt := 0; attempt < maxNameAttempts; attempt++ {
			if err := ctx.Err(); err != nil {
				if tempClient {
					_ = client.Close()
				}
				return err
			}
			if c.isShuttingDown() {
				if tempClient {
					_ = client.Close()
				}
				return nil
			}
			triedNames[candidateName] = true
			req := &paxosv1.JoinClusterRequest{
				AgentId:   c.agentID,
				HostPort:  selfInfo.GRPCAddr,
				ShortName: candidateName,
				HttpUrl:   selfInfo.HTTPURL,
			}
			if c.ident != nil {
				c.ident.Authenticate(req)
			}
			jCtx, jCancel := context.WithTimeout(ctx, 5*time.Second)
			resp, jErr := client.JoinCluster(jCtx, req)
			jCancel()
			if jErr != nil {
				lastErr = fmt.Errorf("JoinCluster via %s: %w", peerID, jErr)
				break
			}
			if resp.GetSuccess() {
				joined = true
				break
			}
			msg := resp.GetMessage()
			lastErr = fmt.Errorf("JoinCluster rejected by %s: %s", peerID, msg)
			if !strings.Contains(msg, "name rejected") {
				break
			}
			candidateName = pickFreshName(attempt+1, triedNames)
		}

		if joined {
			if candidateName != selfInfo.ShortName {
				if err := c.store.SetShortName(candidateName); err != nil {
					glog.Warningf("Cell(%s): Failed to persist rejoined short name %q: %v", c.agentID, candidateName, err)
				}
				c.mu.Lock()
				c.selfInfo.ShortName = candidateName
				c.mu.Unlock()
			}
			// Give each post-join step its own bounded context and refreshPeers
			// immediately after catchUp so SyncKeyQuorum/ReadRepair see the new
			// member set and selfExcluded clears. Never issue a duplicate
			// JoinCluster to another peer once accepted.
			catchCtx, catchCancel := context.WithTimeout(ctx, 2*time.Second)
			_ = c.catchUp(catchCtx, client, constants.PeersKey)
			catchCancel()
			if tempClient {
				_ = client.Close()
			}
			c.refreshPeers(ctx)
			syncPostCtx, syncPostCancel := context.WithTimeout(ctx, 3*time.Second)
			_ = c.SyncKeyQuorum(syncPostCtx, constants.PeersKey, QuorumMajority)
			syncPostCancel()
			c.refreshPeers(ctx)
			rrCtx, rrCancel := context.WithTimeout(ctx, 3*time.Second)
			_, _ = c.ReadRepair(rrCtx, constants.PeersKey, QuorumMajority)
			rrCancel()

			after, mErr := c.store.GetMembers()
			if mErr != nil {
				return fmt.Errorf("verify membership after JoinCluster via %s: %w", peerID, mErr)
			}
			if _, isMember := after[c.agentID]; isMember {
				glog.Infof("Cell(%s): Auto-rejoin via JoinCluster(%s) completed", c.agentID, peerID)
				return nil
			}
			return fmt.Errorf("JoinCluster via %s succeeded but %s not yet visible in %s", peerID, c.agentID, constants.PeersKey)
		}
		if tempClient {
			_ = client.Close()
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no candidate peer accepted JoinCluster")
	}
	return lastErr
}

// SetLockChecker configures an optional hook for checking locks during proposals.
func (c *Cell) SetLockChecker(checker func(ctx context.Context, key string) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lockChecker = checker
}

// SetDefaultLockChecker installs checker only if no lock checker has been
// configured yet, allowing servers to fail closed by default without
// overriding an explicit caller policy.
//
// Parameters:
//   - checker: lock validation callback to install when none is currently set.
func (c *Cell) SetDefaultLockChecker(checker func(ctx context.Context, key string) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lockChecker == nil {
		c.lockChecker = checker
	}
}

func (c *Cell) getLockChecker() func(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lockChecker
}

// HasLockChecker reports whether c is non-nil and has a lock validation
// callback installed.
//
// Returns true when SetLockChecker or SetDefaultLockChecker has configured a
// non-nil callback, and false otherwise.
func (c *Cell) HasLockChecker() bool {
	return c != nil && c.getLockChecker() != nil
}

func (c *Cell) selfEndpoints() (string, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.selfGRPCAddr, c.selfHTTPURL
}

// SetSelfAddress updates the node's own address information.
func (c *Cell) SetSelfAddress(grpcAddr, httpURL string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.selfGRPCAddr = grpcAddr
	c.selfHTTPURL = httpURL
}

// SetPeers directly sets the internal list of connected peers for tests,
// disables automatic peerFactory refreshes in ensurePeers and refreshPeers,
// and fixes the electorate size to len(peers)+1. Calls after Close are ignored.
func (c *Cell) SetPeers(peers []PeerClient) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.manualPeers = true
	c.selfExcluded = false
	c.electorateUnknown = false
	c.peers = make(map[string]PeerClient)
	c.peerAddrs = make(map[string]string)
	for _, p := range peers {
		c.peers[p.AgentID()] = p
	}
	c.electorateSize = len(peers) + 1
	c.proposer.setSelfExcluded(false)
	c.proposer.SetElectorate(peers, c.electorateSize)
}

func (c *Cell) committedElectorateSize() (total int, isMember bool, err error) {
	val, _, ver, deleted, err := c.store.GetKVEntry(constants.PeersKey)
	if err != nil {
		glog.Warningf("Cell(%s): failed to read %s for electorate sizing: %v", c.agentID, constants.PeersKey, err)
		return 0, false, err
	}
	if ver == 0 || deleted || len(val) == 0 {
		return 1, true, nil
	}
	committed, err := state.ParsePeersMap(val)
	if err != nil {
		glog.Warningf("Cell(%s): failed to parse %s for electorate sizing: %v", c.agentID, constants.PeersKey, err)
		return 0, false, err
	}
	if len(committed) == 0 {
		return 1, true, nil
	}
	_, isMember = committed[c.agentID]
	return len(committed), isMember, nil
}

func (c *Cell) ensurePeers(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return fmt.Errorf("cell is closed")
	}
	shouldRefresh := c.peerFactory != nil && !c.manualPeers
	c.mu.Unlock()
	if shouldRefresh {
		c.refreshPeers(ctx)
	}
	c.mu.Lock()
	closed := c.closed
	unknown := c.electorateUnknown
	c.mu.Unlock()
	if closed {
		return fmt.Errorf("cell is closed")
	}
	if unknown {
		return fmt.Errorf("committed electorate state is unavailable")
	}
	return nil
}

// ActivePeersSnapshot optionally refreshes peers using ctx (when a PeerFactory
// is configured and peers were not fixed via SetPeers) and atomically returns a
// snapshot of connected peers, the voting electorate size used for quorum
// checks, whether this node is counted as a voting member, and any error if the
// cell is closed or committed electorate state could not be loaded (fail closed).
func (c *Cell) ActivePeersSnapshot(ctx context.Context) ([]PeerClient, int, bool, error) {
	if err := c.ensurePeers(ctx); err != nil {
		return nil, 0, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, 0, false, fmt.Errorf("cell is closed")
	}
	peers := make([]PeerClient, 0, len(c.peers))
	for _, p := range c.peers {
		peers = append(peers, p)
	}
	total := len(peers) + 1
	if c.selfExcluded {
		total = len(peers)
	}
	if c.electorateSize > total {
		total = c.electorateSize
	}
	return peers, total, !c.selfExcluded, nil
}

// VotingMemberCount returns the voting electorate size used for quorum checks.
// When a PeerFactory is configured and SetPeers has not been called, it
// refreshes from store first and returns max(committed electorate size,
// connected voter count) (or 0 if committed electorate state is unavailable);
// otherwise it returns len(active peers)+1.
func (c *Cell) VotingMemberCount() int {
	_, total, _, err := c.ActivePeersSnapshot(context.Background())
	if err != nil {
		return 0
	}
	return total
}

const (
	slotEnvelopeMagic          = "\x00synod-slot-v1:"
	slotEnvelopeV2SubPrefix    = "\x01v2:"
	slotEnvelopeScrubbedHeader = "\x01scrubbed"
)

// wrapScrubbedSlotValue returns an internal marker envelope written to
// acceptor_state after a Quorum Unchosen Certificate proves all lower-ballot
// orphans on a guarded slot were unchosen and rejected, preventing later
// minority faults from resurrecting them without advancing the KV version.
func wrapScrubbedSlotValue() []byte {
	return []byte(slotEnvelopeMagic + slotEnvelopeScrubbedHeader + "\x00")
}

// isScrubbedSlotEnvelope reports whether raw is the internal scrubbed-orphan
// marker produced by wrapScrubbedSlotValue.
func isScrubbedSlotEnvelope(raw []byte) bool {
	return bytes.Equal(raw, []byte(slotEnvelopeMagic+slotEnvelopeScrubbedHeader+"\x00"))
}

func stripSlotHeaderDelimiters(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	return strings.ReplaceAll(s, "\x01", "")
}

func wrapSlotValue(opID string, payload []byte) []byte {
	opID = stripSlotHeaderDelimiters(opID)
	hdr := slotEnvelopeMagic + opID + "\x00"
	out := make([]byte, len(hdr)+len(payload))
	copy(out, hdr)
	copy(out[len(hdr):], payload)
	return out
}

func wrapAuthorSlotValue(mode, authorID, opID string, payload []byte) []byte {
	mode = stripSlotHeaderDelimiters(mode)
	authorID = stripSlotHeaderDelimiters(authorID)
	opID = stripSlotHeaderDelimiters(opID)
	hdr := slotEnvelopeMagic + slotEnvelopeV2SubPrefix + mode + "\x01" + authorID + "\x01" + opID + "\x00"
	out := make([]byte, len(hdr)+len(payload))
	copy(out, hdr)
	copy(out[len(hdr):], payload)
	return out
}

// unwrapSlotEnvelope decodes a v1-compatible v2 or legacy v1 Paxos slot
// value envelope. Because v2 metadata is encoded inside v1's NUL-terminated
// opID header using '\x01' sub-delimiters, pre-v2 binaries scanning to the
// first '\x00' still extract payload identically without header corruption.
//
// Parameters:
//   - raw: encoded slot value bytes (or raw payload if unframed).
//
// Returns mode ("fresh" or "p2c" for v2, empty otherwise), authorID (v2
// writer agent ID), opID (operation identifier), payload (inner user bytes),
// and isV2 (true only for well-formed v2 sub-headers).
func unwrapSlotEnvelope(raw []byte) (mode, authorID, opID string, payload []byte, isV2 bool) {
	if !bytes.HasPrefix(raw, []byte(slotEnvelopeMagic)) {
		return "", "", "", raw, false
	}
	rest := raw[len(slotEnvelopeMagic):]
	sep := bytes.IndexByte(rest, 0)
	if sep < 0 {
		return "", "", "", raw, false
	}
	hdr := string(rest[:sep])
	body := rest[sep+1:]
	if strings.HasPrefix(hdr, slotEnvelopeV2SubPrefix) {
		v2Rest := hdr[len(slotEnvelopeV2SubPrefix):]
		s1 := strings.IndexByte(v2Rest, '\x01')
		if s1 >= 0 {
			afterMode := v2Rest[s1+1:]
			s2 := strings.IndexByte(afterMode, '\x01')
			if s2 >= 0 {
				return v2Rest[:s1], afterMode[:s2], afterMode[s2+1:], body, true
			}
		}
	}
	return "", "", hdr, body, false
}

// ErrWriteRefusedByLockPolicy indicates a lock validation callback rejected a
// write for policy reasons (rather than transient context or read failures).
var ErrWriteRefusedByLockPolicy = errors.New("write refused by lock policy")

func wrapLockCheckerError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		strings.Contains(msg, "failed to read lock") ||
		strings.Contains(msg, "failed to sync") {
		return fmt.Errorf("lock check transiently unavailable: %w", err)
	}
	return backoff.Permanent(fmt.Errorf("%w: %w", ErrWriteRefusedByLockPolicy, err))
}

// markSlotEnvelopeAdopted rewrites a v2 "fresh" slot envelope to mode "p2c"
// while preserving authorID, opID, and payload.
//
// Parameters:
//   - raw: encoded slot value bytes returned by Phase 1.
//
// Returns raw unchanged unless it is a well-formed v2 "fresh" envelope.
func markSlotEnvelopeAdopted(raw []byte) []byte {
	mode, authorID, opID, payload, isV2 := unwrapSlotEnvelope(raw)
	if !isV2 || mode != "fresh" {
		return raw
	}
	return wrapAuthorSlotValue("p2c", authorID, opID, payload)
}

func unwrapSlotValue(raw []byte) (string, []byte) {
	_, _, opID, payload, _ := unwrapSlotEnvelope(raw)
	return opID, payload
}

// ProposeSlot runs a single Paxos consensus instance at key@targetVersion
// carrying opID inside an internal slot envelope, commits the unwrapped
// payload to kv_store, and reports the consensus outcome without retrying at
// higher versions.
//
// Parameters:
//   - ctx: context bounding RPC calls for this consensus round.
//   - key: validated absolute Unix-style key path to update.
//   - targetVersion: Paxos slot version to propose; must be >= 1.
//   - opID: unique non-empty operation identifier containing no NUL bytes.
//   - value: raw payload bytes to store if opID wins the slot.
//   - qt: quorum requirement for Phase 1 and Phase 2.
//
// Returns:
//   - won: true only when a qt quorum decided this exact opID for the slot.
//   - uncertain: true when an error occurred after Phase 2 Accept may have
//     carried opID (or CommitKV failed after opID won), meaning the caller
//     should call ResolveSlot before abandoning or re-proposing.
//   - err: validation/policy error (wrapped with backoff.Permanent) or
//     transient consensus/storage failure.
func (c *Cell) ProposeSlot(ctx context.Context, key string, targetVersion uint64, opID string, value []byte, qt QuorumType) (won bool, uncertain bool, err error) {
	if err := state.ValidateKey(key); err != nil {
		return false, false, backoff.Permanent(err)
	}
	if key == constants.PeersKey {
		return false, false, backoff.Permanent(fmt.Errorf("membership key %s must use ProposeMembership", key))
	}
	if targetVersion == 0 {
		return false, false, backoff.Permanent(fmt.Errorf("targetVersion must be >= 1"))
	}
	if err := validate.ValidateToken(opID); err != nil {
		return false, false, backoff.Permanent(fmt.Errorf("invalid proposal opID: %w", err))
	}
	if checker := c.getLockChecker(); checker != nil {
		if err := checker(ctx, key); err != nil {
			return false, false, wrapLockCheckerError(err)
		}
	}
	if err := c.ensurePeers(ctx); err != nil {
		return false, false, err
	}

	instanceKey := fmt.Sprintf("%s@%d", key, targetVersion)
	glog.Infof("Cell(%s): Proposing slot %s (op=%s)", c.agentID, instanceKey, opID)

	var beforeFreshAccept func() error
	proposedRaw := wrapSlotValue(opID, value)
	if len(ancestorLockPaths(key)) > 0 || validate.IsLockRecordKey(key) {
		if strings.ContainsAny(c.agentID, "\x00\x01") {
			return false, false, backoff.Permanent(fmt.Errorf("invalid agentID containing control delimiter"))
		}
		proposedRaw = wrapAuthorSlotValue("fresh", c.agentID, opID, value)
		beforeFreshAccept = func() error {
			if checker := c.getLockChecker(); checker != nil {
				if err := checker(ctx, key); err != nil {
					return wrapLockCheckerError(err)
				}
			}
			return nil
		}
	}

	chosenRaw, uncertain, err := c.proposer.proposeTracked(
		ctx,
		instanceKey,
		proposedRaw,
		func(raw []byte) bool {
			gotOp, _ := unwrapSlotValue(raw)
			return gotOp == opID
		},
		beforeFreshAccept,
		qt,
	)
	if err != nil {
		return false, uncertain, err
	}

	chosenOpID, chosenPayload := unwrapSlotValue(chosenRaw)
	if err := c.store.CommitKV(key, chosenPayload, "data", targetVersion); err != nil {
		return false, chosenOpID == opID, fmt.Errorf("failed to commit kv: %w", err)
	}
	return chosenOpID == opID, false, nil
}

// ResolveSlot finalizes an already-authorized uncertain slot key@targetVersion
// by running a full Phase 1 and Phase 2 Paxos round via proposeTracked, adopting
// any previously accepted ballot (completing P2c unconditionally) or driving
// wrapSlotValue(opID, value) to a qt quorum so no minority orphan can later
// diverge. If no quorum acceptor has accepted a value for targetVersion yet,
// the cell's lock policy is checked before issuing a fresh Phase 2 Accept. It
// commits the decided unwrapped payload to kv_store.
//
// Parameters:
//   - ctx: context bounding consensus RPC calls.
//   - key: validated absolute Unix-style non-membership key path.
//   - targetVersion: Paxos slot version to finalize; must be >= 1.
//   - opID: non-empty operation identifier containing no NUL bytes.
//   - value: original payload bytes to propose if no quorum acceptor has
//     accepted a value for this slot yet.
//   - qt: quorum requirement for Phase 1 and Phase 2.
//
// Returns:
//   - won: true when the decided value carries opID; false unambiguously means
//     another operation won consensus on key@targetVersion (when err == nil).
//   - err: validation or lock-policy error (wrapped with backoff.Permanent) or
//     transient consensus/storage failure (caller must keep retrying targetVersion).
func (c *Cell) ResolveSlot(ctx context.Context, key string, targetVersion uint64, opID string, value []byte, qt QuorumType) (won bool, err error) {
	if err := state.ValidateKey(key); err != nil {
		return false, backoff.Permanent(err)
	}
	if key == constants.PeersKey {
		return false, backoff.Permanent(fmt.Errorf("membership key %s must use ProposeMembership", key))
	}
	if targetVersion == 0 {
		return false, backoff.Permanent(fmt.Errorf("targetVersion must be >= 1"))
	}
	if err := validate.ValidateToken(opID); err != nil {
		return false, backoff.Permanent(fmt.Errorf("invalid proposal opID: %w", err))
	}

	beforeFreshAccept := func() error {
		if checker := c.getLockChecker(); checker != nil {
			if err := checker(ctx, key); err != nil {
				return wrapLockCheckerError(err)
			}
		}
		return nil
	}
	if err := c.ensurePeers(ctx); err != nil {
		return false, err
	}
	proposedRaw := wrapSlotValue(opID, value)
	if len(ancestorLockPaths(key)) > 0 || validate.IsLockRecordKey(key) {
		if strings.ContainsAny(c.agentID, "\x00\x01") {
			return false, backoff.Permanent(fmt.Errorf("invalid agentID containing control delimiter"))
		}
		proposedRaw = wrapAuthorSlotValue("fresh", c.agentID, opID, value)
	}
	chosenRaw, _, err := c.proposer.proposeTracked(ctx, fmt.Sprintf("%s@%d", key, targetVersion), proposedRaw, nil, beforeFreshAccept, qt)
	if err != nil {
		return false, err
	}

	chosenOpID, chosenPayload := unwrapSlotValue(chosenRaw)
	if err := c.store.CommitKV(key, chosenPayload, "data", targetVersion); err != nil {
		return false, fmt.Errorf("failed to commit kv: %w", err)
	}
	return chosenOpID == opID, nil
}

// ReadRepair probes consensus slots starting at the local committed version+1
// for key using a qt quorum, completing and committing any already-accepted
// values (up to 32 consecutive slots) without proposing new values.
//
// Parameters:
//   - ctx: context bounding quorum Prepare/Accept RPCs.
//   - key: validated absolute Unix-style key path to repair.
//   - qt: quorum requirement for discovering and finishing accepted slots.
//
// Returns the local committed version after repair, or the last committed
// version observed together with an error if validation, quorum, storage, or
// the 32-slot repair cap is hit before finding an undecided slot.
func (c *Cell) ReadRepair(ctx context.Context, key string, qt QuorumType) (uint64, error) {
	if err := state.ValidateKey(key); err != nil {
		return 0, backoff.Permanent(err)
	}
	if err := c.ensurePeers(ctx); err != nil {
		return 0, err
	}
	const maxReadRepairSlots = 32
	var lastVersion uint64
	for step := 0; step < maxReadRepairSlots; step++ {
		_, _, version, _, err := c.store.GetKVEntry(key)
		if err != nil {
			return lastVersion, fmt.Errorf("failed to read KV entry for %s: %w", key, err)
		}
		lastVersion = version
		if version == math.MaxUint64 {
			return version, nil
		}
		decided, chosenRaw, err := c.proposer.resolveSlot(ctx, fmt.Sprintf("%s@%d", key, version+1), qt)
		if err != nil {
			return lastVersion, err
		}
		if !decided {
			return lastVersion, nil
		}
		_, chosenPayload := unwrapSlotValue(chosenRaw)
		valType := "data"
		if key == constants.PeersKey {
			valType = "membership"
		}
		if err := c.store.CommitKV(key, chosenPayload, valType, version+1); err != nil {
			return lastVersion, fmt.Errorf("failed to commit repaired kv %s@%d: %w", key, version+1, err)
		}
		lastVersion = version + 1
	}
	return lastVersion, fmt.Errorf("read repair exceeded %d slots for %s", maxReadRepairSlots, key)
}

// VerifyAcceptedSlotQuorum checks whether a qt quorum agrees that expectedVal
// is the accepted value for key@version (driving any accepted value to qt via
// Phase 2 read-repair).
//
// Parameters:
//   - ctx: context bounding quorum Prepare/Accept RPCs.
//   - key: validated absolute Unix-style key path.
//   - version: consensus slot version to verify; version 0 returns (false, nil).
//   - expectedVal: expected unwrapped payload bytes at key@version.
//   - qt: quorum requirement for verification.
//
// Returns (true, nil) when a qt quorum confirmed the decided unwrapped payload
// at key@version equals expectedVal, (false, nil) when the slot is version 0,
// undecided, or decided with a different value, or (false, err) when key
// validation, context, or consensus quorum failed.
func (c *Cell) VerifyAcceptedSlotQuorum(ctx context.Context, key string, version uint64, expectedVal []byte, qt QuorumType) (bool, error) {
	if err := state.ValidateKey(key); err != nil {
		return false, backoff.Permanent(err)
	}
	if version == 0 {
		return false, nil
	}
	if err := c.ensurePeers(ctx); err != nil {
		return false, err
	}
	decided, chosenRaw, err := c.proposer.resolveSlot(ctx, fmt.Sprintf("%s@%d", key, version), qt)
	if err != nil {
		return false, err
	}
	if !decided {
		return false, nil
	}
	_, chosenPayload := unwrapSlotValue(chosenRaw)
	return bytes.Equal(chosenPayload, expectedVal), nil
}

// Propose attempts to reach consensus on updating a key with a new value using the
// specified quorum constraint. It automatically retries on concurrent modification errors.
func (c *Cell) Propose(ctx context.Context, key string, value []byte, qt QuorumType) error {
	if err := state.ValidateKey(key); err != nil {
		return err
	}
	if key == constants.PeersKey {
		return fmt.Errorf("membership key %s must use ProposeMembership", key)
	}
	if validate.IsLockRecordKey(key) {
		return fmt.Errorf("lock key %s must use AcquireLock, RenewLock, or ReleaseLock", key)
	}
	opID := uuid.New().String()
	var pendingSlot uint64

	bo := backoff.NewContention()
	bo.MaxElapsedTime = 2 * time.Minute

	return bo.Retry(ctx, "Propose", func() error {
		if pendingSlot != 0 {
			won, err := c.ResolveSlot(ctx, key, pendingSlot, opID, value, qt)
			if err != nil {
				return err
			}
			pendingSlot = 0
			if won {
				return nil
			}
		}

		_, _, version, _, err := c.store.GetKVEntry(key)
		if err != nil {
			return fmt.Errorf("failed to get KV entry for %s: %w", key, err)
		}
		if version == math.MaxUint64 {
			return backoff.Permanent(fmt.Errorf("version overflow for key %s", key))
		}

		won, uncertain, err := c.ProposeSlot(ctx, key, version+1, opID, value, qt)
		if err != nil {
			if uncertain {
				pendingSlot = version + 1
			}
			return err
		}
		if won {
			return nil
		}
		glog.Infof("Cell(%s): Slot %s@%d was won by another proposal, retrying via backoff...", c.agentID, key, version+1)
		return fmt.Errorf("concurrent data update during proposal")
	})
}

func (c *Cell) updateMembership(ctx context.Context, opName string, mutate func(peers map[string]state.PeerInfo) (changed bool, err error)) error {
	key := constants.PeersKey
	opID := uuid.New().String()
	var pendingSlot uint64
	var pendingWrapped []byte

	matchOp := func(raw []byte) bool {
		gotOp, _ := unwrapSlotValue(raw)
		return gotOp == opID
	}

	bo := backoff.NewContention()
	bo.MaxElapsedTime = 2 * time.Minute

	return bo.Retry(ctx, opName, func() error {
		if err := c.ensurePeers(ctx); err != nil {
			return err
		}
		if pendingSlot != 0 {
			if _, _, curVer, _, err := c.store.GetKVEntry(key); err == nil && curVer > pendingSlot {
				// Store already advanced past pendingSlot; avoid rolling back membership.
				pendingSlot = 0
				pendingWrapped = nil
			} else {
				chosenRaw, _, err := c.proposer.proposeTracked(
					ctx,
					fmt.Sprintf("%s@%d", key, pendingSlot),
					pendingWrapped,
					matchOp,
					nil,
					QuorumMajority,
				)
				if err != nil {
					return err
				}
				chosenOpID, chosenPayload := unwrapSlotValue(chosenRaw)
				// CommitKV atomically updates store.members only when pendingSlot > curVer.
				if err := c.store.CommitKV(key, chosenPayload, "membership", pendingSlot); err != nil {
					return fmt.Errorf("failed to commit kv: %w", err)
				}
				pendingSlot = 0
				pendingWrapped = nil
				if chosenOpID == opID {
					return nil
				}
			}
		}

		_ = c.SyncKeyQuorum(ctx, key, QuorumMajority)
		_, _ = c.ReadRepair(ctx, key, QuorumMajority)

		val, _, version, _, err := c.store.GetKVEntry(key)
		if err != nil {
			return fmt.Errorf("failed to get KV entry for peers: %w", err)
		}
		if version == math.MaxUint64 {
			return backoff.Permanent(fmt.Errorf("version overflow for key %s", key))
		}
		peers := make(map[string]state.PeerInfo)
		if len(val) > 0 {
			var pErr error
			peers, pErr = state.ParsePeersMap(val)
			if pErr != nil {
				return backoff.Permanent(fmt.Errorf("corrupt %s payload: %w", key, pErr))
			}
		}

		changed, err := mutate(peers)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}

		newVal, err := json.Marshal(peers)
		if err != nil {
			return backoff.Permanent(fmt.Errorf("failed to marshal membership: %w", err))
		}

		nextVersion := version + 1
		instanceKey := fmt.Sprintf("%s@%d", key, nextVersion)
		wrapped := wrapSlotValue(opID, newVal)

		glog.Infof("Cell(%s): %s for %s (op=%s)", c.agentID, opName, instanceKey, opID)

		chosenRaw, uncertain, err := c.proposer.proposeTracked(
			ctx,
			instanceKey,
			wrapped,
			matchOp,
			nil,
			QuorumMajority,
		)
		if err != nil {
			if uncertain {
				pendingSlot = nextVersion
				pendingWrapped = wrapped
			}
			return err
		}

		chosenOpID, chosenPayload := unwrapSlotValue(chosenRaw)
		// CommitKV atomically updates store.members only when nextVersion > curVer.
		if err := c.store.CommitKV(key, chosenPayload, "membership", nextVersion); err != nil {
			if chosenOpID == opID {
				pendingSlot = nextVersion
				pendingWrapped = wrapped
			}
			return fmt.Errorf("failed to commit kv: %w", err)
		}

		if chosenOpID == opID {
			return nil
		}
		glog.Infof("Cell(%s): Membership at %s was updated concurrently, retrying via backoff...", c.agentID, instanceKey)
		return fmt.Errorf("concurrent membership update")
	})
}

// ProposeMembership initiates a proposal to add or update an agent's membership
// in the cluster after validating and canonicalizing any non-empty endpoints
// and rejecting duplicates (including dual-stack loopback aliases) across
// distinct members.
func (c *Cell) ProposeMembership(ctx context.Context, agentID string, info state.PeerInfo) error {
	if err := validate.ValidateIdentifier(agentID); err != nil {
		return backoff.Permanent(fmt.Errorf("invalid agent_id: %w", err))
	}
	if err := validate.ValidateShortName(info.ShortName); err != nil {
		return backoff.Permanent(fmt.Errorf("invalid short_name: %w", err))
	}
	if info.GRPCAddr != "" {
		canon, err := validate.ValidatePeerAddr(info.GRPCAddr)
		if err != nil {
			return backoff.Permanent(fmt.Errorf("invalid gRPC endpoint: %w", err))
		}
		info.GRPCAddr = canon
	}
	if info.HTTPURL != "" {
		canonURL, err := validate.ValidateHTTPURL(info.HTTPURL)
		if err != nil {
			return backoff.Permanent(fmt.Errorf("invalid HTTP URL: %w", err))
		}
		info.HTTPURL = canonURL
	}
	if len(info.Certificate) > 0 {
		cert, cErr := x509.ParseCertificate(info.Certificate)
		if cErr != nil || len(cert.Raw) != len(info.Certificate) {
			cert, cErr = identity.UnmarshalCertificate(info.Certificate)
			if cErr != nil {
				return backoff.Permanent(fmt.Errorf("invalid peer certificate: %w", cErr))
			}
		}
		if err := validate.VerifyAgentIdentityCert(cert, time.Now()); err != nil {
			return backoff.Permanent(fmt.Errorf("invalid peer certificate: %w", err))
		}
		if certID := (&identity.Identity{Certificate: cert}).AgentID(); certID != agentID {
			return backoff.Permanent(fmt.Errorf("certificate agent_id %q does not match peer %s", certID, agentID))
		}
		info.Certificate = append([]byte(nil), cert.Raw...)
	}
	return c.updateMembership(ctx, "ProposeMembership", func(peers map[string]state.PeerInfo) (bool, error) {
		if existing, ok := peers[agentID]; ok && existing.Equal(info) {
			glog.V(2).Infof("Cell(%s): Membership for %s is already correct", c.agentID, agentID)
			return false, nil
		}

		// Enforce cell-unique short name
		for id, peerInfo := range peers {
			if id != agentID && peerInfo.ShortName == info.ShortName {
				glog.V(2).Infof("Cell(%s): Enforce cell-unique short name: name rejected %q is already taken", c.agentID, info.ShortName)
				return false, backoff.Permanent(fmt.Errorf("name rejected: short name %q is already taken", info.ShortName))
			}
		}

		peers[agentID] = info
		if err := validateAndCanonicalizePeerMap(peers); err != nil {
			return false, backoff.Permanent(err)
		}
		return true, nil
	})
}

// ProposeRemoval initiates a proposal to remove an agent from the cluster's membership.
func (c *Cell) ProposeRemoval(ctx context.Context, agentID string) error {
	return c.updateMembership(ctx, "ProposeRemoval", func(peers map[string]state.PeerInfo) (bool, error) {
		if _, ok := peers[agentID]; !ok {
			glog.V(2).Infof("Cell(%s): Peer %s is already removed", c.agentID, agentID)
			return false, nil
		}
		delete(peers, agentID)
		return true, nil
	})
}

// UpdatePeerEndpoint proposes a membership update if a known peer's validated,
// canonicalized gRPC or HTTP endpoint changed and does not collide with another
// member's canonical endpoint. Invalid or empty grpcAddr values and invalid
// non-empty httpURL values are ignored without mutating membership.
func (c *Cell) UpdatePeerEndpoint(agentID, grpcAddr, httpURL string) {
	canonGRPC, err := validate.ValidatePeerAddr(grpcAddr)
	if err != nil {
		glog.V(2).Infof("Cell(%s): Ignoring invalid gRPC endpoint %q for %s: %v", c.agentID, grpcAddr, agentID, err)
		return
	}
	var canonHTTP string
	if httpURL != "" {
		canonHTTP, err = validate.ValidateHTTPURL(httpURL)
		if err != nil {
			glog.V(2).Infof("Cell(%s): Ignoring invalid HTTP URL %q for %s: %v", c.agentID, httpURL, agentID, err)
			return
		}
	}

	members, err := c.store.GetMembers()
	if err != nil {
		return
	}
	info, ok := members[agentID]
	if !ok {
		return
	}
	if info.GRPCAddr == canonGRPC && (httpURL == "" || info.HTTPURL == canonHTTP) {
		return
	}
	if httpURL == "" {
		canonHTTP = info.HTTPURL
	}
	grpcKey, err := validate.CanonicalEndpointKey(canonGRPC)
	if err != nil {
		return
	}
	var httpKey string
	if canonHTTP != "" {
		httpKey, err = validate.CanonicalHTTPURLKey(canonHTTP)
		if err != nil {
			return
		}
	}
	for otherID, otherInfo := range members {
		if otherID == agentID {
			continue
		}
		if otherInfo.GRPCAddr != "" {
			if okKey, kErr := validate.CanonicalEndpointKey(otherInfo.GRPCAddr); kErr == nil && okKey == grpcKey {
				glog.Warningf("Cell(%s): Refusing endpoint update for %s colliding with %s (%s)", c.agentID, agentID, otherID, grpcKey)
				return
			}
		}
		if httpKey != "" && otherInfo.HTTPURL != "" {
			if okKey, kErr := validate.CanonicalHTTPURLKey(otherInfo.HTTPURL); kErr == nil && okKey == httpKey {
				glog.Warningf("Cell(%s): Refusing HTTP URL update for %s colliding with %s (%s)", c.agentID, agentID, otherID, httpKey)
				return
			}
		}
	}
	info.GRPCAddr = canonGRPC
	info.HTTPURL = canonHTTP
	c.ProposeMembership(context.Background(), agentID, info)
}

// ApplyMembershipChange updates the local state to reflect a new cluster membership map.
func (c *Cell) ApplyMembershipChange(value []byte) {
	peers, err := state.ParsePeersMap(value)
	if err != nil {
		glog.Errorf("Cell(%s): Failed to parse membership map: %v", c.agentID, err)
		return
	}
	c.store.SetMembers(peers)
}

func (c *Cell) refreshPeers(ctx context.Context) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()

	c.mu.Lock()
	skip := c.manualPeers || c.closed
	c.mu.Unlock()
	if skip {
		return
	}

	members, err := c.store.GetMembers()
	if err != nil {
		glog.Errorf("Cell(%s): Failed to get members: %v", c.agentID, err)
		c.mu.Lock()
		if c.peerFactory != nil && !c.manualPeers && !c.closed {
			c.electorateUnknown = true
		}
		c.mu.Unlock()
		return
	}
	committedTotal, isMember, committedErr := c.committedElectorateSize()

	c.mu.Lock()
	if c.manualPeers || c.closed {
		c.mu.Unlock()
		return
	}
	if c.peerFactory != nil && committedErr != nil {
		// Fail closed on store/unmarshal errors without shrinking prior electorateSize.
		c.electorateUnknown = true
		c.mu.Unlock()
		return
	}

	newPeers := make(map[string]PeerClient)
	newPeerAddrs := make(map[string]string)
	var peerList []PeerClient

	for id, info := range members {
		if id == c.agentID {
			continue
		}
		if p, ok := c.peers[id]; ok && info.GRPCAddr != "" && c.peerAddrs[id] == info.GRPCAddr {
			newPeers[id] = p
			newPeerAddrs[id] = info.GRPCAddr
			peerList = append(peerList, p)
		} else if c.peerFactory != nil && info.GRPCAddr != "" {
			glog.Infof("Cell(%s): Creating new client for peer %s at %s", c.agentID, id, info.GRPCAddr)
			p, err := c.peerFactory(id, info.GRPCAddr)
			if err != nil {
				glog.Errorf("Cell(%s): Failed to create peer client for %s: %v", c.agentID, id, err)
				continue
			}
			newPeers[id] = p
			newPeerAddrs[id] = info.GRPCAddr
			peerList = append(peerList, p)
		}
	}

	// Close old peers outside c.mu so teardown does not contend with readers.
	var toClose []PeerClient
	for id, p := range c.peers {
		if newP, keep := newPeers[id]; !keep || newP != p {
			glog.Infof("Cell(%s): Closing stale or removed client for peer %s", c.agentID, id)
			toClose = append(toClose, p)
		}
	}

	c.peers = newPeers
	c.peerAddrs = newPeerAddrs
	selfExcluded := c.peerFactory != nil && !isMember
	total := len(peerList) + 1
	if selfExcluded {
		total = len(peerList)
	}
	if c.peerFactory != nil && committedTotal > total {
		total = committedTotal
	}
	c.electorateUnknown = false
	c.selfExcluded = selfExcluded
	c.electorateSize = total
	c.proposer.setSelfExcluded(selfExcluded)
	c.proposer.SetElectorate(peerList, total)
	c.mu.Unlock()

	for _, p := range toClose {
		if err := p.Close(); err != nil {
			glog.Errorf("Cell(%s): Error closing connection to peer %s: %v", c.agentID, p.AgentID(), err)
		}
	}
}

// Close shuts down c permanently, clears cached peer clients and the proposer's
// connected peer list, and closes every cached PeerClient outside both
// c.refreshMu and c.mu. It marks c.closed and c.shuttingDown under c.mu first
// so concurrent callers stop dialing immediately, then acquires c.refreshMu
// only while snapshotting and draining c.peers (blocking concurrent Close and
// refreshPeers calls until the snapshot completes, then releasing c.refreshMu
// before invoking PeerClient.Close). It is nil-safe and idempotent; subsequent
// refreshPeers, ensurePeers, ActivePeersSnapshot, pingNode, CheckAndRejoin, and
// SetPeers calls return closed errors or no-op, and any in-flight peerFactory
// dial in pingNode or CheckAndRejoin is immediately closed without issuing RPCs.
//
// Returns the joined errors from closing cached PeerClients, or nil if c is
// nil, already closed, or all clients closed cleanly.
func (c *Cell) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.closed = true
	c.shuttingDown = true
	c.mu.Unlock()

	c.refreshMu.Lock()
	c.mu.Lock()
	toClose := make([]PeerClient, 0, len(c.peers))
	for _, p := range c.peers {
		if p != nil {
			toClose = append(toClose, p)
		}
	}
	c.peers = make(map[string]PeerClient)
	c.peerAddrs = make(map[string]string)
	if c.proposer != nil {
		c.proposer.SetElectorate(nil, c.electorateSize)
	}
	c.mu.Unlock()
	c.refreshMu.Unlock()

	var errs []error
	for _, p := range toClose {
		if err := p.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// StartSyncLoop periodically triggers synchronization of state with all active peers.
func (c *Cell) StartSyncLoop(ctx context.Context, interval time.Duration) {
	startLoop(ctx, interval, c.SyncWithPeers)
}

// StartPingLoop periodically triggers liveness checks and endpoint updates for all active peers.
func (c *Cell) StartPingLoop(ctx context.Context, interval time.Duration) {
	startLoop(ctx, interval, c.PingPeers)
}

// PingPeers performs a one-off ping to all active peers.
func (c *Cell) PingPeers(ctx context.Context) {
	glog.V(3).Infof("Cell(%s): Pinging peers", c.agentID)
	c.refreshPeers(ctx)

	c.mu.Lock()
	peers := make([]PeerClient, 0, len(c.peers))
	for _, p := range c.peers {
		peers = append(peers, p)
	}
	c.mu.Unlock()

	selfGRPCAddr, selfHTTPURL := c.selfEndpoints()
	for _, p := range peers {
		if ctx.Err() != nil {
			return
		}
		nonce := uuid.New().String()
		pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		glog.V(3).Infof("Cell(%s): Pinging peer %s", c.agentID, p.AgentID())
		req := &paxosv1.PingRequest{
			AgentId:  c.agentID,
			Nonce:    nonce,
			HostPort: selfGRPCAddr,
			HttpUrl:  selfHTTPURL,
		}

		c.Authenticate(req)

		resp, err := p.Ping(pingCtx, req)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			glog.Warningf("Cell(%s): Peer %s is not responding: %v. Proposing removal.", c.agentID, p.AgentID(), err)
			rmCtx, rmCancel := context.WithTimeout(ctx, 5*time.Second)
			if err := c.ProposeRemoval(rmCtx, p.AgentID()); err != nil {
				glog.Errorf("Cell(%s): Failed to propose removal of peer %s: %v", c.agentID, p.AgentID(), err)
			}
			rmCancel()
		} else {
			// Update membership with the latest address info from Ping response
			c.UpdatePeerEndpoint(resp.AgentId, resp.HostPort, resp.HttpUrl)
		}
	}
}

// SyncWithPeers exchanges version information with peers and downloads updated data if
// a peer has a more recent version of any key.
func (c *Cell) SyncWithPeers(ctx context.Context) {
	_ = c.SyncQuorum(ctx, QuorumMajority)
}

// SyncQuorum exchanges key version maps with all active peers concurrently
// and catches up any keys where a responding peer holds a newer version.
// All Sync RPCs share a single maxPaxosRoundTimeout (1500ms) context; once qt
// quorum is reached, remaining stragglers are awaited for at most an additional
// 250ms (still bounded by the shared 1500ms context) before canceling lingering
// RPCs so blackholed minority peers do not stall callers.
//
// Parameters:
//   - ctx: context bounding peer Sync and CatchUp RPCs.
//   - qt: required quorum level (QuorumMajority or QuorumAll).
//
// Returns nil if at least qt nodes (including self) responded and all newer
// entries discovered from those peers were caught up cleanly (even if ctx
// expires while waiting on slower minority peers); otherwise returns an error.
func (c *Cell) SyncQuorum(ctx context.Context, qt QuorumType) error {
	return c.syncQuorum(ctx, nil, qt)
}

// SyncKeyQuorum exchanges key version maps with all active peers concurrently
// and catches up only key when a responding peer holds a newer version, so
// transient failures syncing unrelated keys cannot drop a healthy peer.
// All Sync RPCs share a single maxPaxosRoundTimeout (1500ms) context; once qt
// quorum is reached, remaining stragglers are awaited for at most an additional
// 250ms (still bounded by the shared 1500ms context) before returning nil, and
// sync exits early if quorum becomes unreachable.
//
// Parameters:
//   - ctx: context bounding peer Sync and CatchUp RPCs.
//   - key: validated absolute Unix-style key path to catch up.
//   - qt: required quorum level (QuorumMajority or QuorumAll).
//
// Returns nil if at least qt nodes (including self) responded and any newer
// version of key discovered from those peers was caught up cleanly (even if ctx
// expires while waiting on slower minority peers); otherwise returns an error.
func (c *Cell) SyncKeyQuorum(ctx context.Context, key string, qt QuorumType) error {
	return c.SyncKeysQuorum(ctx, qt, key)
}

// SyncKeysQuorum validates all keys upfront, deduplicates them while preserving
// caller order, exchanges key version maps with active peers concurrently, and
// catches up only the specified keys when a responding peer holds a newer
// version. Passing constants.PeersKey first ensures membership updates are
// applied before subsequent keys.
//
// Parameters:
//   - ctx: context bounding peer Sync and CatchUp RPCs.
//   - qt: required quorum level (QuorumMajority or QuorumAll).
//   - keys: one or more validated absolute Unix-style key paths to catch up.
//
// Returns backoff.Permanent wrapping an error if keys is empty or any key fails
// state.ValidateKey (before any RPC is issued); otherwise returns nil once qt
// nodes (including self) responded and newer entries for keys were caught up,
// or an error if quorum or catch-up failed.
func (c *Cell) SyncKeysQuorum(ctx context.Context, qt QuorumType, keys ...string) error {
	if len(keys) == 0 {
		return backoff.Permanent(fmt.Errorf("at least one key is required"))
	}
	seen := make(map[string]struct{}, len(keys))
	dedup := make([]string, 0, len(keys))
	for _, key := range keys {
		if err := state.ValidateKey(key); err != nil {
			return backoff.Permanent(err)
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		dedup = append(dedup, key)
	}
	return c.syncQuorum(ctx, dedup, qt)
}

const syncStragglerGraceTimeout = 250 * time.Millisecond

func (c *Cell) syncQuorum(ctx context.Context, targetKeys []string, qt QuorumType) error {
	if err := c.ensurePeers(ctx); err != nil {
		return fmt.Errorf("failed to sync with quorum: %w", err)
	}

	c.mu.Lock()
	peers := make([]PeerClient, 0, len(c.peers))
	for _, p := range c.peers {
		peers = append(peers, p)
	}
	selfExcluded := c.selfExcluded
	total := len(peers) + 1
	if selfExcluded {
		total = len(peers)
	}
	if c.electorateSize > total {
		total = c.electorateSize
	}
	c.mu.Unlock()

	localState, err := c.store.GetKVState()
	if err != nil {
		glog.Errorf("Cell(%s): Failed to get local KV state: %v", c.agentID, err)
		return fmt.Errorf("failed to get local KV state: %w", err)
	}

	required := requiredForTotal(total, qt)
	syncedNodes := 1 // self
	if selfExcluded {
		syncedNodes = 0
	}
	if len(peers) == 0 {
		if syncedNodes >= required {
			return nil
		}
		return fmt.Errorf("failed to sync with quorum: got %d, need %d", syncedNodes, required)
	}

	type syncResult struct {
		peer PeerClient
		resp *paxosv1.SyncResponse
	}
	selfGRPCAddr, selfHTTPURL := c.selfEndpoints()

	// Fan out Sync concurrently with a shared cancelable timeout so returning
	// after quorum + straggler grace immediately cancels blackholed RPCs.
	syncRPCsCtx, cancelSyncRPCs := context.WithTimeout(ctx, maxPaxosRoundTimeout)
	defer cancelSyncRPCs()

	syncCh := make(chan syncResult, len(peers))
	for _, p := range peers {
		go func(pc PeerClient) {
			req := &paxosv1.SyncRequest{
				AgentId:  c.agentID,
				HostPort: selfGRPCAddr,
				HttpUrl:  selfHTTPURL,
			}
			c.Authenticate(req)
			resp, err := pc.Sync(syncRPCsCtx, req)
			if err != nil || resp == nil {
				syncCh <- syncResult{peer: pc}
				return
			}
			syncCh <- syncResult{peer: pc, resp: resp}
		}(p)
	}

	var graceTimer *time.Timer
	var graceC <-chan time.Time
	defer func() {
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()

	syncedNodes = 1 // self
	if selfExcluded {
		syncedNodes = 0
	}
	for remaining := len(peers); remaining > 0; remaining-- {
		var res syncResult
		// Check ctx.Err() first so canceled peers returning resp==nil do not
		// mask context errors via syncedNodes+remaining-1 < required.
		if err := ctx.Err(); err != nil {
			if syncedNodes >= required {
				return nil
			}
			return fmt.Errorf("failed to sync with quorum: got %d, need %d: %w", syncedNodes, required, err)
		}
		// Prefer already-buffered straggler responses before honoring graceC so
		// responses that arrived during catchUp are never randomly dropped.
		select {
		case res = <-syncCh:
		default:
			select {
			case res = <-syncCh:
			case <-graceC:
				return nil
			case <-ctx.Done():
				if syncedNodes >= required {
					return nil
				}
				return fmt.Errorf("failed to sync with quorum: got %d, need %d: %w", syncedNodes, required, ctx.Err())
			}
		}
		if res.resp != nil {
			peerOK := true
			catchKey := func(key string, peerPropNum uint64) bool {
				if ctx.Err() != nil {
					return false
				}
				localPropNum, exists := localState[key]
				if !exists || peerPropNum > localPropNum {
					glog.Infof("Cell(%s): Peer %s has newer state for key %s (%d > %d), catching up...",
						c.agentID, res.peer.AgentID(), key, peerPropNum, localPropNum)
					catchCtx, cancel := context.WithTimeout(ctx, maxPaxosRoundTimeout)
					cErr := c.catchUp(catchCtx, res.peer, key)
					cancel()
					if cErr != nil {
						peerOK = false
						return true
					}
					// Update local state map after catch up
					_, _, newPropNum, _, err := c.store.GetKVEntry(key)
					if err != nil {
						glog.Errorf("Cell(%s): Failed to get updated KV entry for %s after catchup: %v", c.agentID, key, err)
						peerOK = false
					} else {
						localState[key] = newPropNum
					}
				}
				return true
			}

			if len(targetKeys) > 0 {
				for _, key := range targetKeys {
					if peerPropNum, ok := res.resp.Keys[key]; ok {
						if !catchKey(key, peerPropNum) {
							if syncedNodes >= required {
								return nil
							}
							return fmt.Errorf("failed to sync with quorum: got %d, need %d: %w", syncedNodes, required, ctx.Err())
						}
					}
				}
			} else {
				if peerPropNum, ok := res.resp.Keys[constants.PeersKey]; ok {
					if !catchKey(constants.PeersKey, peerPropNum) {
						if syncedNodes >= required {
							return nil
						}
						return fmt.Errorf("failed to sync with quorum: got %d, need %d: %w", syncedNodes, required, ctx.Err())
					}
				}
				for key, peerPropNum := range res.resp.Keys {
					if key == constants.PeersKey {
						continue
					}
					if !catchKey(key, peerPropNum) {
						if syncedNodes >= required {
							return nil
						}
						return fmt.Errorf("failed to sync with quorum: got %d, need %d: %w", syncedNodes, required, ctx.Err())
					}
				}
			}
			if peerOK {
				syncedNodes++
			}
		}
		if syncedNodes >= required && graceTimer == nil && remaining > 1 {
			graceTimer = time.NewTimer(syncStragglerGraceTimeout)
			graceC = graceTimer.C
		}
		if syncedNodes+remaining-1 < required {
			return fmt.Errorf("failed to sync with quorum: got %d, need %d", syncedNodes, required)
		}
	}
	if syncedNodes < required {
		return fmt.Errorf("failed to sync with quorum: got %d, need %d", syncedNodes, required)
	}
	return nil
}

// CatchUp fetches the latest value of a specific key from a peer and applies it locally.
func (c *Cell) CatchUp(ctx context.Context, p PeerClient, key string) {
	_ = c.catchUp(ctx, p, key)
}

func (c *Cell) catchUp(ctx context.Context, p PeerClient, key string) error {
	if err := state.ValidateKey(key); err != nil {
		return err
	}
	req := &paxosv1.GetKVEntryRequest{Key: key}
	c.Authenticate(req)

	resp, err := p.GetKVEntry(ctx, req)
	if err != nil {
		glog.Errorf("Cell(%s): Failed to get KV entry %s from %s: %v", c.agentID, key, p.AgentID(), err)
		return err
	}
	if resp == nil {
		return fmt.Errorf("peer %s returned nil GetKVEntryResponse for %s", p.AgentID(), key)
	}
	expectedType := "data"
	if key == constants.PeersKey {
		expectedType = "membership"
	}
	if resp.Key != key {
		return fmt.Errorf("peer %s returned mismatched key %q for requested %q", p.AgentID(), resp.Key, key)
	}
	if resp.Version == 0 {
		if len(resp.Value) > 0 || resp.Type != "" {
			return fmt.Errorf("invalid version-0 GetKVEntryResponse for %s from %s", key, p.AgentID())
		}
		return nil
	}
	if resp.Type != expectedType {
		return fmt.Errorf("peer %s returned invalid type %q for %s (want %q)", p.AgentID(), resp.Type, key, expectedType)
	}
	if _, _, localVer, _, err := c.store.GetKVEntry(key); err == nil && localVer > 0 && resp.Version <= localVer {
		return nil
	}
	val := resp.Value
	if val == nil {
		val = []byte{}
	}
	glog.Infof("Cell(%s): Catching up entry %s type %s version %d", c.agentID, key, expectedType, resp.Version)

	// Atomically validate, commit kv_store, and seed acceptor_state with
	// synthetic ballot Number 0 in one SQLite transaction so a real Paxos ballot
	// (Number >= 1) always takes precedence and no crash/race window exists.
	slotKey := fmt.Sprintf("%s@%d", key, resp.Version)
	slotVal := val
	if key != constants.PeersKey {
		if len(ancestorLockPaths(key)) > 0 || validate.IsLockRecordKey(key) {
			slotVal = wrapAuthorSlotValue("p2c", "", "", val)
		} else {
			slotVal = wrapSlotValue("", val)
		}
	}
	if _, err := c.store.CommitKVAndSeedAcceptor(
		key,
		val,
		expectedType,
		resp.Version,
		slotKey,
		&paxosv1.ProposalID{Number: 0, AgentId: p.AgentID()},
		slotVal,
	); err != nil {
		glog.Errorf("Cell(%s): Failed to commit caught up KV entry %s: %v", c.agentID, key, err)
		return err
	}
	return nil
}

// GetSyncState retrieves a map of all keys and their highest known consensus version numbers.
func (c *Cell) GetSyncState() (map[string]uint64, error) {
	keys, err := c.store.GetKVState()
	if err != nil {
		return nil, fmt.Errorf("failed to get KV state: %w", err)
	}
	return keys, nil
}

// GetActivePeers returns a snapshot of the current connected peers.
func (c *Cell) GetActivePeers() []PeerClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	peers := make([]PeerClient, 0, len(c.peers))
	for _, p := range c.peers {
		peers = append(peers, p)
	}
	return peers
}

// GetStore returns the underlying state store.
func (c *Cell) GetStore() *state.Store {
	return c.store
}

// StartEndpointSyncLoop periodically requests updated endpoints for missing peers from active peers.
func (c *Cell) StartEndpointSyncLoop(ctx context.Context, interval time.Duration) {
	startLoop(ctx, interval, c.syncMissingEndpoints)
}

func (c *Cell) syncMissingEndpoints(ctx context.Context) {
	members, err := c.store.GetMembers()
	if err != nil {
		glog.Errorf("Cell(%s): EndpointSync: Failed to get members: %v", c.agentID, err)
		return
	}

	c.mu.Lock()
	var missing []string
	var knownPeers []PeerClient

	for id, info := range members {
		if id == c.agentID {
			continue
		}
		if info.GRPCAddr == "" {
			missing = append(missing, id)
		}
		if p, ok := c.peers[id]; ok {
			knownPeers = append(knownPeers, p)
		}
	}
	c.mu.Unlock()

	if len(missing) == 0 || len(knownPeers) == 0 {
		glog.V(3).Infof("Cell(%s): EndpointSync: Nothing to do or no one to ask", c.agentID)
		return
	}

	bo := backoff.New()
	bo.MaxElapsedTime = 5 * time.Minute

	bo.Retry(ctx, "SyncEndpoints", func() error {
		// Pick a random known peer
		// (rand is seeded globally)
		targetPeer := knownPeers[rand.Intn(len(knownPeers))]

		glog.V(2).Infof("Cell(%s): EndpointSync: Asking %s for endpoints of %v", c.agentID, targetPeer.AgentID(), missing)

		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		req := &paxosv1.GetPeerEndpointsRequest{
			AgentId: c.agentID,
		}

		c.Authenticate(req)

		resp, err := targetPeer.GetPeerEndpoints(reqCtx, req)

		if err != nil {
			return fmt.Errorf("failed to get endpoints from %s: %w", targetPeer.AgentID(), err)
		}

		foundAny := false
		for missingID, info := range resp.Endpoints {
			if info == nil || info.HostPort == "" {
				continue
			}
			canonGRPC, err := validate.ValidatePeerAddr(info.HostPort)
			if err != nil {
				glog.V(2).Infof("Cell(%s): EndpointSync: Ignoring invalid gRPC endpoint %q for %s from %s: %v",
					c.agentID, info.HostPort, missingID, targetPeer.AgentID(), err)
				continue
			}
			var canonHTTP string
			if info.HttpUrl != "" {
				canonHTTP, err = validate.ValidateHTTPURL(info.HttpUrl)
				if err != nil {
					glog.V(2).Infof("Cell(%s): EndpointSync: Ignoring invalid HTTP URL %q for %s from %s: %v",
						c.agentID, info.HttpUrl, missingID, targetPeer.AgentID(), err)
					continue
				}
			}
			// Discovered via endpoint sync, propose membership update only for known members.
			existing, ok := members[missingID]
			if !ok {
				continue
			}
			existing.GRPCAddr = canonGRPC
			if canonHTTP != "" {
				existing.HTTPURL = canonHTTP
			}
			if err := c.ProposeMembership(ctx, missingID, existing); err != nil {
				glog.Warningf("Cell(%s): EndpointSync: Rejected endpoint update for %s from %s: %v",
					c.agentID, missingID, targetPeer.AgentID(), err)
				continue
			}
			glog.Infof("Cell(%s): EndpointSync: Discovered endpoints for %s via %s: %s", c.agentID, missingID, targetPeer.AgentID(), canonGRPC)
			foundAny = true

			c.mu.Lock()
			delete(c.missedEndpointCount, missingID)
			c.mu.Unlock()
		}

		// Track misses for unresolved peers
		c.mu.Lock()
		for _, mID := range missing {
			if info, ok := members[mID]; ok && info.GRPCAddr == "" {
				c.missedEndpointCount[mID]++
				glog.Warningf("Cell(%s): EndpointSync: Missing endpoint for %s (miss count: %d)", c.agentID, mID, c.missedEndpointCount[mID])
				if c.missedEndpointCount[mID] >= 5 {
					glog.Errorf("Cell(%s): EndpointSync: Peer %s missed 5 times, proposing removal", c.agentID, mID)
					// We launch this in a goroutine so it doesn't block the sync loop or fail the current bo.Retry explicitly
					go func(removeID string) {
						removeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
						defer cancel()
						if err := c.ProposeRemoval(removeCtx, removeID); err != nil {
							glog.Errorf("Cell(%s): Failed to propose removal for dead peer %s: %v", c.agentID, removeID, err)
						}
					}(mID)
					// Reset count to prevent spamming proposals
					c.missedEndpointCount[mID] = 0
				}
			}
		}
		c.mu.Unlock()

		if !foundAny {
			return fmt.Errorf("no missing endpoints were resolved by %s", targetPeer.AgentID())
		}
		return nil
	})
}
