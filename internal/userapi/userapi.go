// SPDX-License-Identifier: Apache-2.0

package userapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"github.com/google/uuid"
)

// UserAPI provides client-facing operations for interacting with the Key-Value store.
type UserAPI struct {
	cell *paxos.Cell
}

// New creates a new UserAPI instance backed by the given Paxos cell.
func New(cell *paxos.Cell) *UserAPI {
	return &UserAPI{cell: cell}
}

// Read implements linearizable quorum reads by validating key before any peer
// sync, repairing any uncommitted majority-accepted slots for quorum reads, and
// confirming agreement across peers (or accepted Paxos slots for lagging
// replicas).
func (a *UserAPI) Read(ctx context.Context, key string, quorum paxosv1.ReadQuorum) (*paxosv1.ReadResponse, error) {
	if err := state.ValidateKey(key); err != nil {
		return nil, err
	}
	// First sync membership and the requested key so we are fresh without
	// pulling unrelated hot keys on every single-key read.
	_ = a.cell.SyncKeysQuorum(ctx, paxos.QuorumMajority, constants.PeersKey, key)

	if quorum == paxosv1.ReadQuorum_READ_QUORUM_LOCAL || quorum == paxosv1.ReadQuorum_READ_QUORUM_UNSPECIFIED {
		val, valType, version, _, err := a.cell.GetStore().GetKVEntry(key)
		if err != nil {
			return nil, fmt.Errorf("failed to read key %s: %w", key, err)
		}
		return &paxosv1.ReadResponse{
			Key:     key,
			Value:   val,
			Type:    valType,
			Version: version,
		}, nil
	}

	var verifyQT paxos.QuorumType
	switch quorum {
	case paxosv1.ReadQuorum_READ_QUORUM_MAJORITY:
		verifyQT = paxos.QuorumMajority
	case paxosv1.ReadQuorum_READ_QUORUM_ALL:
		verifyQT = paxos.QuorumAll
	default:
		return nil, fmt.Errorf("unknown read quorum: %v", quorum)
	}

	// Probe with QuorumMajority to finish any majority-accepted slot before
	// comparing peer kv_store entries (READ_QUORUM_ALL still requires all nodes
	// to respond or verify below).
	_, _, startVer, _, _ := a.cell.GetStore().GetKVEntry(key)
	if _, err := a.cell.ReadRepair(ctx, key, paxos.QuorumMajority); err != nil {
		return nil, fmt.Errorf("failed to repair key %s for quorum read: %w", key, err)
	}

	val, valType, version, _, err := a.cell.GetStore().GetKVEntry(key)
	if err != nil {
		return nil, fmt.Errorf("failed to read key %s: %w", key, err)
	}

	peers, totalNodes, selfVoter, snapErr := a.cell.ActivePeersSnapshot(ctx)
	if snapErr != nil {
		return nil, fmt.Errorf("failed to read cluster electorate for %s: %w", key, snapErr)
	}

	var required int
	if quorum == paxosv1.ReadQuorum_READ_QUORUM_MAJORITY {
		required = totalNodes/2 + 1
	} else {
		required = totalNodes
	}

	expectedType := "data"
	if key == constants.PeersKey {
		expectedType = "membership"
	}

	matchCount := 1 // self matches
	if !selfVoter {
		matchCount = 0
	}
	laggingCount := 0
	conflictCount := 0
	if matchCount < required {
		rpcCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()

		type readResult struct {
			resp *paxosv1.GetKVEntryResponse
			err  error
		}
		ch := make(chan readResult, len(peers))
		for _, p := range peers {
			go func(pc paxos.PeerClient) {
				req := &paxosv1.GetKVEntryRequest{Key: key}
				a.cell.Authenticate(req)
				r, e := pc.GetKVEntry(rpcCtx, req)
				if e != nil && rpcCtx.Err() == nil {
					glog.Warningf("UserAPI: failed to read key %s from peer %s: %v", key, pc.AgentID(), e)
				}
				ch <- readResult{resp: r, err: e}
			}(p)
		}

		for remaining := len(peers); remaining > 0; remaining-- {
			select {
			case res := <-ch:
				if res.err == nil && res.resp != nil {
					if res.resp.Key != key ||
						(res.resp.Version == 0 && (len(res.resp.Value) > 0 || res.resp.Type != "")) ||
						(res.resp.Version > 0 && res.resp.Type != expectedType) {
						glog.Warningf("UserAPI: ignoring mismatched GetKVEntryResponse for %s (got key=%q type=%q ver=%d)",
							key, res.resp.Key, res.resp.Type, res.resp.Version)
						continue
					}
					switch {
					case res.resp.Version == version && bytes.Equal(res.resp.Value, val):
						matchCount++
					case res.resp.Version < version:
						laggingCount++
					default:
						conflictCount++
					}
				}
			case <-rpcCtx.Done():
				remaining = 1
				continue
			}
			if matchCount >= required || (conflictCount == 0 && matchCount+laggingCount >= required) || matchCount+laggingCount+remaining-1 < required {
				break
			}
		}
	}

	if matchCount < required && laggingCount > 0 && version > 0 && matchCount+laggingCount >= required {
		if quorum == paxosv1.ReadQuorum_READ_QUORUM_MAJORITY && version > startVer {
			// ReadRepair already drove key@version to QuorumMajority in this call.
			matchCount = required
		} else {
			ok, vErr := a.cell.VerifyAcceptedSlotQuorum(ctx, key, version, val, verifyQT)
			if vErr != nil {
				return nil, fmt.Errorf("failed to verify accepted slot %s@%d for quorum read: %w", key, version, vErr)
			}
			if ok {
				matchCount = required
			}
		}
	}

	glog.V(2).Infof("UserAPI: Read %s: matches %d / %d (need %d)", key, matchCount, totalNodes, required)

	if matchCount >= required {
		return &paxosv1.ReadResponse{
			Key:     key,
			Value:   val,
			Type:    valType,
			Version: version,
		}, nil
	}
	if quorum == paxosv1.ReadQuorum_READ_QUORUM_MAJORITY {
		return nil, fmt.Errorf("failed to achieve majority quorum for read: %d/%d", matchCount, totalNodes)
	}
	return nil, fmt.Errorf("failed to achieve all peers quorum for read: %d/%d", matchCount, totalNodes)
}

// CompareAndWrite performs a single-slot Compare-and-Swap on key using a
// unique operation token so concurrent callers never overwrite a lost slot or
// report duplicate wins for identical target values. Uncertain Phase 2 errors
// are resolved against a quorum via ResolveSlot before retrying. Public calls
// reject cluster membership keys and _lockable lock-record keys before any
// sync or consensus side effects.
//
// Parameters:
//   - ctx: context bounding sync, resolution, and proposal RPCs.
//   - key: validated absolute Unix-style key path to update.
//   - oldValue: expected current value bytes (nil and empty slice match).
//   - newValue: replacement value bytes to propose if oldValue matches.
//   - qt: quorum requirement for proposal and resolution rounds.
//
// Returns a CompareAndWriteResponse with Success=true and the committed Version
// when this operation won consensus, or Success=false with Message explaining
// why it failed (including invalid keys, reserved membership/lock keys, lock
// refusals, or value mismatch). The error return is reserved for unexpected
// internal errors; retry/failure outcomes are reported via
// CompareAndWriteResponse.
func (a *UserAPI) CompareAndWrite(ctx context.Context, key string, oldValue, newValue []byte, qt paxos.QuorumType) (*paxosv1.CompareAndWriteResponse, error) {
	return a.compareAndWrite(ctx, key, oldValue, newValue, qt, false)
}

func (a *UserAPI) compareAndWrite(ctx context.Context, key string, oldValue, newValue []byte, qt paxos.QuorumType, allowLockKey bool) (*paxosv1.CompareAndWriteResponse, error) {
	return a.compareAndWriteMode(ctx, key, oldValue, newValue, qt, allowLockKey, false)
}

func (a *UserAPI) compareAndWriteOnce(ctx context.Context, key string, oldValue, newValue []byte, qt paxos.QuorumType, allowLockKey bool) (*paxosv1.CompareAndWriteResponse, error) {
	return a.compareAndWriteMode(ctx, key, oldValue, newValue, qt, allowLockKey, true)
}

func (a *UserAPI) compareAndWriteMode(ctx context.Context, key string, oldValue, newValue []byte, qt paxos.QuorumType, allowLockKey, singleShot bool) (*paxosv1.CompareAndWriteResponse, error) {
	if err := state.ValidateKey(key); err != nil {
		return &paxosv1.CompareAndWriteResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}
	if key == constants.PeersKey {
		return &paxosv1.CompareAndWriteResponse{
			Success: false,
			Message: fmt.Sprintf("membership key %s must use ProposeMembership", key),
		}, nil
	}
	if !allowLockKey && validate.IsLockRecordKey(key) {
		return &paxosv1.CompareAndWriteResponse{
			Success: false,
			Message: fmt.Sprintf("lock key %s must use AcquireLock, RenewLock, or ReleaseLock", key),
		}, nil
	}

	opID := uuid.New().String()

	var success bool
	var version uint64
	var pendingSlot uint64

	// Sync membership and the target key once at the start without pulling
	// unrelated keys. Single-shot callers (releaseSingleLock and
	// rollbackAcquiredLocks) just completed readLockValue, so they skip this
	// redundant pass and only re-sync on local value mismatch.
	if !singleShot {
		_ = a.cell.SyncKeysQuorum(ctx, paxos.QuorumMajority, constants.PeersKey, key)
		_, _ = a.cell.ReadRepair(ctx, key, paxos.QuorumMajority)
	}

	runAttempt := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		hasCellLockChecker := a.cell.HasLockChecker()
		if pendingSlot != 0 {
			won, rErr := a.cell.ResolveSlot(ctx, key, pendingSlot, opID, newValue, qt)
			if rErr != nil {
				return rErr
			}
			wonVer := pendingSlot
			pendingSlot = 0
			if won {
				success = true
				version = wonVer
				return nil
			}
			// Slot was decided by another operation; fall through to re-verify
			// locks, current value, and quorum sync below.
		}

		// When Cell has no lockChecker installed (e.g. bare unit tests), check
		// locks here; otherwise Cell.ProposeSlot enforces CheckLocks right
		// before Phase 1 so we avoid duplicate quorum reads on the hot path.
		if !hasCellLockChecker {
			if err := a.CheckLocks(ctx, key); err != nil {
				return backoff.Permanent(fmt.Errorf("lock check failed: %w", err))
			}
		}

		// Read current value
		currentVal, _, v, _, err := a.cell.GetStore().GetKVEntry(key)
		if err != nil {
			return fmt.Errorf("failed to read key %s: %w", key, err)
		}

		if !bytes.Equal(currentVal, oldValue) {
			if hasCellLockChecker {
				if err := a.CheckLocks(ctx, key); err != nil {
					return backoff.Permanent(fmt.Errorf("lock check failed: %w", err))
				}
			}
			if sErr := a.cell.SyncKeysQuorum(ctx, qt, constants.PeersKey, key); sErr != nil {
				return sErr
			}
			if _, rErr := a.cell.ReadRepair(ctx, key, qt); rErr != nil {
				return rErr
			}
			currentVal, _, v, _, err = a.cell.GetStore().GetKVEntry(key)
			if err != nil {
				return fmt.Errorf("failed to re-read key %s: %w", key, err)
			}
			if !bytes.Equal(currentVal, oldValue) {
				return backoff.Permanent(fmt.Errorf("CompareAndWrite failed: old value mismatch"))
			}
		}
		if v == math.MaxUint64 {
			return backoff.Permanent(fmt.Errorf("version overflow for key %s", key))
		}

		// Propose strictly for slot v+1 without advancing internally to v+2.
		won, uncertain, err := a.cell.ProposeSlot(ctx, key, v+1, opID, newValue, qt)
		resolvedLocally := false
		if err != nil {
			if errors.Is(err, paxos.ErrWriteRefusedByLockPolicy) {
				return backoff.Permanent(fmt.Errorf("lock check failed: %w", err))
			}
			if uncertain {
				if singleShot {
					if ctx.Err() == nil {
						// Resolve with QuorumMajority so an unreachable minority
						// peer does not prevent finalizing an already-accepted slot.
						rWon, rErr := a.cell.ResolveSlot(ctx, key, v+1, opID, newValue, paxos.QuorumMajority)
						if rErr != nil {
							return rErr
						}
						if rWon {
							success = true
							version = v + 1
							return nil
						}
						// Another proposal won v+1 and ResolveSlot committed it locally.
						resolvedLocally = true
						err = nil
					}
				} else {
					pendingSlot = v + 1
				}
			}
			if err != nil {
				return err
			}
		}
		if won {
			success = true
			version = v + 1
			return nil
		}

		afterVal, _, _, _, rErr := a.cell.GetStore().GetKVEntry(key)
		if rErr != nil {
			return fmt.Errorf("failed to re-read key %s: %w", key, rErr)
		}
		if !bytes.Equal(afterVal, oldValue) {
			if hasCellLockChecker {
				if err := a.CheckLocks(ctx, key); err != nil {
					return backoff.Permanent(fmt.Errorf("lock check failed: %w", err))
				}
			}
			if !resolvedLocally {
				if sErr := a.cell.SyncKeysQuorum(ctx, qt, constants.PeersKey, key); sErr != nil {
					return sErr
				}
				if _, rErr := a.cell.ReadRepair(ctx, key, qt); rErr != nil {
					return rErr
				}
				afterVal, _, _, _, rErr = a.cell.GetStore().GetKVEntry(key)
				if rErr != nil {
					return fmt.Errorf("failed to re-read key %s: %w", key, rErr)
				}
			}
			if !bytes.Equal(afterVal, oldValue) {
				return backoff.Permanent(fmt.Errorf("CompareAndWrite failed: old value mismatch"))
			}
		}
		if singleShot {
			return fmt.Errorf("slot %d won by concurrent identical-state or ABA transition", v+1)
		}
		return fmt.Errorf("slot %d won by concurrent identical-state or ABA transition; retrying", v+1)
	}

	var err error
	if singleShot {
		err = runAttempt()
		var permErr *backoff.PermanentError
		if errors.As(err, &permErr) {
			err = permErr.Err
		}
	} else {
		bo := backoff.NewContention()
		bo.MaxElapsedTime = 0
		err = bo.Retry(ctx, "CompareAndWrite", runAttempt)
	}

	if err != nil {
		return &paxosv1.CompareAndWriteResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	return &paxosv1.CompareAndWriteResponse{
		Success: success,
		Message: "Write successful",
		Version: version,
	}, nil
}

// Shutdown initiates a graceful shutdown sequence.
// It proposes the removal of this node from the cluster and signals the main server to enter lame duck mode.
func (a *UserAPI) Shutdown(ctx context.Context, req *paxosv1.ShutdownRequest) (*paxosv1.ShutdownResponse, error) {
	agentID, err := a.cell.GetStore().GetAgentID()
	if err != nil {
		return &paxosv1.ShutdownResponse{Success: false, Message: fmt.Sprintf("failed to get agent ID: %v", err)}, nil
	}

	glog.Infof("UserAPI: Shutdown requested. Proposing removal of agent %s", agentID)

	// Attempt to propose our own removal. If it fails, we still proceed with shutdown.
	if err := a.cell.ProposeRemoval(ctx, agentID); err != nil {
		glog.Warningf("UserAPI: Failed to propose removal during shutdown: %v", err)
	}

	// Trigger the actual process shutdown asynchronously to allow this RPC to return successfully.
	go func() {
		// Small delay to allow the gRPC response to be written to the wire
		time.Sleep(500 * time.Millisecond)
		a.cell.TriggerShutdown()
	}()

	return &paxosv1.ShutdownResponse{Success: true, Message: "Shutdown initiated. Entering lame duck mode."}, nil
}

// ReadPrefix performs a best-effort peer sync (non-linearizable) and returns
// all non-deleted Key-Value entries matching prefix. It returns ctx.Err() if
// ctx is canceled before or during sync.
func (a *UserAPI) ReadPrefix(ctx context.Context, prefix string) (*paxosv1.ReadPrefixResponse, error) {
	if err := state.ValidateKey(prefix); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.cell.SyncWithPeers(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	entries, err := a.cell.GetStore().GetKVsByPrefix(prefix)
	if err != nil {
		return nil, fmt.Errorf("failed to read prefix %s: %w", prefix, err)
	}

	resp := &paxosv1.ReadPrefixResponse{
		Entries: make([]*paxosv1.ReadResponse, 0, len(entries)),
	}

	for _, e := range entries {
		resp.Entries = append(resp.Entries, &paxosv1.ReadResponse{
			Key:     e.Key,
			Value:   e.Value,
			Type:    e.Type,
			Version: e.Version,
		})
	}

	return resp, nil
}
