// SPDX-License-Identifier: Apache-2.0

package userapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/paxos"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
)

// LockData represents the contents of a _lock file.
type LockData struct {
	AgentID   string `json:"agent_id"`
	ExpiresAt int64  `json:"expires_at"` // Unix timestamp in nanoseconds
}

// extractLockPaths returns all `_lockable` paths that apply to keyPath.
// When includeSelf is false (used by CheckLocks), a keyPath that itself ends at
// a `_lockable` segment excludes that final segment so the lock key itself can
// be mutated. When includeSelf is true (used by Acquire/Release/Renew), the
// final `_lockable` segment is included.
func extractLockPaths(keyPath string, includeSelf bool) []string {
	var lockPaths []string
	parts := strings.Split(keyPath, "/")

	currentPath := ""
	for i, part := range parts {
		if part == "" && i == 0 {
			continue // Handle leading slash
		}
		currentPath += "/" + part
		if part == constants.LockableSegment && (includeSelf || keyPath != currentPath) {
			lockPaths = append(lockPaths, currentPath)
		}
	}
	return lockPaths
}

const maxReadLockContentionAttempts = 3

func (a *UserAPI) readLockValue(ctx context.Context, lockPath string) ([]byte, error) {
	bo := &backoff.Backoff{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     400 * time.Millisecond,
		Multiplier:      2.0,
		Jitter:          0.5,
	}
	var attempts int
	var val []byte
	err := bo.Retry(ctx, "readLockValue", func() error {
		attempts++
		resp, err := a.Read(ctx, lockPath, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
		if err == nil {
			val = resp.GetValue()
			return nil
		}
		if errors.Is(err, paxos.ErrResolveSlotContention) {
			if ctx.Err() != nil {
				return backoff.Permanent(ctx.Err())
			}
			if attempts >= maxReadLockContentionAttempts {
				return backoff.Permanent(err)
			}
			return err
		}
		return backoff.Permanent(err)
	})
	if err != nil {
		return nil, err
	}
	return val, nil
}

func validateLockDuration(durationMs int64) (time.Duration, error) {
	if durationMs <= 0 {
		return 0, fmt.Errorf("duration_ms must be a positive millisecond duration")
	}
	remainingNs := math.MaxInt64 - time.Now().UnixNano()
	if remainingNs <= 0 || durationMs > remainingNs/int64(time.Millisecond) {
		return 0, fmt.Errorf("duration_ms exceeds representable lease expiry")
	}
	return time.Duration(durationMs) * time.Millisecond, nil
}

type acquiredLockEntry struct {
	path        string
	expectedVal []byte
}

// AcquireLock attempts to acquire locks for all lockable segments in a key path.
// If acquiring any inner segment fails or is contended, any outer segments newly
// acquired (or whose writes were uncertain) by this call are rolled back in
// reverse order only if their stored value still matches the lease written by
// this call, without releasing pre-existing outer locks or concurrent renewals.
func (a *UserAPI) AcquireLock(ctx context.Context, req *paxosv1.AcquireLockRequest) (*paxosv1.AcquireLockResponse, error) {
	duration, err := validateLockDuration(req.DurationMs)
	if err != nil {
		return &paxosv1.AcquireLockResponse{Success: false, Message: err.Error()}, nil
	}

	lockPaths := extractLockPaths(req.KeyPath, true)
	if len(lockPaths) == 0 {
		return &paxosv1.AcquireLockResponse{
			Success: true,
			Message: "No _lockable segments found in path",
		}, nil
	}

	agentID, err := a.cell.GetStore().GetAgentID()
	if err != nil {
		return nil, fmt.Errorf("failed to get agent ID: %w", err)
	}

	// Acquire locks sequentially and record exact bytes for newly acquired or uncertain segments.
	var newlyAcquired []acquiredLockEntry
	for _, lockPath := range lockPaths {
		acquired, isNew, uncertain, writtenVal, reason, err := a.acquireSingleLock(ctx, lockPath, agentID, duration)
		if err != nil {
			if uncertain && len(writtenVal) > 0 {
				newlyAcquired = append(newlyAcquired, acquiredLockEntry{path: lockPath, expectedVal: writtenVal})
			}
			a.rollbackAcquiredLocks(ctx, newlyAcquired)
			return nil, fmt.Errorf("failed to acquire lock at %s: %w", lockPath, err)
		}
		if !acquired {
			if uncertain && len(writtenVal) > 0 {
				newlyAcquired = append(newlyAcquired, acquiredLockEntry{path: lockPath, expectedVal: writtenVal})
			}
			a.rollbackAcquiredLocks(ctx, newlyAcquired)
			if reason == "" {
				reason = fmt.Sprintf("lock at %s is held by another agent", lockPath)
			}
			return &paxosv1.AcquireLockResponse{Success: false, Message: reason}, nil
		}
		if isNew {
			newlyAcquired = append(newlyAcquired, acquiredLockEntry{path: lockPath, expectedVal: writtenVal})
		}
	}

	return &paxosv1.AcquireLockResponse{Success: true, Message: "Locks acquired"}, nil
}

func (a *UserAPI) acquireSingleLock(ctx context.Context, lockPath, agentID string, duration time.Duration) (acquired bool, newlyAcquired bool, uncertain bool, writtenVal []byte, reason string, err error) {
	val, err := a.readLockValue(ctx, lockPath)
	if err != nil {
		return false, false, false, nil, "", fmt.Errorf("failed to read lock path %s: %w", lockPath, err)
	}

	now := time.Now().UnixNano()
	expiresAt := now + int64(duration)
	wasActiveOwner := false

	if len(val) > 0 {
		var currentLock LockData
		if err := json.Unmarshal(val, &currentLock); err == nil {
			// Check if lock is active and held by someone else.
			if currentLock.AgentID != agentID && currentLock.ExpiresAt > now {
				return false, false, false, nil, "", nil
			}
			if currentLock.AgentID == agentID && currentLock.ExpiresAt > now {
				// Avoid a redundant CAS (and spurious contention with concurrent
				// RenewLock/AcquireLock on the same agent) if our active lease
				// already covers expiresAt.
				if currentLock.ExpiresAt >= expiresAt {
					return true, false, false, nil, "", nil
				}
				wasActiveOwner = true
			}
		}
	}

	newLock := LockData{
		AgentID:   agentID,
		ExpiresAt: expiresAt,
	}
	newVal, _ := json.Marshal(newLock)

	// Attempt CompareAndWrite to acquire/renew.
	// Note: CheckLocks excludes lockPath itself when mutating a _lockable key.
	resp, err := a.CompareAndWrite(ctx, lockPath, val, newVal, paxos.QuorumMajority)
	if err != nil {
		if wasActiveOwner {
			return false, false, false, nil, "", err
		}
		return false, false, true, newVal, "", err
	}
	if !resp.GetSuccess() {
		msg := resp.GetMessage()
		isDefiniteMismatch := strings.Contains(msg, "old value mismatch") || strings.Contains(msg, "lock check failed")
		if wasActiveOwner || isDefiniteMismatch {
			return false, false, false, nil, fmt.Sprintf("failed to acquire lock at %s: %s", lockPath, msg), nil
		}
		return false, false, true, newVal, fmt.Sprintf("failed to acquire lock at %s: %s", lockPath, msg), nil
	}
	return true, !wasActiveOwner, false, newVal, "", nil
}

func (a *UserAPI) rollbackAcquiredLocks(ctx context.Context, entries []acquiredLockEntry) {
	if len(entries) == 0 {
		return
	}
	rbCtx := ctx
	var cancel context.CancelFunc
	deadline, hasDeadline := ctx.Deadline()
	minBudget := time.Duration(len(entries)) * 5 * time.Second
	if ctx.Err() != nil || !hasDeadline || time.Until(deadline) < minBudget {
		rbCtx, cancel = context.WithTimeout(context.Background(), minBudget)
		defer cancel()
	}

	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		curVal, err := a.readLockValue(rbCtx, entry.path)
		if err != nil {
			glog.Warningf("UserAPI: failed to read lock at %s during rollback: %v", entry.path, err)
			continue
		}
		if !bytes.Equal(curVal, entry.expectedVal) {
			continue
		}

		// Bound QuorumAll to maxPaxosRoundTimeout so an unreachable minority node
		// cannot starve the QuorumMajority fallback or outer-path rollbacks.
		allCtx, allCancel := context.WithTimeout(rbCtx, 1500*time.Millisecond)
		resp, err := a.CompareAndWrite(allCtx, entry.path, curVal, []byte{}, paxos.QuorumAll)
		allCancel()
		if err == nil && resp.GetSuccess() {
			continue
		}

		curVal, err = a.readLockValue(rbCtx, entry.path)
		if err != nil {
			glog.Warningf("UserAPI: failed to re-read lock at %s during fallback rollback: %v", entry.path, err)
			continue
		}
		if !bytes.Equal(curVal, entry.expectedVal) {
			continue
		}
		if fbResp, fbErr := a.CompareAndWrite(rbCtx, entry.path, curVal, []byte{}, paxos.QuorumMajority); fbErr != nil || !fbResp.GetSuccess() {
			glog.Warningf("UserAPI: failed to roll back lock at %s: err=%v msg=%s", entry.path, fbErr, fbResp.GetMessage())
		}
	}
}

// ReleaseLock releases locks for all lockable segments in a key path that are held by this agent.
func (a *UserAPI) ReleaseLock(ctx context.Context, req *paxosv1.ReleaseLockRequest) (*paxosv1.ReleaseLockResponse, error) {
	lockPaths := extractLockPaths(req.KeyPath, true)
	agentID, err := a.cell.GetStore().GetAgentID()
	if err != nil {
		return nil, fmt.Errorf("failed to get agent ID: %w", err)
	}

	for i := len(lockPaths) - 1; i >= 0; i-- {
		lockPath := lockPaths[i]
		val, err := a.readLockValue(ctx, lockPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read lock at %s: %w", lockPath, err)
		}

		if len(val) > 0 {
			var currentLock LockData
			if err := json.Unmarshal(val, &currentLock); err == nil {
				// Only release if we own it.
				if currentLock.AgentID == agentID {
					var releaseCtx context.Context
					var cancel context.CancelFunc
					if currentLock.ExpiresAt <= time.Now().UnixNano() {
						// Use a short bounded timeout for expired tombstones instead
						// of an already-past deadline.
						releaseCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
					} else {
						releaseCtx, cancel = context.WithDeadline(ctx, time.Unix(0, currentLock.ExpiresAt))
					}
					resp, err := a.CompareAndWrite(releaseCtx, lockPath, val, []byte{}, paxos.QuorumAll)
					cancel()

					if err != nil {
						return &paxosv1.ReleaseLockResponse{Success: false, Message: fmt.Sprintf("failed to release lock at %s: %v", lockPath, err)}, nil
					}
					if !resp.Success {
						return &paxosv1.ReleaseLockResponse{Success: false, Message: fmt.Sprintf("failed to release lock at %s: %s", lockPath, resp.Message)}, nil
					}
				}
			}
		}
	}

	return &paxosv1.ReleaseLockResponse{Success: true, Message: "Locks released"}, nil
}

// RenewLock attempts to renew the lease duration for all lockable segments in a key path.
func (a *UserAPI) RenewLock(ctx context.Context, req *paxosv1.RenewLockRequest) (*paxosv1.RenewLockResponse, error) {
	duration, err := validateLockDuration(req.DurationMs)
	if err != nil {
		return &paxosv1.RenewLockResponse{Success: false, Message: err.Error()}, nil
	}

	lockPaths := extractLockPaths(req.KeyPath, true)
	agentID, err := a.cell.GetStore().GetAgentID()
	if err != nil {
		return nil, fmt.Errorf("failed to get agent ID: %w", err)
	}

	for _, lockPath := range lockPaths {
		val, err := a.readLockValue(ctx, lockPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read lock at %s: %w", lockPath, err)
		}
		now := time.Now().UnixNano()
		expiresAt := now + int64(duration)

		if len(val) > 0 {
			var currentLock LockData
			if err := json.Unmarshal(val, &currentLock); err == nil {
				if currentLock.AgentID != agentID && currentLock.ExpiresAt > now {
					return &paxosv1.RenewLockResponse{Success: false, Message: fmt.Sprintf("cannot renew lock at %s: owned by %s", lockPath, currentLock.AgentID)}, nil
				}

				if currentLock.ExpiresAt < now {
					glog.Warningf("Renewing expired lock at %s", lockPath)
				}

				newLock := LockData{
					AgentID:   agentID,
					ExpiresAt: expiresAt,
				}
				newVal, _ := json.Marshal(newLock)

				resp, err := a.CompareAndWrite(ctx, lockPath, val, newVal, paxos.QuorumMajority)
				if err != nil || !resp.Success {
					return &paxosv1.RenewLockResponse{Success: false, Message: fmt.Sprintf("failed to renew lock at %s", lockPath)}, nil
				}
			} else {
				return &paxosv1.RenewLockResponse{Success: false, Message: fmt.Sprintf("invalid lock data at %s", lockPath)}, nil
			}
		} else {
			return &paxosv1.RenewLockResponse{Success: false, Message: fmt.Sprintf("lock at %s does not exist", lockPath)}, nil
		}
	}

	return &paxosv1.RenewLockResponse{Success: true, Message: "Locks renewed"}, nil
}

// CheckLocks verifies that all locks for a path are held by this agent.
func (a *UserAPI) CheckLocks(ctx context.Context, keyPath string) error {
	lockPaths := extractLockPaths(keyPath, false)
	if len(lockPaths) == 0 {
		return nil
	}

	agentID, err := a.cell.GetStore().GetAgentID()
	if err != nil {
		return fmt.Errorf("failed to get agent ID: %w", err)
	}

	for _, lockPath := range lockPaths {
		val, err := a.readLockValue(ctx, lockPath)
		if err != nil {
			return fmt.Errorf("failed to read lock at %s: %w", lockPath, err)
		}
		now := time.Now().UnixNano()
		if len(val) == 0 {
			return fmt.Errorf("lock required at %s but is empty", lockPath)
		}

		var currentLock LockData
		if err := json.Unmarshal(val, &currentLock); err != nil {
			return fmt.Errorf("invalid lock data at %s", lockPath)
		}

		if currentLock.AgentID != agentID {
			return fmt.Errorf("lock at %s held by %s", lockPath, currentLock.AgentID)
		}

		if currentLock.ExpiresAt <= now {
			return fmt.Errorf("lock at %s has expired", lockPath)
		}
	}

	return nil
}
