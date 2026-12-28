// SPDX-License-Identifier: Apache-2.0

package userapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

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

func (a *UserAPI) readLockValue(ctx context.Context, lockPath string) ([]byte, error) {
	resp, err := a.Read(ctx, lockPath, paxosv1.ReadQuorum_READ_QUORUM_MAJORITY)
	if err != nil {
		return nil, err
	}
	return resp.GetValue(), nil
}

func validateLockDuration(durationMs int64) (time.Duration, error) {
	if durationMs <= 0 || durationMs > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("duration_ms must be a positive millisecond duration")
	}
	return time.Duration(durationMs) * time.Millisecond, nil
}

// AcquireLock attempts to acquire locks for all lockable segments in a key path.
// If acquiring any inner segment fails or is contended, any outer segments newly
// acquired by this call are rolled back in reverse order without releasing
// pre-existing outer locks already owned by this agent.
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

	// Acquire locks sequentially and record only segments newly acquired here.
	var newlyAcquired []string
	for _, lockPath := range lockPaths {
		acquired, isNew, uncertain, err := a.acquireSingleLock(ctx, lockPath, agentID, duration)
		if err != nil {
			if uncertain {
				newlyAcquired = append(newlyAcquired, lockPath)
			}
			a.rollbackAcquiredLocks(ctx, agentID, newlyAcquired)
			return nil, fmt.Errorf("failed to acquire lock at %s: %w", lockPath, err)
		}
		if !acquired {
			if uncertain {
				newlyAcquired = append(newlyAcquired, lockPath)
			}
			a.rollbackAcquiredLocks(ctx, agentID, newlyAcquired)
			return &paxosv1.AcquireLockResponse{Success: false, Message: fmt.Sprintf("lock at %s is held by another agent", lockPath)}, nil
		}
		if isNew {
			newlyAcquired = append(newlyAcquired, lockPath)
		}
	}

	return &paxosv1.AcquireLockResponse{Success: true, Message: "Locks acquired"}, nil
}

func (a *UserAPI) acquireSingleLock(ctx context.Context, lockPath, agentID string, duration time.Duration) (acquired bool, newlyAcquired bool, uncertain bool, err error) {
	val, err := a.readLockValue(ctx, lockPath)
	if err != nil {
		return false, false, false, fmt.Errorf("failed to read lock path %s: %w", lockPath, err)
	}

	now := time.Now().UnixNano()
	expiresAt := time.Now().Add(duration).UnixNano()
	wasActiveOwner := false

	if len(val) > 0 {
		var currentLock LockData
		if err := json.Unmarshal(val, &currentLock); err == nil {
			// Check if lock is active and held by someone else.
			if currentLock.AgentID != agentID && currentLock.ExpiresAt > now {
				return false, false, false, nil
			}
			if currentLock.AgentID == agentID && currentLock.ExpiresAt > now {
				wasActiveOwner = true
				// Never shorten an existing outer lease during a nested acquire.
				if currentLock.ExpiresAt > expiresAt {
					expiresAt = currentLock.ExpiresAt
				}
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
		return false, false, !wasActiveOwner, err
	}
	if !resp.GetSuccess() {
		msg := resp.GetMessage()
		isDefiniteMismatch := strings.Contains(msg, "old value mismatch") || strings.Contains(msg, "lock check failed")
		return false, false, !wasActiveOwner && !isDefiniteMismatch, nil
	}
	return true, !wasActiveOwner, false, nil
}

func (a *UserAPI) rollbackAcquiredLocks(ctx context.Context, agentID string, paths []string) {
	if len(paths) == 0 {
		return
	}
	rbCtx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		rbCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}

	for i := len(paths) - 1; i >= 0; i-- {
		lockPath := paths[i]
		curVal, err := a.readLockValue(rbCtx, lockPath)
		if err != nil || len(curVal) == 0 {
			continue
		}
		var curLock LockData
		if err := json.Unmarshal(curVal, &curLock); err != nil || curLock.AgentID != agentID {
			continue
		}

		resp, err := a.CompareAndWrite(rbCtx, lockPath, curVal, []byte{}, paxos.QuorumAll)
		if err == nil && resp.GetSuccess() {
			continue
		}
		// Fall back to QuorumMajority so rollback still clears the lock if a
		// minority node is unreachable.
		curVal, err = a.readLockValue(rbCtx, lockPath)
		if err != nil || len(curVal) == 0 {
			continue
		}
		if err := json.Unmarshal(curVal, &curLock); err != nil || curLock.AgentID != agentID {
			continue
		}
		if fbResp, fbErr := a.CompareAndWrite(rbCtx, lockPath, curVal, []byte{}, paxos.QuorumMajority); fbErr != nil || !fbResp.GetSuccess() {
			glog.Warningf("UserAPI: failed to roll back lock at %s: err=%v msg=%s", lockPath, fbErr, fbResp.GetMessage())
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
			return &paxosv1.ReleaseLockResponse{Success: false, Message: fmt.Sprintf("failed to read lock at %s: %v", lockPath, err)}, nil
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
			return &paxosv1.RenewLockResponse{Success: false, Message: fmt.Sprintf("failed to read lock at %s: %v", lockPath, err)}, nil
		}
		now := time.Now().UnixNano()
		expiresAt := time.Now().Add(duration).UnixNano()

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
	now := time.Now().UnixNano()

	for _, lockPath := range lockPaths {
		val, err := a.readLockValue(ctx, lockPath)
		if err != nil {
			return fmt.Errorf("failed to read lock at %s: %w", lockPath, err)
		}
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
