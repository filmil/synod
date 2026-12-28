// SPDX-License-Identifier: Apache-2.0

package userapi

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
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

// Read implements the quorum read logic.
func (a *UserAPI) Read(ctx context.Context, key string, quorum paxosv1.ReadQuorum) (*paxosv1.ReadResponse, error) {
	// First sync to ensure we are as fresh as possible before evaluating quorum locally
	a.cell.SyncWithPeers(ctx)

	val, valType, version, _, err := a.cell.GetStore().GetKVEntry(key)
	if err != nil {
		return nil, fmt.Errorf("failed to read key %s: %w", key, err)
	}

	if quorum == paxosv1.ReadQuorum_READ_QUORUM_LOCAL || quorum == paxosv1.ReadQuorum_READ_QUORUM_UNSPECIFIED {
		return &paxosv1.ReadResponse{
			Key:     key,
			Value:   val,
			Type:    valType,
			Version: version,
		}, nil
	}

	peers := a.cell.GetActivePeers()
	totalNodes := len(peers) + 1 // including self

	var required int
	switch quorum {
	case paxosv1.ReadQuorum_READ_QUORUM_MAJORITY:
		required = totalNodes/2 + 1
	case paxosv1.ReadQuorum_READ_QUORUM_ALL:
		required = totalNodes
	default:
		return nil, fmt.Errorf("unknown read quorum: %v", quorum)
	}

	matchCount := 1 // self matches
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
				r, e := pc.GetKVEntry(rpcCtx, &paxosv1.GetKVEntryRequest{Key: key})
				if e != nil && rpcCtx.Err() == nil {
					glog.Warningf("UserAPI: failed to read key %s from peer %s: %v", key, pc.AgentID(), e)
				}
				ch <- readResult{resp: r, err: e}
			}(p)
		}

		for remaining := len(peers); remaining > 0; remaining-- {
			select {
			case res := <-ch:
				if res.err == nil && res.resp != nil && bytes.Equal(res.resp.Value, val) && res.resp.Version == version {
					matchCount++
				}
			case <-rpcCtx.Done():
				remaining = 1
				continue
			}
			if matchCount >= required || matchCount+remaining-1 < required {
				break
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
// are resolved against a quorum via ResolveSlot before retrying.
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
// why it failed (including invalid keys, lock refusals, or value mismatch).
// The error return is reserved for unexpected internal errors; retry/failure
// outcomes are reported via CompareAndWriteResponse.
func (a *UserAPI) CompareAndWrite(ctx context.Context, key string, oldValue, newValue []byte, qt paxos.QuorumType) (*paxosv1.CompareAndWriteResponse, error) {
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

	bo := backoff.New()
	opID := uuid.New().String()

	var success bool
	var version uint64
	var pendingSlot uint64

	// Sync once at the start
	a.cell.SyncWithPeers(ctx)
	err := bo.Retry(ctx, "CompareAndWrite", func() error {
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
			// current value (with quorum sync on mismatch) before deciding.
			afterVal, _, _, _, gErr := a.cell.GetStore().GetKVEntry(key)
			if gErr != nil {
				return fmt.Errorf("failed to re-read key %s: %w", key, gErr)
			}
			if !bytes.Equal(afterVal, oldValue) {
				if sErr := a.cell.SyncQuorum(ctx, qt); sErr != nil {
					return sErr
				}
				afterVal, _, _, _, gErr = a.cell.GetStore().GetKVEntry(key)
				if gErr != nil {
					return fmt.Errorf("failed to re-read key %s: %w", key, gErr)
				}
				if !bytes.Equal(afterVal, oldValue) {
					return backoff.Permanent(fmt.Errorf("CompareAndWrite failed: old value mismatch"))
				}
			}
		}

		// Verify locks before attempting write
		if err := a.CheckLocks(ctx, key); err != nil {
			return backoff.Permanent(fmt.Errorf("lock check failed: %w", err))
		}

		// Read current value
		currentVal, _, v, _, err := a.cell.GetStore().GetKVEntry(key)
		if err != nil {
			return fmt.Errorf("failed to read key %s: %w", key, err)
		}

		if !bytes.Equal(currentVal, oldValue) {
			if sErr := a.cell.SyncQuorum(ctx, qt); sErr != nil {
				return sErr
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
		if err != nil {
			if uncertain {
				pendingSlot = v + 1
			}
			return err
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
			if sErr := a.cell.SyncQuorum(ctx, qt); sErr != nil {
				return sErr
			}
			afterVal, _, _, _, rErr = a.cell.GetStore().GetKVEntry(key)
			if rErr != nil {
				return fmt.Errorf("failed to re-read key %s: %w", key, rErr)
			}
			if !bytes.Equal(afterVal, oldValue) {
				return backoff.Permanent(fmt.Errorf("CompareAndWrite failed: old value mismatch"))
			}
		}
		return fmt.Errorf("slot %d won by concurrent identical-state or ABA transition; retrying", v+1)
	})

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

// ReadPrefix returns all non-deleted Key-Value entries matching the specified prefix.
func (a *UserAPI) ReadPrefix(ctx context.Context, prefix string) (*paxosv1.ReadPrefixResponse, error) {
	if err := state.ValidateKey(prefix); err != nil {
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
