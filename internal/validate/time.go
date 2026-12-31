// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"fmt"
	"math"
	"time"
)

const (
	// MinValidTimestampNs is 2020-01-01T00:00:00Z in Unix nanoseconds; timestamps
	// below this floor (0, 1, negative, pre-2020 epoch values) are rejected.
	MinValidTimestampNs int64 = 1577836800_000_000_000

	// MaxLockDuration caps a single AcquireLock or RenewLock lease duration at 24h.
	MaxLockDuration = 24 * time.Hour

	// MaxClockSkew bounds permitted forward skew beyond now + MaxLockDuration.
	MaxClockSkew = 5 * time.Minute

	maxLockLeaseJSONBytes = 4096
)

// ValidateLockDuration checks that durationMs is in (0, MaxLockDuration] and
// computes now + duration without int64 overflow.
//
// Parameters:
//   - durationMs: requested lock duration in milliseconds.
//   - now: reference wall-clock time.
//
// Returns the parsed time.Duration and resulting Unix nanosecond expiry, or an
// error if durationMs or now is out of bounds or overflows int64.
func ValidateLockDuration(durationMs int64, now time.Time) (time.Duration, int64, error) {
	if durationMs <= 0 {
		return 0, 0, fmt.Errorf("duration_ms must be a positive millisecond duration")
	}
	maxMs := MaxLockDuration.Milliseconds()
	if durationMs > maxMs {
		return 0, 0, fmt.Errorf("duration_ms %d exceeds maximum lease duration %d ms", durationMs, maxMs)
	}
	nowNs := now.UnixNano()
	if nowNs < MinValidTimestampNs || nowNs >= math.MaxInt64 {
		return 0, 0, fmt.Errorf("current timestamp %d out of valid bounds", nowNs)
	}
	dur := time.Duration(durationMs) * time.Millisecond
	durNs := int64(dur)
	if nowNs >= math.MaxInt64-durNs {
		return 0, 0, fmt.Errorf("duration_ms overflows representable lease expiry")
	}
	return dur, nowNs + durNs, nil
}

// ValidateLeaseExpiry checks that expiresAtNs lies in
// [MinValidTimestampNs, min(MaxInt64-1, now+MaxLockDuration+MaxClockSkew)],
// rejecting 0, 1, negative, pre-floor epoch values, MaxInt64, overflow, and
// far-future skew.
//
// Parameters:
//   - expiresAtNs: persisted lock expiry timestamp in Unix nanoseconds.
//   - now: reference wall-clock time.
//
// Returns nil if expiresAtNs is within bounds, or an error otherwise.
func ValidateLeaseExpiry(expiresAtNs int64, now time.Time) error {
	nowNs := now.UnixNano()
	if nowNs < MinValidTimestampNs || nowNs >= math.MaxInt64 {
		return fmt.Errorf("current timestamp %d out of valid bounds", nowNs)
	}
	if expiresAtNs < MinValidTimestampNs || expiresAtNs >= math.MaxInt64 {
		return fmt.Errorf("lock expiry timestamp %d out of valid bounds", expiresAtNs)
	}
	maxOffset := int64(MaxLockDuration + MaxClockSkew)
	if nowNs <= math.MaxInt64-maxOffset && expiresAtNs > nowNs+maxOffset {
		return fmt.Errorf("lock expiry timestamp %d exceeds maximum allowed future skew", expiresAtNs)
	}
	return nil
}

type strictLockLease struct {
	AgentID   string `json:"agent_id"`
	ExpiresAt int64  `json:"expires_at"`
}

// DecodeLockLease strictly decodes a persisted lock lease JSON object
// (rejecting unknown fields, trailing tokens, and oversized payloads) and
// validates its agent_id identifier and expires_at timestamp bounds.
//
// Parameters:
//   - raw: raw JSON bytes stored under a _lockable key.
//   - now: reference wall-clock time for expiry bounds checking.
//
// Returns the validated agentID and expiresAtNs, or an error if raw is corrupt
// or violates schema, identifier, or timestamp invariants.
func DecodeLockLease(raw []byte, now time.Time) (agentID string, expiresAtNs int64, err error) {
	var ld strictLockLease
	if err := DecodeJSONStrict(raw, maxLockLeaseJSONBytes, &ld); err != nil {
		return "", 0, fmt.Errorf("invalid lock lease JSON: %w", err)
	}
	if err := ValidateIdentifier(ld.AgentID); err != nil {
		return "", 0, fmt.Errorf("invalid lock lease agent_id: %w", err)
	}
	if err := ValidateLeaseExpiry(ld.ExpiresAt, now); err != nil {
		return "", 0, err
	}
	return ld.AgentID, ld.ExpiresAt, nil
}
