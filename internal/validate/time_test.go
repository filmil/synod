// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func TestValidateLockDuration(t *testing.T) {
	now := time.Unix(1_767_000_000, 0)
	maxMs := MaxLockDuration.Milliseconds()

	dur, exp, err := ValidateLockDuration(maxMs, now)
	if err != nil {
		t.Fatalf("MaxLockDuration failed: %v", err)
	}
	if dur != MaxLockDuration || exp != now.Add(MaxLockDuration).UnixNano() {
		t.Fatalf("unexpected dur=%v exp=%d", dur, exp)
	}

	if _, _, err := ValidateLockDuration(1, now); err != nil {
		t.Fatalf("1ms duration failed: %v", err)
	}

	cases := []struct {
		name       string
		durationMs int64
		now        time.Time
	}{
		{"zero", 0, now},
		{"negative", -10, now},
		{"over_max", maxMs + 1, now},
		{"multi_year", 100_000_000_000, now},
		{"max_int64", math.MaxInt64, now},
		{"now_zero", 1000, time.Unix(0, 0)},
		{"now_pre_floor", 1000, time.Unix(0, MinValidTimestampNs-1)},
		{"now_exact_max_int64_sum", 1000, time.Unix(0, math.MaxInt64-int64(time.Second))},
		{"now_near_overflow", 1000, time.Unix(0, math.MaxInt64-500)},
		{"now_max_int64", 1000, time.Unix(0, math.MaxInt64)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := ValidateLockDuration(tc.durationMs, tc.now); err == nil {
				t.Fatalf("ValidateLockDuration(%d, %v) unexpectedly succeeded", tc.durationMs, tc.now)
			}
		})
	}
}

func TestValidateLeaseExpiryAndDecodeLockLease(t *testing.T) {
	now := time.Unix(1_767_000_000, 0)
	maxAllowed := now.UnixNano() + int64(MaxLockDuration+MaxClockSkew)

	for _, exp := range []int64{MinValidTimestampNs, now.UnixNano(), maxAllowed} {
		if err := ValidateLeaseExpiry(exp, now); err != nil {
			t.Errorf("ValidateLeaseExpiry(%d) unexpected error: %v", exp, err)
		}
	}

	badExpiries := []int64{
		math.MinInt64,
		-1,
		0,
		1,
		MinValidTimestampNs - 1,
		maxAllowed + 1,
		math.MaxInt64 - 1,
		math.MaxInt64,
	}
	for _, exp := range badExpiries {
		if err := ValidateLeaseExpiry(exp, now); err == nil {
			t.Errorf("ValidateLeaseExpiry(%d) unexpectedly succeeded", exp)
		}
	}

	if err := ValidateLeaseExpiry(now.UnixNano(), time.Unix(0, 1)); err == nil {
		t.Fatalf("expected pre-floor now to fail ValidateLeaseExpiry")
	}

	goodRaw := fmt.Sprintf(`{"agent_id":"agent-1","expires_at":%d}`, now.Add(time.Minute).UnixNano())
	id, gotExp, err := DecodeLockLease([]byte(goodRaw), now)
	if err != nil || id != "agent-1" || gotExp != now.Add(time.Minute).UnixNano() {
		t.Fatalf("DecodeLockLease valid failed: id=%q exp=%d err=%v", id, gotExp, err)
	}

	badPayloads := []string{
		``,
		`null`,
		fmt.Sprintf(`{"agent_id":"agent-1","expires_at":%d,"extra":1}`, now.Add(time.Minute).UnixNano()),
		fmt.Sprintf(`{"agent_id":"agent-1","expires_at":%d}{}`, now.Add(time.Minute).UnixNano()),
		fmt.Sprintf(`{"agent_id":"-bad","expires_at":%d}`, now.Add(time.Minute).UnixNano()),
		fmt.Sprintf(`{"agent_id":"","expires_at":%d}`, now.Add(time.Minute).UnixNano()),
		`{"agent_id":"agent-1","expires_at":0}`,
		`{"agent_id":"agent-1","expires_at":1}`,
		fmt.Sprintf(`{"agent_id":"agent-1","expires_at":%d}`, maxAllowed+1),
		fmt.Sprintf(`{"agent_id":"agent-1","expires_at":%d}`, math.MaxInt64),
	}
	for _, raw := range badPayloads {
		if _, _, err := DecodeLockLease([]byte(raw), now); err == nil {
			t.Errorf("DecodeLockLease(%q) unexpectedly succeeded", raw)
		}
	}
}
