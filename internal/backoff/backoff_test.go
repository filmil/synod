// SPDX-License-Identifier: Apache-2.0

package backoff

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestBackoff_Retry_SuccessOnFirstAttempt(t *testing.T) {
	b := New()
	attempts := 0
	err := b.Retry(context.Background(), "test", func() error {
		attempts++
		return nil
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if attempts != 1 {
		t.Fatalf("expected 1 attempt, got %d", attempts)
	}
}

func TestBackoff_Retry_SuccessAfterFailures(t *testing.T) {
	b := New()
	b.InitialInterval = 1 * time.Millisecond // Speed up test
	attempts := 0
	expectedAttempts := 3

	err := b.Retry(context.Background(), "test", func() error {
		attempts++
		if attempts < expectedAttempts {
			return errors.New("failed")
		}
		return nil
	})

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if attempts != expectedAttempts {
		t.Fatalf("expected %d attempts, got %d", expectedAttempts, attempts)
	}
}

func TestBackoff_Retry_ContextCancelled(t *testing.T) {
	b := New()
	b.InitialInterval = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := b.Retry(ctx, "test", func() error {
		return errors.New("always fail")
	})

	if err != context.DeadlineExceeded {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}
}

func TestBackoff_Retry_MaxElapsedTime(t *testing.T) {
	b := New()
	b.InitialInterval = 10 * time.Millisecond
	b.MaxElapsedTime = 50 * time.Millisecond

	startTime := time.Now()
	err := b.Retry(context.Background(), "test", func() error {
		return errors.New("always fail")
	})

	elapsed := time.Since(startTime)
	if err == nil {
		t.Fatalf("expected error due to max elapsed time, got nil")
	}

	if elapsed < b.MaxElapsedTime {
		t.Fatalf("expected elapsed time to be at least %v, got %v", b.MaxElapsedTime, elapsed)
	}
}

func TestBackoff_NewContentionJitterAndCap(t *testing.T) {
	b := NewContention()
	if b.InitialInterval != 50*time.Millisecond || b.MaxInterval != 1500*time.Millisecond ||
		b.Multiplier != 1.6 || b.Jitter != 0.5 || b.MaxElapsedTime != 2*time.Minute {
		t.Fatalf("unexpected NewContention defaults: %+v", b)
	}

	const base = 100 * time.Millisecond
	cases := []struct {
		name   string
		jitter float64
		min    time.Duration
		max    time.Duration
	}{
		{"nan defaults to 0.1", math.NaN(), 90 * time.Millisecond, 110 * time.Millisecond},
		{"zero defaults to 0.1", 0, 90 * time.Millisecond, 110 * time.Millisecond},
		{"negative defaults to 0.1", -2.0, 90 * time.Millisecond, 110 * time.Millisecond},
		{"half jitter", 0.5, 50 * time.Millisecond, 150 * time.Millisecond},
		{"above one clamps to 1.0", 5.0, 0, 200 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bo := &Backoff{Jitter: tc.jitter}
			sawOutsideDefault := false
			for i := 0; i < 100; i++ {
				d := bo.sleepDuration(base)
				if d < tc.min || d > tc.max {
					t.Fatalf("sleepDuration(%v) with jitter=%v got %v, want [%v, %v]", base, tc.jitter, d, tc.min, tc.max)
				}
				if d < 90*time.Millisecond || d > 110*time.Millisecond {
					sawOutsideDefault = true
				}
			}
			if tc.jitter >= 0.5 && !sawOutsideDefault {
				t.Fatalf("expected jitter=%v to emit samples outside default [90ms, 110ms]", tc.jitter)
			}
		})
	}

	// Verify MaxInterval cap bounds sleepDuration (1500ms +/- 50% => [750ms, 2250ms]).
	for i := 0; i < 50; i++ {
		d := b.sleepDuration(b.MaxInterval)
		if d < 750*time.Millisecond || d > 2250*time.Millisecond {
			t.Fatalf("NewContention capped sleepDuration got %v, want [750ms, 2250ms]", d)
		}
	}

	// Exercise NewContention().Retry end-to-end.
	attempts := 0
	if err := b.Retry(context.Background(), "contention", func() error {
		attempts++
		if attempts < 2 {
			return errors.New("contended")
		}
		return nil
	}); err != nil || attempts != 2 {
		t.Fatalf("NewContention().Retry got err=%v attempts=%d, want nil, 2", err, attempts)
	}
}
