// SPDX-License-Identifier: Apache-2.0

package backoff

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/golang/glog"
)

// Backoff defines an exponential backoff policy for retrying operations.
type Backoff struct {
	// InitialInterval is the initial duration to wait before the first retry.
	InitialInterval time.Duration
	// MaxInterval is the upper bound on the backoff duration.
	MaxInterval time.Duration
	// Multiplier is the factor by which the backoff interval increases after each failure.
	Multiplier float64
	// Jitter is the fractional half-width in (0, 1] used to randomize each wait
	// around currentInterval (for example 0.5 waits within [0.5x, 1.5x]). Values
	// <= 0 or NaN default to 0.1; values > 1 are clamped to 1.0.
	Jitter float64
	// MaxElapsedTime is the maximum total time to spend retrying. If 0, retries indefinitely.
	MaxElapsedTime time.Duration
}

// New returns a Backoff with default values suitable for network operations.
func New() *Backoff {
	return &Backoff{
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     60 * time.Second,
		Multiplier:      2.0,
		Jitter:          0.1,
		MaxElapsedTime:  0, // 0 means no limit
	}
}

// NewContention returns a Backoff tuned for concurrent consensus and CAS
// retries. It starts at 50ms, grows currentInterval by 1.6x up to a 1500ms cap,
// applies +/-50% jitter after capping (so individual waits can reach 2250ms)
// to desynchronize contending proposers, and stops retrying after 2m unless
// the caller overrides MaxElapsedTime (0 delegates bounds to ctx).
func NewContention() *Backoff {
	return &Backoff{
		InitialInterval: 50 * time.Millisecond,
		MaxInterval:     1500 * time.Millisecond,
		Multiplier:      1.6,
		Jitter:          0.5,
		MaxElapsedTime:  2 * time.Minute,
	}
}

func (b *Backoff) sleepDuration(currentInterval time.Duration) time.Duration {
	// Calculate next interval with jitter; !(jitterWidth > 0) catches <= 0 and NaN.
	jitterWidth := b.Jitter
	if !(jitterWidth > 0) {
		jitterWidth = 0.1
	} else if jitterWidth > 1 {
		jitterWidth = 1
	}
	jitter := (rand.Float64() * 2 * jitterWidth) - jitterWidth
	return time.Duration(float64(currentInterval) * (1.0 + jitter))
}

// Retry executes the given operation fn. If fn returns an error, it waits according
// to the exponential backoff policy and retries.
func (b *Backoff) Retry(ctx context.Context, name string, fn func() error) error {
	currentInterval := b.InitialInterval
	startTime := time.Now()
	attempt := 1

	for {
		glog.Infof("backoff [%s]: starting attempt %d", name, attempt)
		err := fn()
		if err == nil {
			glog.Infof("backoff [%s]: attempt %d succeeded", name, attempt)
			return nil
		}

		if IsPermanent(err) {
			glog.Infof("backoff [%s]: attempt %d failed with permanent error: %v", name, attempt, err)
			return err
		}

		glog.Infof("backoff [%s]: attempt %d failed with error: %v", name, attempt, err)

		if b.MaxElapsedTime > 0 && time.Since(startTime) > b.MaxElapsedTime {
			glog.Infof("backoff [%s]: max elapsed time exceeded after %d attempts", name, attempt)
			return err
		}

		sleepDuration := b.sleepDuration(currentInterval)

		glog.Infof("backoff [%s]: waiting %v before next attempt", name, sleepDuration)

		select {
		case <-time.After(sleepDuration):
			// Wait completed, proceed to next attempt
		case <-ctx.Done():
			glog.Infof("backoff [%s]: context cancelled during wait", name)
			return ctx.Err()
		}

		currentInterval = time.Duration(float64(currentInterval) * b.Multiplier)
		if currentInterval > b.MaxInterval {
			currentInterval = b.MaxInterval
		}
		attempt++
	}
}

// PermanentError is an error that should not be retried.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error {
	return e.Err
}

// Permanent wraps an error to indicate it should not be retried.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{Err: err}
}

// IsPermanent returns true if the error is or wraps a PermanentError.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}
