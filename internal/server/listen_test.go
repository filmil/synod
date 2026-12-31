// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestListenWithRetry_Success(t *testing.T) {
	// 127.0.0.1:0 asks the OS to pick an available port on the local loopback.
	// It should succeed immediately.
	addr := "127.0.0.1:0"
	lis, err := ListenWithRetry(addr)
	if err != nil {
		t.Fatalf("ListenWithRetry failed: %v", err)
	}
	defer lis.Close()

	if lis.Addr() == nil {
		t.Errorf("expected non-nil address")
	}
}

func TestListenWithRetry_Occupied(t *testing.T) {
	// First, occupy a port.
	occupyingLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to listen initially: %v", err)
	}
	defer occupyingLis.Close()

	occupiedAddr := occupyingLis.Addr().String()

	// Now call ListenWithRetry with the occupied port.
	// It should fail initially, backoff, and eventually find a free port.
	newLis, err := ListenWithRetry(occupiedAddr)
	if err != nil {
		t.Fatalf("ListenWithRetry failed when port was occupied: %v", err)
	}
	defer newLis.Close()

	newAddr := newLis.Addr().String()
	if newAddr == occupiedAddr {
		t.Errorf("ListenWithRetry returned the same occupied address: %v", newAddr)
	}
	newHost, _, err := net.SplitHostPort(newAddr)
	if err != nil || newHost != "127.0.0.1" {
		t.Errorf("ListenWithRetry(%q) widened host to %q (err=%v)", occupiedAddr, newAddr, err)
	}
}

func TestListenWithRetry_RejectsInvalidAddressesImmediately(t *testing.T) {
	bad := []string{"", ":50051", "0.0.0.0:50051", "[::]:50051", "[::ffff:0.0.0.0]:50051", "127.0.0.1:080", "127.0.0.1:+80"}
	for _, addr := range bad {
		start := time.Now()
		lis, err := ListenWithRetry(addr)
		if err == nil {
			lis.Close()
			t.Errorf("ListenWithRetry(%q) succeeded, want error", addr)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Errorf("ListenWithRetry(%q) retried instead of failing immediately: %v", addr, elapsed)
		}
	}
}

func TestListenWithRetry_Exhaustion(t *testing.T) {
	// Save the original values and restore them after the test.
	origNetListen := netListen
	origBackoffMaxTime := backoffMaxTime
	origBackoffInitial := backoffInitial
	origBackoffMaxInterval := backoffMaxInterval
	defer func() {
		netListen = origNetListen
		backoffMaxTime = origBackoffMaxTime
		backoffInitial = origBackoffInitial
		backoffMaxInterval = origBackoffMaxInterval
	}()

	// Mock netListen to always fail
	netListen = func(network, address string) (net.Listener, error) {
		return nil, errors.New("mock listen error")
	}

	// Reduce backoff parameters to make the test run quickly
	backoffMaxTime = 10 * time.Millisecond
	backoffInitial = 1 * time.Millisecond
	backoffMaxInterval = 2 * time.Millisecond

	lis, err := ListenWithRetry("127.0.0.1:0")
	if err == nil {
		if lis != nil {
			lis.Close()
		}
		t.Fatalf("expected ListenWithRetry to fail due to timeout, but it succeeded")
	}

	if lis != nil {
		t.Errorf("expected listener to be nil on error, got %v", lis)
	}
}
