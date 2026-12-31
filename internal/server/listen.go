// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/validate"
	"github.com/golang/glog"
)

var (
	netListen          = net.Listen
	backoffMaxTime     = time.Minute
	backoffInitial     = 100 * time.Millisecond
	backoffMaxInterval = 2 * time.Second
)

// ListenWithRetry attempts to listen on the validated host:port address. If the
// requested port is occupied, it retries with an ephemeral port on the same
// host interface (never widening a loopback or specific-interface bind to
// wildcard ":0") for up to 1 minute. Invalid addresses fail immediately.
//
// Parameters:
//   - addr: local listen host:port validated by validate.ValidateListenAddr.
//
// Returns the bound net.Listener, or an error if addr is invalid or binding
// fails after retrying.
func ListenWithRetry(addr string) (net.Listener, error) {
	canonical, err := validate.ValidateListenAddr(addr)
	if err != nil {
		return nil, fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	host, _, err := net.SplitHostPort(canonical)
	if err != nil {
		return nil, fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	fallbackAddr := net.JoinHostPort(host, "0")

	lis, err := netListen("tcp", canonical)
	if err == nil {
		glog.Infof("Listening on %v", lis.Addr())
		return lis, nil
	}

	glog.Warningf("Failed to listen on %s: %v. Retrying for 1 minute to find a free port on %s...", canonical, err, host)

	bo := backoff.New()
	bo.MaxElapsedTime = backoffMaxTime
	bo.InitialInterval = backoffInitial
	bo.MaxInterval = backoffMaxInterval

	var finalLis net.Listener
	err = bo.Retry(context.Background(), "ListenWithRetry", func() error {
		tempLis, err := netListen("tcp", fallbackAddr)
		if err == nil {
			finalLis = tempLis
			return nil
		}
		return err
	})

	if err != nil {
		return nil, fmt.Errorf("could not find a free port after 1 minute: %w", err)
	}

	glog.Infof("Successfully found a free port. Now listening on %v", finalLis.Addr())
	return finalLis, nil
}
