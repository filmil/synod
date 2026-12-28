// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// PaxosClient wraps a gRPC connection to a remote Paxos agent.
type PaxosClient struct {
	// agentID is the ID of the remote agent.
	agentID string
	// client is the underlying gRPC client.
	client paxosv1.PaxosServiceClient
	// conn is the underlying gRPC connection.
	conn *grpc.ClientConn
}

// NewPaxosClient establishes a plaintext gRPC connection to the specified address.
func NewPaxosClient(agentID string, addr string) (*PaxosClient, error) {
	return NewPaxosClientWithTLS(agentID, addr, nil)
}

// defaultConnectParams bounds gRPC reconnect backoff after transient partitions
// while keeping grpc-go's 20s MinConnectTimeout for slow DNS/TCP/mTLS handshakes.
// Note that Jitter: 0.2 applies after clamping to MaxDelay, so individual retry
// delays can reach up to 2.4s.
func defaultConnectParams() grpc.ConnectParams {
	return grpc.ConnectParams{
		Backoff: grpcbackoff.Config{
			BaseDelay:  100 * time.Millisecond,
			Multiplier: 1.5,
			Jitter:     0.2,
			MaxDelay:   2 * time.Second,
		},
		MinConnectTimeout: 20 * time.Second,
	}
}

// NewPaxosClientWithTLS establishes a gRPC connection using TLS when tlsCfg is
// non-nil, or insecure credentials otherwise.
func NewPaxosClientWithTLS(agentID, addr string, tlsCfg *tls.Config) (*PaxosClient, error) {
	creds := insecure.NewCredentials()
	if tlsCfg != nil {
		creds = credentials.NewTLS(tlsCfg)
	}
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(creds),
		grpc.WithConnectParams(defaultConnectParams()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}
	return &PaxosClient{
		agentID: agentID,
		client:  paxosv1.NewPaxosServiceClient(conn),
		conn:    conn,
	}, nil
}

// Prepare forwards a Prepare request.
func (c *PaxosClient) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	return c.client.Prepare(ctx, req)
}

// Accept forwards an Accept request.
func (c *PaxosClient) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	return c.client.Accept(ctx, req)
}

// JoinCluster forwards a JoinCluster request.
func (c *PaxosClient) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	return c.client.JoinCluster(ctx, req)
}

// Sync forwards a Sync request.
func (c *PaxosClient) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	return c.client.Sync(ctx, req)
}

// GetKVEntry forwards a GetKVEntry request.
func (c *PaxosClient) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	return c.client.GetKVEntry(ctx, req)
}

// Ping forwards a Ping request.
func (c *PaxosClient) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	return c.client.Ping(ctx, req)
}

// GetPeerEndpoints forwards a GetPeerEndpoints request.
func (c *PaxosClient) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	return c.client.GetPeerEndpoints(ctx, req)
}

// AgentID returns the remote agent's ID.
func (c *PaxosClient) AgentID() string {
	return c.agentID
}

// Close closes the underlying gRPC connection.
func (c *PaxosClient) Close() error {
	return c.conn.Close()
}
