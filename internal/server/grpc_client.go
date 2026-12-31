// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/filmil/synod/internal/identity"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// PaxosClient wraps a gRPC connection to a remote Paxos agent and enforces
// cryptographic verification of responses from PaxosServer (servers must have a
// non-nil *identity.Identity).
type PaxosClient struct {
	// agentID is the expected peer AgentID. When allowUnpinnedPeer is false,
	// every RPC requires agentID to be non-empty and match the response signer.
	agentID string
	// allowUnpinnedPeer is true only for clients created via
	// NewBootstrapPaxosClient or NewBootstrapPaxosClientWithTLS, permitting
	// signed responses from any signer on JoinCluster and GetKVEntry only.
	allowUnpinnedPeer bool
	// client is the underlying gRPC client.
	client paxosv1.PaxosServiceClient
	// conn is the underlying gRPC connection.
	conn *grpc.ClientConn
}

// NewPaxosClient establishes a plaintext gRPC connection to addr expecting
// signed responses pinned strictly to agentID on all RPCs.
//
// Parameters:
//   - agentID: expected peer AgentID (must be non-empty; empty fails closed).
//   - addr: remote gRPC host:port address.
//
// Returns the connected PaxosClient, or an error if dialing fails.
func NewPaxosClient(agentID string, addr string) (*PaxosClient, error) {
	return NewPaxosClientWithTLS(agentID, addr, nil)
}

// NewBootstrapPaxosClient establishes a plaintext gRPC connection to addr for
// initial cluster discovery (JoinCluster and GetKVEntry), where the remote
// peer's AgentID is not yet known. Responses must still carry valid signatures,
// and Prepare, Accept, Sync, Ping, and GetPeerEndpoints fail closed.
//
// Parameters:
//   - addr: remote gRPC host:port address.
//
// Returns the connected bootstrap PaxosClient, or an error if dialing fails.
func NewBootstrapPaxosClient(addr string) (*PaxosClient, error) {
	return NewBootstrapPaxosClientWithTLS(addr, nil)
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

// NewPaxosClientWithTLS establishes a gRPC connection to addr using TLS when
// tlsCfg is non-nil, or insecure credentials otherwise, pinning all 7 RPC
// responses strictly to agentID.
//
// Parameters:
//   - agentID: expected peer AgentID (must be non-empty; empty fails closed).
//   - addr: remote gRPC host:port address.
//   - tlsCfg: optional TLS configuration for mTLS; nil uses insecure transport.
//
// Returns the connected PaxosClient, or an error if dialing fails.
func NewPaxosClientWithTLS(agentID, addr string, tlsCfg *tls.Config) (*PaxosClient, error) {
	return newPaxosClient(agentID, addr, tlsCfg, false)
}

// NewBootstrapPaxosClientWithTLS establishes a gRPC connection to addr using
// TLS when tlsCfg is non-nil, or insecure credentials otherwise, for initial
// cluster discovery (JoinCluster and GetKVEntry) before the remote peer's
// AgentID is known. Responses must still carry valid signatures, and Prepare,
// Accept, Sync, Ping, and GetPeerEndpoints fail closed.
//
// Parameters:
//   - addr: remote gRPC host:port address.
//   - tlsCfg: optional TLS configuration for mTLS; nil uses insecure transport.
//
// Returns the connected bootstrap PaxosClient, or an error if dialing fails.
func NewBootstrapPaxosClientWithTLS(addr string, tlsCfg *tls.Config) (*PaxosClient, error) {
	return newPaxosClient("", addr, tlsCfg, true)
}

func newPaxosClient(agentID, addr string, tlsCfg *tls.Config, allowUnpinnedPeer bool) (*PaxosClient, error) {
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
		agentID:           agentID,
		allowUnpinnedPeer: allowUnpinnedPeer,
		client:            paxosv1.NewPaxosServiceClient(conn),
		conn:              conn,
	}, nil
}

func (c *PaxosClient) verifyPeerResponse(msg proto.Message, requirePinnedPeer bool) error {
	verified, signerID, _, err := identity.VerifyAuthenticatedSender(msg)
	if err != nil {
		return status.Errorf(codes.Unauthenticated, "invalid peer response signature: %v", err)
	}
	if !verified {
		return status.Error(codes.Unauthenticated, "missing peer response authentication")
	}
	if msg != nil {
		m := msg.ProtoReflect()
		if m.IsValid() {
			if idField := m.Descriptor().Fields().ByName("agent_id"); idField != nil &&
				idField.Kind() == protoreflect.StringKind && !idField.IsList() && !idField.IsMap() {
				if claimed := m.Get(idField).String(); claimed != signerID {
					return status.Errorf(codes.Unauthenticated, "peer response agent_id %q does not match signer %q", claimed, signerID)
				}
			}
		}
	}
	if requirePinnedPeer || !c.allowUnpinnedPeer {
		if c.agentID == "" || signerID != c.agentID {
			return status.Errorf(codes.Unauthenticated, "peer response signer %q does not match expected peer %q", signerID, c.agentID)
		}
	}
	return nil
}

// Prepare forwards a Prepare request and requires a valid signed response with
// matching non-empty agent_id from the exact pinned peer agentID (failing
// closed if unsigned, tampered, or if c.agentID is empty or differs from the
// signer).
func (c *PaxosClient) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	resp, err := c.client.Prepare(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, true); err != nil {
		return nil, err
	}
	return resp, nil
}

// Accept forwards an Accept request and requires a valid signed response with
// matching non-empty agent_id from the exact pinned peer agentID (failing
// closed if unsigned, tampered, or if c.agentID is empty or differs from the
// signer).
func (c *PaxosClient) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	resp, err := c.client.Accept(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, true); err != nil {
		return nil, err
	}
	return resp, nil
}

// JoinCluster forwards a JoinCluster request and requires a valid signed
// response with matching non-empty agent_id. Clients created with
// NewPaxosClient* also require the signer to match c.agentID; clients created
// with NewBootstrapPaxosClient* skip peer-ID pinning.
func (c *PaxosClient) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	resp, err := c.client.JoinCluster(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, false); err != nil {
		return nil, err
	}
	return resp, nil
}

// Sync forwards a Sync request and requires a valid signed response with
// matching non-empty agent_id from the exact pinned peer agentID (failing
// closed if unsigned, tampered, or empty).
func (c *PaxosClient) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	resp, err := c.client.Sync(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, true); err != nil {
		return nil, err
	}
	return resp, nil
}

// GetKVEntry forwards a GetKVEntry request with a required non-empty key and
// requires a valid signed response whose Key matches req.GetKey() (failing
// closed on nil/empty request key, unsigned/tampered responses, or cross-key
// substitution). Clients created with NewPaxosClient* also require the signer to
// match c.agentID; clients created with NewBootstrapPaxosClient* skip peer-ID
// pinning.
func (c *PaxosClient) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	if req == nil || req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "GetKVEntryRequest requires a non-empty key")
	}
	resp, err := c.client.GetKVEntry(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, false); err != nil {
		return nil, err
	}
	if resp.GetKey() != req.GetKey() {
		return nil, status.Errorf(codes.Unauthenticated, "peer GetKVEntryResponse key %q does not match request key %q", resp.GetKey(), req.GetKey())
	}
	return resp, nil
}

// Ping forwards a Ping request with a required non-empty nonce and requires a
// valid signed response with matching non-empty agent_id and matching nonce
// from the exact pinned peer agentID (failing closed if req is nil, nonce is
// empty, or response is unsigned, tampered, empty, or nonce-mismatched).
func (c *PaxosClient) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	if req == nil || req.GetNonce() == "" {
		return nil, status.Error(codes.InvalidArgument, "PingRequest requires a non-empty nonce")
	}
	resp, err := c.client.Ping(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, true); err != nil {
		return nil, err
	}
	if resp.GetNonce() != req.GetNonce() {
		return nil, status.Errorf(codes.Unauthenticated, "peer PingResponse nonce %q does not match request nonce %q", resp.GetNonce(), req.GetNonce())
	}
	return resp, nil
}

// GetPeerEndpoints forwards a GetPeerEndpoints request and requires a valid
// signed response from the exact pinned peer agentID (failing closed if
// unsigned, tampered, or empty).
func (c *PaxosClient) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	resp, err := c.client.GetPeerEndpoints(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := c.verifyPeerResponse(resp, true); err != nil {
		return nil, err
	}
	return resp, nil
}

// AgentID returns the remote agent's ID.
func (c *PaxosClient) AgentID() string {
	return c.agentID
}

// Close closes the underlying gRPC connection.
func (c *PaxosClient) Close() error {
	return c.conn.Close()
}
