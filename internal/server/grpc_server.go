// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/userapi"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/channelz/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// PaxosServer implements both the internal PaxosService and the client-facing UserService over gRPC.
type PaxosServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	paxosv1.UnimplementedUserServiceServer
	agentID  string
	ident    *identity.Identity
	acceptor *paxos.Acceptor
	store    *state.Store
	cell     *paxos.Cell
	userAPI  *userapi.UserAPI
}

// NewPaxosServer initializes a new PaxosServer.
func NewPaxosServer(agentID string, ident *identity.Identity, store *state.Store, acceptor *paxos.Acceptor, cell *paxos.Cell) *PaxosServer {
	return &PaxosServer{
		agentID:  agentID,
		ident:    ident,
		acceptor: acceptor,
		store:    store,
		cell:     cell,
		userAPI:  userapi.New(cell),
	}
}

// Prepare handles the Phase 1a of the Paxos protocol.
func (s *PaxosServer) Prepare(ctx context.Context, req *paxosv1.PrepareRequest) (*paxosv1.PromiseResponse, error) {
	return s.acceptor.Prepare(ctx, req)
}

// Accept handles the Phase 2a of the Paxos protocol.
func (s *PaxosServer) Accept(ctx context.Context, req *paxosv1.AcceptRequest) (*paxosv1.AcceptedResponse, error) {
	return s.acceptor.Accept(ctx, req)
}

// JoinCluster processes a request from a new node attempting to join the cluster.
func (s *PaxosServer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	glog.Infof("gRPC: Received JoinCluster from %s at %s", req.AgentId, req.HostPort)

	var cert []byte
	if req.Auth != nil {
		cert = req.Auth.Certificate
	}

	info := state.PeerInfo{
		ShortName:   req.ShortName,
		GRPCAddr:    req.HostPort,
		HTTPURL:     req.HttpUrl,
		Certificate: cert,
	}
	err := s.cell.ProposeMembership(ctx, req.AgentId, info)

	resp := &paxosv1.JoinClusterResponse{
		AgentId: s.agentID,
		Success: err == nil,
	}
	if err != nil {
		glog.Errorf("gRPC: JoinCluster failed: %v", err)
		resp.Message = err.Error()
	} else {
		resp.Message = "Join accepted"
	}

	return resp, nil
}

// Sync returns the highest known version numbers for all keys in the local store.
func (s *PaxosServer) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	s.cell.UpdatePeerEndpoint(req.AgentId, req.HostPort, req.HttpUrl)

	keys, err := s.cell.GetSyncState()
	if err != nil {
		glog.Errorf("gRPC Sync failed to get sync state: %v", err)
	}
	return &paxosv1.SyncResponse{
		AgentId: s.agentID,
		Keys:    keys,
	}, nil
}

// GetKVEntry returns the current state of a specific key from the local store.
func (s *PaxosServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	val, valType, propNum, _, err := s.store.GetKVEntry(req.Key)
	if err != nil {
		return nil, err
	}
	return &paxosv1.GetKVEntryResponse{
		Key:     req.Key,
		Value:   val,
		Type:    valType,
		Version: propNum,
	}, nil
}

// Ping responds to a liveness check and exchanges endpoint information.
func (s *PaxosServer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	s.cell.UpdatePeerEndpoint(req.AgentId, req.HostPort, req.HttpUrl)

	var grpcAddr, httpUrl string
	if members, err := s.store.GetMembers(); err == nil {
		if selfInfo, ok := members[s.agentID]; ok {
			grpcAddr = selfInfo.GRPCAddr
			httpUrl = selfInfo.HTTPURL
		}
	}

	return &paxosv1.PingResponse{
		AgentId:  s.agentID,
		Nonce:    req.Nonce,
		HostPort: grpcAddr,
		HttpUrl:  httpUrl,
	}, nil
}

// GetPeerEndpoints returns a snapshot of all known peers and their endpoints.
func (s *PaxosServer) GetPeerEndpoints(ctx context.Context, req *paxosv1.GetPeerEndpointsRequest) (*paxosv1.GetPeerEndpointsResponse, error) {
	resp := &paxosv1.GetPeerEndpointsResponse{
		Endpoints: make(map[string]*paxosv1.EndpointInfo),
	}

	members, err := s.store.GetMembers()
	if err == nil {
		for id, info := range members {
			resp.Endpoints[id] = &paxosv1.EndpointInfo{
				HostPort: info.GRPCAddr,
				HttpUrl:  info.HTTPURL,
			}
		}
	}

	return resp, nil
}

// Read handles a client request to read a key with a specified consistency quorum.
func (s *PaxosServer) Read(ctx context.Context, req *paxosv1.ReadRequest) (*paxosv1.ReadResponse, error) {
	return s.userAPI.Read(ctx, req.Key, req.Quorum)
}

// CompareAndWrite handles a client request to atomically update a key's value.
func (s *PaxosServer) CompareAndWrite(ctx context.Context, req *paxosv1.CompareAndWriteRequest) (*paxosv1.CompareAndWriteResponse, error) {
	qt := paxos.QuorumMajority
	if req.Quorum == paxosv1.WriteQuorum_WRITE_QUORUM_ALL {
		qt = paxos.QuorumAll
	}
	return s.userAPI.CompareAndWrite(ctx, req.Key, req.OldValue, req.NewValue, qt)
}

// ReadPrefix handles a client request to read all entries with a specified prefix.
func (s *PaxosServer) ReadPrefix(ctx context.Context, req *paxosv1.ReadPrefixRequest) (*paxosv1.ReadPrefixResponse, error) {
	return s.userAPI.ReadPrefix(ctx, req.Prefix)
}

// AcquireLock handles a client request to acquire a distributed lock.
func (s *PaxosServer) AcquireLock(ctx context.Context, req *paxosv1.AcquireLockRequest) (*paxosv1.AcquireLockResponse, error) {
	return s.userAPI.AcquireLock(ctx, req)
}

// ReleaseLock handles a client request to release a distributed lock.
func (s *PaxosServer) ReleaseLock(ctx context.Context, req *paxosv1.ReleaseLockRequest) (*paxosv1.ReleaseLockResponse, error) {
	return s.userAPI.ReleaseLock(ctx, req)
}

// RenewLock handles a client request to extend a distributed lock's duration.
func (s *PaxosServer) RenewLock(ctx context.Context, req *paxosv1.RenewLockRequest) (*paxosv1.RenewLockResponse, error) {
	return s.userAPI.RenewLock(ctx, req)
}

func (s *PaxosServer) Shutdown(ctx context.Context, req *paxosv1.ShutdownRequest) (*paxosv1.ShutdownResponse, error) {
	return s.userAPI.Shutdown(ctx, req)
}

// Watch performs a best-effort peer sync and streams updates for keys matching
// req.Prefix. On initial catch-up it emits entries with version > req.SinceVersion
// (including deletion tombstones only when req.SinceVersion > 0 so fresh
// watches do not replay historical deletes). Once caught up, it streams all
// newer per-key updates including newly created keys at version 1. It returns
// nil when the stream context is canceled.
func (s *PaxosServer) Watch(req *paxosv1.WatchRequest, stream paxosv1.UserService_WatchServer) error {
	if err := state.ValidateKey(req.Prefix); err != nil {
		return err
	}

	ctx := stream.Context()
	if ctx.Err() != nil {
		return nil
	}
	if s.cell != nil {
		s.cell.SyncWithPeers(ctx)
		if ctx.Err() != nil {
			return nil
		}
	}

	ch, unsub := s.store.Subscribe(req.Prefix)
	defer unsub()

	includeDeleted := req.SinceVersion > 0
	lastSent := make(map[string]uint64)
	entries, err := s.store.GetKVEntriesByPrefix(req.Prefix, includeDeleted)
	if err != nil {
		return err
	}
	for _, e := range entries {
		// Record every snapshot version (including <= SinceVersion) so older
		// buffered channel duplicates cannot regress or leak through later.
		lastSent[e.Key] = e.Version
		if e.Version <= req.SinceVersion {
			continue
		}
		if err := stream.Send(&paxosv1.WatchEvent{
			Key:     e.Key,
			Value:   e.Value,
			Type:    e.Type,
			Version: e.Version,
			Deleted: e.Deleted,
		}); err != nil {
			return err
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			// Versions are per-key starting at 1, so only compare against lastSent
			// for the same key (never drop brand-new live keys via req.SinceVersion).
			if prev, seen := lastSent[ev.Key]; seen && ev.Version <= prev {
				continue
			}
			if err := stream.Send(&paxosv1.WatchEvent{
				Key:     ev.Key,
				Value:   ev.Value,
				Type:    ev.Type,
				Version: ev.Version,
				Deleted: ev.Deleted,
			}); err != nil {
				return err
			}
			lastSent[ev.Key] = ev.Version
		}
	}
}

func timeoutInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()
	return handler(ctx, req)
}

func (s *PaxosServer) authInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if msg, ok := req.(proto.Message); ok {
		verified, err := identity.VerifyAuthenticated(msg)
		if err != nil {
			glog.Warningf("gRPC: %s: signature verification failed: %v", info.FullMethod, err)
		} else if verified {
			glog.V(2).Infof("gRPC: %s: signature verified", info.FullMethod)
		}
	}

	resp, err := handler(ctx, req)
	if err == nil && s.ident != nil {
		if respMsg, ok := resp.(proto.Message); ok {
			s.ident.Authenticate(respMsg)
		}
	}
	return resp, err
}

// RunGRPCServer starts the gRPC server and registers the Paxos and User APIs.
func RunGRPCServer(ctx context.Context, lis net.Listener, srv *PaxosServer) error {
	return RunGRPCServerWithOptions(ctx, lis, srv)
}

// RunGRPCServerWithOptions starts the gRPC server with additional grpc.ServerOption
// values (for example TLS 1.3 mTLS credentials). Because this function installs
// chained unary and stream interceptors, extraOpts must not pass
// grpc.UnaryInterceptor or grpc.StreamInterceptor. When ctx is canceled or lis
// closes, it rejects new handler entries with codes.Unavailable, stops the
// server, and waits up to 5 seconds for in-flight unary and streaming RPC
// handlers to return (returning an error if the drain times out).
func RunGRPCServerWithOptions(ctx context.Context, lis net.Listener, srv *PaxosServer, extraOpts ...grpc.ServerOption) error {
	var (
		drainMu  sync.Mutex
		draining bool
		inFlight sync.WaitGroup
	)
	enterHandler := func() bool {
		drainMu.Lock()
		defer drainMu.Unlock()
		if draining {
			return false
		}
		inFlight.Add(1)
		return true
	}
	unaryDrain := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !enterHandler() {
			return nil, status.Error(codes.Unavailable, "server shutting down")
		}
		defer inFlight.Done()
		return handler(ctx, req)
	}
	streamDrain := func(s any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !enterHandler() {
			return status.Error(codes.Unavailable, "server shutting down")
		}
		defer inFlight.Done()
		return handler(s, ss)
	}
	opts := append([]grpc.ServerOption{
		grpc.ChainUnaryInterceptor(unaryDrain, timeoutInterceptor, srv.authInterceptor),
		grpc.ChainStreamInterceptor(streamDrain),
	}, extraOpts...)
	s := grpc.NewServer(opts...)

	paxosv1.RegisterPaxosServiceServer(s, srv)
	paxosv1.RegisterUserServiceServer(s, srv)
	service.RegisterChannelzServiceToServer(s)

	var stopOnce sync.Once
	stopServer := func() {
		stopOnce.Do(func() {
			drainMu.Lock()
			draining = true
			drainMu.Unlock()
			glog.Infof("gRPC server: shutting down")
			s.Stop()
		})
	}
	serveDone := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			stopServer()
		case <-serveDone:
		}
	}()

	err := s.Serve(lis)
	close(serveDone)
	<-watchDone
	stopServer()

	drainDone := make(chan struct{})
	go func() {
		inFlight.Wait()
		close(drainDone)
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-drainDone:
		return err
	case <-timer.C:
		drainErr := errors.New("gRPC server: timed out waiting for in-flight RPC handlers to drain")
		glog.Warning(drainErr)
		return errors.Join(err, drainErr)
	}
}
