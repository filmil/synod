// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/userapi"
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/channelz/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type verifiedAuthContextKey struct{}

type verifiedPeerAuth struct {
	verified bool
	signerID string
	certDER  []byte
}

func (s *PaxosServer) requestAuth(ctx context.Context, msg proto.Message) (verified bool, signerID string, certDER []byte, err error) {
	if cached, ok := ctx.Value(verifiedAuthContextKey{}).(verifiedPeerAuth); ok {
		return cached.verified, cached.signerID, cached.certDER, nil
	}
	return identity.VerifyAuthenticatedSender(msg)
}

// PaxosServer implements both the internal PaxosService and the client-facing UserService over gRPC.
type PaxosServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	paxosv1.UnimplementedUserServiceServer
	agentID          string
	ident            *identity.Identity
	acceptor         *paxos.Acceptor
	store            *state.Store
	cell             *paxos.Cell
	userAPI          *userapi.UserAPI
	lastMemberSyncNs atomic.Int64
}

// NewPaxosServer initializes a new PaxosServer.
func NewPaxosServer(agentID string, ident *identity.Identity, store *state.Store, acceptor *paxos.Acceptor, cell *paxos.Cell) *PaxosServer {
	uAPI := userapi.New(cell)
	if cell != nil {
		cell.SetDefaultLockChecker(uAPI.CheckLocks)
	}
	return &PaxosServer{
		agentID:  agentID,
		ident:    ident,
		acceptor: acceptor,
		store:    store,
		cell:     cell,
		userAPI:  uAPI,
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

// JoinCluster processes a request from a new node attempting to join the
// cluster. When server identity is configured, the gRPC interceptor requires
// cryptographic authentication with matching agent_id. Verified callers have
// their canonical DER-encoded X.509 certificate stored; unverified certificate
// bytes are never persisted.
func (s *PaxosServer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	glog.Infof("gRPC: Received JoinCluster from %s at %s", req.AgentId, req.HostPort)

	var cert []byte
	if req.Auth != nil || s.ident != nil {
		verified, signerID, certDER, err := s.requestAuth(ctx, req)
		if err != nil || !verified || req.GetAgentId() == "" || req.GetAgentId() != signerID {
			return nil, status.Errorf(codes.Unauthenticated, "invalid JoinCluster authentication")
		}
		cert = certDER
	}

	if err := validate.ValidateIdentifier(req.AgentId); err != nil {
		return &paxosv1.JoinClusterResponse{
			AgentId: s.agentID,
			Success: false,
			Message: err.Error(),
		}, nil
	}
	if err := validate.ValidateShortName(req.ShortName); err != nil {
		return &paxosv1.JoinClusterResponse{
			AgentId: s.agentID,
			Success: false,
			Message: err.Error(),
		}, nil
	}
	canonGRPC, gErr := validate.ValidatePeerAddr(req.HostPort)
	if gErr != nil {
		return &paxosv1.JoinClusterResponse{
			AgentId: s.agentID,
			Success: false,
			Message: gErr.Error(),
		}, nil
	}
	var canonHTTP string
	if req.HttpUrl != "" {
		var hErr error
		canonHTTP, hErr = validate.ValidateHTTPURL(req.HttpUrl)
		if hErr != nil {
			return &paxosv1.JoinClusterResponse{
				AgentId: s.agentID,
				Success: false,
				Message: hErr.Error(),
			}, nil
		}
	}

	info := state.PeerInfo{
		ShortName:   req.ShortName,
		GRPCAddr:    canonGRPC,
		HTTPURL:     canonHTTP,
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

func (s *PaxosServer) verifiedEndpointSender(ctx context.Context, msg proto.Message, claimedAgentID string) bool {
	if claimedAgentID == "" {
		return false
	}
	verified, signerID, certDER, err := s.requestAuth(ctx, msg)
	if err != nil {
		return false
	}
	if verified {
		if signerID != claimedAgentID {
			return false
		}
		if signerID == s.agentID && s.ident != nil && s.ident.Certificate != nil && !bytes.Equal(s.ident.Certificate.Raw, certDER) {
			return false
		}
		if s.store == nil {
			return signerID == s.agentID
		}
		members, mErr := s.store.GetMembers()
		if mErr != nil {
			return false
		}
		known, isMember := members[signerID]
		if !isMember && signerID != s.agentID {
			return false
		}
		if isMember && len(known.Certificate) > 0 {
			knownDER := known.Certificate
			if parsed, pErr := identity.UnmarshalCertificate(knownDER); pErr == nil {
				knownDER = parsed.Raw
			}
			if !bytes.Equal(knownDER, certDER) {
				return false
			}
		}
		return true
	}
	return s.ident == nil
}

// Sync returns the highest known version numbers for all keys in the local
// store. When server identity is configured, peer endpoint updates are skipped
// for unsigned requests (signed requests with invalid, mismatched, or
// non-matching certificate auth are rejected earlier by the gRPC interceptor;
// direct calls also enforce member and certificate verification).
func (s *PaxosServer) Sync(ctx context.Context, req *paxosv1.SyncRequest) (*paxosv1.SyncResponse, error) {
	if s.verifiedEndpointSender(ctx, req, req.GetAgentId()) {
		s.cell.UpdatePeerEndpoint(req.AgentId, req.HostPort, req.HttpUrl)
	}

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

// Ping responds to a liveness check and exchanges endpoint information. When
// server identity is configured, peer endpoint updates are skipped for unsigned
// requests (signed requests with invalid, mismatched, or non-matching
// certificate auth are rejected earlier by the gRPC interceptor; direct calls
// also enforce member and certificate verification).
func (s *PaxosServer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	if s.verifiedEndpointSender(ctx, req, req.GetAgentId()) {
		s.cell.UpdatePeerEndpoint(req.AgentId, req.HostPort, req.HttpUrl)
	}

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
// watches do not load or replay historical deletes). Once caught up, it streams
// all newer per-key updates including newly created keys at version 1. If the
// subscriber channel overflows during bursts or catch-up, queued events are
// discarded non-blockingly and SQLite is rescanned to converge each key to its
// latest committed version (intermediate overwritten versions coalesce; on
// SinceVersion=0 tombstones are emitted for keys previously sent live). It
// returns nil when the stream context is canceled.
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

	ch, overflowCh, unsub := s.store.SubscribeWithOverflow(req.Prefix)
	defer unsub()

	includeDeleted := req.SinceVersion > 0
	lastSent := make(map[string]uint64)
	liveSent := make(map[string]bool)
	sendEvent := func(ev state.KVEntry) error {
		// Versions are per-key starting at 1, so only compare against lastSent
		// for the same key (never drop brand-new live keys via req.SinceVersion).
		if prev, seen := lastSent[ev.Key]; seen && ev.Version <= prev {
			return nil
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
		if ev.Deleted {
			delete(liveSent, ev.Key)
		} else {
			liveSent[ev.Key] = true
		}
		return nil
	}
	resyncFromStore := func() (bool, error) {
		// Discard queued items non-blockingly without calling stream.Send so
		// sustained bursts cannot livelock recovery; the SQLite scan below
		// observes every committed key at its latest version.
	drain:
		for {
			select {
			case _, ok := <-ch:
				if !ok {
					return true, nil
				}
			default:
				break drain
			}
		}
		if ctx.Err() != nil {
			return true, nil
		}
		curEntries, err := s.store.GetKVEntriesByPrefix(req.Prefix, true)
		if err != nil {
			return false, err
		}
		for _, e := range curEntries {
			if ctx.Err() != nil {
				return true, nil
			}
			// On SinceVersion=0, skip historical tombstones (and unseen
			// create+delete pairs) without retaining deleted keys in lastSent,
			// while still delivering tombstones for keys previously sent live.
			if !includeDeleted && e.Deleted && !liveSent[e.Key] {
				continue
			}
			if err := sendEvent(e); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	entries, err := s.store.GetKVEntriesByPrefix(req.Prefix, includeDeleted)
	if err != nil {
		return err
	}
	for _, e := range entries {
		// Record every snapshot version (including <= SinceVersion) so older
		// buffered duplicates or rescans cannot regress or leak through later.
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
		if !e.Deleted {
			liveSent[e.Key] = true
		}
	}

	// Recover immediately if a burst overflowed while streaming the initial snapshot.
	select {
	case <-overflowCh:
		closed, err := resyncFromStore()
		if err != nil || closed {
			return err
		}
	default:
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if err := sendEvent(ev); err != nil {
				return err
			}
		case <-overflowCh:
			closed, err := resyncFromStore()
			if err != nil || closed {
				return err
			}
		}
	}
}

func timeoutInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()
	return handler(ctx, req)
}

const (
	memberSyncThrottle    = 500 * time.Millisecond
	minMemberSyncDeadline = 200 * time.Millisecond
)

func (s *PaxosServer) maybeSyncMembers(ctx context.Context) {
	if s.cell == nil || ctx.Err() != nil {
		return
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < minMemberSyncDeadline {
		return
	}
	now := time.Now().UnixNano()
	prev := s.lastMemberSyncNs.Load()
	if prev != 0 && now-prev < int64(memberSyncThrottle) {
		return
	}
	if !s.lastMemberSyncNs.CompareAndSwap(prev, now) {
		return
	}
	syncCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	if err := s.cell.SyncKeyQuorum(syncCtx, constants.PeersKey, paxos.QuorumMajority); err != nil && ctx.Err() != nil {
		s.lastMemberSyncNs.CompareAndSwap(now, prev)
	}
}

func (s *PaxosServer) verifyIncomingMessage(ctx context.Context, fullMethod string, msg proto.Message) (verifiedPeerAuth, error) {
	verified, signerID, certDER, err := identity.VerifyAuthenticatedSender(msg)
	if err != nil {
		glog.Warningf("gRPC: %s: signature verification failed: %v", fullMethod, err)
		return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "authentication verification failed for %s: %v", fullMethod, err)
	}
	authInfo := verifiedPeerAuth{
		verified: verified,
		signerID: signerID,
		certDER:  certDER,
	}

	var members map[string]state.PeerInfo
	if s.store != nil {
		var mErr error
		members, mErr = s.store.GetMembers()
		if mErr != nil {
			glog.Errorf("gRPC: %s: failed to read cluster membership for auth check: %v", fullMethod, mErr)
			return verifiedPeerAuth{}, status.Errorf(codes.Internal, "failed to read cluster membership: %v", mErr)
		}
	}

	if fullMethod == "/paxos.v1.PaxosService/JoinCluster" {
		jReq, ok := msg.(*paxosv1.JoinClusterRequest)
		if !ok {
			return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "unexpected request type for %s", fullMethod)
		}
		if s.ident != nil {
			if s.store == nil {
				return verifiedPeerAuth{}, status.Error(codes.Internal, "membership store unavailable")
			}
			if !verified {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s requires cryptographic authentication", fullMethod)
			}
		}
		if verified {
			if jReq.GetAgentId() == "" || jReq.GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id must match authenticated signer", fullMethod)
			}
			if s.store != nil && signerID != s.agentID {
				if _, exists := members[signerID]; !exists {
					s.maybeSyncMembers(ctx)
					var mErr error
					members, mErr = s.store.GetMembers()
					if mErr != nil {
						return verifiedPeerAuth{}, status.Errorf(codes.Internal, "failed to read cluster membership: %v", mErr)
					}
				}
			}
		} else {
			if jReq.GetAgentId() == "" {
				return verifiedPeerAuth{}, status.Errorf(codes.InvalidArgument, "%s requires non-empty agent_id", fullMethod)
			}
			if s.agentID != "" && jReq.GetAgentId() == s.agentID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s for local member %s requires cryptographic authentication", fullMethod, s.agentID)
			}
			if _, exists := members[jReq.GetAgentId()]; exists {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s for existing member %s requires cryptographic authentication", fullMethod, jReq.GetAgentId())
			}
		}
	}

	if verified {
		switch fullMethod {
		case "/paxos.v1.PaxosService/Prepare":
			pReq, ok := msg.(*paxosv1.PrepareRequest)
			if !ok || pReq.GetAgentId() != signerID || pReq.GetProposalId() == nil || pReq.GetProposalId().GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id and proposal_id.agent_id must match authenticated signer", fullMethod)
			}
		case "/paxos.v1.PaxosService/Accept":
			aReq, ok := msg.(*paxosv1.AcceptRequest)
			if !ok || aReq.GetAgentId() != signerID || aReq.GetProposalId() == nil || aReq.GetProposalId().GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id and proposal_id.agent_id must match authenticated signer", fullMethod)
			}
		case "/paxos.v1.PaxosService/Sync":
			sReq, ok := msg.(*paxosv1.SyncRequest)
			if !ok || sReq.GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id must match authenticated signer", fullMethod)
			}
		case "/paxos.v1.PaxosService/Ping":
			pReq, ok := msg.(*paxosv1.PingRequest)
			if !ok || pReq.GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id must match authenticated signer", fullMethod)
			}
		case "/paxos.v1.PaxosService/GetPeerEndpoints":
			eReq, ok := msg.(*paxosv1.GetPeerEndpointsRequest)
			if !ok || eReq.GetAgentId() != signerID {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s agent_id must match authenticated signer", fullMethod)
			}
		}
	}

	if s.ident != nil {
		isConsensusRPC := fullMethod == "/paxos.v1.PaxosService/Prepare" || fullMethod == "/paxos.v1.PaxosService/Accept"
		if isConsensusRPC {
			if !verified {
				return verifiedPeerAuth{}, status.Errorf(codes.Unauthenticated, "%s requires cryptographic authentication", fullMethod)
			}
			if s.store == nil {
				return verifiedPeerAuth{}, status.Error(codes.Internal, "membership store unavailable")
			}
			if signerID != s.agentID {
				if _, isMember := members[signerID]; !isMember {
					s.maybeSyncMembers(ctx)
					var mErr error
					members, mErr = s.store.GetMembers()
					if mErr != nil {
						glog.Errorf("gRPC: %s: failed to re-read cluster membership: %v", fullMethod, mErr)
						return verifiedPeerAuth{}, status.Errorf(codes.Internal, "failed to read cluster membership: %v", mErr)
					}
					if _, isMember = members[signerID]; !isMember {
						return verifiedPeerAuth{}, status.Errorf(codes.PermissionDenied, "%s sender %s is not a cluster member", fullMethod, signerID)
					}
				}
			}
		}
	}

	if verified {
		if signerID == s.agentID && s.ident != nil && s.ident.Certificate != nil && !bytes.Equal(s.ident.Certificate.Raw, certDER) {
			return verifiedPeerAuth{}, status.Errorf(codes.PermissionDenied, "certificate mismatch for local member %s", signerID)
		}
		if s.store != nil {
			if known, ok := members[signerID]; ok && len(known.Certificate) > 0 {
				knownDER := known.Certificate
				if parsed, pErr := identity.UnmarshalCertificate(knownDER); pErr == nil {
					knownDER = parsed.Raw
				}
				if !bytes.Equal(knownDER, certDER) {
					return verifiedPeerAuth{}, status.Errorf(codes.PermissionDenied, "certificate mismatch for known member %s", signerID)
				}
			}
		}
		glog.V(2).Infof("gRPC: %s: signature verified", fullMethod)
	}
	return authInfo, nil
}

func (s *PaxosServer) authInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if msg, ok := req.(proto.Message); ok {
		authInfo, err := s.verifyIncomingMessage(ctx, info.FullMethod, msg)
		if err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, verifiedAuthContextKey{}, authInfo)
	}

	resp, err := handler(ctx, req)
	if err == nil && s.ident != nil {
		if respMsg, ok := resp.(proto.Message); ok {
			s.ident.Authenticate(respMsg)
		}
	}
	return resp, err
}

type authServerStream struct {
	grpc.ServerStream
	srv        *PaxosServer
	fullMethod string
}

func (a *authServerStream) SendMsg(m any) error {
	if a.srv.ident != nil {
		if msg, ok := m.(proto.Message); ok && msg != nil {
			rm := msg.ProtoReflect()
			if rm.IsValid() {
				if authField := rm.Descriptor().Fields().ByName("auth"); authField != nil &&
					authField.Kind() == protoreflect.MessageKind && !authField.IsList() && !authField.IsMap() {
					cloned := proto.Clone(msg)
					a.srv.ident.Authenticate(cloned)
					if verified, _, _, err := identity.VerifyAuthenticatedSender(cloned); err != nil || !verified {
						return status.Errorf(codes.Internal, "failed to sign outgoing stream message: %v", err)
					}
					return a.ServerStream.SendMsg(cloned)
				}
			}
		}
	}
	return a.ServerStream.SendMsg(m)
}

func (a *authServerStream) RecvMsg(m any) error {
	if err := a.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if msg, ok := m.(proto.Message); ok {
		if _, err := a.srv.verifyIncomingMessage(a.Context(), a.fullMethod, msg); err != nil {
			return err
		}
	}
	return nil
}

func (s *PaxosServer) streamAuthInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(srv, &authServerStream{
		ServerStream: ss,
		srv:          s,
		fullMethod:   info.FullMethod,
	})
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
		grpc.ChainStreamInterceptor(streamDrain, srv.streamAuthInterceptor),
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
