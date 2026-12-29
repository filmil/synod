// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func setupTestGRPCServer(t *testing.T) (string, *state.Store, *paxos.Acceptor, *paxos.Cell, func()) {
	stateDir, err := os.MkdirTemp("", "synod-grpc-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	store, err := state.NewStore(stateDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		t.Fatalf("failed to initialize agent ID: %v", err)
	}

	ident, _ := store.GetIdentity("")

	acceptor := paxos.NewAcceptor(agentID, ident, store)
	factory := func(agentID, addr string) (paxos.PeerClient, error) {
		return nil, nil
	}
	cell := paxos.NewCell(agentID, store, ident, acceptor, factory, "localhost:50051", "http://localhost:8081")

	cleanup := func() {
		store.Close()
		os.RemoveAll(stateDir)
	}

	return agentID, store, acceptor, cell, cleanup
}

func TestNewPaxosServer(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, _ := store.GetIdentity("")

	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

	if srv == nil {
		t.Fatal("NewPaxosServer returned nil")
	}

	if srv.agentID != agentID {
		t.Errorf("expected agentID %s, got %s", agentID, srv.agentID)
	}

	if srv.ident != ident {
		t.Errorf("expected ident %v, got %v", ident, srv.ident)
	}

	if srv.store != store {
		t.Errorf("expected store %v, got %v", store, srv.store)
	}

	if srv.acceptor != acceptor {
		t.Errorf("expected acceptor %v, got %v", acceptor, srv.acceptor)
	}

	if srv.cell != cell {
		t.Errorf("expected cell %v, got %v", cell, srv.cell)
	}

	if srv.userAPI == nil {
		t.Error("expected userAPI to be initialized, got nil")
	}
}

func TestAuthInterceptor_VerifiesAndSigns(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity failed: %v", err)
	}
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

	req := &paxosv1.GetKVEntryRequest{Key: "/test/key"}
	ident.Authenticate(req)

	verified, err := identity.VerifyAuthenticated(req)
	if err != nil || !verified {
		t.Fatalf("expected request to verify, got verified=%v err=%v", verified, err)
	}

	rawResp, err := srv.authInterceptor(
		context.Background(),
		req,
		&grpc.UnaryServerInfo{FullMethod: "/paxos.v1.PaxosService/GetKVEntry"},
		func(ctx context.Context, r any) (any, error) {
			return srv.GetKVEntry(ctx, r.(*paxosv1.GetKVEntryRequest))
		},
	)
	if err != nil {
		t.Fatalf("authInterceptor failed: %v", err)
	}

	resp := rawResp.(*paxosv1.GetKVEntryResponse)
	if resp.Auth == nil || len(resp.Auth.Signature) == 0 {
		t.Fatal("expected authInterceptor to sign response")
	}
	if ok, err := identity.VerifyAuthenticated(resp); err != nil || !ok {
		t.Fatalf("expected signed response to verify, got ok=%v err=%v", ok, err)
	}
}

type fakeWatchStream struct {
	ctx    context.Context
	events []*paxosv1.WatchEvent
	notify chan struct{}
}

func (f *fakeWatchStream) Send(ev *paxosv1.WatchEvent) error {
	f.events = append(f.events, ev)
	select {
	case f.notify <- struct{}{}:
	default:
	}
	return nil
}
func (f *fakeWatchStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeWatchStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeWatchStream) SetTrailer(metadata.MD)       {}
func (f *fakeWatchStream) Context() context.Context     { return f.ctx }
func (f *fakeWatchStream) SendMsg(any) error            { return nil }
func (f *fakeWatchStream) RecvMsg(any) error            { return nil }

func TestWatchStreamsInitialAndLiveUpdates(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, _ := store.GetIdentity("")
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

	if err := store.CommitKV("/tns/c1/u/j/0", []byte("10.0.0.1:1000"), "data", 1); err != nil {
		t.Fatalf("CommitKV failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := &fakeWatchStream{ctx: ctx, notify: make(chan struct{}, 4)}
	done := make(chan error, 1)
	go func() {
		done <- srv.Watch(&paxosv1.WatchRequest{Prefix: "/tns/", SinceVersion: 0}, stream)
	}()

	<-stream.notify
	if err := store.CommitKV("/tns/c1/u/j/1", []byte("10.0.0.2:1001"), "data", 1); err != nil {
		t.Fatalf("CommitKV live failed: %v", err)
	}
	<-stream.notify
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Watch returned error: %v", err)
	}
	if len(stream.events) != 2 {
		t.Fatalf("expected 2 watch events, got %d", len(stream.events))
	}
	if stream.events[0].Key != "/tns/c1/u/j/0" || stream.events[1].Key != "/tns/c1/u/j/1" {
		t.Fatalf("unexpected event keys: %+v", stream.events)
	}
}

func TestWatch_ReplaysTombstonesAndSuppressesOldVersions(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, _ := store.GetIdentity("")
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

	if err := store.CommitKV("/w/keep", []byte("v1"), "data", 1); err != nil {
		t.Fatalf("CommitKV keep: %v", err)
	}
	if err := store.CommitKV("/w/gone", []byte("v1"), "data", 1); err != nil {
		t.Fatalf("CommitKV gone v1: %v", err)
	}
	if err := store.CommitKV("/w/gone", nil, "data", 2); err != nil {
		t.Fatalf("CommitKV gone tombstone v2: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := &fakeWatchStream{ctx: ctx, notify: make(chan struct{}, 4)}
	done := make(chan error, 1)
	go func() {
		done <- srv.Watch(&paxosv1.WatchRequest{Prefix: "/w/", SinceVersion: 1}, stream)
	}()

	<-stream.notify
	// Emit a newer update on /w/keep and a brand-new key at Version 1 (<= SinceVersion 1).
	if err := store.CommitKV("/w/keep", []byte("v2"), "data", 2); err != nil {
		t.Fatalf("CommitKV keep v2: %v", err)
	}
	<-stream.notify
	if err := store.CommitKV("/w/new", []byte("fresh"), "data", 1); err != nil {
		t.Fatalf("CommitKV new v1: %v", err)
	}
	<-stream.notify
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Watch returned error: %v", err)
	}
	if len(stream.events) != 3 {
		t.Fatalf("expected 3 events (tombstone + live v2 + live new v1), got %d: %+v", len(stream.events), stream.events)
	}
	if stream.events[0].Key != "/w/gone" || stream.events[0].Version != 2 || !stream.events[0].Deleted {
		t.Fatalf("expected deletion tombstone for /w/gone@2, got %+v", stream.events[0])
	}
	if stream.events[1].Key != "/w/keep" || stream.events[1].Version != 2 || stream.events[1].Deleted {
		t.Fatalf("expected live update /w/keep@2, got %+v", stream.events[1])
	}
	if stream.events[2].Key != "/w/new" || stream.events[2].Version != 1 || stream.events[2].Deleted {
		t.Fatalf("expected brand-new live key /w/new@1, got %+v", stream.events[2])
	}

	// Fresh Watch(SinceVersion=0) must NOT replay historical deletion tombstones.
	ctx0, cancel0 := context.WithCancel(context.Background())
	stream0 := &fakeWatchStream{ctx: ctx0, notify: make(chan struct{}, 4)}
	done0 := make(chan error, 1)
	go func() {
		done0 <- srv.Watch(&paxosv1.WatchRequest{Prefix: "/w/", SinceVersion: 0}, stream0)
	}()
	<-stream0.notify
	<-stream0.notify
	cancel0()
	if err := <-done0; err != nil {
		t.Fatalf("Watch(SinceVersion=0) returned error: %v", err)
	}
	for _, ev := range stream0.events {
		if ev.Deleted {
			t.Fatalf("fresh Watch(SinceVersion=0) unexpectedly replayed historical tombstone: %+v", ev)
		}
	}

	// Pre-canceled Watch context returns nil immediately.
	canceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if err := srv.Watch(&paxosv1.WatchRequest{Prefix: "/w/", SinceVersion: 0}, &fakeWatchStream{ctx: canceled, notify: make(chan struct{}, 1)}); err != nil {
		t.Fatalf("expected pre-canceled Watch to return nil, got %v", err)
	}
}

func TestRunGRPCServerWithTLS13MTLS(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	if err := store.CommitKV("/tls/check", []byte("ok"), "data", 1); err != nil {
		t.Fatalf("CommitKV failed: %v", err)
	}

	// Mint an ephemeral self-signed CA and leaf cert for 127.0.0.1.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "synod-test"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	tlsCert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}

	srvTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{tlsCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	}
	cliTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{tlsCert},
		RootCAs:      pool,
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	ident, _ := store.GetIdentity("")
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go RunGRPCServerWithOptions(ctx, lis, srv, grpc.Creds(credentials.NewTLS(srvTLS)))

	pc, err := NewPaxosClientWithTLS("peer", lis.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("NewPaxosClientWithTLS: %v", err)
	}
	defer pc.Close()

	rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rpcCancel()
	resp, err := pc.GetKVEntry(rpcCtx, &paxosv1.GetKVEntryRequest{Key: "/tls/check"})
	if err != nil {
		t.Fatalf("TLS 1.3 mTLS GetKVEntry failed: %v", err)
	}
	if string(resp.GetValue()) != "ok" {
		t.Fatalf("unexpected value %q, want ok", string(resp.GetValue()))
	}
}

func TestNewPaxosClient_BoundedReconnectBackoff(t *testing.T) {
	cp := defaultConnectParams()
	if cp.Backoff.BaseDelay != 100*time.Millisecond || cp.Backoff.MaxDelay != 2*time.Second || cp.MinConnectTimeout != 20*time.Second {
		t.Fatalf("unexpected defaultConnectParams: %+v", cp)
	}

	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	srvLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen backend: %v", err)
	}
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)
	ctx, cancel := context.WithCancel(context.Background())
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- RunGRPCServer(ctx, srvLis, srv)
	}()
	defer func() {
		cancel()
		if err := <-srvErr; err != nil && !strings.Contains(err.Error(), "closed network connection") {
			t.Errorf("unexpected gRPC server exit error: %v", err)
		}
	}()

	// Use a live toggleable TCP relay so the test port is never released (no TOCTOU race).
	var down atomic.Bool
	down.Store(true)
	proxyLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	defer proxyLis.Close()
	go func() {
		for {
			c, err := proxyLis.Accept()
			if err != nil {
				return
			}
			if down.Load() {
				_ = c.Close()
				continue
			}
			go func(client net.Conn) {
				defer client.Close()
				up, err := net.DialTimeout("tcp", srvLis.Addr().String(), time.Second)
				if err != nil {
					return
				}
				defer up.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, client); done <- struct{}{} }()
				go func() { _, _ = io.Copy(client, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	pc, err := NewPaxosClient("peer", proxyLis.Addr().String())
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pc.Close()

	// Keep the outage active across multiple real subchannel reconnect attempts so
	// grpc-go's default backoff (1s, 1.6s, 2.56s, ...) would exceed the recovery window.
	outageEnd := time.Now().Add(4 * time.Second)
	sawFailure := false
	for time.Now().Before(outageEnd) {
		rCtx, rCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		if _, err := pc.Ping(rCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "fail"}); err != nil {
			sawFailure = true
		}
		rCancel()
		time.Sleep(150 * time.Millisecond)
	}
	if !sawFailure {
		t.Fatalf("expected Ping RPCs to fail while relay was closed")
	}

	down.Store(false)

	// With MaxDelay=2s (up to 2.4s with Jitter=0.2), recovery completes within 3.5s.
	deadline := time.Now().Add(3500 * time.Millisecond)
	var lastErr error
	for time.Now().Before(deadline) {
		rCtx, rCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		resp, err := pc.Ping(rCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "recover"})
		rCancel()
		if err == nil && resp.GetAgentId() == agentID {
			return
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("PaxosClient failed to reconnect within 3.5s after 4s outage (last err: %v)", lastErr)
}

func TestRunGRPCServer_DrainsInFlightHandlerBeforeReturn(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}

	started := make(chan struct{})
	var finished atomic.Bool
	acceptor.SetValidator(func(ctx context.Context, req *paxosv1.AcceptRequest) error {
		close(started)
		time.Sleep(150 * time.Millisecond)
		finished.Store(true)
		return nil
	})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)
	ctx, cancel := context.WithCancel(context.Background())
	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- RunGRPCServer(ctx, lis, srv)
	}()

	pc, err := NewPaxosClient("peer", lis.Addr().String())
	if err != nil {
		cancel()
		<-srvErrCh
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer pc.Close()

	rpcErrCh := make(chan error, 1)
	go func() {
		req := &paxosv1.AcceptRequest{
			AgentId:    agentID,
			Key:        "/drain/test@1",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: agentID},
			Value:      []byte("v"),
			Nonce:      "drain-1",
		}
		ident.Authenticate(req)
		_, err := pc.Accept(context.Background(), req)
		rpcErrCh <- err
	}()

	select {
	case <-started:
	case err := <-rpcErrCh:
		cancel()
		<-srvErrCh
		t.Fatalf("Accept exited before entering validator: %v", err)
	}
	cancel()
	if err := <-srvErrCh; err != nil {
		t.Fatalf("RunGRPCServer returned unexpected error on shutdown: %v", err)
	}
	if !finished.Load() {
		t.Fatalf("RunGRPCServer returned before in-flight RPC handler completed")
	}
	<-rpcErrCh
}

func TestRunGRPCServer_ListenerCloseDrainsCleanly(t *testing.T) {
	agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
	defer cleanup()

	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := NewPaxosServer(agentID, ident, store, acceptor, cell)
	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- RunGRPCServer(context.Background(), lis, srv)
	}()
	_ = lis.Close()
	select {
	case err := <-srvErrCh:
		if err != nil && !strings.Contains(err.Error(), "closed network connection") {
			t.Fatalf("RunGRPCServer returned unexpected error after listener close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("RunGRPCServer did not exit promptly after listener closed")
	}
}
