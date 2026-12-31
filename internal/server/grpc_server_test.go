// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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
		return nil, errors.New("no peer factory in unit test")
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

type blockingWatchStream struct {
	fakeWatchStream
	mu           sync.Mutex
	blockOnKey   string
	firstEntered chan struct{}
	release      chan struct{}
	firstDone    atomic.Bool
}

func (b *blockingWatchStream) Send(ev *paxosv1.WatchEvent) error {
	if (b.blockOnKey == "" || ev.Key == b.blockOnKey) && b.firstDone.CompareAndSwap(false, true) {
		close(b.firstEntered)
		<-b.release
	}
	b.mu.Lock()
	b.events = append(b.events, ev)
	b.mu.Unlock()
	select {
	case b.notify <- struct{}{}:
	default:
	}
	return nil
}

func (b *blockingWatchStream) snapshotEvents() []*paxosv1.WatchEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*paxosv1.WatchEvent, len(b.events))
	copy(out, b.events)
	return out
}

func formatOVKey(prefix string, i int) string {
	return prefix + string([]byte{byte('0' + i/100), byte('0' + (i/10)%10), byte('0' + i%10)})
}

func assertWatchMirrorExact(t *testing.T, events []*paxosv1.WatchEvent, forbiddenKey string, want map[string]string) bool {
	t.Helper()
	got := make(map[string]string)
	versions := make(map[string]uint64)
	for _, ev := range events {
		if forbiddenKey != "" && ev.Key == forbiddenKey {
			t.Fatalf("Watch unexpectedly emitted forbidden key %s: %+v", forbiddenKey, ev)
		}
		if prev, seen := versions[ev.Key]; seen && ev.Version <= prev {
			t.Fatalf("Watch emitted duplicate or regressed version for %s: got %d after %d", ev.Key, ev.Version, prev)
		}
		versions[ev.Key] = ev.Version
		if ev.Deleted {
			delete(got, ev.Key)
		} else {
			got[ev.Key] = string(ev.Value)
		}
	}
	if len(got) != len(want) {
		return false
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			return false
		}
	}
	return true
}

func TestWatch_RecoversFromSubscriberOverflow(t *testing.T) {
	t.Run("PostSnapshotAndSteadyStateResyncSinceZero", func(t *testing.T) {
		agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
		defer cleanup()

		ident, _ := store.GetIdentity("")
		srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

		// Pre-Watch historical tombstone must stay suppressed on SinceVersion=0.
		if err := store.CommitKV("/ov/hist-del", []byte("old"), "data", 1); err != nil {
			t.Fatalf("CommitKV hist-del v1: %v", err)
		}
		if err := store.CommitKV("/ov/hist-del", nil, "data", 2); err != nil {
			t.Fatalf("CommitKV hist-del v2: %v", err)
		}
		if err := store.CommitKV("/ov/k000", []byte("init"), "data", 1); err != nil {
			t.Fatalf("CommitKV k000: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		stream := &blockingWatchStream{
			fakeWatchStream: fakeWatchStream{ctx: ctx, notify: make(chan struct{}, 1024)},
			blockOnKey:      "/ov/k000",
			firstEntered:    make(chan struct{}),
			release:         make(chan struct{}),
		}
		var relOnce sync.Once
		release := func() { relOnce.Do(func() { close(stream.release) }) }
		defer release()
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- srv.Watch(&paxosv1.WatchRequest{Prefix: "/ov/", SinceVersion: 0}, stream)
		}()

		select {
		case <-stream.firstEntered:
		case err := <-done:
			t.Fatalf("Watch exited before first Send: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for first Watch Send")
		}

		// Burst 300 creates (>256 buffer) while initial snapshot Send blocks.
		want := map[string]string{"/ov/k000": "init"}
		for i := 1; i <= 300; i++ {
			k := formatOVKey("/ov/k", i)
			if err := store.CommitKV(k, []byte("live"), "data", 1); err != nil {
				t.Fatalf("CommitKV live %d: %v", i, err)
			}
			want[k] = "live"
		}
		// Delete k000 (which was sent live during snapshot) and k001..k015.
		for i := 1; i <= 15; i++ {
			k := formatOVKey("/ov/k", i)
			if err := store.CommitKV(k, nil, "data", 2); err != nil {
				t.Fatalf("CommitKV delete %d: %v", i, err)
			}
			delete(want, k)
		}
		release()

		waitExact := func() {
			t.Helper()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if assertWatchMirrorExact(t, stream.snapshotEvents(), "/ov/hist-del", want) {
					return
				}
				select {
				case err := <-done:
					t.Fatalf("Watch exited prematurely: %v", err)
				default:
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatalf("Watch mirror failed to converge to exact %d-key map after overflow", len(want))
		}
		waitExact()

		// Trigger a second steady-state overflow burst in the main select loop
		// (including deleting /ov/k000 which was previously sent live).
		if err := store.CommitKV("/ov/k000", nil, "data", 2); err != nil {
			t.Fatalf("CommitKV delete k000: %v", err)
		}
		delete(want, "/ov/k000")
		for i := 1; i <= 300; i++ {
			k := formatOVKey("/ov/s", i)
			if err := store.CommitKV(k, []byte("steady"), "data", 1); err != nil {
				t.Fatalf("CommitKV steady %d: %v", i, err)
			}
			want[k] = "steady"
		}
		waitExact()

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Watch returned error: %v", err)
		}
	})

	t.Run("SinceVersionPositiveDeliversNewTombstonesAcrossOverflow", func(t *testing.T) {
		agentID, store, acceptor, cell, cleanup := setupTestGRPCServer(t)
		defer cleanup()

		ident, _ := store.GetIdentity("")
		srv := NewPaxosServer(agentID, ident, store, acceptor, cell)

		// Old tombstone at version 1 (<= SinceVersion 1) must stay suppressed.
		if err := store.CommitKV("/ovs/old-del", nil, "data", 1); err != nil {
			t.Fatalf("CommitKV old-del: %v", err)
		}
		if err := store.CommitKV("/ovs/live", []byte("v2"), "data", 2); err != nil {
			t.Fatalf("CommitKV live v2: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		stream := &blockingWatchStream{
			fakeWatchStream: fakeWatchStream{ctx: ctx, notify: make(chan struct{}, 1024)},
			blockOnKey:      "/ovs/live",
			firstEntered:    make(chan struct{}),
			release:         make(chan struct{}),
		}
		var relOnce sync.Once
		release := func() { relOnce.Do(func() { close(stream.release) }) }
		defer release()
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- srv.Watch(&paxosv1.WatchRequest{Prefix: "/ovs/", SinceVersion: 1}, stream)
		}()

		select {
		case <-stream.firstEntered:
		case err := <-done:
			t.Fatalf("Watch exited before first Send: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for first Watch Send")
		}

		want := map[string]string{"/ovs/live": "v2"}
		for i := 1; i <= 290; i++ {
			k := formatOVKey("/ovs/k", i)
			if err := store.CommitKV(k, []byte("v1"), "data", 1); err != nil {
				t.Fatalf("CommitKV %d: %v", i, err)
			}
			want[k] = "v1"
		}
		// Delete /ovs/k001..k005 at version 2 (> SinceVersion 1); tombstones must be delivered.
		for i := 1; i <= 5; i++ {
			k := formatOVKey("/ovs/k", i)
			if err := store.CommitKV(k, nil, "data", 2); err != nil {
				t.Fatalf("CommitKV delete %d: %v", i, err)
			}
			delete(want, k)
		}
		release()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			events := stream.snapshotEvents()
			if assertWatchMirrorExact(t, events, "/ovs/old-del", want) {
				seenTombstones := 0
				for _, ev := range events {
					if ev.Deleted && strings.HasPrefix(ev.Key, "/ovs/k00") {
						seenTombstones++
					}
				}
				if seenTombstones == 5 {
					cancel()
					if err := <-done; err != nil {
						t.Fatalf("Watch returned error: %v", err)
					}
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		t.Fatalf("SinceVersion=1 Watch failed to converge with 5 tombstones after overflow")
	})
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

	pc, err := NewPaxosClientWithTLS(agentID, lis.Addr().String(), cliTLS)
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

	pc, err := NewPaxosClient(agentID, proxyLis.Addr().String())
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

	pc, err := NewPaxosClient(agentID, lis.Addr().String())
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

func TestPaxosServer_AuthEnforcementAndClientVerification(t *testing.T) {
	type authEnv struct {
		agentID  string
		ident    *identity.Identity
		store    *state.Store
		acceptor *paxos.Acceptor
		cell     *paxos.Cell
		srv      *PaxosServer
		addr     string
		conn     *grpc.ClientConn
		uCli     paxosv1.UserServiceClient
		pCli     paxosv1.PaxosServiceClient
	}
	newEnv := func(t *testing.T, withIdent bool, peerFactory paxos.PeerFactory) *authEnv {
		t.Helper()
		dir := t.TempDir()
		store, err := state.NewStore(dir)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		agentID, _, err := store.InitializeAgentID("")
		if err != nil {
			store.Close()
			t.Fatalf("InitializeAgentID: %v", err)
		}
		var ident *identity.Identity
		if withIdent {
			ident, err = store.GetIdentity("")
			if err != nil {
				store.Close()
				t.Fatalf("GetIdentity: %v", err)
			}
		}
		if peerFactory == nil {
			peerFactory = func(id, addr string) (paxos.PeerClient, error) {
				return nil, errors.New("no peer factory in unit test")
			}
		}
		acc := paxos.NewAcceptor(agentID, ident, store)
		cell := paxos.NewCell(agentID, store, ident, acc, peerFactory, "127.0.0.1:0", "http://127.0.0.1:0")
		srv := NewPaxosServer(agentID, ident, store, acc, cell)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			store.Close()
			t.Fatalf("listen: %v", err)
		}
		runCtx, runCancel := context.WithCancel(context.Background())
		srvErrCh := make(chan error, 1)
		go func() {
			srvErrCh <- RunGRPCServer(runCtx, lis, srv)
		}()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			runCancel()
			_ = lis.Close()
			<-srvErrCh
			store.Close()
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			_ = conn.Close()
			runCancel()
			_ = lis.Close()
			<-srvErrCh
			_ = store.Close()
		})
		return &authEnv{
			agentID:  agentID,
			ident:    ident,
			store:    store,
			acceptor: acc,
			cell:     cell,
			srv:      srv,
			addr:     lis.Addr().String(),
			conn:     conn,
			uCli:     paxosv1.NewUserServiceClient(conn),
			pCli:     paxosv1.NewPaxosServiceClient(conn),
		}
	}
	mustGen := func(t *testing.T, cn string) *identity.Identity {
		t.Helper()
		id, err := identity.Generate(cn)
		if err != nil {
			t.Fatalf("identity.Generate(%s): %v", cn, err)
		}
		return id
	}
	mustAltCert := func(t *testing.T, base *identity.Identity, serial int64) *identity.Identity {
		t.Helper()
		priv := base.PrivateKey.(*ecdsa.PrivateKey)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "alt-cert"},
			NotBefore:    time.Now().Add(-time.Minute),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
		if err != nil {
			t.Fatalf("CreateCertificate: %v", err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("ParseCertificate: %v", err)
		}
		return &identity.Identity{Certificate: cert, PrivateKey: priv}
	}

	t.Run("TamperedUnsignedSpoofedAndNonMemberConsensus", func(t *testing.T) {
		env := newEnv(t, true, nil)
		peer := mustGen(t, "peer-1")
		rogue := mustGen(t, "rogue")
		if err := env.store.AddMember(peer.AgentID(), state.PeerInfo{
			ShortName:   "peer-1",
			GRPCAddr:    "127.0.0.1:59991",
			Certificate: peer.Certificate.Raw,
		}); err != nil {
			t.Fatalf("AddMember: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		tampered := &paxosv1.CompareAndWriteRequest{Key: "/auth/t", NewValue: []byte("good")}
		peer.Authenticate(tampered)
		tampered.NewValue = []byte("evil")
		if _, err := env.uCli.CompareAndWrite(ctx, tampered); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("tampered CompareAndWrite code = %v, want Unauthenticated", status.Code(err))
		}

		if _, err := env.pCli.Prepare(ctx, &paxosv1.PrepareRequest{
			AgentId: peer.AgentID(), Key: "/auth/u@1",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()},
		}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unsigned Prepare code = %v, want Unauthenticated", status.Code(err))
		}
		if _, err := env.pCli.Accept(ctx, &paxosv1.AcceptRequest{
			AgentId: peer.AgentID(), Key: "/auth/u@1",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}, Value: []byte("v"),
		}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unsigned Accept code = %v, want Unauthenticated", status.Code(err))
		}

		emptyPrep := &paxosv1.PrepareRequest{Key: "/auth/ep@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}}
		peer.Authenticate(emptyPrep)
		if _, err := env.pCli.Prepare(ctx, emptyPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("empty AgentId Prepare code = %v, want Unauthenticated", status.Code(err))
		}
		nilPropPrep := &paxosv1.PrepareRequest{AgentId: peer.AgentID(), Key: "/auth/np@1"}
		peer.Authenticate(nilPropPrep)
		if _, err := env.pCli.Prepare(ctx, nilPropPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("nil ProposalId Prepare code = %v, want Unauthenticated", status.Code(err))
		}
		mismatchPropPrep := &paxosv1.PrepareRequest{AgentId: peer.AgentID(), Key: "/auth/mp@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: rogue.AgentID()}}
		peer.Authenticate(mismatchPropPrep)
		if _, err := env.pCli.Prepare(ctx, mismatchPropPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("mismatched ProposalId.AgentId Prepare code = %v, want Unauthenticated", status.Code(err))
		}
		spoofedPrep := &paxosv1.PrepareRequest{AgentId: peer.AgentID(), Key: "/auth/sp@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}}
		rogue.Authenticate(spoofedPrep)
		if _, err := env.pCli.Prepare(ctx, spoofedPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("spoofed Prepare code = %v, want Unauthenticated", status.Code(err))
		}

		emptyAcc := &paxosv1.AcceptRequest{Key: "/auth/e@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}, Value: []byte("v")}
		peer.Authenticate(emptyAcc)
		if _, err := env.pCli.Accept(ctx, emptyAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("empty AgentId Accept code = %v, want Unauthenticated", status.Code(err))
		}
		nilPropAcc := &paxosv1.AcceptRequest{AgentId: peer.AgentID(), Key: "/auth/na@1", Value: []byte("v")}
		peer.Authenticate(nilPropAcc)
		if _, err := env.pCli.Accept(ctx, nilPropAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("nil ProposalId Accept code = %v, want Unauthenticated", status.Code(err))
		}
		mismatchPropAcc := &paxosv1.AcceptRequest{AgentId: peer.AgentID(), Key: "/auth/m@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: rogue.AgentID()}, Value: []byte("v")}
		peer.Authenticate(mismatchPropAcc)
		if _, err := env.pCli.Accept(ctx, mismatchPropAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("mismatched ProposalId.AgentId Accept code = %v, want Unauthenticated", status.Code(err))
		}
		spoofedAcc := &paxosv1.AcceptRequest{AgentId: peer.AgentID(), Key: "/auth/s@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}, Value: []byte("v")}
		rogue.Authenticate(spoofedAcc)
		if _, err := env.pCli.Accept(ctx, spoofedAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("spoofed Accept code = %v, want Unauthenticated", status.Code(err))
		}

		nmPrep := &paxosv1.PrepareRequest{AgentId: rogue.AgentID(), Key: "/auth/nm@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: rogue.AgentID()}}
		rogue.Authenticate(nmPrep)
		if _, err := env.pCli.Prepare(ctx, nmPrep); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("non-member Prepare code = %v, want PermissionDenied", status.Code(err))
		}
		nmAcc := &paxosv1.AcceptRequest{AgentId: rogue.AgentID(), Key: "/auth/nm@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: rogue.AgentID()}, Value: []byte("evil")}
		rogue.Authenticate(nmAcc)
		if _, err := env.pCli.Accept(ctx, nmAcc); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("non-member Accept code = %v, want PermissionDenied", status.Code(err))
		}
	})

	t.Run("CertificatePinningLocalPEMAndWatchStream", func(t *testing.T) {
		env := newEnv(t, true, nil)
		peerPEM := mustGen(t, "peer-pem")
		if err := env.store.AddMember(peerPEM.AgentID(), state.PeerInfo{
			ShortName:   "peer-pem",
			GRPCAddr:    "127.0.0.1:59991",
			Certificate: identity.MarshalCertificate(peerPEM.Certificate),
		}); err != nil {
			t.Fatalf("AddMember PEM peer: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Valid DER request matches PEM-stored known certificate.
		okPing := &paxosv1.PingRequest{AgentId: peerPEM.AgentID(), Nonce: "ok"}
		peerPEM.Authenticate(okPing)
		if _, err := env.pCli.Ping(ctx, okPing); err != nil {
			t.Fatalf("matching DER Ping against PEM-pinned member failed: %v", err)
		}

		// Alternate cert with same key fails PermissionDenied on Ping and Watch.
		altPeer := mustAltCert(t, peerPEM, 1001)
		badPing := &paxosv1.PingRequest{AgentId: peerPEM.AgentID(), Nonce: "bad"}
		altPeer.Authenticate(badPing)
		if _, err := env.pCli.Ping(ctx, badPing); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("PEM cert mismatch Ping code = %v, want PermissionDenied", status.Code(err))
		}
		badWatch := &paxosv1.WatchRequest{Prefix: "/ok/"}
		altPeer.Authenticate(badWatch)
		ws, err := env.uCli.Watch(ctx, badWatch)
		if err == nil {
			_, err = ws.Recv()
		}
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("cert mismatch Watch code = %v, want PermissionDenied", status.Code(err))
		}

		// Local-member certificate mismatch (signerID == s.agentID) fails PermissionDenied.
		altLocal := mustAltCert(t, env.ident, 1002)
		badLocal := &paxosv1.PingRequest{AgentId: env.agentID, Nonce: "local"}
		altLocal.Authenticate(badLocal)
		if _, err := env.pCli.Ping(ctx, badLocal); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("local cert mismatch Ping code = %v, want PermissionDenied", status.Code(err))
		}

		// Tampered Watch stream fails Unauthenticated on Recv.
		tamperedWatch := &paxosv1.WatchRequest{Prefix: "/ok/"}
		peerPEM.Authenticate(tamperedWatch)
		tamperedWatch.Prefix = "/tampered/"
		tws, err := env.uCli.Watch(ctx, tamperedWatch)
		if err == nil {
			_, err = tws.Recv()
		}
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("tampered Watch stream code = %v, want Unauthenticated", status.Code(err))
		}
	})

	t.Run("SyncPingAndGetPeerEndpointsAuth", func(t *testing.T) {
		env := newEnv(t, true, nil)
		peer := mustGen(t, "peer-ep")
		rogue := mustGen(t, "rogue-ep")
		if err := env.store.AddMember(peer.AgentID(), state.PeerInfo{
			ShortName:   "peer-ep",
			GRPCAddr:    "127.0.0.1:59991",
			Certificate: peer.Certificate.Raw,
		}); err != nil {
			t.Fatalf("AddMember: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		if _, err := env.pCli.Sync(ctx, &paxosv1.SyncRequest{AgentId: peer.AgentID(), HostPort: "127.0.0.1:60001"}); err != nil {
			t.Fatalf("unsigned Sync failed: %v", err)
		}
		if _, err := env.pCli.Ping(ctx, &paxosv1.PingRequest{AgentId: peer.AgentID(), HostPort: "127.0.0.1:60002", Nonce: "u"}); err != nil {
			t.Fatalf("unsigned Ping failed: %v", err)
		}
		if m, err := env.store.GetMembers(); err != nil || m[peer.AgentID()].GRPCAddr != "127.0.0.1:59991" {
			t.Fatalf("unsigned Sync/Ping updated peer endpoint: %+v err=%v", m[peer.AgentID()], err)
		}

		// Direct handler call with non-member signed Ping must not update endpoint.
		nmPing := &paxosv1.PingRequest{AgentId: rogue.AgentID(), HostPort: "127.0.0.1:60009", Nonce: "nm"}
		rogue.Authenticate(nmPing)
		if env.srv.verifiedEndpointSender(context.Background(), nmPing, nmPing.GetAgentId()) {
			t.Fatalf("verifiedEndpointSender allowed non-member signer")
		}

		emptySync := &paxosv1.SyncRequest{HostPort: "127.0.0.1:60003"}
		peer.Authenticate(emptySync)
		if _, err := env.pCli.Sync(ctx, emptySync); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("signed empty AgentId Sync code = %v, want Unauthenticated", status.Code(err))
		}
		emptyPing := &paxosv1.PingRequest{HostPort: "127.0.0.1:60004", Nonce: "e"}
		peer.Authenticate(emptyPing)
		if _, err := env.pCli.Ping(ctx, emptyPing); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("signed empty AgentId Ping code = %v, want Unauthenticated", status.Code(err))
		}
		emptyEP := &paxosv1.GetPeerEndpointsRequest{}
		peer.Authenticate(emptyEP)
		if _, err := env.pCli.GetPeerEndpoints(ctx, emptyEP); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("signed empty AgentId GetPeerEndpoints code = %v, want Unauthenticated", status.Code(err))
		}
		spoofEP := &paxosv1.GetPeerEndpointsRequest{AgentId: peer.AgentID()}
		rogue.Authenticate(spoofEP)
		if _, err := env.pCli.GetPeerEndpoints(ctx, spoofEP); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("spoofed GetPeerEndpoints code = %v, want Unauthenticated", status.Code(err))
		}
	})

	t.Run("JoinClusterEnforcementAndCanonicalDER", func(t *testing.T) {
		env := newEnv(t, true, nil)
		joiner := mustGen(t, "pem-joiner")
		rogue := mustGen(t, "rogue-joiner")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Unsigned JoinCluster rejected when s.ident != nil.
		if _, err := env.pCli.JoinCluster(ctx, &paxosv1.JoinClusterRequest{
			AgentId: joiner.AgentID(), HostPort: "127.0.0.1:59992", ShortName: "j",
		}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unsigned JoinCluster code = %v, want Unauthenticated", status.Code(err))
		}

		tamperedJoin := &paxosv1.JoinClusterRequest{AgentId: joiner.AgentID(), HostPort: "127.0.0.1:59992", ShortName: "j"}
		joiner.Authenticate(tamperedJoin)
		tamperedJoin.HostPort = "127.0.0.1:65000"
		if _, err := env.pCli.JoinCluster(ctx, tamperedJoin); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("tampered JoinCluster code = %v, want Unauthenticated", status.Code(err))
		}

		spoofJoin := &paxosv1.JoinClusterRequest{AgentId: joiner.AgentID(), HostPort: "127.0.0.1:59992", ShortName: "j"}
		rogue.Authenticate(spoofJoin)
		if _, err := env.pCli.JoinCluster(ctx, spoofJoin); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("spoofed JoinCluster code = %v, want Unauthenticated", status.Code(err))
		}

		emptyJoin := &paxosv1.JoinClusterRequest{HostPort: "127.0.0.1:59993", ShortName: "e"}
		joiner.Authenticate(emptyJoin)
		if _, err := env.pCli.JoinCluster(ctx, emptyJoin); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("empty AgentId JoinCluster code = %v, want Unauthenticated", status.Code(err))
		}

		// Valid PEM-authenticated JoinCluster stores canonical DER bytes.
		pemJoin := &paxosv1.JoinClusterRequest{AgentId: joiner.AgentID(), HostPort: "127.0.0.1:59994", ShortName: "pem-joiner"}
		joiner.Authenticate(pemJoin)
		pemJoin.Auth.Certificate = identity.MarshalCertificate(joiner.Certificate)
		if jResp, err := env.pCli.JoinCluster(ctx, pemJoin); err != nil || !jResp.GetSuccess() {
			t.Fatalf("PEM JoinCluster failed: resp=%+v err=%v", jResp, err)
		}
		if m, err := env.store.GetMembers(); err != nil || !bytes.Equal(m[joiner.AgentID()].Certificate, joiner.Certificate.Raw) {
			t.Fatalf("PEM JoinCluster did not store canonical DER cert (err=%v)", err)
		}

		// Subsequent cert-mismatch JoinCluster for the pinned member is rejected.
		altJoiner := mustAltCert(t, joiner, 2001)
		badJoin := &paxosv1.JoinClusterRequest{AgentId: joiner.AgentID(), HostPort: "127.0.0.1:59995", ShortName: "pem-joiner"}
		altJoiner.Authenticate(badJoin)
		if _, err := env.pCli.JoinCluster(ctx, badJoin); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("cert mismatch JoinCluster code = %v, want PermissionDenied", status.Code(err))
		}
	})

	t.Run("MaybeSyncMembersAllowsNewlyJoinedPeer", func(t *testing.T) {
		seed := newEnv(t, true, nil)
		newPeer := mustGen(t, "late-joiner")
		lateEnv := newEnv(t, true, func(id, addr string) (paxos.PeerClient, error) {
			return NewPaxosClient(id, addr)
		})
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Seed has committed /_internal/peers v1 containing {seed, lateEnv, newPeer};
		// lateEnv starts knowing only {seed, lateEnv} and must sync on Prepare.
		seedInfo := state.PeerInfo{ShortName: "seed", GRPCAddr: seed.addr, Certificate: seed.ident.Certificate.Raw}
		lateInfo := state.PeerInfo{ShortName: "late", GRPCAddr: lateEnv.addr, Certificate: lateEnv.ident.Certificate.Raw}
		newInfo := state.PeerInfo{ShortName: "new", GRPCAddr: "127.0.0.1:59996", Certificate: newPeer.Certificate.Raw}
		allRaw, err := json.Marshal(map[string]state.PeerInfo{
			seed.agentID:      seedInfo,
			lateEnv.agentID:   lateInfo,
			newPeer.AgentID(): newInfo,
		})
		if err != nil {
			t.Fatalf("marshal all peers: %v", err)
		}
		if err := seed.store.CommitKV(constants.PeersKey, allRaw, "membership", 1); err != nil {
			t.Fatalf("seed CommitKV peers: %v", err)
		}
		// Match lateEnv's advertised self address to lateInfo so seed.Sync does
		// not block inside UpdatePeerEndpoint trying to propose an endpoint move.
		lateEnv.cell.SetSelfAddress(lateInfo.GRPCAddr, lateInfo.HTTPURL)
		if err := lateEnv.store.AddMember(seed.agentID, seedInfo); err != nil {
			t.Fatalf("lateEnv AddMember seed: %v", err)
		}
		if err := lateEnv.store.AddMember(lateEnv.agentID, lateInfo); err != nil {
			t.Fatalf("lateEnv AddMember self: %v", err)
		}
		prep := &paxosv1.PrepareRequest{
			AgentId:    newPeer.AgentID(),
			Key:        "/auth/sync-member@1",
			ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: newPeer.AgentID()},
		}
		newPeer.Authenticate(prep)
		if resp, err := lateEnv.pCli.Prepare(ctx, prep); err != nil || !resp.GetPromised() {
			t.Fatalf("expected maybeSyncMembers to admit newly joined peer Prepare, got resp=%+v err=%v", resp, err)
		}
	})

	t.Run("PaxosClientPinningBootstrapTamperedAndBareServer", func(t *testing.T) {
		env := newEnv(t, true, nil)
		peer := mustGen(t, "peer-cli")
		rogue := mustGen(t, "rogue-cli")
		if err := env.store.AddMember(peer.AgentID(), state.PeerInfo{
			ShortName: "peer-cli", GRPCAddr: "127.0.0.1:59991", Certificate: peer.Certificate.Raw,
		}); err != nil {
			t.Fatalf("AddMember: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		goodCli, err := NewPaxosClient(env.agentID, env.addr)
		if err != nil {
			t.Fatalf("NewPaxosClient good: %v", err)
		}
		defer goodCli.Close()

		validPrep := &paxosv1.PrepareRequest{AgentId: peer.AgentID(), Key: "/auth/cli@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}}
		peer.Authenticate(validPrep)
		if pResp, err := goodCli.Prepare(ctx, validPrep); err != nil || !pResp.GetPromised() {
			t.Fatalf("valid Prepare failed: resp=%+v err=%v", pResp, err)
		}
		validAcc := &paxosv1.AcceptRequest{AgentId: peer.AgentID(), Key: "/auth/cli@1", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}, Value: []byte("v")}
		peer.Authenticate(validAcc)
		if aResp, err := goodCli.Accept(ctx, validAcc); err != nil || !aResp.GetAccepted() {
			t.Fatalf("valid Accept failed: resp=%+v err=%v", aResp, err)
		}
		env.acceptor.SetValidator(func(ctx context.Context, req *paxosv1.AcceptRequest) error {
			return errors.New("policy rejected")
		})
		valRejAcc := &paxosv1.AcceptRequest{AgentId: peer.AgentID(), Key: "/auth/cli@2", ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: peer.AgentID()}, Value: []byte("bad")}
		peer.Authenticate(valRejAcc)
		if aResp, err := goodCli.Accept(ctx, valRejAcc); err != nil || aResp.GetAccepted() {
			env.acceptor.SetValidator(nil)
			t.Fatalf("validator-rejected Accept expected (Accepted=false, err=nil), got resp=%+v err=%v", aResp, err)
		}
		env.acceptor.SetValidator(nil)

		// verifyPeerResponse rejects tampered signatures and empty response agent_id.
		tamperedResp := &paxosv1.PromiseResponse{AgentId: env.agentID, Promised: true}
		env.ident.Authenticate(tamperedResp)
		tamperedResp.Promised = false
		if err := goodCli.verifyPeerResponse(tamperedResp, true); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("tampered response code = %v, want Unauthenticated", status.Code(err))
		}
		emptyAgentResp := &paxosv1.PromiseResponse{Promised: true}
		env.ident.Authenticate(emptyAgentResp)
		if err := goodCli.verifyPeerResponse(emptyAgentResp, true); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("empty AgentId response code = %v, want Unauthenticated", status.Code(err))
		}

		// Empty agentID fails closed across all pinned RPCs.
		emptyCli, err := NewPaxosClient("", env.addr)
		if err != nil {
			t.Fatalf("NewPaxosClient empty: %v", err)
		}
		defer emptyCli.Close()
		if _, err := emptyCli.Prepare(ctx, validPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli Prepare code = %v", status.Code(err))
		}
		if _, err := emptyCli.Accept(ctx, validAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli Accept code = %v", status.Code(err))
		}
		if _, err := emptyCli.Sync(ctx, &paxosv1.SyncRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli Sync code = %v", status.Code(err))
		}
		if _, err := emptyCli.Ping(ctx, &paxosv1.PingRequest{AgentId: peer.AgentID(), Nonce: "e"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli Ping code = %v", status.Code(err))
		}
		if _, err := emptyCli.GetPeerEndpoints(ctx, &paxosv1.GetPeerEndpointsRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli GetPeerEndpoints code = %v", status.Code(err))
		}
		if _, err := emptyCli.GetKVEntry(ctx, &paxosv1.GetKVEntryRequest{Key: "/auth/cli"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("emptyCli GetKVEntry code = %v", status.Code(err))
		}

		// Wrong pinned peer ID fails across all 7 RPCs.
		wrongCli, err := NewPaxosClient(rogue.AgentID(), env.addr)
		if err != nil {
			t.Fatalf("NewPaxosClient wrong: %v", err)
		}
		defer wrongCli.Close()
		if _, err := wrongCli.Prepare(ctx, validPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli Prepare code = %v", status.Code(err))
		}
		if _, err := wrongCli.Accept(ctx, validAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli Accept code = %v", status.Code(err))
		}
		if _, err := wrongCli.Sync(ctx, &paxosv1.SyncRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli Sync code = %v", status.Code(err))
		}
		if _, err := wrongCli.Ping(ctx, &paxosv1.PingRequest{AgentId: peer.AgentID(), Nonce: "w"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli Ping code = %v", status.Code(err))
		}
		if _, err := wrongCli.GetPeerEndpoints(ctx, &paxosv1.GetPeerEndpointsRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli GetPeerEndpoints code = %v", status.Code(err))
		}
		if _, err := wrongCli.GetKVEntry(ctx, &paxosv1.GetKVEntryRequest{Key: "/auth/cli"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli GetKVEntry code = %v", status.Code(err))
		}
		joinWrong := &paxosv1.JoinClusterRequest{AgentId: rogue.AgentID(), ShortName: "r"}
		rogue.Authenticate(joinWrong)
		if _, err := wrongCli.JoinCluster(ctx, joinWrong); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("wrongCli JoinCluster code = %v", status.Code(err))
		}

		// Bootstrap client succeeds on GetKVEntry/JoinCluster (signed) and fails closed on pinned RPCs.
		bootEnv := newEnv(t, true, nil)
		bootCli, err := NewBootstrapPaxosClient(bootEnv.addr)
		if err != nil {
			t.Fatalf("NewBootstrapPaxosClient: %v", err)
		}
		defer bootCli.Close()
		if _, err := bootCli.GetKVEntry(ctx, &paxosv1.GetKVEntryRequest{Key: "/auth/boot"}); err != nil {
			t.Fatalf("bootstrap GetKVEntry failed: %v", err)
		}
		bootJoin := &paxosv1.JoinClusterRequest{AgentId: peer.AgentID(), HostPort: "127.0.0.1:59999", ShortName: "boot-join"}
		peer.Authenticate(bootJoin)
		if jResp, err := bootCli.JoinCluster(ctx, bootJoin); err != nil || !jResp.GetSuccess() {
			t.Fatalf("bootstrap JoinCluster failed: resp=%+v err=%v", jResp, err)
		}
		if _, err := bootCli.Sync(ctx, &paxosv1.SyncRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bootstrap Sync code = %v, want Unauthenticated", status.Code(err))
		}
		if _, err := bootCli.Ping(ctx, &paxosv1.PingRequest{AgentId: peer.AgentID(), Nonce: "b"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bootstrap Ping code = %v, want Unauthenticated", status.Code(err))
		}
		if _, err := bootCli.GetPeerEndpoints(ctx, &paxosv1.GetPeerEndpointsRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bootstrap GetPeerEndpoints code = %v, want Unauthenticated", status.Code(err))
		}

		// Bare server without authInterceptor or ident returns unsigned responses; client rejects all 7.
		bareID, bareStore, _, bareCell, bareCleanup := setupTestGRPCServer(t)
		defer bareCleanup()
		bareLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen bare: %v", err)
		}
		bareSrv := grpc.NewServer()
		paxosv1.RegisterPaxosServiceServer(bareSrv, NewPaxosServer(bareID, nil, bareStore, paxos.NewAcceptor(bareID, nil, bareStore), bareCell))
		go bareSrv.Serve(bareLis)
		defer func() { bareSrv.Stop(); _ = bareLis.Close() }()

		bareCli, err := NewPaxosClient(bareID, bareLis.Addr().String())
		if err != nil {
			t.Fatalf("NewPaxosClient bare: %v", err)
		}
		defer bareCli.Close()
		if _, err := bareCli.Prepare(ctx, validPrep); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare Prepare code = %v", status.Code(err))
		}
		if _, err := bareCli.Accept(ctx, validAcc); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare Accept code = %v", status.Code(err))
		}
		if _, err := bareCli.Sync(ctx, &paxosv1.SyncRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare Sync code = %v", status.Code(err))
		}
		if _, err := bareCli.Ping(ctx, &paxosv1.PingRequest{AgentId: peer.AgentID(), Nonce: "b"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare Ping code = %v", status.Code(err))
		}
		if _, err := bareCli.GetKVEntry(ctx, &paxosv1.GetKVEntryRequest{Key: "/auth/cli"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare GetKVEntry code = %v", status.Code(err))
		}
		if _, err := bareCli.GetPeerEndpoints(ctx, &paxosv1.GetPeerEndpointsRequest{AgentId: peer.AgentID()}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare GetPeerEndpoints code = %v", status.Code(err))
		}
		if _, err := bareCli.JoinCluster(ctx, &paxosv1.JoinClusterRequest{AgentId: "bare-joiner", ShortName: "bj"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("bare JoinCluster code = %v", status.Code(err))
		}
	})
}

type badNoncePingServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
	id    string
}

func (b *badNoncePingServer) Ping(ctx context.Context, req *paxosv1.PingRequest) (*paxosv1.PingResponse, error) {
	resp := &paxosv1.PingResponse{AgentId: b.id, Nonce: "wrong-nonce"}
	b.ident.Authenticate(resp)
	return resp, nil
}

func TestPaxosClientPingRejectsMismatchedNonceAndLoadMTLSRejectsBadCerts(t *testing.T) {
	ident, err := identity.Generate("ping-srv")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()
	gs := grpc.NewServer()
	paxosv1.RegisterPaxosServiceServer(gs, &badNoncePingServer{ident: ident, id: ident.AgentID()})
	go gs.Serve(lis)
	defer gs.Stop()

	cli, err := NewPaxosClient(ident.AgentID(), lis.Addr().String())
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cli.Ping(ctx, &paxosv1.PingRequest{AgentId: "caller", Nonce: "expected-nonce"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("mismatched PingResponse nonce code = %v, want Unauthenticated", status.Code(err))
	}
	if _, err := cli.Ping(ctx, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil PingRequest code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := cli.Ping(ctx, &paxosv1.PingRequest{AgentId: "caller", Nonce: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty-nonce PingRequest code = %v, want InvalidArgument", status.Code(err))
	}

	// Separate LoadMTLSConfigs checks for CA, leaf, key curve, multi-cert leaf, and live VerifyPeerCertificate.
	dir := t.TempDir()
	now := time.Now()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	goodCATmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	goodCADER, _ := x509.CreateCertificate(rand.Reader, goodCATmpl, goodCATmpl, &caKey.PublicKey, caKey)
	goodCA, _ := x509.ParseCertificate(goodCADER)
	goodCAFile := dir + "/good-ca.pem"
	_ = os.WriteFile(goodCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: goodCADER}), 0o600)

	badCATmpl := *goodCATmpl
	badCATmpl.NotAfter = now.Add(365 * 24 * time.Hour)
	badCADER, _ := x509.CreateCertificate(rand.Reader, &badCATmpl, &badCATmpl, &caKey.PublicKey, caKey)
	badCAFile := dir + "/bad-ca.pem"
	_ = os.WriteFile(badCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: badCADER}), 0o600)

	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	goodLeafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	goodLeafDER, _ := x509.CreateCertificate(rand.Reader, goodLeafTmpl, goodCA, &leafKey.PublicKey, caKey)
	goodLeafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: goodLeafDER})
	leafKeyDER, _ := x509.MarshalECPrivateKey(leafKey)
	goodCertFile := dir + "/good-cert.pem"
	goodKeyFile := dir + "/good-key.pem"
	_ = os.WriteFile(goodCertFile, goodLeafPEM, 0o600)
	_ = os.WriteFile(goodKeyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600)

	// 1. Bad CA TTL rejected.
	if _, _, err := LoadMTLSConfigs(goodCertFile, goodKeyFile, badCAFile); err == nil {
		t.Fatalf("expected LoadMTLSConfigs to reject 365d CA")
	}
	// 2. Valid CA + extra-KeyUsage leaf rejected.
	badLeafTmpl := *goodLeafTmpl
	badLeafTmpl.KeyUsage = x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment
	badLeafDER, _ := x509.CreateCertificate(rand.Reader, &badLeafTmpl, goodCA, &leafKey.PublicKey, caKey)
	badLeafFile := dir + "/bad-leaf.pem"
	_ = os.WriteFile(badLeafFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: badLeafDER}), 0o600)
	if _, _, err := LoadMTLSConfigs(badLeafFile, goodKeyFile, goodCAFile); err == nil {
		t.Fatalf("expected LoadMTLSConfigs to reject extra-KeyUsage leaf")
	}
	// 3. Multi-cert leaf PEM rejected with clear count message (no %!w(<nil>)).
	multiLeafFile := dir + "/multi-leaf.pem"
	_ = os.WriteFile(multiLeafFile, append(append([]byte(nil), goodLeafPEM...), goodLeafPEM...), 0o600)
	if _, _, err := LoadMTLSConfigs(multiLeafFile, goodKeyFile, goodCAFile); err == nil || strings.Contains(err.Error(), "%!w(<nil>)") {
		t.Fatalf("expected clear multi-cert leaf error, got %v", err)
	}
	// 4. Live TLS 1.3 handshake rejects CA-signed EmailProtection client cert via VerifyPeerCertificate.
	srvTLS, _, err := LoadMTLSConfigs(goodCertFile, goodKeyFile, goodCAFile)
	if err != nil {
		t.Fatalf("LoadMTLSConfigs valid failed: %v", err)
	}
	emailTmpl := *goodLeafTmpl
	emailTmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageEmailProtection}
	emailDER, _ := x509.CreateCertificate(rand.Reader, &emailTmpl, goodCA, &leafKey.PublicKey, caKey)
	pool := x509.NewCertPool()
	pool.AddCert(goodCA)
	badClientTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{emailDER}, PrivateKey: leafKey}},
		RootCAs:      pool,
		ServerName:   "127.0.0.1",
	}
	tlsLis, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer tlsLis.Close()
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		conn, aErr := tlsLis.Accept()
		if aErr != nil {
			return
		}
		defer conn.Close()
		_ = conn.(*tls.Conn).Handshake()
	}()
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	cConn, dErr := tls.DialWithDialer(dialer, "tcp", tlsLis.Addr().String(), badClientTLS)
	if dErr == nil {
		// In TLS 1.3 the server sends its post-handshake alert on the first Read.
		buf := make([]byte, 1)
		_ = cConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, dErr = cConn.Read(buf)
		_ = cConn.Close()
	}
	<-srvDone
	if dErr == nil {
		t.Fatalf("expected live TLS 1.3 VerifyPeerCertificate to reject EmailProtection client cert")
	}

	// 5. LoadMTLSConfigs rejects symlinked and overly permissive private key files (including 0644).
	symKey := dir + "/sym-key.pem"
	_ = os.Symlink(goodKeyFile, symKey)
	if _, _, err := LoadMTLSConfigs(goodCertFile, symKey, goodCAFile); err == nil {
		t.Fatalf("expected LoadMTLSConfigs to reject symlinked private key")
	}
	rawKey, _ := os.ReadFile(goodKeyFile)
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"world_read_0644", 0o644},
		{"world_write_0666", 0o666},
		{"exec_key_0410", 0o410},
	} {
		p := dir + "/" + tc.name + ".pem"
		_ = os.WriteFile(p, rawKey, 0o600)
		_ = os.Chmod(p, tc.mode)
		if _, _, err := LoadMTLSConfigs(goodCertFile, p, goodCAFile); err == nil {
			t.Fatalf("expected LoadMTLSConfigs to reject %s (%04o) private key", tc.name, tc.mode)
		}
	}
}

func TestJoinCluster_RejectsInvalidAgentIDAndShortName(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()
	acceptor := paxos.NewAcceptor("srv-1", nil, store)
	cell := paxos.NewCell("srv-1", store, nil, acceptor, nil, "127.0.0.1:50001", "")
	srv := NewPaxosServer("srv-1", nil, store, acceptor, cell)
	ctx := context.Background()

	for _, badID := range []string{"", "-bad", "bad.id", "has space", "bad\x1b"} {
		resp, err := srv.JoinCluster(ctx, &paxosv1.JoinClusterRequest{
			AgentId: badID, ShortName: "Valid", HostPort: "127.0.0.1:59990",
		})
		if err != nil || resp.GetSuccess() {
			t.Fatalf("JoinCluster(agent_id=%q) = (%+v, %v), want Success=false", badID, resp, err)
		}
	}
	for _, badSN := range []string{"", "ansi\x1b[31mname", "a.b", "bidi\u202ex"} {
		resp, err := srv.JoinCluster(ctx, &paxosv1.JoinClusterRequest{
			AgentId: "valid-peer", ShortName: badSN, HostPort: "127.0.0.1:59990",
		})
		if err != nil || resp.GetSuccess() {
			t.Fatalf("JoinCluster(short_name=%q) = (%+v, %v), want Success=false", badSN, resp, err)
		}
	}
}

func TestNewPaxosServer_InstallsDefaultLockCheckerWithoutOverriding(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()
	acceptor := paxos.NewAcceptor("srv-1", nil, store)
	cell := paxos.NewCell("srv-1", store, nil, acceptor, nil, "127.0.0.1:50001", "")
	srv := NewPaxosServer("srv-1", nil, store, acceptor, cell)

	lockRaw := fmt.Sprintf(`{"agent_id":"holder-1","expires_at":%d}`, time.Now().Add(time.Minute).UnixNano())
	if err := store.CommitKV("/def/_lockable", []byte(lockRaw), "data", 1); err != nil {
		t.Fatalf("CommitKV: %v", err)
	}
	// Default checker installed by NewPaxosServer fences direct Accept from non-holder.
	if pResp, err := srv.Prepare(context.Background(), &paxosv1.PrepareRequest{
		AgentId: "other-2", Key: "/def/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-2"},
	}); err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare failed: resp=%+v err=%v", pResp, err)
	}
	accResp, err := srv.Accept(context.Background(), &paxosv1.AcceptRequest{
		AgentId: "other-2", Key: "/def/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-2"},
		Value:      []byte("\x00synod-slot-v1:\x01v2:fresh\x01other-2\x01op-1\x00"),
	})
	if err != nil || accResp.GetAccepted() {
		t.Fatalf("expected NewPaxosServer default checker to fence _lockable Accept, got (%+v, %v)", accResp, err)
	}

	// Existing custom checker must not be overridden.
	store2, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore2: %v", err)
	}
	defer store2.Close()
	acc2 := paxos.NewAcceptor("srv-2", nil, store2)
	cell2 := paxos.NewCell("srv-2", store2, nil, acc2, nil, "127.0.0.1:50002", "")
	customCalled := false
	cell2.SetLockChecker(func(ctx context.Context, key string) error {
		customCalled = true
		return errors.New("custom-policy")
	})
	_ = NewPaxosServer("srv-2", nil, store2, acc2, cell2)
	if err := cell2.Propose(context.Background(), "/x", []byte("v"), paxos.QuorumMajority); err == nil || !customCalled || !strings.Contains(err.Error(), "custom-policy") {
		t.Fatalf("expected custom lock checker preserved, called=%v err=%v", customCalled, err)
	}
}

type spoofKeyKVServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
	fn    func(req *paxosv1.GetKVEntryRequest) *paxosv1.GetKVEntryResponse
}

func (s *spoofKeyKVServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	var resp *paxosv1.GetKVEntryResponse
	if s.fn != nil {
		resp = s.fn(req)
	} else {
		resp = &paxosv1.GetKVEntryResponse{
			Key:     "/public/k",
			Value:   []byte("spoofed"),
			Type:    "data",
			Version: 1,
		}
	}
	s.ident.Authenticate(resp)
	return resp, nil
}

func TestPaxosClient_GetKVEntryBindsKey(t *testing.T) {
	srvIdent, err := identity.Generate("kv-spoof")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	var customFn atomic.Pointer[func(req *paxosv1.GetKVEntryRequest) *paxosv1.GetKVEntryResponse]
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()
	gs := grpc.NewServer()
	paxosv1.RegisterPaxosServiceServer(gs, &spoofKeyKVServer{
		ident: srvIdent,
		fn: func(req *paxosv1.GetKVEntryRequest) *paxosv1.GetKVEntryResponse {
			if fn := customFn.Load(); fn != nil {
				return (*fn)(req)
			}
			return &paxosv1.GetKVEntryResponse{Key: "/public/k", Value: []byte("spoofed"), Type: "data", Version: 1}
		},
	})
	go gs.Serve(lis)
	defer gs.Stop()

	cli, err := NewPaxosClient(srvIdent.AgentID(), lis.Addr().String())
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer cli.Close()

	if _, err := cli.GetKVEntry(context.Background(), nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil GetKVEntryRequest, got %v", err)
	}
	if _, err := cli.GetKVEntry(context.Background(), &paxosv1.GetKVEntryRequest{Key: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty key GetKVEntryRequest, got %v", err)
	}
	if _, err := cli.GetKVEntry(context.Background(), &paxosv1.GetKVEntryRequest{Key: "/target/k"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for cross-key GetKVEntryResponse, got %v", err)
	}
	if resp, err := cli.GetKVEntry(context.Background(), &paxosv1.GetKVEntryRequest{Key: "/public/k"}); err != nil || resp.GetKey() != "/public/k" {
		t.Fatalf("expected matching GetKVEntryResponse to succeed, got (%+v, %v)", resp, err)
	}

	// Version-0 (not-found) responses must also echo req.Key.
	matchV0 := func(req *paxosv1.GetKVEntryRequest) *paxosv1.GetKVEntryResponse {
		return &paxosv1.GetKVEntryResponse{Key: req.Key, Version: 0}
	}
	customFn.Store(&matchV0)
	if resp, err := cli.GetKVEntry(context.Background(), &paxosv1.GetKVEntryRequest{Key: "/absent/k"}); err != nil || resp.GetKey() != "/absent/k" || resp.GetVersion() != 0 {
		t.Fatalf("expected matching version-0 response to succeed, got (%+v, %v)", resp, err)
	}
	emptyKeyV0 := func(req *paxosv1.GetKVEntryRequest) *paxosv1.GetKVEntryResponse {
		return &paxosv1.GetKVEntryResponse{Key: "", Version: 0}
	}
	customFn.Store(&emptyKeyV0)
	if _, err := cli.GetKVEntry(context.Background(), &paxosv1.GetKVEntryRequest{Key: "/absent/k"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for version-0 response with empty key, got %v", err)
	}
}
