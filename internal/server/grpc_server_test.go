// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"os"
	"testing"

	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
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
