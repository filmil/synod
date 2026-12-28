// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/server"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func generateTestMTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test-agent"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}

	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write ca.pem: %v", err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
		t.Fatalf("write cert.pem: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600); err != nil {
		t.Fatalf("write key.pem: %v", err)
	}

	srvTLS, cliTLS, err := server.LoadMTLSConfigs(certFile, keyFile, caFile)
	if err != nil {
		t.Fatalf("LoadMTLSConfigs: %v", err)
	}
	return srvTLS, cliTLS
}

func TestDialJoinPeer_MTLS(t *testing.T) {
	srvTLS, cliTLS := generateTestMTLS(t)

	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID: %v", err)
	}
	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	acceptor := paxos.NewAcceptor(agentID, ident, store)
	cell := paxos.NewCell(agentID, store, ident, acceptor, nil, "127.0.0.1:0", "http://127.0.0.1:0")
	srv := server.NewPaxosServer(agentID, ident, store, acceptor, cell)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = server.RunGRPCServerWithOptions(ctx, lis, srv, grpc.Creds(credentials.NewTLS(srvTLS)))
	}()

	// Dialing with mTLS credentials succeeds.
	mtlsCli, err := dialJoinPeer("temp-peer", lis.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("dialJoinPeer with mTLS failed: %v", err)
	}
	defer mtlsCli.Close()

	pingCtx, pingCancel := context.WithTimeout(ctx, 3*time.Second)
	defer pingCancel()
	resp, err := mtlsCli.Ping(pingCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "n1"})
	if err != nil {
		t.Fatalf("Ping over mTLS join client failed: %v", err)
	}
	if resp.GetAgentId() != agentID {
		t.Fatalf("Ping AgentId = %q, want %q", resp.GetAgentId(), agentID)
	}

	// Dialing in plaintext against an mTLS-only listener fails.
	plainCli, err := dialJoinPeer("temp-peer", lis.Addr().String(), nil)
	if err != nil {
		t.Fatalf("dialJoinPeer plaintext create failed: %v", err)
	}
	defer plainCli.Close()
	failCtx, failCancel := context.WithTimeout(ctx, 2*time.Second)
	defer failCancel()
	if _, err := plainCli.Ping(failCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "n2"}); err == nil {
		t.Fatalf("expected plaintext Ping to fail against mTLS-only listener")
	}
}

func TestParseStaticPeers(t *testing.T) {
	got := parseStaticPeers(" 127.0.0.1:5001 , ,127.0.0.1:5002, 127.0.0.1:5003 ", "127.0.0.1:5002")
	want := []string{"127.0.0.1:5001", "127.0.0.1:5003"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseStaticPeers = %v, want %v", got, want)
	}
}

func TestResolveShortName(t *testing.T) {
	peers := map[string]state.PeerInfo{
		"other": {ShortName: "Alice"},
	}
	if got := resolveShortName("self", "Bob", peers); got != "Bob" {
		t.Fatalf("expected unused name Bob to be preserved, got %q", got)
	}
	if got := resolveShortName("self", "Alice", peers); got == "Alice" || got == "" || got == "PendingName" {
		t.Fatalf("expected colliding name Alice to be replaced, got %q", got)
	}
	if got := resolveShortName("self", "PendingName", peers); got == "" || got == "PendingName" || got == "Alice" {
		t.Fatalf("expected PendingName to be resolved to a unique name, got %q", got)
	}
}
