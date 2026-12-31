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
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/names"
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

func TestConnectJoinPeer_MTLS(t *testing.T) {
	srvTLS, cliTLS := generateTestMTLS(t)
	if srvTLS.MinVersion != tls.VersionTLS13 || cliTLS.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 MinVersion, got srv=%x cli=%x", srvTLS.MinVersion, cliTLS.MinVersion)
	}
	if srvTLS.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("expected RequireAndVerifyClientCert, got %v", srvTLS.ClientAuth)
	}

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
	seedPeers := map[string]state.PeerInfo{
		agentID: {ShortName: "Alpha", GRPCAddr: "127.0.0.1:50001", HTTPURL: "http://127.0.0.1:8081"},
	}
	rawPeers, err := json.Marshal(seedPeers)
	if err != nil {
		t.Fatalf("marshal peers: %v", err)
	}
	if err := store.CommitKV(constants.PeersKey, rawPeers, "membership", 1); err != nil {
		t.Fatalf("CommitKV peers: %v", err)
	}

	acceptor := paxos.NewAcceptor(agentID, ident, store)
	cell := paxos.NewCell(agentID, store, ident, acceptor, nil, "127.0.0.1:0", "http://127.0.0.1:0")
	srv := server.NewPaxosServer(agentID, ident, store, acceptor, cell)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- server.RunGRPCServerWithOptions(ctx, lis, srv, grpc.Creds(credentials.NewTLS(srvTLS)))
	}()
	defer func() {
		cancel()
		if err := <-srvErr; err != nil && !strings.Contains(err.Error(), "closed network connection") {
			t.Errorf("unexpected gRPC server exit error: %v", err)
		}
	}()

	// --peer path over TLS 1.3 mTLS fetches existing peers.
	activeAddr, peerCli, peers, err := connectJoinPeer(addr, "", "127.0.0.1:0", ident, cliTLS)
	if err != nil || peerCli == nil {
		t.Fatalf("connectJoinPeer(--peer) failed: cli=%v err=%v", peerCli, err)
	}
	peerCli.Close()
	if activeAddr != addr || len(peers) != 1 || peers[agentID].ShortName != "Alpha" {
		t.Fatalf("connectJoinPeer(--peer) got addr=%q peers=%+v", activeAddr, peers)
	}

	// --static_peers path over TLS 1.3 mTLS discovers the quorum and fetches existing peers.
	unusedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen unused: %v", err)
	}
	unusedAddr := unusedLis.Addr().String()
	_ = unusedLis.Close()
	staticAddr, staticCli, staticPeersMap, err := connectJoinPeer("", unusedAddr+","+addr, "127.0.0.1:0", ident, cliTLS)
	if err != nil || staticCli == nil {
		t.Fatalf("connectJoinPeer(--static_peers) failed: cli=%v err=%v", staticCli, err)
	}
	staticCli.Close()
	if staticAddr != addr || len(staticPeersMap) != 1 || staticPeersMap[agentID].ShortName != "Alpha" {
		t.Fatalf("connectJoinPeer(--static_peers) got addr=%q peers=%+v", staticAddr, staticPeersMap)
	}

	// Plaintext dial against mTLS-only listener fails with a transport error (not deadline expiry).
	plainCli, err := dialJoinPeer("temp-peer", addr, nil)
	if err != nil {
		t.Fatalf("dialJoinPeer plaintext create failed: %v", err)
	}
	defer plainCli.Close()
	failCtx, failCancel := context.WithTimeout(ctx, 2*time.Second)
	defer failCancel()
	if _, err := plainCli.Ping(failCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "n2"}); err == nil {
		t.Fatalf("expected plaintext Ping to fail against mTLS-only listener")
	} else if failCtx.Err() != nil {
		t.Fatalf("expected immediate transport rejection for plaintext client, got context error: %v (rpc err=%v)", failCtx.Err(), err)
	}

	// TLS client without a client certificate is rejected by mTLS server.
	noCertTLS := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    cliTLS.RootCAs,
	}
	noCertCli, err := dialJoinPeer("temp-peer", addr, noCertTLS)
	if err != nil {
		t.Fatalf("dialJoinPeer no-cert create failed: %v", err)
	}
	defer noCertCli.Close()
	ncCtx, ncCancel := context.WithTimeout(ctx, 2*time.Second)
	defer ncCancel()
	if _, err := noCertCli.Ping(ncCtx, &paxosv1.PingRequest{AgentId: "probe", Nonce: "n3"}); err == nil {
		t.Fatalf("expected client without certificate to be rejected by mTLS listener")
	} else if ncCtx.Err() != nil {
		t.Fatalf("expected immediate TLS rejection for missing client cert, got context error: %v (rpc err=%v)", ncCtx.Err(), err)
	}

	// buildSelfInfo populates both gRPC and HTTP endpoints along with certificate.
	info := buildSelfInfo("Beta", "127.0.0.1:50051", "http://127.0.0.1:8080", ident)
	if info.ShortName != "Beta" || info.GRPCAddr != "127.0.0.1:50051" || info.HTTPURL != "http://127.0.0.1:8080" || len(info.Certificate) == 0 {
		t.Fatalf("buildSelfInfo returned incomplete PeerInfo: %+v", info)
	}
}

func TestParseStaticPeers(t *testing.T) {
	got := parseStaticPeers(" 127.0.0.1:5001 , ,127.0.0.1:5002, 127.0.0.1:5003 ", "127.0.0.1:5002")
	want := []string{"127.0.0.1:5001", "127.0.0.1:5003"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseStaticPeers = %v, want %v", got, want)
	}
	if empty := parseStaticPeers("  , , ", "127.0.0.1:5002"); len(empty) != 0 {
		t.Fatalf("expected empty slice for whitespace-only input, got %v", empty)
	}
	if onlySelf := parseStaticPeers("127.0.0.1:5002", "127.0.0.1:5002"); len(onlySelf) != 0 {
		t.Fatalf("expected empty slice when only self is listed, got %v", onlySelf)
	}
	dedup := parseStaticPeers("127.0.0.1:5001,localhost:5001,[::ffff:127.0.0.1]:5001,[::1]:5002", "127.0.0.1:5002")
	if len(dedup) != 1 || dedup[0] != "127.0.0.1:5001" {
		t.Fatalf("expected loopback aliases deduplicated and self excluded, got %v", dedup)
	}
}

func TestValidateAgentFlags(t *testing.T) {
	dir := t.TempDir()
	ok, err := validateAgentFlags(dir, "127.0.0.1:50051", "127.0.0.1:8080", "127.0.0.1:50052", "127.0.0.1:50051,localhost:50053,[::ffff:127.0.0.1]:50053", time.Minute, "", "", "")
	if err != nil {
		t.Fatalf("expected valid flags to pass, got %v", err)
	}
	if len(ok.staticPeers) != 2 || ok.staticPeers[0] != "127.0.0.1:50051" || ok.staticPeers[1] != "localhost:50053" {
		t.Fatalf("expected deduplicated staticPeers preserving requested self port until bind, got %v", ok.staticPeers)
	}

	cases := []struct {
		name         string
		stateDir     string
		grpc, http   string
		peer, static string
		ping         time.Duration
		cert, key    string
		ca           string
	}{
		{"empty state_dir", "", "127.0.0.1:50051", "127.0.0.1:8080", "", "", time.Minute, "", "", ""},
		{"wildcard grpc", dir, ":50051", "127.0.0.1:8080", "", "", time.Minute, "", "", ""},
		{"unspecified http", dir, "127.0.0.1:50051", "[::ffff:0.0.0.0]:8080", "", "", time.Minute, "", "", ""},
		{"same grpc and http alias", dir, "127.0.0.1:50051", "localhost:50051", "", "", time.Minute, "", "", ""},
		{"invalid peer", dir, "127.0.0.1:50051", "127.0.0.1:8080", "not-a-peer", "", time.Minute, "", "", ""},
		{"invalid static peer", dir, "127.0.0.1:50051", "127.0.0.1:8080", "", "127.0.0.1:080", time.Minute, "", "", ""},
		{"zero ping interval", dir, "127.0.0.1:50051", "127.0.0.1:8080", "", "", 0, "", "", ""},
		{"negative ping interval", dir, "127.0.0.1:50051", "127.0.0.1:8080", "", "", -time.Second, "", "", ""},
		{"partial tls flags", dir, "127.0.0.1:50051", "127.0.0.1:8080", "", "", time.Minute, "c.pem", "", "ca.pem"},
	}
	for _, tc := range cases {
		if _, err := validateAgentFlags(tc.stateDir, tc.grpc, tc.http, tc.peer, tc.static, tc.ping, tc.cert, tc.key, tc.ca); err == nil {
			t.Errorf("validateAgentFlags(%s) succeeded, want error", tc.name)
		}
	}
}

func TestResolveShortName(t *testing.T) {
	peers := map[string]state.PeerInfo{
		"other": {ShortName: "Alice"},
		"self":  {ShortName: "SelfName"},
	}
	if got := resolveShortName("self", "Bob", peers); got != "Bob" {
		t.Fatalf("expected unused name Bob to be preserved, got %q", got)
	}
	if got := resolveShortName("self", "SelfName", peers); got != "SelfName" {
		t.Fatalf("expected self's own existing name to be preserved, got %q", got)
	}
	if got := resolveShortName("self", "Alice", peers); got == "Alice" || got == "" || got == "PendingName" {
		t.Fatalf("expected colliding name Alice to be replaced, got %q", got)
	}
	if got := resolveShortName("self", "PendingName", peers); got == "" || got == "PendingName" || got == "Alice" {
		t.Fatalf("expected PendingName to be resolved to a unique name, got %q", got)
	}
	if got := resolveShortName("self", "", peers); got == "" || got == "PendingName" || got == "Alice" {
		t.Fatalf("expected empty name to be resolved to a unique name, got %q", got)
	}
}

func TestBootstrapOrResumeMembership(t *testing.T) {
	t.Run("FreshBootstrapWithTrustedCerts", func(t *testing.T) {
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
		otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate other key: %v", err)
		}
		otherTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(99),
			Subject:      pkix.Name{CommonName: "other-peer"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		otherDER, err := x509.CreateCertificate(rand.Reader, otherTmpl, otherTmpl, &otherKey.PublicKey, otherKey)
		if err != nil {
			t.Fatalf("create other cert: %v", err)
		}
		trustedDir := t.TempDir()
		peerCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: otherDER})
		if err := os.WriteFile(filepath.Join(trustedDir, "other.pem"), peerCert, 0o600); err != nil {
			t.Fatalf("write cert: %v", err)
		}

		acceptor := paxos.NewAcceptor(agentID, ident, store)
		factory := func(id, addr string) (paxos.PeerClient, error) {
			return server.NewPaxosClient(id, addr)
		}
		cell := paxos.NewCell(agentID, store, ident, acceptor, factory, "127.0.0.1:50001", "http://127.0.0.1:8081")
		selfInfo := buildSelfInfo("Alpha", "127.0.0.1:50001", "http://127.0.0.1:8081", ident)
		needsAsync, err := bootstrapOrResumeMembership(context.Background(), agentID, selfInfo, trustedDir, store, cell)
		if err != nil || needsAsync {
			t.Fatalf("expected fresh bootstrap (false, nil), got (%v, %v)", needsAsync, err)
		}
		if _, _, ver, _, err := store.GetKVEntry(constants.PeersKey); err != nil || ver != 1 {
			t.Fatalf("expected committed PeersKey v1, got ver=%d err=%v", ver, err)
		}
		if got := cell.VotingMemberCount(); got != 1 {
			t.Fatalf("expected VotingMemberCount=1 after fresh bootstrap with trusted non-self cert, got %d", got)
		}

		// Invalid trusted cert must fail closed atomically without adding earlier valid certs.
		badDir := t.TempDir()
		goodKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		goodTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(100), Subject: pkix.Name{CommonName: "valid-first"},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature,
		}
		goodDER, _ := x509.CreateCertificate(rand.Reader, goodTmpl, goodTmpl, &goodKey.PublicKey, goodKey)
		if err := os.WriteFile(filepath.Join(badDir, "a-valid.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: goodDER}), 0o600); err != nil {
			t.Fatalf("write valid cert: %v", err)
		}
		badTmpl := *goodTmpl
		badTmpl.NotAfter = time.Now().Add(365 * 24 * time.Hour)
		badDER, _ := x509.CreateCertificate(rand.Reader, &badTmpl, &badTmpl, &goodKey.PublicKey, goodKey)
		if err := os.WriteFile(filepath.Join(badDir, "z-bad.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: badDER}), 0o600); err != nil {
			t.Fatalf("write bad cert: %v", err)
		}
		beforeMembers, _ := store.GetMembers()
		if err := loadTrustedCerts(badDir, agentID, store); err == nil {
			t.Fatalf("expected loadTrustedCerts to fail closed on 365d PEM cert")
		}
		afterMembers, _ := store.GetMembers()
		if len(afterMembers) != len(beforeMembers) {
			t.Fatalf("expected loadTrustedCerts to stay atomic on error: before=%d after=%d", len(beforeMembers), len(afterMembers))
		}
		freshStore, _ := state.NewStore(t.TempDir())
		defer freshStore.Close()
		freshID, _, _ := freshStore.InitializeAgentID("")
		freshIdent, _ := freshStore.GetIdentity("")
		freshCell := paxos.NewCell(freshID, freshStore, freshIdent, paxos.NewAcceptor(freshID, freshIdent, freshStore), nil, "127.0.0.1:50002", "http://127.0.0.1:8082")
		if _, err := bootstrapOrResumeMembership(context.Background(), freshID, buildSelfInfo("Fresh", "127.0.0.1:50002", "http://127.0.0.1:8082", freshIdent), badDir, freshStore, freshCell); err == nil {
			t.Fatalf("expected bootstrapOrResumeMembership to propagate loadTrustedCerts error")
		}

		// Symlinked cert inside trusted_certs_dir is rejected.
		symDir := t.TempDir()
		_ = os.Symlink(filepath.Join(badDir, "a-valid.pem"), filepath.Join(symDir, "sym.pem"))
		if err := loadTrustedCerts(symDir, agentID, store); err == nil {
			t.Fatalf("expected loadTrustedCerts to reject symlinked cert file")
		}
		// Symlinked state_dir ancestor rejected by validateAgentFlags.
		realRoot := t.TempDir()
		linkRoot := filepath.Join(t.TempDir(), "sym-root")
		_ = os.Symlink(realRoot, linkRoot)
		if _, err := validateAgentFlags(filepath.Join(linkRoot, "state"), "127.0.0.1:50051", "127.0.0.1:8080", "", "", time.Minute, "", "", ""); err == nil {
			t.Fatalf("expected validateAgentFlags to reject symlinked state_dir ancestor")
		}
		// 0644 private key rejected upfront by validateAgentFlags.
		tlsDir := t.TempDir()
		certP := filepath.Join(tlsDir, "c.pem")
		keyP := filepath.Join(tlsDir, "k.pem")
		caP := filepath.Join(tlsDir, "ca.pem")
		_ = os.WriteFile(certP, []byte("c"), 0o600)
		_ = os.WriteFile(keyP, []byte("k"), 0o600)
		_ = os.Chmod(keyP, 0o644)
		_ = os.WriteFile(caP, []byte("ca"), 0o600)
		if _, err := validateAgentFlags(realRoot, "127.0.0.1:50051", "127.0.0.1:8080", "", "", time.Minute, certP, keyP, caP); err == nil {
			t.Fatalf("expected validateAgentFlags to reject 0644 --tls_key")
		}
	})

	t.Run("ResumePersistedClusterWithoutBlocking", func(t *testing.T) {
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
		selfInfo := buildSelfInfo("Alpha", "127.0.0.1:50001", "http://127.0.0.1:8081", ident)
		persisted := map[string]state.PeerInfo{
			agentID:  selfInfo,
			"peer-1": {ShortName: "Beta", GRPCAddr: "127.0.0.1:59991"},
			"peer-2": {ShortName: "Gamma", GRPCAddr: "127.0.0.1:59992"},
		}
		raw, _ := json.Marshal(persisted)
		if err := store.CommitKV(constants.PeersKey, raw, "membership", 3); err != nil {
			t.Fatalf("CommitKV peers: %v", err)
		}
		acceptor := paxos.NewAcceptor(agentID, ident, store)
		factory := func(id, addr string) (paxos.PeerClient, error) {
			return server.NewPaxosClient(id, addr)
		}
		cell := paxos.NewCell(agentID, store, ident, acceptor, factory, selfInfo.GRPCAddr, selfInfo.HTTPURL)

		// Matching selfInfo resumes with needsAsync == false and retains all 3 members.
		needsAsync, err := bootstrapOrResumeMembership(context.Background(), agentID, selfInfo, "", store, cell)
		if err != nil || needsAsync {
			t.Fatalf("expected matching resume (false, nil), got (%v, %v)", needsAsync, err)
		}
		if members, err := store.GetMembers(); err != nil || len(members) != 3 {
			t.Fatalf("expected 3 resumed members, got %d (err=%v)", len(members), err)
		}
		if got := cell.VotingMemberCount(); got != 3 {
			t.Fatalf("expected resumed cell VotingMemberCount=3, got %d", got)
		}

		// Changed selfInfo (e.g. dynamic port) requests async self-update without blocking.
		moved := buildSelfInfo("Alpha", "127.0.0.1:50099", "http://127.0.0.1:8099", ident)
		needsAsync, err = bootstrapOrResumeMembership(context.Background(), agentID, moved, "", store, cell)
		if err != nil || !needsAsync {
			t.Fatalf("expected moved selfInfo resume (true, nil), got (%v, %v)", needsAsync, err)
		}

		// Evicted self (absent from persisted /_internal/peers) must not self-resurrect.
		withoutSelf := map[string]state.PeerInfo{
			"peer-1": {ShortName: "Beta", GRPCAddr: "127.0.0.1:59991"},
			"peer-2": {ShortName: "Gamma", GRPCAddr: "127.0.0.1:59992"},
		}
		rawEvicted, _ := json.Marshal(withoutSelf)
		if err := store.CommitKV(constants.PeersKey, rawEvicted, "membership", 4); err != nil {
			t.Fatalf("CommitKV evicted peers: %v", err)
		}
		needsAsync, err = bootstrapOrResumeMembership(context.Background(), agentID, selfInfo, "", store, cell)
		if err != nil || needsAsync {
			t.Fatalf("expected evicted node resume not to self-resurrect (false, nil), got (%v, %v)", needsAsync, err)
		}
		if members, err := store.GetMembers(); err != nil {
			t.Fatalf("GetMembers after evicted resume: %v", err)
		} else if _, present := members[agentID]; present {
			t.Fatalf("expected evicted agentID %s to remain absent from store.members", agentID)
		}
	})
}

type corruptPeersServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
}

func (s corruptPeersServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	resp := &paxosv1.GetKVEntryResponse{
		Key:     req.Key,
		Value:   []byte(`{"peer-1":{"short_name":"Alpha","extra":true}}`),
		Type:    "membership",
		Version: 1,
	}
	s.ident.Authenticate(resp)
	return resp, nil
}

func TestResolveShortNameAndFetchExistingPeersValidation(t *testing.T) {
	for _, bad := range []string{"ansi\x1b[31mname", "a.b", "dot.", "bidi\u202e"} {
		got := resolveShortName("self", bad, nil)
		if got == "" || got == bad || got == "PendingName" {
			t.Fatalf("resolveShortName(%q) = %q, expected regenerated valid name", bad, got)
		}
	}

	srvIdent, err := identity.Generate("corrupt-peers-srv")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()
	gs := grpc.NewServer()
	paxosv1.RegisterPaxosServiceServer(gs, corruptPeersServer{ident: srvIdent})
	go gs.Serve(lis)
	defer gs.Stop()

	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()
	ident, err := store.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	cli, err := server.NewPaxosClient(srvIdent.AgentID(), lis.Addr().String())
	if err != nil {
		t.Fatalf("NewPaxosClient: %v", err)
	}
	defer cli.Close()
	if got := fetchExistingPeers(cli, ident); len(got) != 0 {
		t.Fatalf("expected fetchExistingPeers to ignore unknown-field peers map, got %+v", got)
	}
}

type scriptedJoinServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	ident *identity.Identity
	fn    func(req *paxosv1.JoinClusterRequest) *paxosv1.JoinClusterResponse
}

func (s *scriptedJoinServer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	resp := s.fn(req)
	s.ident.Authenticate(resp)
	return resp, nil
}

func (s *scriptedJoinServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	resp := &paxosv1.GetKVEntryResponse{Key: req.Key, Version: 0}
	s.ident.Authenticate(resp)
	return resp, nil
}

func TestJoinCluster_RotatesShortNameOnlyOnNameRejected(t *testing.T) {
	startServer := func(t *testing.T, fn func(req *paxosv1.JoinClusterRequest) *paxosv1.JoinClusterResponse) (string, *identity.Identity, func()) {
		t.Helper()
		srvIdent, err := identity.Generate("join-srv")
		if err != nil {
			t.Fatalf("identity.Generate: %v", err)
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		paxosv1.RegisterPaxosServiceServer(gs, &scriptedJoinServer{ident: srvIdent, fn: fn})
		go gs.Serve(lis)
		return lis.Addr().String(), srvIdent, func() {
			gs.Stop()
			_ = lis.Close()
		}
	}

	// 1. Permanent non-name rejection stops on the first call without mutating ShortName.
	permCalls := 0
	var srvIdent1 *identity.Identity
	addr1, srvIdent1, stop1 := startServer(t, func(req *paxosv1.JoinClusterRequest) *paxosv1.JoinClusterResponse {
		permCalls++
		return &paxosv1.JoinClusterResponse{AgentId: srvIdent1.AgentID(), Success: false, Message: "duplicate endpoint"}
	})
	defer stop1()

	store1, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store1.Close()
	id1, _, err := store1.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID: %v", err)
	}
	ident1, err := store1.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity: %v", err)
	}
	if err := store1.SetShortName("OriginalName"); err != nil {
		t.Fatalf("SetShortName: %v", err)
	}
	self1 := buildSelfInfo("OriginalName", "127.0.0.1:50111", "http://127.0.0.1:18111", ident1)
	cell1 := paxos.NewCell(id1, store1, ident1, paxos.NewAcceptor(id1, ident1, store1), nil, "127.0.0.1:50111", "http://127.0.0.1:18111")
	cli1, err := server.NewBootstrapPaxosClient(addr1)
	if err != nil {
		t.Fatalf("NewBootstrapPaxosClient: %v", err)
	}
	joinCluster(cli1, addr1, id1, "127.0.0.1:50111", "http://127.0.0.1:18111", 0, &self1, ident1, store1, cell1, nil)
	if permCalls != 1 {
		t.Fatalf("expected permanent rejection to stop after 1 call, got %d", permCalls)
	}
	if gotSN, _ := store1.GetShortName(); gotSN != "OriginalName" || self1.ShortName != "OriginalName" {
		t.Fatalf("expected ShortName untouched on permanent rejection, got self=%q store=%q", self1.ShortName, gotSN)
	}

	// 2. Two consecutive "name rejected" errors rotate ShortName to distinct names until accepted.
	initialName := names.GenerateForIndex(0)
	var seenNames []string
	var srvIdent2 *identity.Identity
	addr2, srvIdent2, stop2 := startServer(t, func(req *paxosv1.JoinClusterRequest) *paxosv1.JoinClusterResponse {
		seenNames = append(seenNames, req.GetShortName())
		if len(seenNames) <= 2 {
			return &paxosv1.JoinClusterResponse{AgentId: srvIdent2.AgentID(), Success: false, Message: "name rejected: already taken"}
		}
		return &paxosv1.JoinClusterResponse{AgentId: srvIdent2.AgentID(), Success: true, Message: "Join accepted"}
	})
	defer stop2()

	store2, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore2: %v", err)
	}
	defer store2.Close()
	id2, _, err := store2.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID2: %v", err)
	}
	ident2, err := store2.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity2: %v", err)
	}
	if err := store2.SetShortName(initialName); err != nil {
		t.Fatalf("SetShortName2: %v", err)
	}
	self2 := buildSelfInfo(initialName, "127.0.0.1:50112", "http://127.0.0.1:18112", ident2)
	cell2 := paxos.NewCell(id2, store2, ident2, paxos.NewAcceptor(id2, ident2, store2), nil, "127.0.0.1:50112", "http://127.0.0.1:18112")
	cli2, err := server.NewBootstrapPaxosClient(addr2)
	if err != nil {
		t.Fatalf("NewBootstrapPaxosClient2: %v", err)
	}
	joinCluster(cli2, addr2, id2, "127.0.0.1:50112", "http://127.0.0.1:18112", 0, &self2, ident2, store2, cell2, nil)
	if len(seenNames) != 3 || seenNames[0] != initialName || seenNames[1] == seenNames[0] || seenNames[2] == seenNames[0] || seenNames[2] == seenNames[1] {
		t.Fatalf("expected 3 distinct names across consecutive name rejections, got %v", seenNames)
	}
	if gotSN, _ := store2.GetShortName(); gotSN != seenNames[2] || self2.ShortName != seenNames[2] {
		t.Fatalf("expected rotated ShortName persisted (%q), got self=%q store=%q", seenNames[2], self2.ShortName, gotSN)
	}

	// 3. Transient non-name rejection retries without mutating ShortName.
	var transientNames []string
	var srvIdent3 *identity.Identity
	addr3, srvIdent3, stop3 := startServer(t, func(req *paxosv1.JoinClusterRequest) *paxosv1.JoinClusterResponse {
		transientNames = append(transientNames, req.GetShortName())
		if len(transientNames) == 1 {
			return &paxosv1.JoinClusterResponse{AgentId: srvIdent3.AgentID(), Success: false, Message: "concurrent membership update"}
		}
		return &paxosv1.JoinClusterResponse{AgentId: srvIdent3.AgentID(), Success: true, Message: "Join accepted"}
	})
	defer stop3()

	store3, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore3: %v", err)
	}
	defer store3.Close()
	id3, _, err := store3.InitializeAgentID("")
	if err != nil {
		t.Fatalf("InitializeAgentID3: %v", err)
	}
	ident3, err := store3.GetIdentity("")
	if err != nil {
		t.Fatalf("GetIdentity3: %v", err)
	}
	if err := store3.SetShortName("StableName"); err != nil {
		t.Fatalf("SetShortName3: %v", err)
	}
	self3 := buildSelfInfo("StableName", "127.0.0.1:50113", "http://127.0.0.1:18113", ident3)
	cell3 := paxos.NewCell(id3, store3, ident3, paxos.NewAcceptor(id3, ident3, store3), nil, "127.0.0.1:50113", "http://127.0.0.1:18113")
	cli3, err := server.NewBootstrapPaxosClient(addr3)
	if err != nil {
		t.Fatalf("NewBootstrapPaxosClient3: %v", err)
	}
	joinCluster(cli3, addr3, id3, "127.0.0.1:50113", "http://127.0.0.1:18113", 0, &self3, ident3, store3, cell3, nil)
	if len(transientNames) != 2 || transientNames[0] != "StableName" || transientNames[1] != "StableName" {
		t.Fatalf("expected transient rejection to retry with unchanged ShortName, got %v", transientNames)
	}
}

type badPostJoinPeersServer struct {
	paxosv1.UnimplementedPaxosServiceServer
	joinIdent *identity.Identity
	joinedID  string
	kvIdent   *identity.Identity
	kvKey     string
	kvValue   []byte
	kvType    string
	kvVersion uint64
	kvVerSet  bool
}

func (s *badPostJoinPeersServer) JoinCluster(ctx context.Context, req *paxosv1.JoinClusterRequest) (*paxosv1.JoinClusterResponse, error) {
	id := s.joinedID
	if id == "" {
		id = s.joinIdent.AgentID()
	}
	resp := &paxosv1.JoinClusterResponse{AgentId: id, Success: true, Message: "Join accepted"}
	s.joinIdent.Authenticate(resp)
	return resp, nil
}

func (s *badPostJoinPeersServer) GetKVEntry(ctx context.Context, req *paxosv1.GetKVEntryRequest) (*paxosv1.GetKVEntryResponse, error) {
	key := s.kvKey
	if key == "" {
		key = req.Key
	}
	ver := uint64(9)
	if s.kvVerSet {
		ver = s.kvVersion
	}
	resp := &paxosv1.GetKVEntryResponse{Key: key, Value: s.kvValue, Type: s.kvType, Version: ver}
	s.kvIdent.Authenticate(resp)
	return resp, nil
}

func TestJoinCluster_PinsPostJoinPeerAndFailsClosed(t *testing.T) {
	joinIdent, err := identity.Generate("join-host")
	if err != nil {
		t.Fatalf("identity.Generate join: %v", err)
	}
	impostorIdent, err := identity.Generate("impostor")
	if err != nil {
		t.Fatalf("identity.Generate impostor: %v", err)
	}

	sybilPeers := []byte(`{"syb-1":{"short_name":"Syb1","grpc_addr":"127.0.0.1:5000"},"syb-2":{"short_name":"Syb2","grpc_addr":"[::1]:5000"}}`)
	cases := []struct {
		name     string
		joinedID string
		kvIdent  *identity.Identity
		kvKey    string
		kvVal    []byte
		kvType   string
		kvVer    uint64
		kvVerSet bool
	}{
		{"wrong_signer_on_post_join_get", "", impostorIdent, "", []byte(`{}`), "membership", 9, true},
		{"cross_key_on_post_join_get", "", joinIdent, "/other", []byte(`{}`), "membership", 9, true},
		{"corrupt_peers_payload", "", joinIdent, "", []byte(`{corrupt`), "membership", 9, true},
		{"sybil_peers_payload", "", joinIdent, "", sybilPeers, "membership", 9, true},
		{"empty_tombstone_peers_payload", "", joinIdent, "", nil, "membership", 9, true},
		{"wrong_type_on_peers_key", "", joinIdent, "", []byte(`{}`), "data", 9, true},
		{"v0_with_value", "", joinIdent, "", []byte(`{}`), "", 0, true},
		{"v0_with_type", "", joinIdent, "", nil, "membership", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			gs := grpc.NewServer()
			paxosv1.RegisterPaxosServiceServer(gs, &badPostJoinPeersServer{
				joinIdent: joinIdent,
				joinedID:  tc.joinedID,
				kvIdent:   tc.kvIdent,
				kvKey:     tc.kvKey,
				kvValue:   tc.kvVal,
				kvType:    tc.kvType,
				kvVersion: tc.kvVer,
				kvVerSet:  tc.kvVerSet,
			})
			go gs.Serve(lis)
			defer func() {
				gs.Stop()
				_ = lis.Close()
			}()

			store, err := state.NewStore(t.TempDir())
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			defer store.Close()
			id, _, err := store.InitializeAgentID("")
			if err != nil {
				t.Fatalf("InitializeAgentID: %v", err)
			}
			ident, err := store.GetIdentity("")
			if err != nil {
				t.Fatalf("GetIdentity: %v", err)
			}
			self := buildSelfInfo("Joiner", "127.0.0.1:50120", "http://127.0.0.1:18120", ident)
			cell := paxos.NewCell(id, store, ident, paxos.NewAcceptor(id, ident, store), nil, "127.0.0.1:50120", "http://127.0.0.1:18120")
			cli, err := server.NewBootstrapPaxosClient(lis.Addr().String())
			if err != nil {
				t.Fatalf("NewBootstrapPaxosClient: %v", err)
			}
			joinCluster(cli, lis.Addr().String(), id, "127.0.0.1:50120", "http://127.0.0.1:18120", 0, &self, ident, store, cell, nil)
			if pID, aID, aVal, err := store.GetAcceptorState(constants.PeersKey + "@9"); err != nil || pID != nil || aID != nil || len(aVal) != 0 {
				t.Fatalf("expected acceptor_state /_internal/peers@9 clean, got p=%+v a=%+v v=%q err=%v", pID, aID, aVal, err)
			}
			// Fail-closed joinCluster must NOT add the peer or propose self at version 1.
			if _, _, ver, _, err := store.GetKVEntry(constants.PeersKey); err != nil || ver != 0 {
				t.Fatalf("expected PeersKey completely uncommitted on failed post-join check, got ver=%d err=%v", ver, err)
			}
			if m, _ := store.GetMembers(); len(m) != 0 {
				t.Fatalf("expected store.members empty on failed post-join check, got %+v", m)
			}
		})
	}

	// Valid empty version-0 response triggers AddMember fallback and commits self.
	t.Run("ValidEmptyVersion0Fallback", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		paxosv1.RegisterPaxosServiceServer(gs, &badPostJoinPeersServer{
			joinIdent: joinIdent,
			kvIdent:   joinIdent,
			kvVersion: 0,
			kvVerSet:  true,
		})
		go gs.Serve(lis)
		defer func() {
			gs.Stop()
			_ = lis.Close()
		}()

		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()
		id, _, err := store.InitializeAgentID("")
		if err != nil {
			t.Fatalf("InitializeAgentID: %v", err)
		}
		ident, err := store.GetIdentity("")
		if err != nil {
			t.Fatalf("GetIdentity: %v", err)
		}
		self := buildSelfInfo("Joiner", "127.0.0.1:50122", "http://127.0.0.1:18122", ident)
		cell := paxos.NewCell(id, store, ident, paxos.NewAcceptor(id, ident, store), nil, "127.0.0.1:50122", "http://127.0.0.1:18122")
		cli, err := server.NewBootstrapPaxosClient(lis.Addr().String())
		if err != nil {
			t.Fatalf("NewBootstrapPaxosClient: %v", err)
		}
		joinCluster(cli, lis.Addr().String(), id, "127.0.0.1:50122", "http://127.0.0.1:18122", 0, &self, ident, store, cell, nil)
		// Valid empty v0 proceeds past the post-join check and proposes self as v1.
		if _, _, ver, _, err := store.GetKVEntry(constants.PeersKey); err != nil || ver != 1 {
			t.Fatalf("expected valid empty v0 join to propose self as PeersKey v1, got ver=%d err=%v", ver, err)
		}
		if m, _ := store.GetMembers(); m[id].ShortName != "Joiner" {
			t.Fatalf("expected self membership committed after valid empty v0 response, got %+v", m)
		}
	})

	// Positive path over TLS 1.3 mTLS: valid pinned GetKVEntry commits v9 and seeds acceptor_state.
	t.Run("ValidPostJoinMTLS", func(t *testing.T) {
		srvTLS, cliTLS := generateTestMTLS(t)
		validPeersRaw, _ := json.Marshal(map[string]state.PeerInfo{
			joinIdent.AgentID(): {ShortName: "Host"},
		})
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen mTLS: %v", err)
		}
		gs := grpc.NewServer(grpc.Creds(credentials.NewTLS(srvTLS)))
		paxosv1.RegisterPaxosServiceServer(gs, &badPostJoinPeersServer{
			joinIdent: joinIdent,
			kvIdent:   joinIdent,
			kvValue:   validPeersRaw,
			kvType:    "membership",
		})
		go gs.Serve(lis)
		defer func() {
			gs.Stop()
			_ = lis.Close()
		}()

		store, err := state.NewStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		defer store.Close()
		id, _, err := store.InitializeAgentID("")
		if err != nil {
			t.Fatalf("InitializeAgentID: %v", err)
		}
		ident, err := store.GetIdentity("")
		if err != nil {
			t.Fatalf("GetIdentity: %v", err)
		}
		self := buildSelfInfo("Joiner", "127.0.0.1:50121", "http://127.0.0.1:18121", ident)
		cell := paxos.NewCell(id, store, ident, paxos.NewAcceptor(id, ident, store), nil, "127.0.0.1:50121", "http://127.0.0.1:18121")
		cli, err := server.NewBootstrapPaxosClientWithTLS(lis.Addr().String(), cliTLS)
		if err != nil {
			t.Fatalf("NewBootstrapPaxosClientWithTLS: %v", err)
		}
		joinCluster(cli, lis.Addr().String(), id, "127.0.0.1:50121", "http://127.0.0.1:18121", 0, &self, ident, store, cell, cliTLS)
		if _, _, ver, _, err := store.GetKVEntry(constants.PeersKey); err != nil || ver < 9 {
			t.Fatalf("expected valid post-join PeersKey committed at >=9, got ver=%d err=%v", ver, err)
		}
		if _, aID, _, err := store.GetAcceptorState(constants.PeersKey + "@9"); err != nil || aID == nil || aID.Number != 0 || aID.AgentId != joinIdent.AgentID() {
			t.Fatalf("expected seeded acceptor_state /_internal/peers@9, got aID=%+v err=%v", aID, err)
		}
		if m, _ := store.GetMembers(); m[joinIdent.AgentID()].ShortName != "Host" {
			t.Fatalf("expected host peer applied to store.members, got %+v", m)
		}
	})
}
