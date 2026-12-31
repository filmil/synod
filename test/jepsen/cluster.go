// SPDX-License-Identifier: Apache-2.0

package jepsen

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/server"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/userapi"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// ClusterOptions configures a Jepsen test cell of Synod nodes.
type ClusterOptions struct {
	// NumNodes is the initial cluster size (typically 3 or 5).
	NumNodes int
	// EnableMTLS turns on TLS 1.3 mutual TLS across all gRPC servers and clients.
	EnableMTLS bool
	// SyncInterval controls each node's background SyncWithPeers period (0 disables).
	SyncInterval time.Duration
	// PingInterval controls each node's background PingPeers period (0 disables).
	PingInterval time.Duration
}

// MTLSBundle holds PEM files for an ephemeral test CA and leaf certificate.
type MTLSBundle struct {
	// CAFile is the path to the PEM-encoded root CA certificate.
	CAFile string
	// CertFile is the path to the PEM-encoded leaf certificate (SAN 127.0.0.1).
	CertFile string
	// KeyFile is the path to the PEM-encoded ECDSA private key.
	KeyFile string
	// ServerTLS is the loaded server TLS 1.3 mTLS configuration.
	ServerTLS *tls.Config
	// ClientTLS is the loaded client TLS 1.3 mTLS configuration.
	ClientTLS *tls.Config
}

// GenerateMTLSBundle creates an ephemeral P-256 CA and loopback leaf cert on disk.
//
// Parameters:
//   - t: testing handle for temp directory management.
//
// Returns the populated MTLSBundle.
func GenerateMTLSBundle(t *testing.T) *MTLSBundle {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Synod Jepsen Root CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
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
		Subject:      pkix.Name{CommonName: "synod-jepsen-node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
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
	certFile := filepath.Join(dir, "node.pem")
	keyFile := filepath.Join(dir, "node.key")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write ca.pem: %v", err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
		t.Fatalf("write node.pem: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600); err != nil {
		t.Fatalf("write node.key: %v", err)
	}

	srvTLS, cliTLS, err := server.LoadMTLSConfigs(certFile, keyFile, caFile)
	if err != nil {
		t.Fatalf("LoadMTLSConfigs: %v", err)
	}
	return &MTLSBundle{
		CAFile:    caFile,
		CertFile:  certFile,
		KeyFile:   keyFile,
		ServerTLS: srvTLS,
		ClientTLS: cliTLS,
	}
}

// JepsenNode represents one running Synod agent wired into a JepsenCluster.
type JepsenNode struct {
	// Index is the node's 0-based position in the cluster.
	Index int
	// ID is the persistent cryptographic agent ID.
	ID string
	// ShortName is the node's human-readable cell name.
	ShortName string
	// StateDir is the persistent SQLite state directory on disk.
	StateDir string
	// RealGRPCAddr is the node's actual local TCP listener address.
	RealGRPCAddr string
	// Store is the node's SQLite state handle.
	Store *state.Store
	// Ident is the node's ECDSA signing identity.
	Ident *identity.Identity
	// Acceptor is the node's Paxos Phase 1b/2b acceptor.
	Acceptor *paxos.Acceptor
	// Cell is the node's Paxos coordinator.
	Cell *paxos.Cell
	// Server is the node's gRPC server handler.
	Server *server.PaxosServer

	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	lis     net.Listener
	done    chan struct{}
}

// Stop terminates the node's gRPC listener, background loops, and SQLite store
// (simulating an abrupt node crash). It is safe to call multiple times.
func (n *JepsenNode) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	cancel := n.cancel
	lis := n.lis
	done := n.done
	cell := n.Cell
	store := n.Store
	n.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if lis != nil {
		_ = lis.Close()
	}
	// Close cell before waiting on done so hung outbound PeerClient RPCs abort
	// promptly instead of stalling Stop() for the full 5s server wait.
	if cell != nil {
		if err := cell.Close(); err != nil {
			glog.Warningf("JepsenNode(%d): cell.Close error: %v", n.Index, err)
		}
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}
	if store != nil {
		_ = store.Close()
	}
}

// JepsenCluster coordinates an N-node Synod cell routed through a directional
// NemesisMesh so any link can be partitioned, blackholed, or delayed.
type JepsenCluster struct {
	t         *testing.T
	opts      ClusterOptions
	mtls      *MTLSBundle
	mu        sync.RWMutex
	idToIndex map[string]int
	userConns []*grpc.ClientConn

	// Nodes holds the N active JepsenNode instances indexed 0..N-1.
	Nodes []*JepsenNode
	// Mesh holds the N x N directional TCP fault-injection proxy matrix.
	Mesh *NemesisMesh
	// UserClient holds per-node gRPC UserServiceClient handles indexed 0..N-1.
	UserClient []paxosv1.UserServiceClient
}

// NewJepsenCluster boots and forms an N-node Synod cluster routed via NemesisMesh.
//
// Parameters:
//   - t: testing handle for assertions and automatic teardown.
//   - opts: cluster size, mTLS, and background loop intervals.
//
// Returns the ready JepsenCluster with per-node UserServiceClient handles.
func NewJepsenCluster(t *testing.T, opts ClusterOptions) *JepsenCluster {
	t.Helper()
	if opts.NumNodes < 1 {
		t.Fatalf("NumNodes must be >= 1, got %d", opts.NumNodes)
	}
	c := &JepsenCluster{
		t:          t,
		opts:       opts,
		Nodes:      make([]*JepsenNode, opts.NumNodes),
		idToIndex:  make(map[string]int, opts.NumNodes),
		userConns:  make([]*grpc.ClientConn, opts.NumNodes),
		UserClient: make([]paxosv1.UserServiceClient, opts.NumNodes),
	}
	if opts.EnableMTLS {
		c.mtls = GenerateMTLSBundle(t)
	}

	// Step 1: bind listeners and initialize stores/identities so we know all real addresses and IDs.
	realAddrs := make([]string, opts.NumNodes)
	for i := 0; i < opts.NumNodes; i++ {
		dir := t.TempDir()
		c.Nodes[i] = c.bootNodeOnDir(i, dir, "")
		realAddrs[i] = c.Nodes[i].RealGRPCAddr
		c.idToIndex[c.Nodes[i].ID] = i
	}

	// Step 2: create the N x N directional NemesisMesh in front of all real addresses.
	c.Mesh = NewNemesisMesh(t, realAddrs)

	// Step 3: seed uniform initial membership across all nodes and start background loops + user clients.
	initialMembers := make(map[string]state.PeerInfo, opts.NumNodes)
	for i, n := range c.Nodes {
		initialMembers[n.ID] = state.PeerInfo{
			ShortName:   n.ShortName,
			GRPCAddr:    n.RealGRPCAddr,
			HTTPURL:     fmt.Sprintf("http://127.0.0.1:%d", 18080+i),
			Certificate: n.Ident.Certificate.Raw,
		}
	}

	// Bootstrap membership via node 0's Paxos proposer so `/_internal/peers` has a real consensus version.
	for _, n := range c.Nodes {
		_ = n.Store.AddMember(n.ID, initialMembers[n.ID])
		n.Cell.SetSelfInfo(initialMembers[n.ID])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Nodes[0].Cell.ProposeMembership(ctx, c.Nodes[0].ID, initialMembers[c.Nodes[0].ID]); err != nil {
		t.Fatalf("bootstrap node 0 membership: %v", err)
	}
	for i := 1; i < opts.NumNodes; i++ {
		n := c.Nodes[i]
		if err := c.Nodes[0].Cell.ProposeMembership(ctx, n.ID, initialMembers[n.ID]); err != nil {
			t.Fatalf("admit node %d membership: %v", i, err)
		}
		// Mirror cmd/agent's JoinCluster fetch so node i recognizes node 0's
		// authenticated Prepare/Accept RPCs while admitting subsequent nodes.
		curBlob, _, curVer, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
		if err != nil || len(curBlob) == 0 {
			t.Fatalf("read peers KV after admitting node %d: val=%d err=%v", i, len(curBlob), err)
		}
		if err := n.Store.CommitKV(constants.PeersKey, curBlob, "membership", curVer); err != nil {
			t.Fatalf("seed peers KV on node %d after admit: %v", i, err)
		}
		n.Cell.ApplyMembershipChange(curBlob)
	}

	// Replicate initial `/_internal/peers` entry to nodes 1..N-1 and start loops.
	peersBlob, _, peersVer, _, err := c.Nodes[0].Store.GetKVEntry(constants.PeersKey)
	if err != nil || len(peersBlob) == 0 {
		t.Fatalf("read initial peers KV: val=%d err=%v", len(peersBlob), err)
	}
	for i := 1; i < opts.NumNodes; i++ {
		n := c.Nodes[i]
		if err := n.Store.CommitKV(constants.PeersKey, peersBlob, "membership", peersVer); err != nil {
			t.Fatalf("seed peers KV on node %d: %v", i, err)
		}
		n.Cell.ApplyMembershipChange(peersBlob)
	}

	for i, n := range c.Nodes {
		n.Cell.SyncWithPeers(ctx)
		c.startNodeLoops(n)
		c.dialUserClient(i, n.RealGRPCAddr)
	}

	t.Cleanup(c.Close)
	return c
}

func (c *JepsenCluster) bootNodeOnDir(idx int, dir string, fixedAddr string) *JepsenNode {
	c.t.Helper()
	if fixedAddr == "" {
		fixedAddr = "127.0.0.1:0"
	}
	lis, err := net.Listen("tcp", fixedAddr)
	if err != nil {
		c.t.Fatalf("listen node %d (%s): %v", idx, fixedAddr, err)
	}
	realAddr := lis.Addr().String()

	store, err := state.NewStore(dir)
	if err != nil {
		_ = lis.Close()
		c.t.Fatalf("NewStore node %d: %v", idx, err)
	}
	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		_ = store.Close()
		_ = lis.Close()
		c.t.Fatalf("InitializeAgentID node %d: %v", idx, err)
	}
	shortName := fmt.Sprintf("node-%d", idx)
	if err := store.SetShortName(shortName); err != nil {
		_ = store.Close()
		_ = lis.Close()
		c.t.Fatalf("SetShortName node %d: %v", idx, err)
	}
	ident, err := store.GetIdentity("")
	if err != nil {
		_ = store.Close()
		_ = lis.Close()
		c.t.Fatalf("GetIdentity node %d: %v", idx, err)
	}

	fromIdx := idx
	peerFactory := func(targetID, rawAddr string) (paxos.PeerClient, error) {
		dialAddr := rawAddr
		if c.Mesh != nil {
			c.mu.RLock()
			toIdx, ok := c.idToIndex[targetID]
			c.mu.RUnlock()
			if ok && toIdx != fromIdx {
				dialAddr = c.Mesh.Link(fromIdx, toIdx).Addr()
			}
		}
		var cliTLS *tls.Config
		if c.mtls != nil {
			cliTLS = c.mtls.ClientTLS
		}
		return server.NewPaxosClientWithTLS(targetID, dialAddr, cliTLS)
	}

	acceptor := paxos.NewAcceptor(agentID, ident, store)
	httpURL := fmt.Sprintf("http://127.0.0.1:%d", 18080+idx)
	cell := paxos.NewCell(agentID, store, ident, acceptor, peerFactory, realAddr, httpURL)
	srv := server.NewPaxosServer(agentID, ident, store, acceptor, cell)
	uAPI := userapi.New(cell)
	cell.SetLockChecker(func(ctx context.Context, key string) error {
		return uAPI.CheckLocks(ctx, key)
	})

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var extraOpts []grpc.ServerOption
	if c.mtls != nil {
		extraOpts = append(extraOpts, grpc.Creds(credentials.NewTLS(c.mtls.ServerTLS)))
	}
	go func() {
		defer close(done)
		_ = server.RunGRPCServerWithOptions(runCtx, lis, srv, extraOpts...)
	}()

	return &JepsenNode{
		Index:        idx,
		ID:           agentID,
		ShortName:    shortName,
		StateDir:     dir,
		RealGRPCAddr: realAddr,
		Store:        store,
		Ident:        ident,
		Acceptor:     acceptor,
		Cell:         cell,
		Server:       srv,
		cancel:       cancel,
		lis:          lis,
		done:         done,
	}
}

func (c *JepsenCluster) startNodeLoops(n *JepsenNode) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	// Derive loop context tied to node lifetime by watching a child context canceled in Stop.
	loopCtx, loopCancel := context.WithCancel(context.Background())
	prevCancel := n.cancel
	n.cancel = func() {
		loopCancel()
		if prevCancel != nil {
			prevCancel()
		}
	}
	if c.opts.SyncInterval > 0 {
		n.Cell.StartSyncLoop(loopCtx, c.opts.SyncInterval)
	}
	if c.opts.PingInterval > 0 {
		n.Cell.StartPingLoop(loopCtx, c.opts.PingInterval)
	}
}

func (c *JepsenCluster) dialUserClient(idx int, addr string) {
	creds := insecure.NewCredentials()
	if c.mtls != nil {
		creds = credentials.NewTLS(c.mtls.ClientTLS)
	}
	if c.userConns[idx] != nil {
		_ = c.userConns[idx].Close()
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		c.t.Fatalf("dial user client %d: %v", idx, err)
	}
	c.userConns[idx] = conn
	c.UserClient[idx] = paxosv1.NewUserServiceClient(conn)
}

// RestartNode simulates crashing and restarting the node at 0-based index idx
// on its existing persistent SQLite StateDir, rebinding its previous TCP port
// when available and returning the newly booted JepsenNode.
func (c *JepsenCluster) RestartNode(idx int) *JepsenNode {
	c.t.Helper()
	c.mu.RLock()
	old := c.Nodes[idx]
	c.mu.RUnlock()
	dir := old.StateDir
	prevAddr := old.RealGRPCAddr
	oldDone := old.done
	old.Stop()
	if oldDone != nil {
		select {
		case <-oldDone:
		default:
			c.t.Fatalf("node %d did not stop cleanly before restart", idx)
		}
	}

	restarted := c.bootNodeOnDir(idx, dir, prevAddr)
	restarted.Cell.SetSelfInfo(state.PeerInfo{
		ShortName:   restarted.ShortName,
		GRPCAddr:    restarted.RealGRPCAddr,
		HTTPURL:     fmt.Sprintf("http://127.0.0.1:%d", 18080+idx),
		Certificate: restarted.Ident.Certificate.Raw,
	})
	c.mu.Lock()
	c.Nodes[idx] = restarted
	c.idToIndex[restarted.ID] = idx
	c.mu.Unlock()
	c.startNodeLoops(restarted)
	c.dialUserClient(idx, restarted.RealGRPCAddr)
	return restarted
}

// Close stops all nodes and closes all client gRPC channels.
func (c *JepsenCluster) Close() {
	for i, conn := range c.userConns {
		if conn != nil {
			_ = conn.Close()
			c.userConns[i] = nil
		}
	}
	for _, n := range c.Nodes {
		if n != nil {
			n.Stop()
		}
	}
}
