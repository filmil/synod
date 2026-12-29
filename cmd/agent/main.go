// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/filmil/synod/internal/backoff"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/names"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/server"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/userapi"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var (
	stateDir        = flag.String("state_dir", "", "Directory for state files (required)")
	grpcAddr        = flag.String("grpc_addr", ":50051", "gRPC address to listen on")
	httpAddr        = flag.String("http_addr", ":8080", "HTTP address to listen on")
	peerAddr        = flag.String("peer", "", "Address of an existing peer to join the cell")
	staticPeers     = flag.String("static_peers", "", "Comma-separated static peer gRPC addresses for fixed-IP Anchor quorums")
	pingInterval    = flag.Duration("ping_interval", 2*time.Minute, "Interval to ping peers")
	identityPass    = flag.String("identity_passphrase", "", "Passphrase for the agent's private key")
	trustedCertsDir = flag.String("trusted_certs_dir", "", "Directory containing trusted peer certificates")
	tlsCertFile     = flag.String("tls_cert", "", "Path to PEM TLS certificate for gRPC TLS 1.3 mTLS")
	tlsKeyFile      = flag.String("tls_key", "", "Path to PEM TLS private key for gRPC TLS 1.3 mTLS")
	tlsCAFile       = flag.String("tls_ca", "", "Path to PEM CA bundle for gRPC TLS 1.3 mTLS")
)

func configureLogging(absStateDir string) {
	logDirSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "log_dir" {
			logDirSet = true
		}
	})
	if !logDirSet {
		flag.Set("log_dir", absStateDir)
	}
	glog.CopyStandardLogTo("INFO")
}

func resolveShortName(agentID, current string, existingPeers map[string]state.PeerInfo) string {
	index := len(existingPeers)
	shortName := current
	for {
		if shortName == "PendingName" || shortName == "" {
			shortName = names.GenerateForIndex(index)
		}
		taken := false
		for id, p := range existingPeers {
			if id != agentID && p.ShortName == shortName {
				taken = true
				break
			}
		}
		if !taken {
			return shortName
		}
		shortName = ""
	}
}

func loadTrustedCerts(dir, selfAgentID string, store *state.Store) {
	if dir == "" {
		return
	}
	glog.Infof("Loading trusted certificates from: %s", dir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		glog.Errorf("Failed to read trusted certs dir: %v", err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		certBytes, err := os.ReadFile(path)
		if err != nil {
			glog.Errorf("Failed to read cert file %s: %v", path, err)
			continue
		}
		cert, err := identity.UnmarshalCertificate(certBytes)
		if err != nil {
			glog.Errorf("Failed to unmarshal certificate %s: %v", path, err)
			continue
		}
		peerID := (&identity.Identity{Certificate: cert}).AgentID()
		if peerID != selfAgentID {
			glog.Infof("Trusting peer %s from certificate %s", peerID, entry.Name())
			store.AddMember(peerID, state.PeerInfo{
				ShortName:   "TrustedPeer-" + peerID[:8],
				Certificate: cert.Raw,
			})
		}
	}
}

func parseStaticPeers(raw, selfAddr string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		addr := strings.TrimSpace(part)
		if addr != "" && addr != selfAddr {
			out = append(out, addr)
		}
	}
	return out
}

func dialJoinPeer(id, addr string, clientTLS *tls.Config) (*server.PaxosClient, error) {
	return server.NewPaxosClientWithTLS(id, addr, clientTLS)
}

func connectJoinPeer(peerAddr, staticPeers, selfAddr string, ident *identity.Identity, clientTLS *tls.Config) (string, *server.PaxosClient, map[string]state.PeerInfo, error) {
	if peerAddr != "" {
		glog.Infof("Attempting to fetch peer info from: %s", peerAddr)
		joinClient, err := dialJoinPeer("temp-peer", peerAddr, clientTLS)
		if err != nil {
			return peerAddr, nil, nil, err
		}
		return peerAddr, joinClient, fetchExistingPeers(joinClient, ident), nil
	}
	for _, addr := range parseStaticPeers(staticPeers, selfAddr) {
		client, dialErr := dialJoinPeer("static-peer", addr, clientTLS)
		if dialErr != nil {
			continue
		}
		peers := fetchExistingPeers(client, ident)
		if len(peers) > 0 {
			glog.Infof("Discovered existing static Anchor quorum via %s (%d peers)", addr, len(peers))
			return addr, client, peers, nil
		}
		client.Close()
	}
	return "", nil, nil, nil
}

func buildSelfInfo(shortName, grpcAddr, httpURL string, ident *identity.Identity) state.PeerInfo {
	return state.PeerInfo{
		ShortName:   shortName,
		GRPCAddr:    grpcAddr,
		HTTPURL:     httpURL,
		Certificate: ident.Certificate.Raw,
	}
}

func fetchExistingPeers(joinClient *server.PaxosClient, ident *identity.Identity) map[string]state.PeerInfo {
	var existingPeers map[string]state.PeerInfo
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &paxosv1.GetKVEntryRequest{Key: constants.PeersKey}
	ident.Authenticate(req)
	kvResp, err := joinClient.GetKVEntry(ctx, req)
	if err == nil && kvResp.Value != nil {
		json.Unmarshal(kvResp.Value, &existingPeers)
	}
	return existingPeers
}

func joinCluster(
	joinClient *server.PaxosClient,
	peerAddress, agentID, finalGrpcAddr, httpURL string,
	index int,
	selfInfo *state.PeerInfo,
	ident *identity.Identity,
	store *state.Store,
	cell *paxos.Cell,
) {
	defer joinClient.Close()

	var joinedAgentID string
	bo := backoff.New()
	bo.MaxElapsedTime = 2 * time.Minute

	err := bo.Retry(context.Background(), "JoinCluster", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		req := &paxosv1.JoinClusterRequest{
			AgentId:   agentID,
			HostPort:  finalGrpcAddr,
			ShortName: selfInfo.ShortName,
			HttpUrl:   httpURL,
		}
		ident.Authenticate(req)

		resp, err := joinClient.JoinCluster(ctx, req)
		if err != nil {
			return fmt.Errorf("JoinCluster failed: %w", err)
		}
		if !resp.Success {
			glog.Warningf("JoinCluster rejected: %s. Generating new name and retrying...", resp.Message)
			selfInfo.ShortName = names.GenerateForIndex(index)
			store.SetShortName(selfInfo.ShortName)
			glog.V(2).Infof("Returns error to trigger backoff retry: JoinCluster rejected: %s", resp.Message)
			return fmt.Errorf("JoinCluster rejected: %s", resp.Message)
		}
		glog.Infof("Successfully joined cluster via %s", resp.AgentId)
		joinedAgentID = resp.AgentId
		return nil
	})
	if err != nil {
		glog.Errorf("Failed to join cluster after retries: %v", err)
	}
	if joinedAgentID == "" {
		return
	}

	if err := store.AddMember(joinedAgentID, state.PeerInfo{ShortName: "Unknown", GRPCAddr: peerAddress}); err != nil {
		glog.Errorf("Failed to add join peer to membership: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	req := &paxosv1.GetKVEntryRequest{Key: constants.PeersKey}
	ident.Authenticate(req)
	kvResp, err := joinClient.GetKVEntry(ctx, req)
	cancel()
	if err != nil {
		glog.Errorf("Failed to get peers from join node: %v", err)
	} else if kvResp.Value != nil {
		if kvResp.Version > 0 {
			slotKey := fmt.Sprintf("%s@%d", constants.PeersKey, kvResp.Version)
			if err := store.SetAcceptedValue(slotKey, &paxosv1.ProposalID{Number: kvResp.Version, AgentId: joinedAgentID}, kvResp.Value); err != nil {
				glog.Errorf("Failed to set accepted value for peers: %v", err)
			}
		}
		if err := store.CommitKV(constants.PeersKey, kvResp.Value, "membership", kvResp.Version); err != nil {
			glog.Errorf("Failed to commit peers KV: %v", err)
		}
		cell.ApplyMembershipChange(kvResp.Value)
	}

	glog.Infof("Proposing newly joined node self to /_internal/peers")
	if err := cell.ProposeMembership(context.Background(), agentID, *selfInfo); err != nil {
		glog.Errorf("Failed to add self to membership after joining: %v", err)
	}
}

func bootstrapOrResumeMembership(
	ctx context.Context,
	agentID string,
	selfInfo state.PeerInfo,
	trustedDir string,
	store *state.Store,
	cell *paxos.Cell,
) (needsAsyncSelfUpdate bool, err error) {
	rawPeers, _, peersVer, peersDeleted, err := store.GetKVEntry(constants.PeersKey)
	if err != nil {
		return false, fmt.Errorf("failed to read persisted %s: %w", constants.PeersKey, err)
	}
	if peersVer == 0 || peersDeleted || len(rawPeers) == 0 {
		if err := store.AddMember(agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to add self to membership: %w", err)
		}
		loadTrustedCerts(trustedDir, agentID, store)
		glog.Infof("Bootstrapping new cluster, proposing self to /_internal/peers")
		if err := cell.ProposeMembership(ctx, agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to bootstrap membership: %w", err)
		}
		return false, nil
	}

	var committed map[string]state.PeerInfo
	if err := json.Unmarshal(rawPeers, &committed); err != nil {
		return false, fmt.Errorf("failed to unmarshal persisted %s: %w", constants.PeersKey, err)
	}
	if len(committed) == 0 {
		if err := store.AddMember(agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to add self to membership: %w", err)
		}
		loadTrustedCerts(trustedDir, agentID, store)
		glog.Infof("Bootstrapping new cluster (empty %s), proposing self", constants.PeersKey)
		if err := cell.ProposeMembership(ctx, agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to bootstrap membership: %w", err)
		}
		return false, nil
	}
	cell.ApplyMembershipChange(rawPeers)
	existing, ok := committed[agentID]
	if ok {
		if err := store.AddMember(agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to update local self membership: %w", err)
		}
	}
	loadTrustedCerts(trustedDir, agentID, store)
	return ok && !existing.Equal(selfInfo), nil
}

func main() {
	flag.Parse()

	if *stateDir == "" {
		glog.Error("--state_dir is required")
		os.Exit(1)
	}

	absStateDir, err := filepath.Abs(*stateDir)
	if err != nil {
		glog.Errorf("Failed to resolve absolute path for state_dir: %v", err)
		os.Exit(1)
	}
	configureLogging(absStateDir)

	store, err := state.NewStore(absStateDir)
	if err != nil {
		glog.Errorf("Failed to initialize state store: %v", err)
		os.Exit(1)
	}
	defer store.Close()

	agentID, shortName, err := store.InitializeAgentID(*identityPass)
	if err != nil {
		glog.Errorf("Failed to get agent ID: %v", err)
		os.Exit(1)
	}

	ident, err := store.GetIdentity(*identityPass)
	if err != nil {
		glog.Errorf("Failed to get identity: %v", err)
		os.Exit(1)
	}

	grpcLis, err := server.ListenWithRetry(*grpcAddr)
	if err != nil {
		glog.Errorf("Failed to create gRPC listener: %v", err)
		os.Exit(1)
	}
	finalGrpcAddr := grpcLis.Addr().String()

	httpLis, err := server.ListenWithRetry(*httpAddr)
	if err != nil {
		glog.Errorf("Failed to create HTTP listener: %v", err)
		os.Exit(1)
	}
	httpURL := fmt.Sprintf("http://%s", httpLis.Addr().String())

	var serverTLS, clientTLS *tls.Config
	if *tlsCertFile != "" || *tlsKeyFile != "" || *tlsCAFile != "" {
		serverTLS, clientTLS, err = server.LoadMTLSConfigs(*tlsCertFile, *tlsKeyFile, *tlsCAFile)
		if err != nil {
			glog.Errorf("Failed to load TLS 1.3 mTLS configs: %v", err)
			os.Exit(1)
		}
		glog.Info("Enabled gRPC TLS 1.3 mutual TLS")
	}

	peerFactory := func(id, addr string) (paxos.PeerClient, error) {
		return server.NewPaxosClientWithTLS(id, addr, clientTLS)
	}

	acceptor := paxos.NewAcceptor(agentID, ident, store)
	cell := paxos.NewCell(agentID, store, ident, acceptor, peerFactory, finalGrpcAddr, httpURL)
	paxosSrv := server.NewPaxosServer(agentID, ident, store, acceptor, cell)

	uAPI := userapi.New(cell)
	cell.SetLockChecker(func(ctx context.Context, key string) error {
		return uAPI.CheckLocks(ctx, key)
	})

	activePeerAddr, joinClient, existingPeers, err := connectJoinPeer(*peerAddr, *staticPeers, finalGrpcAddr, ident, clientTLS)
	if err != nil {
		glog.Errorf("Failed to connect to join peer %s: %v", activePeerAddr, err)
	}

	shortName = resolveShortName(agentID, shortName, existingPeers)
	if err := store.SetShortName(shortName); err != nil {
		glog.Errorf("Failed to set new short name: %v", err)
	}

	glog.Infof("Starting Synod agent with ID: %s, Name: %s", agentID, shortName)

	selfInfo := buildSelfInfo(shortName, finalGrpcAddr, httpURL, ident)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var needsAsyncSelfUpdate bool
	if activePeerAddr != "" {
		if err := store.AddMember(agentID, selfInfo); err != nil {
			glog.Errorf("Failed to add self to membership: %v", err)
			os.Exit(1)
		}
		loadTrustedCerts(*trustedCertsDir, agentID, store)
		if joinClient != nil {
			joinCluster(joinClient, activePeerAddr, agentID, finalGrpcAddr, httpURL, len(existingPeers), &selfInfo, ident, store, cell)
		}
	} else {
		needsAsyncSelfUpdate, err = bootstrapOrResumeMembership(ctx, agentID, selfInfo, *trustedCertsDir, store, cell)
		if err != nil {
			glog.Errorf("%v", err)
			os.Exit(1)
		}
	}

	cell.SetSelfInfo(selfInfo)
	if needsAsyncSelfUpdate {
		go func() {
			if err := cell.ProposeMembership(ctx, agentID, selfInfo); err != nil {
				glog.Warningf("Background self-membership update deferred: %v", err)
			}
		}()
	}
	cell.StartSyncLoop(ctx, 5*time.Second)
	cell.StartPingLoop(ctx, *pingInterval)
	cell.StartEndpointSyncLoop(ctx, 30*time.Second)
	cell.StartSelfCheckLoop(ctx, 30*time.Second)

	errChan := make(chan error, 2)

	go func() {
		var srvOpts []grpc.ServerOption
		if serverTLS != nil {
			srvOpts = append(srvOpts, grpc.Creds(credentials.NewTLS(serverTLS)))
		}
		if err := server.RunGRPCServerWithOptions(ctx, grpcLis, paxosSrv, srvOpts...); err != nil {
			errChan <- err
		}
	}()

	go func() {
		httpSrv := server.NewHTTPServer(*httpAddr, store, cell)
		if err := httpSrv.Run(httpLis); err != nil {
			errChan <- err
		}
	}()

	glog.Infof("\n\nSynod agent is up and running\n"+
		"--------------------------------------------------\n"+
		"Agent ID:   %s\n"+
		"Short Name: %s\n"+
		"gRPC Addr:  %s\n"+
		"HTTP URL:   %s\n"+
		"--------------------------------------------------\n",
		agentID, selfInfo.ShortName, finalGrpcAddr, httpURL)

	select {
	case err := <-errChan:
		glog.Errorf("Server error: %v", err)
		os.Exit(1)
	case <-cell.ShutdownChan:
		glog.Infof("Shutdown triggered: entering lame duck mode for 1 minute")
		grpcLis.Close()
		httpLis.Close()
		time.Sleep(1 * time.Minute)
		glog.Infof("Lame duck mode finished. Shutting down gracefully.")
		os.Exit(0)
	}
}
