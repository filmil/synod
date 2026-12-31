// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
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
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var (
	stateDir        = flag.String("state_dir", "", "Directory for state files (required)")
	grpcAddr        = flag.String("grpc_addr", "127.0.0.1:50051", "gRPC address to listen on")
	httpAddr        = flag.String("http_addr", "127.0.0.1:8080", "HTTP address to listen on")
	peerAddr        = flag.String("peer", "", "Address of an existing peer to join the cell")
	staticPeers     = flag.String("static_peers", "", "Comma-separated static peer gRPC addresses for fixed-IP Anchor quorums")
	pingInterval    = flag.Duration("ping_interval", 2*time.Minute, "Interval to ping peers (must be > 0)")
	identityPass    = flag.String("identity_passphrase", "", "Passphrase for the agent's private key")
	trustedCertsDir = flag.String("trusted_certs_dir", "", "Directory containing trusted peer certificates")
	tlsCertFile     = flag.String("tls_cert", "", "Path to PEM TLS certificate for gRPC TLS 1.3 mTLS")
	tlsKeyFile      = flag.String("tls_key", "", "Path to PEM TLS private key for gRPC TLS 1.3 mTLS")
	tlsCAFile       = flag.String("tls_ca", "", "Path to PEM CA bundle for gRPC TLS 1.3 mTLS")
)

type validatedFlags struct {
	stateDir     string
	grpcAddr     string
	httpAddr     string
	peerAddr     string
	staticPeers  []string
	pingInterval time.Duration
	tlsCertFile  string
	tlsKeyFile   string
	tlsCAFile    string
}

func validateAgentFlags(
	rawStateDir, rawGRPCAddr, rawHTTPAddr, rawPeerAddr, rawStaticPeers string,
	rawPingInterval time.Duration,
	rawTLSCert, rawTLSKey, rawTLSCA string,
) (validatedFlags, error) {
	if rawStateDir == "" {
		return validatedFlags{}, fmt.Errorf("--state_dir is required")
	}
	absStateDir, err := validate.VerifyPathAncestorsSafe(rawStateDir)
	if err != nil {
		return validatedFlags{}, fmt.Errorf("invalid --state_dir: %w", err)
	}
	rawStateDir = absStateDir
	canonGRPC, err := validate.ValidateListenAddr(rawGRPCAddr)
	if err != nil {
		return validatedFlags{}, fmt.Errorf("invalid --grpc_addr: %w", err)
	}
	canonHTTP, err := validate.ValidateListenAddr(rawHTTPAddr)
	if err != nil {
		return validatedFlags{}, fmt.Errorf("invalid --http_addr: %w", err)
	}
	if !strings.HasSuffix(canonGRPC, ":0") && !strings.HasSuffix(canonHTTP, ":0") {
		grpcKey, gErr := validate.CanonicalEndpointKey(canonGRPC)
		httpKey, hErr := validate.CanonicalEndpointKey(canonHTTP)
		if gErr == nil && hErr == nil && grpcKey == httpKey {
			return validatedFlags{}, fmt.Errorf("--grpc_addr and --http_addr must not resolve to the same endpoint %q", grpcKey)
		}
	}
	var canonPeer string
	if rawPeerAddr != "" {
		canonPeer, err = validate.ValidatePeerAddr(rawPeerAddr)
		if err != nil {
			return validatedFlags{}, fmt.Errorf("invalid --peer: %w", err)
		}
	}
	// Validate and deduplicate static peers without stripping self yet, because
	// ListenWithRetry may fall back to an ephemeral port if canonGRPC is occupied.
	parsedStatic, err := parseStaticPeersValidated(rawStaticPeers, "")
	if err != nil {
		return validatedFlags{}, fmt.Errorf("invalid --static_peers: %w", err)
	}
	if rawPingInterval <= 0 {
		return validatedFlags{}, fmt.Errorf("--ping_interval must be positive, got %v", rawPingInterval)
	}
	tlsSet := 0
	for _, f := range []string{rawTLSCert, rawTLSKey, rawTLSCA} {
		if f != "" {
			tlsSet++
		}
	}
	if tlsSet != 0 && tlsSet != 3 {
		return validatedFlags{}, fmt.Errorf("--tls_cert, --tls_key, and --tls_ca must all be set together")
	}
	if tlsSet == 3 {
		for _, spec := range []struct {
			flagName string
			path     string
			isKey    bool
		}{
			{"--tls_cert", rawTLSCert, false},
			{"--tls_key", rawTLSKey, true},
			{"--tls_ca", rawTLSCA, false},
		} {
			var rErr error
			if spec.isKey {
				_, rErr = validate.ReadPrivateKeyFileSafe(spec.path)
			} else {
				_, rErr = validate.ReadFileSafe(spec.path)
			}
			if rErr != nil {
				return validatedFlags{}, fmt.Errorf("invalid %s: %w", spec.flagName, rErr)
			}
		}
	}
	return validatedFlags{
		stateDir:     rawStateDir,
		grpcAddr:     canonGRPC,
		httpAddr:     canonHTTP,
		peerAddr:     canonPeer,
		staticPeers:  parsedStatic,
		pingInterval: rawPingInterval,
		tlsCertFile:  rawTLSCert,
		tlsKeyFile:   rawTLSKey,
		tlsCAFile:    rawTLSCA,
	}, nil
}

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
		if shortName == "PendingName" || shortName == "" || validate.ValidateShortName(shortName) != nil {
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

type pendingTrustedPeer struct {
	id   string
	info state.PeerInfo
}

func readTrustedCertsDir(dir string) ([]pendingTrustedPeer, error) {
	if dir == "" {
		return nil, nil
	}
	absDir, err := validate.VerifyDirSafe(dir, false)
	if err != nil {
		return nil, fmt.Errorf("unsafe trusted certs dir %q: %w", dir, err)
	}
	entries, err := os.ReadDir(absDir)
	if err != nil {
		return nil, fmt.Errorf("read trusted certs dir %s: %w", absDir, err)
	}
	now := time.Now()
	var pending []pendingTrustedPeer
	for _, entry := range entries {
		if entry.Type()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("symlink not allowed in trusted certs dir: %s", filepath.Join(absDir, entry.Name()))
		}
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(absDir, entry.Name())
		certBytes, err := validate.ReadFileSafe(path)
		if err != nil {
			return nil, fmt.Errorf("read trusted cert %s: %w", path, err)
		}
		cert, err := identity.UnmarshalCertificate(certBytes)
		if err != nil {
			return nil, fmt.Errorf("unmarshal trusted cert %s: %w", path, err)
		}
		if err := validate.VerifyAgentIdentityCert(cert, now); err != nil {
			return nil, fmt.Errorf("verify trusted cert %s: %w", path, err)
		}
		peerID := (&identity.Identity{Certificate: cert}).AgentID()
		pending = append(pending, pendingTrustedPeer{
			id: peerID,
			info: state.PeerInfo{
				ShortName:   "TrustedPeer-" + peerID[:8],
				Certificate: cert.Raw,
			},
		})
	}
	return pending, nil
}

func loadTrustedCerts(dir, selfAgentID string, store *state.Store) error {
	if dir == "" {
		return nil
	}
	glog.Infof("Loading trusted certificates from: %s", dir)
	pending, err := readTrustedCertsDir(dir)
	if err != nil {
		return err
	}
	for _, p := range pending {
		if p.id == selfAgentID {
			continue
		}
		glog.Infof("Trusting peer %s", p.id)
		if err := store.AddMember(p.id, p.info); err != nil {
			return fmt.Errorf("add trusted peer %s: %w", p.id, err)
		}
	}
	return nil
}

func parseStaticPeersValidated(raw, selfAddr string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	var selfKey string
	if selfAddr != "" && !strings.HasSuffix(selfAddr, ":0") {
		if k, err := validate.CanonicalEndpointKey(selfAddr); err == nil {
			selfKey = k
		}
	}
	seen := make(map[string]bool)
	var out []string
	for _, part := range strings.Split(raw, ",") {
		addr := strings.TrimSpace(part)
		if addr == "" {
			continue
		}
		canon, err := validate.ValidatePeerAddr(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid static peer %q: %w", addr, err)
		}
		key, err := validate.CanonicalEndpointKey(canon)
		if err != nil {
			return nil, fmt.Errorf("invalid static peer %q: %w", addr, err)
		}
		if (selfKey != "" && key == selfKey) || seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, canon)
	}
	return out, nil
}

func parseStaticPeers(raw, selfAddr string) []string {
	out, err := parseStaticPeersValidated(raw, selfAddr)
	if err != nil {
		glog.Warningf("Ignoring invalid static_peers %q: %v", raw, err)
		return nil
	}
	return out
}

func dialJoinPeer(id, addr string, clientTLS *tls.Config) (*server.PaxosClient, error) {
	return server.NewBootstrapPaxosClientWithTLS(addr, clientTLS)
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
	if err == nil && len(kvResp.Value) > 0 {
		if parsed, pErr := state.ParsePeersMap(kvResp.Value); pErr == nil {
			existingPeers = parsed
		} else {
			glog.Warningf("Ignoring invalid %s response from join peer: %v", constants.PeersKey, pErr)
		}
	}
	return existingPeers
}

func isPermanentJoinRejection(msg string) bool {
	lower := strings.ToLower(msg)
	for _, marker := range []string{
		"invalid ",
		"duplicate ",
		"non-canonical ",
		"certificate ",
		"corrupt ",
		"version overflow",
		"must be ",
		"does not match ",
		"unsafe ",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func joinCluster(
	joinClient *server.PaxosClient,
	peerAddress, agentID, finalGrpcAddr, httpURL string,
	index int,
	selfInfo *state.PeerInfo,
	ident *identity.Identity,
	store *state.Store,
	cell *paxos.Cell,
	clientTLS *tls.Config,
) {
	defer joinClient.Close()

	var joinedAgentID string
	triedNames := map[string]bool{selfInfo.ShortName: true}
	nameAttempt := 0
	pickNextName := func() string {
		for offset := 1; offset <= 64; offset++ {
			cand := names.GenerateForIndex(index + nameAttempt + offset)
			if cand != "" && cand != "PendingName" && !triedNames[cand] && validate.ValidateShortName(cand) == nil {
				return cand
			}
		}
		for i := 0; i < 64; i++ {
			cand := names.Generate()
			if cand != "" && cand != "PendingName" && !triedNames[cand] && validate.ValidateShortName(cand) == nil {
				return cand
			}
		}
		return fmt.Sprintf("node-%d", index+nameAttempt+1)
	}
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
			if !strings.Contains(strings.ToLower(resp.Message), "name rejected") {
				if isPermanentJoinRejection(resp.Message) {
					return backoff.Permanent(fmt.Errorf("JoinCluster rejected: %s", resp.Message))
				}
				return fmt.Errorf("JoinCluster transiently rejected: %s", resp.Message)
			}
			nextName := pickNextName()
			if sErr := store.SetShortName(nextName); sErr != nil {
				return fmt.Errorf("failed to persist rotated short name %q: %w", nextName, sErr)
			}
			nameAttempt++
			triedNames[nextName] = true
			glog.Warningf("JoinCluster rejected: %s. Generating new name %q and retrying...", resp.Message, nextName)
			selfInfo.ShortName = nextName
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

	if err := validate.ValidateIdentifier(joinedAgentID); err != nil {
		glog.Errorf("Refusing invalid joined agent ID %q: %v", joinedAgentID, err)
		return
	}

	// Verify the host's membership view through a pinned client BEFORE adding
	// the peer locally or proposing self into /_internal/peers; fail closed on
	// any dial, signer, type, or membership validation error.
	pinnedClient, dialErr := server.NewPaxosClientWithTLS(joinedAgentID, peerAddress, clientTLS)
	if dialErr != nil {
		glog.Errorf("Failed to dial pinned join peer %s at %s: %v", joinedAgentID, peerAddress, dialErr)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	req := &paxosv1.GetKVEntryRequest{Key: constants.PeersKey}
	ident.Authenticate(req)
	kvResp, err := pinnedClient.GetKVEntry(ctx, req)
	cancel()
	_ = pinnedClient.Close()
	if err != nil {
		glog.Errorf("Failed to get peers from pinned join node %s: %v", joinedAgentID, err)
		return
	}
	if kvResp == nil {
		glog.Errorf("Pinned join node %s returned nil peers response", joinedAgentID)
		return
	}
	if kvResp.Version == 0 {
		if len(kvResp.Value) > 0 || kvResp.Type != "" {
			glog.Errorf("Pinned join node %s returned invalid version-0 peers response (type=%q len=%d)", joinedAgentID, kvResp.Type, len(kvResp.Value))
			return
		}
	} else {
		if kvResp.Type != "membership" || len(kvResp.Value) == 0 {
			glog.Errorf("Ignoring invalid peers response from %s (type=%q len=%d)", joinedAgentID, kvResp.Type, len(kvResp.Value))
			return
		}
		slotKey := fmt.Sprintf("%s@%d", constants.PeersKey, kvResp.Version)
		if _, cErr := store.CommitKVAndSeedAcceptor(
			constants.PeersKey,
			kvResp.Value,
			"membership",
			kvResp.Version,
			slotKey,
			&paxosv1.ProposalID{Number: 0, AgentId: joinedAgentID},
			kvResp.Value,
		); cErr != nil {
			glog.Errorf("Failed to commit peers KV from %s: %v", joinedAgentID, cErr)
			return
		}
	}

	if members, mErr := store.GetMembers(); mErr != nil {
		glog.Errorf("Failed to read local membership after joining %s: %v", joinedAgentID, mErr)
		return
	} else if _, exists := members[joinedAgentID]; !exists {
		canonAddr, aErr := validate.ValidatePeerAddr(peerAddress)
		if aErr != nil {
			glog.Errorf("Invalid join peer address %q for %s: %v", peerAddress, joinedAgentID, aErr)
			return
		}
		candidate := state.PeerInfo{ShortName: "Unknown", GRPCAddr: canonAddr}
		members[joinedAgentID] = candidate
		if vErr := state.ValidatePeersMap(members); vErr != nil {
			glog.Errorf("Refusing join peer %s at %s: %v", joinedAgentID, canonAddr, vErr)
			return
		}
		if err := store.AddMember(joinedAgentID, candidate); err != nil {
			glog.Errorf("Failed to add join peer to membership: %v", err)
			return
		}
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
		if err := loadTrustedCerts(trustedDir, agentID, store); err != nil {
			return false, fmt.Errorf("failed to load trusted certs: %w", err)
		}
		glog.Infof("Bootstrapping new cluster, proposing self to /_internal/peers")
		if err := cell.ProposeMembership(ctx, agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to bootstrap membership: %w", err)
		}
		return false, nil
	}

	committed, err := state.ParsePeersMap(rawPeers)
	if err != nil {
		return false, fmt.Errorf("failed to parse persisted %s: %w", constants.PeersKey, err)
	}
	if len(committed) == 0 {
		if err := store.AddMember(agentID, selfInfo); err != nil {
			return false, fmt.Errorf("failed to add self to membership: %w", err)
		}
		if err := loadTrustedCerts(trustedDir, agentID, store); err != nil {
			return false, fmt.Errorf("failed to load trusted certs: %w", err)
		}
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
	if err := loadTrustedCerts(trustedDir, agentID, store); err != nil {
		return false, fmt.Errorf("failed to load trusted certs: %w", err)
	}
	return ok && !existing.Equal(selfInfo), nil
}

func main() {
	flag.Parse()

	cfg, err := validateAgentFlags(
		*stateDir, *grpcAddr, *httpAddr, *peerAddr, *staticPeers,
		*pingInterval, *tlsCertFile, *tlsKeyFile, *tlsCAFile,
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration: %v\n", err)
		os.Exit(2)
	}
	if *trustedCertsDir != "" {
		if _, err := readTrustedCertsDir(*trustedCertsDir); err != nil {
			fmt.Fprintf(os.Stderr, "invalid --trusted_certs_dir: %v\n", err)
			os.Exit(2)
		}
	}

	absStateDir, err := filepath.Abs(cfg.stateDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid --state_dir: %v\n", err)
		os.Exit(2)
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

	grpcLis, err := server.ListenWithRetry(cfg.grpcAddr)
	if err != nil {
		glog.Errorf("Failed to create gRPC listener: %v", err)
		os.Exit(1)
	}
	finalGrpcAddr := grpcLis.Addr().String()

	httpLis, err := server.ListenWithRetry(cfg.httpAddr)
	if err != nil {
		glog.Errorf("Failed to create HTTP listener: %v", err)
		os.Exit(1)
	}
	httpURL := fmt.Sprintf("http://%s", httpLis.Addr().String())

	var serverTLS, clientTLS *tls.Config
	if cfg.tlsCertFile != "" {
		serverTLS, clientTLS, err = server.LoadMTLSConfigs(cfg.tlsCertFile, cfg.tlsKeyFile, cfg.tlsCAFile)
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

	activePeerAddr, joinClient, existingPeers, err := connectJoinPeer(cfg.peerAddr, strings.Join(cfg.staticPeers, ","), finalGrpcAddr, ident, clientTLS)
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
		if err := loadTrustedCerts(*trustedCertsDir, agentID, store); err != nil {
			glog.Errorf("Failed to load trusted certs: %v", err)
			os.Exit(1)
		}
		if joinClient != nil {
			joinCluster(joinClient, activePeerAddr, agentID, finalGrpcAddr, httpURL, len(existingPeers), &selfInfo, ident, store, cell, clientTLS)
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
	cell.StartPingLoop(ctx, cfg.pingInterval)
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
		httpSrv := server.NewHTTPServer(cfg.httpAddr, store, cell)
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
		cancel()
		if err := cell.Close(); err != nil {
			glog.Errorf("Failed to close cell during shutdown: %v", err)
		}
		if err := store.Close(); err != nil {
			glog.Errorf("Failed to close store during shutdown: %v", err)
		}
		glog.Infof("Lame duck mode finished. Shutting down gracefully.")
		os.Exit(0)
	}
}
