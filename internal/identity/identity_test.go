// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"google.golang.org/protobuf/proto"
)

func TestGenerate(t *testing.T) {
	shortName := "test-agent"
	ident, err := Generate(shortName)
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	if ident == nil {
		t.Fatal("Generate() returned nil identity")
	}

	if ident.Certificate == nil {
		t.Error("Generate() returned identity with nil certificate")
	} else if ident.Certificate.Subject.CommonName != shortName {
		t.Errorf("Generate() certificate common name = %q, want %q", ident.Certificate.Subject.CommonName, shortName)
	}

	if ident.PrivateKey == nil {
		t.Error("Generate() returned identity with nil private key")
	}
}

func TestMarshalUnmarshalCertificate(t *testing.T) {
	shortName := "test-agent-cert"
	ident, err := Generate(shortName)
	if err != nil {
		t.Fatalf("Generate() failed: %v", err)
	}

	pemData := MarshalCertificate(ident.Certificate)
	if len(pemData) == 0 {
		t.Fatal("MarshalCertificate() returned empty byte slice")
	}

	cert, err := UnmarshalCertificate(pemData)
	if err != nil {
		t.Fatalf("UnmarshalCertificate() failed: %v", err)
	}

	if cert == nil {
		t.Fatal("UnmarshalCertificate() returned nil certificate")
	}

	if cert.Subject.CommonName != shortName {
		t.Errorf("UnmarshalCertificate() returned certificate with CommonName %q, want %q", cert.Subject.CommonName, shortName)
	}
}

func TestUnmarshalCertificate_Errors(t *testing.T) {
	tests := []struct {
		name    string
		pemData []byte
	}{
		{
			name:    "empty input",
			pemData: []byte(""),
		},
		{
			name:    "invalid PEM data",
			pemData: []byte("NOT A PEM"),
		},
		{
			name:    "corrupted certificate bytes",
			pemData: []byte("-----BEGIN CERTIFICATE-----\nYXNkZg==\n-----END CERTIFICATE-----"),
		},
		{
			name:    "incorrect PEM block type",
			pemData: []byte("-----BEGIN PRIVATE KEY-----\nYXNkZg==\n-----END PRIVATE KEY-----"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := UnmarshalCertificate(tt.pemData)
			if err == nil {
				t.Error("UnmarshalCertificate() expected error, got nil")
			}
		})
	}
}

func TestVerifyAuthenticatedSender(t *testing.T) {
	if verified, signer, der, err := VerifyAuthenticatedSender(nil); verified || signer != "" || der != nil || err != nil {
		t.Fatalf("nil msg = (%v, %q, %d, %v), want (false, \"\", nil, nil)", verified, signer, len(der), err)
	}

	unsigned := &paxosv1.PingRequest{AgentId: "unauth", Nonce: "n0"}
	if verified, signer, der, err := VerifyAuthenticatedSender(unsigned); verified || signer != "" || der != nil || err != nil {
		t.Fatalf("unsigned msg = (%v, %q, %d, %v), want (false, \"\", nil, nil)", verified, signer, len(der), err)
	}

	alice, err := Generate("alice")
	if err != nil {
		t.Fatalf("Generate alice: %v", err)
	}
	bob, err := Generate("bob")
	if err != nil {
		t.Fatalf("Generate bob: %v", err)
	}

	derReq := &paxosv1.PingRequest{AgentId: alice.AgentID(), Nonce: "n1"}
	alice.Authenticate(derReq)
	if verified, signer, der, err := VerifyAuthenticatedSender(derReq); err != nil || !verified || signer != alice.AgentID() || !bytes.Equal(der, alice.Certificate.Raw) {
		t.Fatalf("DER auth = (%v, %q, %d, %v), want alice", verified, signer, len(der), err)
	}

	pemReq := &paxosv1.PingRequest{AgentId: alice.AgentID(), Nonce: "n2"}
	alice.Authenticate(pemReq)
	pemReq.Auth.Certificate = MarshalCertificate(alice.Certificate)
	if verified, signer, der, err := VerifyAuthenticatedSender(pemReq); err != nil || !verified || signer != alice.AgentID() || !bytes.Equal(der, alice.Certificate.Raw) {
		t.Fatalf("PEM auth = (%v, %q, %d, %v), want canonical DER for alice", verified, signer, len(der), err)
	}

	tampered := &paxosv1.CompareAndWriteRequest{Key: "/k", NewValue: []byte("orig")}
	alice.Authenticate(tampered)
	tampered.NewValue = []byte("evil")
	if verified, signer, der, err := VerifyAuthenticatedSender(tampered); err == nil || verified || signer != "" || der != nil {
		t.Fatalf("tampered msg expected error, got (%v, %q, %d, %v)", verified, signer, len(der), err)
	}

	spoofed := &paxosv1.AcceptRequest{AgentId: bob.AgentID(), Key: "/k@1"}
	alice.Authenticate(spoofed)
	if verified, signer, der, err := VerifyAuthenticatedSender(spoofed); err == nil || verified || signer != "" || der != nil {
		t.Fatalf("spoofed agent_id expected error, got (%v, %q, %d, %v)", verified, signer, len(der), err)
	}

	emptySig := &paxosv1.PingRequest{AgentId: alice.AgentID(), Nonce: "n3"}
	alice.Authenticate(emptySig)
	emptySig.Auth.Signature = nil
	if verified, signer, der, err := VerifyAuthenticatedSender(emptySig); err == nil || verified || signer != "" || der != nil || err.Error() != "empty signature in auth field" {
		t.Fatalf("empty signature = (%v, %q, %d, %v), want error \"empty signature in auth field\"", verified, signer, len(der), err)
	}

	emptyCert := &paxosv1.PingRequest{Auth: &paxosv1.Authentication{Signature: []byte{1}}}
	if verified, signer, der, err := VerifyAuthenticatedSender(emptyCert); err == nil || verified || signer != "" || der != nil || err.Error() != "empty certificate in auth field" {
		t.Fatalf("empty cert = (%v, %q, %d, %v), want error \"empty certificate in auth field\"", verified, signer, len(der), err)
	}

	corruptCert := &paxosv1.PingRequest{Auth: &paxosv1.Authentication{Certificate: []byte("not-a-cert"), Signature: []byte{1}}}
	if verified, signer, der, err := VerifyAuthenticatedSender(corruptCert); err == nil || verified || signer != "" || der != nil {
		t.Fatalf("corrupt cert expected error, got (%v, %q, %d, %v)", verified, signer, len(der), err)
	}

	var typedNil *paxosv1.PingRequest
	if verified, signer, der, err := VerifyAuthenticatedSender(typedNil); verified || signer != "" || der != nil || err != nil {
		t.Fatalf("typed-nil msg = (%v, %q, %d, %v), want (false, \"\", nil, nil)", verified, signer, len(der), err)
	}
	if _, _, err := alice.SignMessage(typedNil); err == nil {
		t.Fatalf("expected SignMessage(typedNil) to return error")
	}
	if err := VerifyMessage(alice.Certificate, typedNil, []byte{1}); err == nil {
		t.Fatalf("expected VerifyMessage(typedNil) to return error")
	}
	alice.Authenticate(typedNil) // must not panic

	emptyAgent := &paxosv1.PingRequest{Nonce: "n4"}
	alice.Authenticate(emptyAgent)
	if verified, signer, _, err := VerifyAuthenticatedSender(emptyAgent); err != nil || !verified || signer != alice.AgentID() {
		t.Fatalf("empty agent_id = (%v, %q, %v), want (true, alice, nil)", verified, signer, err)
	}

	nestedMismatch := &paxosv1.AcceptRequest{
		AgentId:    alice.AgentID(),
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: bob.AgentID()},
		Key:        "/k@1",
	}
	alice.Authenticate(nestedMismatch)
	if verified, signer, _, err := VerifyAuthenticatedSender(nestedMismatch); err != nil || !verified || signer != alice.AgentID() {
		t.Fatalf("nested proposal_id.agent_id is documented as caller-checked; got (%v, %q, %v)", verified, signer, err)
	}
}

func TestSignAndVerifyDeterministicMapFieldsAndConcurrentSafety(t *testing.T) {
	alice, err := Generate("alice")
	if err != nil {
		t.Fatalf("Generate alice: %v", err)
	}

	keys := make(map[string]uint64, 12)
	for i := 0; i < 12; i++ {
		keys[fmt.Sprintf("/jepsen/map/key-%02d", i)] = uint64(i + 1)
	}
	syncResp := &paxosv1.SyncResponse{
		AgentId: alice.AgentID(),
		Keys:    keys,
	}
	alice.Authenticate(syncResp)
	origSig := append([]byte(nil), syncResp.GetAuth().GetSignature()...)
	origCert := append([]byte(nil), syncResp.GetAuth().GetCertificate()...)
	if len(origSig) == 0 || len(origCert) == 0 {
		t.Fatalf("expected non-empty auth signature and certificate on SyncResponse")
	}

	wireSync, err := proto.Marshal(syncResp)
	if err != nil {
		t.Fatalf("marshal SyncResponse: %v", err)
	}
	for iter := 0; iter < 100; iter++ {
		var rt paxosv1.SyncResponse
		if err := proto.Unmarshal(wireSync, &rt); err != nil {
			t.Fatalf("unmarshal SyncResponse iter %d: %v", iter, err)
		}
		if verified, signer, _, err := VerifyAuthenticatedSender(&rt); err != nil || !verified || signer != alice.AgentID() {
			t.Fatalf("SyncResponse verify iter %d = (%v, %q, %v), want (true, %q, nil)", iter, verified, signer, err, alice.AgentID())
		}
	}

	endpoints := make(map[string]*paxosv1.EndpointInfo, 6)
	for i := 0; i < 6; i++ {
		endpoints[fmt.Sprintf("peer-%02d", i)] = &paxosv1.EndpointInfo{
			HostPort: fmt.Sprintf("127.0.0.1:%d", 50000+i),
			HttpUrl:  fmt.Sprintf("http://127.0.0.1:%d", 18080+i),
		}
	}
	epResp := &paxosv1.GetPeerEndpointsResponse{
		Endpoints: endpoints,
	}
	alice.Authenticate(epResp)
	wireEP, err := proto.Marshal(epResp)
	if err != nil {
		t.Fatalf("marshal GetPeerEndpointsResponse: %v", err)
	}
	for iter := 0; iter < 100; iter++ {
		var rt paxosv1.GetPeerEndpointsResponse
		if err := proto.Unmarshal(wireEP, &rt); err != nil {
			t.Fatalf("unmarshal GetPeerEndpointsResponse iter %d: %v", iter, err)
		}
		if verified, signer, _, err := VerifyAuthenticatedSender(&rt); err != nil || !verified || signer != alice.AgentID() {
			t.Fatalf("GetPeerEndpointsResponse verify iter %d = (%v, %q, %v), want (true, %q, nil)", iter, verified, signer, err, alice.AgentID())
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8*50)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				verified, signer, _, err := VerifyAuthenticatedSender(syncResp)
				if err != nil || !verified || signer != alice.AgentID() {
					errCh <- fmt.Errorf("concurrent verify = (%v, %q, %v), want (true, %q, nil)", verified, signer, err, alice.AgentID())
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
	if !bytes.Equal(syncResp.GetAuth().GetSignature(), origSig) || !bytes.Equal(syncResp.GetAuth().GetCertificate(), origCert) {
		t.Fatalf("expected shared SyncResponse auth field to remain intact after concurrent verification")
	}

	if _, _, err := (*Identity)(nil).SignMessage(syncResp); err == nil {
		t.Fatalf("expected nil Identity SignMessage to return error")
	}
	if err := VerifyMessage(nil, syncResp, origSig); err == nil {
		t.Fatalf("expected VerifyMessage with nil cert to return error")
	}
}

func TestVerifyAuthenticatedSender_DomainSeparationAndStrictCert(t *testing.T) {
	alice, err := Generate("alice")
	if err != nil {
		t.Fatalf("Generate alice: %v", err)
	}
	if alice.Certificate.KeyUsage != x509.KeyUsageDigitalSignature {
		t.Fatalf("expected Generate KeyUsageDigitalSignature only, got %v", alice.Certificate.KeyUsage)
	}
	if ttl := alice.Certificate.NotAfter.Sub(alice.Certificate.NotBefore); ttl > 90*24*time.Hour {
		t.Fatalf("expected Generate TTL <= 90d, got %v", ttl)
	}

	// Cross-message-type replay must fail: GetPeerEndpointsRequest -> SyncRequest.
	epReq := &paxosv1.GetPeerEndpointsRequest{AgentId: alice.AgentID()}
	alice.Authenticate(epReq)
	replayedSync := &paxosv1.SyncRequest{AgentId: alice.AgentID(), Auth: epReq.Auth}
	if verified, _, _, err := VerifyAuthenticatedSender(replayedSync); err == nil || verified {
		t.Fatalf("expected GetPeerEndpointsRequest -> SyncRequest replay rejected, got verified=%v err=%v", verified, err)
	}

	// JoinClusterResponse -> AcceptedResponse replay must fail.
	jcResp := &paxosv1.JoinClusterResponse{AgentId: alice.AgentID(), Success: true}
	alice.Authenticate(jcResp)
	replayedAcc := &paxosv1.AcceptedResponse{AgentId: alice.AgentID(), Accepted: true, Auth: jcResp.Auth}
	if verified, _, _, err := VerifyAuthenticatedSender(replayedAcc); err == nil || verified {
		t.Fatalf("expected JoinClusterResponse -> AcceptedResponse replay rejected, got verified=%v err=%v", verified, err)
	}

	// Trailing DER garbage is rejected.
	derReq := &paxosv1.PingRequest{AgentId: alice.AgentID(), Nonce: "n"}
	alice.Authenticate(derReq)
	derReq.Auth.Certificate = append(append([]byte(nil), derReq.Auth.Certificate...), 0x00)
	if verified, _, _, err := VerifyAuthenticatedSender(derReq); err == nil || verified {
		t.Fatalf("expected trailing DER garbage rejected, got verified=%v err=%v", verified, err)
	}

	// Trailing PEM garbage is rejected by UnmarshalCertificate.
	pemBytes := append(MarshalCertificate(alice.Certificate), []byte("extra")...)
	if _, err := UnmarshalCertificate(pemBytes); err == nil {
		t.Fatalf("expected trailing PEM garbage rejected by UnmarshalCertificate")
	}

	// Expired cert is rejected even with valid signature.
	priv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(55),
		Subject:               pkix.Name{CommonName: "expired"},
		NotBefore:             time.Now().Add(-2 * time.Hour),
		NotAfter:              time.Now().Add(-time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	expired := &Identity{Certificate: cert, PrivateKey: priv}
	expReq := &paxosv1.PingRequest{AgentId: expired.AgentID(), Nonce: "exp"}
	expired.Authenticate(expReq)
	if verified, _, _, err := VerifyAuthenticatedSender(expReq); err == nil || verified {
		t.Fatalf("expected expired cert rejected, got verified=%v err=%v", verified, err)
	}
}

func TestGenerate_RejectsInvalidShortName(t *testing.T) {
	for _, bad := range []string{"", "ansi\x1b[31m", "bidi\u202e", "dot.name", "lead ", "trail "} {
		if _, err := Generate(bad); err == nil {
			t.Errorf("Generate(%q) unexpectedly succeeded", bad)
		}
	}
}
