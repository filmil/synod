// SPDX-License-Identifier: Apache-2.0

package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"time"

	"github.com/filmil/synod/internal/validate"
)

// LoadMTLSConfigs loads a PEM leaf certificate, private key, and CA bundle,
// enforces strict ECDSA P-256, KeyUsage, EKU, SAN, critical-extension, chain,
// and TTL validation via internal/validate, and returns TLS 1.3 mutual-TLS
// configs for both gRPC servers and clients (with live VerifyPeerCertificate
// checks).
func LoadMTLSConfigs(certFile, keyFile, caFile string) (serverCfg, clientCfg *tls.Config, err error) {
	now := time.Now()
	certPEM, err := validate.ReadFileSafe(certFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read TLS cert %s: %w", certFile, err)
	}
	keyPEM, err := validate.ReadPrivateKeyFileSafe(keyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read TLS key %s: %w", keyFile, err)
	}
	caPEM, err := validate.ReadFileSafe(caFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read CA bundle %s: %w", caFile, err)
	}

	caCerts, err := validate.ParseStrictPEMCertificates(caPEM)
	if err != nil {
		return nil, nil, fmt.Errorf("parse CA bundle %s: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	for _, ca := range caCerts {
		if err := validate.VerifyMTLSCA(ca, now); err != nil {
			return nil, nil, fmt.Errorf("invalid CA certificate in %s: %w", caFile, err)
		}
		pool.AddCert(ca)
	}

	leafCerts, err := validate.ParseStrictPEMCertificates(certPEM)
	if err != nil {
		return nil, nil, fmt.Errorf("parse TLS leaf cert %s: %w", certFile, err)
	}
	if len(leafCerts) != 1 {
		return nil, nil, fmt.Errorf("expected exactly 1 PEM certificate in %s, got %d", certFile, len(leafCerts))
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	priv, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || priv.Curve != elliptic.P256() {
		return nil, nil, fmt.Errorf("TLS private key must be ECDSA P-256")
	}
	cert.Leaf = leafCerts[0]
	if err := validate.VerifyMTLSLeaf(cert.Leaf, pool, now, true, true); err != nil {
		return nil, nil, fmt.Errorf("invalid TLS leaf certificate %s: %w", certFile, err)
	}

	makePeerVerifier := func(requireServerAuth, requireClientAuth bool) func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return fmt.Errorf("missing peer TLS certificate")
			}
			leaf, pErr := x509.ParseCertificate(rawCerts[0])
			if pErr != nil || len(leaf.Raw) != len(rawCerts[0]) {
				return fmt.Errorf("invalid peer leaf DER certificate")
			}
			return validate.VerifyMTLSLeaf(leaf, pool, time.Now(), requireServerAuth, requireClientAuth)
		}
	}

	serverCfg = &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          []tls.Certificate{cert},
		ClientAuth:            tls.RequireAndVerifyClientCert,
		ClientCAs:             pool,
		VerifyPeerCertificate: makePeerVerifier(false, true),
	}
	clientCfg = &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          []tls.Certificate{cert},
		RootCAs:               pool,
		VerifyPeerCertificate: makePeerVerifier(true, false),
	}
	return serverCfg, clientCfg, nil
}
