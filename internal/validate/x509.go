// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"time"
)

const (
	// MaxCertTTL is the maximum permitted validity lifetime for agent identity,
	// CA, and leaf mTLS certificates (90 days).
	MaxCertTTL = 90 * 24 * time.Hour

	// CertClockSkewGrace allows slight clock skew when checking a certificate's
	// NotBefore timestamp.
	CertClockSkewGrace = 1 * time.Minute
)

func verifyP256ECDSA(cert *x509.Certificate) error {
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub == nil || pub.Curve != elliptic.P256() {
		return fmt.Errorf("certificate public key must be ECDSA P-256")
	}
	if pub.X == nil || pub.Y == nil || !elliptic.P256().IsOnCurve(pub.X, pub.Y) {
		return fmt.Errorf("certificate ECDSA P-256 public key is not on curve")
	}
	if cert.SignatureAlgorithm != x509.ECDSAWithSHA256 {
		return fmt.Errorf("certificate signature algorithm must be ECDSAWithSHA256, got %v", cert.SignatureAlgorithm)
	}
	return nil
}

func verifyCertWindowAndCriticalExt(cert *x509.Certificate, now time.Time) error {
	if len(cert.UnhandledCriticalExtensions) > 0 {
		return fmt.Errorf("certificate contains unhandled critical extensions: %v", cert.UnhandledCriticalExtensions)
	}
	if !cert.NotAfter.After(cert.NotBefore) {
		return fmt.Errorf("certificate has empty or inverted validity window")
	}
	if cert.NotAfter.Sub(cert.NotBefore) > MaxCertTTL {
		return fmt.Errorf("certificate TTL %v exceeds maximum %v", cert.NotAfter.Sub(cert.NotBefore), MaxCertTTL)
	}
	if now.Add(CertClockSkewGrace).Before(cert.NotBefore) {
		return fmt.Errorf("certificate is not yet valid (NotBefore=%s)", cert.NotBefore.Format(time.RFC3339))
	}
	if !now.Before(cert.NotAfter) {
		return fmt.Errorf("certificate has expired (NotAfter=%s)", cert.NotAfter.Format(time.RFC3339))
	}
	return nil
}

func verifyAllowedEKUs(cert *x509.Certificate, requireServerAuth, requireClientAuth bool) error {
	if len(cert.UnknownExtKeyUsage) > 0 {
		return fmt.Errorf("certificate contains unknown extended key usages: %v", cert.UnknownExtKeyUsage)
	}
	var hasServer, hasClient bool
	for _, eku := range cert.ExtKeyUsage {
		switch eku {
		case x509.ExtKeyUsageServerAuth:
			if hasServer {
				return fmt.Errorf("certificate contains duplicate ServerAuth EKU")
			}
			hasServer = true
		case x509.ExtKeyUsageClientAuth:
			if hasClient {
				return fmt.Errorf("certificate contains duplicate ClientAuth EKU")
			}
			hasClient = true
		default:
			return fmt.Errorf("certificate contains disallowed extended key usage: %v", eku)
		}
	}
	if requireServerAuth && !hasServer {
		return fmt.Errorf("certificate missing required ServerAuth EKU")
	}
	if requireClientAuth && !hasClient {
		return fmt.Errorf("certificate missing required ClientAuth EKU")
	}
	return nil
}

// VerifyAgentIdentityCertStatic validates the time-independent invariants of a
// self-signed Synod agent identity X.509 certificate so consensus membership
// verification remains deterministic across nodes and replays regardless of
// local wall-clock skew or later expiration.
//
// Parameters:
//   - cert: parsed X.509 certificate to validate.
//
// Returns nil if cert is non-nil, non-CA, ECDSA P-256 on curve, validly
// self-signed with ECDSAWithSHA256, has exact KeyUsageDigitalSignature, zero
// unhandled critical extensions, zero unknown/duplicate/disallowed EKUs (only
// ServerAuth/ClientAuth permitted), and a validity window in (0, MaxCertTTL].
func VerifyAgentIdentityCertStatic(cert *x509.Certificate) error {
	if cert == nil || len(cert.Raw) == 0 {
		return fmt.Errorf("certificate is nil or empty")
	}
	if cert.IsCA {
		return fmt.Errorf("agent identity certificate must not be a CA")
	}
	if err := verifyP256ECDSA(cert); err != nil {
		return err
	}
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		return fmt.Errorf("invalid agent identity certificate self-signature: %w", err)
	}
	if cert.KeyUsage != x509.KeyUsageDigitalSignature {
		return fmt.Errorf("agent identity certificate KeyUsage must be exactly DigitalSignature, got %v", cert.KeyUsage)
	}
	if err := verifyAllowedEKUs(cert, false, false); err != nil {
		return err
	}
	if len(cert.UnhandledCriticalExtensions) > 0 {
		return fmt.Errorf("certificate contains unhandled critical extensions: %v", cert.UnhandledCriticalExtensions)
	}
	if !cert.NotAfter.After(cert.NotBefore) {
		return fmt.Errorf("certificate has empty or inverted validity window")
	}
	if cert.NotAfter.Sub(cert.NotBefore) > MaxCertTTL {
		return fmt.Errorf("certificate TTL %v exceeds maximum %v", cert.NotAfter.Sub(cert.NotBefore), MaxCertTTL)
	}
	return nil
}

// VerifyAgentIdentityCert validates a self-signed Synod agent identity X.509
// certificate against all static invariants in VerifyAgentIdentityCertStatic
// plus active validity at now (with CertClockSkewGrace applied to NotBefore).
//
// Parameters:
//   - cert: parsed X.509 certificate to validate.
//   - now: reference time for NotBefore/NotAfter checks.
//
// Returns nil if cert satisfies all static and wall-clock validity invariants.
func VerifyAgentIdentityCert(cert *x509.Certificate, now time.Time) error {
	if err := VerifyAgentIdentityCertStatic(cert); err != nil {
		return err
	}
	if now.Add(CertClockSkewGrace).Before(cert.NotBefore) {
		return fmt.Errorf("certificate is not yet valid (NotBefore=%s)", cert.NotBefore.Format(time.RFC3339))
	}
	if !now.Before(cert.NotAfter) {
		return fmt.Errorf("certificate has expired (NotAfter=%s)", cert.NotAfter.Format(time.RFC3339))
	}
	return nil
}

// VerifyMTLSCA validates a root CA certificate used for Synod TLS 1.3 mTLS.
//
// Parameters:
//   - ca: parsed CA X.509 certificate.
//   - now: reference time for validity window checks.
//
// Returns nil if ca is an ECDSA P-256 self-signed CA certificate with
// BasicConstraintsValid && IsCA, KeyUsageCertSign (optionally with
// KeyUsageCRLSign and no other bits), no EKUs, no unhandled critical
// extensions, and validity within MaxCertTTL active at now.
func VerifyMTLSCA(ca *x509.Certificate, now time.Time) error {
	if ca == nil || len(ca.Raw) == 0 {
		return fmt.Errorf("CA certificate is nil or empty")
	}
	if !ca.BasicConstraintsValid || !ca.IsCA {
		return fmt.Errorf("CA certificate must have BasicConstraintsValid and IsCA set")
	}
	if err := verifyP256ECDSA(ca); err != nil {
		return err
	}
	if err := ca.CheckSignatureFrom(ca); err != nil {
		return fmt.Errorf("invalid CA self-signature: %w", err)
	}
	if ca.KeyUsage == 0 || ca.KeyUsage&x509.KeyUsageCertSign == 0 || ca.KeyUsage&^(x509.KeyUsageCertSign|x509.KeyUsageCRLSign) != 0 {
		return fmt.Errorf("CA certificate KeyUsage must contain CertSign (and optionally CRLSign only), got %v", ca.KeyUsage)
	}
	if len(ca.ExtKeyUsage) > 0 || len(ca.UnknownExtKeyUsage) > 0 {
		return fmt.Errorf("CA certificate must not specify extended key usages")
	}
	return verifyCertWindowAndCriticalExt(ca, now)
}

// VerifyMTLSLeaf validates a TLS 1.3 mTLS leaf certificate against pool and
// strict Synod cryptographic, KeyUsage, EKU, SAN, critical-extension, and TTL
// invariants.
//
// Parameters:
//   - leaf: parsed leaf X.509 certificate.
//   - pool: trusted root CA CertPool.
//   - now: reference time for chain and validity verification.
//   - requireServerAuth: require ExtKeyUsageServerAuth when true.
//   - requireClientAuth: require ExtKeyUsageClientAuth when true.
//
// Returns nil if leaf passes all checks and chains cleanly to pool.
func VerifyMTLSLeaf(leaf *x509.Certificate, pool *x509.CertPool, now time.Time, requireServerAuth, requireClientAuth bool) error {
	if leaf == nil || len(leaf.Raw) == 0 {
		return fmt.Errorf("leaf certificate is nil or empty")
	}
	if pool == nil {
		return fmt.Errorf("trusted CA pool is required")
	}
	if leaf.IsCA {
		return fmt.Errorf("mTLS leaf certificate must not be a CA")
	}
	if err := verifyP256ECDSA(leaf); err != nil {
		return err
	}
	if leaf.KeyUsage != x509.KeyUsageDigitalSignature {
		return fmt.Errorf("mTLS leaf KeyUsage must be exactly DigitalSignature, got %v", leaf.KeyUsage)
	}
	if err := verifyAllowedEKUs(leaf, requireServerAuth, requireClientAuth); err != nil {
		return err
	}
	if len(leaf.IPAddresses)+len(leaf.DNSNames) == 0 {
		return fmt.Errorf("mTLS leaf certificate must include at least one IP or DNS SAN")
	}
	if err := verifyCertWindowAndCriticalExt(leaf, now); err != nil {
		return err
	}
	var requiredUsages []x509.ExtKeyUsage
	if requireServerAuth {
		requiredUsages = append(requiredUsages, x509.ExtKeyUsageServerAuth)
	}
	if requireClientAuth {
		requiredUsages = append(requiredUsages, x509.ExtKeyUsageClientAuth)
	}
	if len(requiredUsages) == 0 {
		// Prevent crypto/x509 from defaulting nil KeyUsages to ServerAuth;
		// verifyAllowedEKUs above already restricts EKUs to ServerAuth/ClientAuth.
		requiredUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageAny}
	}
	verifyTime := now
	if verifyTime.Before(leaf.NotBefore) {
		verifyTime = leaf.NotBefore
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:       pool,
		CurrentTime: verifyTime,
		KeyUsages:   requiredUsages,
	}); err != nil {
		return fmt.Errorf("mTLS leaf certificate chain verification failed: %w", err)
	}
	return nil
}

// ParseStrictPEMCertificates parses one or more PEM CERTIFICATE blocks and
// rejects empty input, non-CERTIFICATE block types, PEM headers, or any
// non-whitespace trailing or interleaved bytes.
//
// Parameters:
//   - pemData: raw PEM bytes containing one or more certificates.
//
// Returns the parsed certificates, or an error if any block or surrounding byte
// is invalid.
func ParseStrictPEMCertificates(pemData []byte) ([]*x509.Certificate, error) {
	rest := pemData
	var certs []*x509.Certificate
	for {
		trimmed := bytes.TrimSpace(rest)
		if len(trimmed) == 0 {
			break
		}
		if !bytes.HasPrefix(trimmed, []byte("-----BEGIN CERTIFICATE-----\n")) &&
			!bytes.HasPrefix(trimmed, []byte("-----BEGIN CERTIFICATE-----\r\n")) {
			return nil, fmt.Errorf("unexpected non-PEM bytes or block header in certificate data")
		}
		block, next := pem.Decode(trimmed)
		if block == nil {
			return nil, fmt.Errorf("unexpected non-PEM bytes in certificate data")
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("unexpected PEM block type %q, want CERTIFICATE", block.Type)
		}
		if len(block.Headers) > 0 {
			return nil, fmt.Errorf("PEM CERTIFICATE block must not contain headers")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("failed to parse DER certificate: %w", err)
		}
		if len(cert.Raw) != len(block.Bytes) {
			return nil, fmt.Errorf("certificate DER contains trailing bytes")
		}
		certs = append(certs, cert)
		rest = next
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("no PEM CERTIFICATE blocks found")
	}
	return certs, nil
}
