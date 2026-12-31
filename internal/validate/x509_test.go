// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"
)

func mustMintCert(t *testing.T, tmpl, parent *x509.Certificate, pub any, signer any) *x509.Certificate {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return cert
}

func TestVerifyAgentIdentityCert(t *testing.T) {
	now := time.Now()
	p256, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey P-256: %v", err)
	}
	base := func() *x509.Certificate {
		return &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: "agent"},
			NotBefore:             now.Add(-time.Minute),
			NotAfter:              now.Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true,
			IsCA:                  false,
		}
	}

	valid := mustMintCert(t, base(), base(), &p256.PublicKey, p256)
	if err := VerifyAgentIdentityCert(valid, now); err != nil {
		t.Fatalf("expected valid agent cert to pass, got %v", err)
	}

	// Empty EKU is allowed for self-signed identity certs.
	noEKU := base()
	noEKU.ExtKeyUsage = nil
	if err := VerifyAgentIdentityCert(mustMintCert(t, noEKU, noEKU, &p256.PublicKey, p256), now); err != nil {
		t.Fatalf("expected empty-EKU self-signed cert to pass, got %v", err)
	}

	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)

	isCA := base()
	isCA.IsCA = true
	extraKU := base()
	extraKU.KeyUsage = x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment
	emailEKU := base()
	emailEKU.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageEmailProtection}
	dupEKU := base()
	dupEKU.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageServerAuth}
	anyEKU := base()
	anyEKU.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageAny}
	critExt := base()
	critExt.ExtraExtensions = []pkix.Extension{{Id: []int{1, 2, 840, 113549, 1, 9, 99999}, Critical: true, Value: []byte{0x05, 0x00}}}
	tooLong := base()
	tooLong.NotAfter = tooLong.NotBefore.Add(365 * 24 * time.Hour)
	expired := base()
	expired.NotBefore = now.Add(-2 * time.Hour)
	expired.NotAfter = now.Add(-time.Hour)
	future := base()
	future.NotBefore = now.Add(time.Hour)
	future.NotAfter = now.Add(2 * time.Hour)

	badCerts := []struct {
		name string
		cert *x509.Certificate
	}{
		{"nil", nil},
		{"P-384", mustMintCert(t, base(), base(), &p384.PublicKey, p384)},
		{"RSA", mustMintCert(t, base(), base(), &rsaKey.PublicKey, rsaKey)},
		{"IsCA", mustMintCert(t, isCA, isCA, &p256.PublicKey, p256)},
		{"KeyEncipherment", mustMintCert(t, extraKU, extraKU, &p256.PublicKey, p256)},
		{"EmailProtection", mustMintCert(t, emailEKU, emailEKU, &p256.PublicKey, p256)},
		{"DuplicateEKU", mustMintCert(t, dupEKU, dupEKU, &p256.PublicKey, p256)},
		{"AnyEKU", mustMintCert(t, anyEKU, anyEKU, &p256.PublicKey, p256)},
		{"UnknownCriticalOID", mustMintCert(t, critExt, critExt, &p256.PublicKey, p256)},
		{"TTL365d", mustMintCert(t, tooLong, tooLong, &p256.PublicKey, p256)},
		{"Expired", mustMintCert(t, expired, expired, &p256.PublicKey, p256)},
		{"Future", mustMintCert(t, future, future, &p256.PublicKey, p256)},
	}
	for _, tc := range badCerts {
		if err := VerifyAgentIdentityCert(tc.cert, now); err == nil {
			t.Errorf("VerifyAgentIdentityCert(%s) succeeded, want error", tc.name)
		}
	}

	// Forged signature (signed by wrong key) fails.
	other, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	forged := mustMintCert(t, base(), base(), &p256.PublicKey, other)
	if err := VerifyAgentIdentityCert(forged, now); err == nil {
		t.Errorf("VerifyAgentIdentityCert(forged) succeeded, want error")
	}
}

func TestVerifyMTLSCAAndLeafAndStrictPEM(t *testing.T) {
	now := time.Now()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	ca := mustMintCert(t, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err := VerifyMTLSCA(ca, now); err != nil {
		t.Fatalf("VerifyMTLSCA valid failed: %v", err)
	}
	badCA := *caTmpl
	badCA.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if err := VerifyMTLSCA(mustMintCert(t, &badCA, &badCA, &caKey.PublicKey, caKey), now); err == nil {
		t.Errorf("expected CA with EKU to be rejected")
	}

	pool := x509.NewCertPool()
	pool.AddCert(ca)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "leaf"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
	}
	leaf := mustMintCert(t, leafTmpl, ca, &leafKey.PublicKey, caKey)
	if err := VerifyMTLSLeaf(leaf, pool, now, true, true); err != nil {
		t.Fatalf("VerifyMTLSLeaf valid failed: %v", err)
	}
	noSAN := *leafTmpl
	noSAN.IPAddresses = nil
	if err := VerifyMTLSLeaf(mustMintCert(t, &noSAN, ca, &leafKey.PublicKey, caKey), pool, now, true, true); err == nil {
		t.Errorf("expected leaf without SAN to be rejected")
	}

	goodPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw})
	if certs, err := ParseStrictPEMCertificates(goodPEM); err != nil || len(certs) != 1 {
		t.Fatalf("ParseStrictPEMCertificates valid = (%d, %v)", len(certs), err)
	}
	if _, err := ParseStrictPEMCertificates(append(append([]byte(nil), goodPEM...), []byte("garbage")...)); err == nil {
		t.Errorf("expected trailing garbage after PEM to be rejected")
	}
	withHdr := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Headers: map[string]string{"X-Test": "1"}, Bytes: leaf.Raw})
	if _, err := ParseStrictPEMCertificates(withHdr); err == nil {
		t.Errorf("expected PEM CERTIFICATE with headers to be rejected")
	}
}
