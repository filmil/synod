// SPDX-License-Identifier: Apache-2.0

package identity

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"time"

	"github.com/filmil/synod/internal/validate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const messageAuthDomainPrefix = "synod-auth-v2\x00"

// Identity represents the cryptographic identity of an agent.
type Identity struct {
	Certificate *x509.Certificate
	PrivateKey  crypto.PrivateKey
}

// Generate creates a new self-signed X.509 certificate and ECDSA private key.
func Generate(shortName string) (*Identity, error) {
	if err := validate.ValidateShortName(shortName); err != nil {
		return nil, fmt.Errorf("invalid short name for identity: %w", err)
	}
	priv, err := newPrivateKey()
	if err != nil {
		return nil, err
	}

	template, err := newCertificateTemplate(shortName)
	if err != nil {
		return nil, err
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		return nil, fmt.Errorf("failed to create certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(derBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse certificate: %w", err)
	}

	return &Identity{
		Certificate: cert,
		PrivateKey:  priv,
	}, nil
}

// AgentID derives a unique agent ID from the certificate's public key.
func (i *Identity) AgentID() string {
	pubBytes, err := x509.MarshalPKIXPublicKey(i.Certificate.PublicKey)
	if err != nil {
		// This should not happen with a valid certificate
		return ""
	}
	hash := sha256.Sum256(pubBytes)
	return hex.EncodeToString(hash[:])
}

// Sign creates a signature for the given data using the private key.
func (i *Identity) Sign(data []byte) ([]byte, error) {
	hash := sha256.Sum256(data)
	switch priv := i.PrivateKey.(type) {
	case *ecdsa.PrivateKey:
		r, s, err := ecdsa.Sign(rand.Reader, priv, hash[:])
		if err != nil {
			return nil, err
		}
		return asn1.Marshal(struct{ R, S *big.Int }{r, s})
	default:
		return nil, fmt.Errorf("unsupported private key type: %T", i.PrivateKey)
	}
}

// Verify checks a signature against the given data and certificate.
func Verify(cert *x509.Certificate, data []byte, signature []byte) error {
	hash := sha256.Sum256(data)
	switch pub := cert.PublicKey.(type) {
	case *ecdsa.PublicKey:
		var sig struct{ R, S *big.Int }
		if _, err := asn1.Unmarshal(signature, &sig); err != nil {
			return err
		}
		if ecdsa.Verify(pub, hash[:], sig.R, sig.S) {
			return nil
		}
		return fmt.Errorf("invalid signature")
	default:
		return fmt.Errorf("unsupported public key type: %T", cert.PublicKey)
	}
}

// MarshalPrivateKey exports the private key in PEM format, optionally encrypted.
func MarshalPrivateKey(priv crypto.PrivateKey, passphrase string) ([]byte, error) {
	var block *pem.Block
	switch k := priv.(type) {
	case *ecdsa.PrivateKey:
		b, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			return nil, err
		}
		block = &pem.Block{Type: "EC PRIVATE KEY", Bytes: b}
	default:
		return nil, fmt.Errorf("unsupported private key type: %T", priv)
	}

	if passphrase != "" {
		var err error
		block, err = x509.EncryptPEMBlock(rand.Reader, block.Type, block.Bytes, []byte(passphrase), x509.PEMCipherAES256)
		if err != nil {
			return nil, fmt.Errorf("failed to encrypt private key: %w", err)
		}
	}

	return pem.EncodeToMemory(block), nil
}

// UnmarshalPrivateKey imports a private key from PEM format.
func UnmarshalPrivateKey(data []byte, passphrase string) (crypto.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("failed to decode PEM block")
	}

	der := block.Bytes
	if x509.IsEncryptedPEMBlock(block) {
		var err error
		der, err = x509.DecryptPEMBlock(block, []byte(passphrase))
		if err != nil {
			return nil, fmt.Errorf("failed to decrypt private key: %w", err)
		}
	}

	if block.Type == "EC PRIVATE KEY" {
		return x509.ParseECPrivateKey(der)
	}
	return x509.ParsePKCS8PrivateKey(der)
}

// MarshalCertificate exports the certificate in PEM format.
func MarshalCertificate(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

func newPrivateKey() (*ecdsa.PrivateKey, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to generate private key: %w", err)
	}
	return priv, nil
}

func newCertificateTemplate(shortName string) (*x509.Certificate, error) {
	notBefore := time.Now().Add(-validate.CertClockSkewGrace)
	notAfter := notBefore.Add(validate.MaxCertTTL)

	serialNumberLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serialNumber, err := rand.Int(rand.Reader, serialNumberLimit)
	if err != nil {
		return nil, fmt.Errorf("failed to generate serial number: %w", err)
	}

	return &x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			CommonName: shortName,
		},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  false,
	}, nil
}

// UnmarshalCertificate imports a single certificate from strict PEM format,
// rejecting non-CERTIFICATE blocks, PEM headers, and trailing non-whitespace
// bytes.
func UnmarshalCertificate(data []byte) (*x509.Certificate, error) {
	certs, err := validate.ParseStrictPEMCertificates(data)
	if err != nil {
		return nil, err
	}
	if len(certs) != 1 {
		return nil, fmt.Errorf("expected exactly 1 PEM certificate, got %d", len(certs))
	}
	return certs[0], nil
}

func domainSeparatedMessageBytes(msg proto.Message) ([]byte, error) {
	cloned := proto.Clone(msg)
	cm := cloned.ProtoReflect()
	authField := cm.Descriptor().Fields().ByName("auth")
	if authField != nil && authField.Kind() == protoreflect.MessageKind && !authField.IsList() && !authField.IsMap() {
		if cm.Has(authField) {
			cm.Clear(authField)
		}
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(cloned)
	if err != nil {
		return nil, err
	}
	fullName := string(cm.Descriptor().FullName())
	var buf bytes.Buffer
	buf.Grow(len(messageAuthDomainPrefix) + len(fullName) + 1 + len(wire))
	buf.WriteString(messageAuthDomainPrefix)
	buf.WriteString(fullName)
	buf.WriteByte(0)
	buf.Write(wire)
	return buf.Bytes(), nil
}

// SignMessage signs a deterministic protobuf serialization of msg with its
// singular message 'auth' field cleared on a cloned copy (leaving msg
// unmodified so concurrent callers remain safe).
//
// Parameters:
//   - msg: protobuf message to sign (must be non-nil and valid).
//
// Returns:
//   - signature: ASN.1 DER-encoded ECDSA signature bytes over the deterministic
//     wire encoding of msg with 'auth' cleared.
//   - certificate: raw DER-encoded X.509 certificate bytes for i.
//   - err: non-nil if i, i.Certificate, or msg is nil/invalid, marshaling fails,
//     or signing fails.
func (i *Identity) SignMessage(msg proto.Message) (signature []byte, certificate []byte, err error) {
	if i == nil || i.Certificate == nil {
		return nil, nil, fmt.Errorf("cannot sign with nil identity or certificate")
	}
	if msg == nil {
		return nil, nil, fmt.Errorf("cannot sign nil message")
	}
	m := msg.ProtoReflect()
	if !m.IsValid() {
		return nil, nil, fmt.Errorf("cannot sign invalid or typed-nil message")
	}

	data, err := domainSeparatedMessageBytes(msg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal message for signing: %w", err)
	}

	sig, err := i.Sign(data)
	if err != nil {
		return nil, nil, err
	}

	return sig, i.Certificate.Raw, nil
}

// VerifyMessage verifies signature against a deterministic protobuf
// serialization of msg with its singular message 'auth' field cleared on a
// cloned copy (leaving msg unmodified so concurrent verifiers remain safe).
//
// Parameters:
//   - cert: X.509 certificate containing the expected signer public key.
//   - msg: protobuf message carrying a singular message 'auth' field.
//   - signature: ASN.1 DER-encoded ECDSA signature bytes to verify.
//
// Returns nil if signature is valid for cert and msg; otherwise returns an error.
func VerifyMessage(cert *x509.Certificate, msg proto.Message, signature []byte) error {
	if cert == nil {
		return fmt.Errorf("cannot verify with nil certificate")
	}
	if msg == nil {
		return fmt.Errorf("cannot verify nil message")
	}
	m := msg.ProtoReflect()
	if !m.IsValid() {
		return fmt.Errorf("cannot verify invalid or typed-nil message")
	}
	authField := m.Descriptor().Fields().ByName("auth")
	if authField == nil || authField.Kind() != protoreflect.MessageKind || authField.IsList() || authField.IsMap() {
		return fmt.Errorf("message does not have a singular message 'auth' field")
	}

	data, err := domainSeparatedMessageBytes(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal message for verification: %w", err)
	}

	return Verify(cert, data, signature)
}

// Authenticate signs the given message and sets its 'auth' field if it exists.
func (i *Identity) Authenticate(msg proto.Message) {
	if i == nil || msg == nil {
		return
	}
	m := msg.ProtoReflect()
	if !m.IsValid() {
		return
	}
	sig, cert, err := i.SignMessage(msg)
	if err != nil {
		return
	}

	descriptor := m.Descriptor()
	authField := descriptor.Fields().ByName("auth")
	if authField == nil || authField.Kind() != protoreflect.MessageKind || authField.IsList() || authField.IsMap() {
		return
	}

	authMsg := m.Mutable(authField).Message()
	authDescriptor := authMsg.Descriptor()

	sigField := authDescriptor.Fields().ByName("signature")
	if sigField != nil && sigField.Kind() == protoreflect.BytesKind && !sigField.IsList() {
		authMsg.Set(sigField, protoreflect.ValueOfBytes(sig))
	}

	certField := authDescriptor.Fields().ByName("certificate")
	if certField != nil && certField.Kind() == protoreflect.BytesKind && !certField.IsList() {
		authMsg.Set(certField, protoreflect.ValueOfBytes(cert))
	}
}

// VerifyAuthenticatedSender inspects the singular message 'auth' field of msg
// and, when present, parses the attached DER- or PEM-encoded X.509 certificate,
// verifies the non-empty ECDSA message signature over msg (with 'auth' cleared),
// derives the signer's cryptographic AgentID, and rejects any non-empty top-level
// singular string 'agent_id' field on msg that does not match that signer.
//
// Nested identity fields (such as proposal_id.agent_id) are NOT inspected, and
// verified is still true when the top-level 'agent_id' field is absent or empty;
// callers that require a bound sender identity must check msg.GetAgentId() ==
// signerAgentID and any nested IDs explicitly.
//
// Parameters:
//   - msg: protobuf message that may carry an 'auth' submessage.
//
// Returns:
//   - verified: true when 'auth' was present and valid; false when msg is
//     nil, invalid/typed-nil, lacks a singular message 'auth' field, leaves
//     'auth' unset, or when err is non-nil.
//   - signerAgentID: hex-encoded SHA-256 public-key ID of the verified
//     certificate (empty when verified is false or err is non-nil).
//   - certDER: canonical DER-encoded X.509 certificate bytes of the signer
//     (nil when verified is false or err is non-nil).
//   - err: non-nil when 'auth' is present but malformed, missing a certificate
//     or signature, fails signature verification, fails AgentID derivation, or
//     disagrees with a non-empty top-level 'agent_id' field on msg.
func VerifyAuthenticatedSender(msg proto.Message) (verified bool, signerAgentID string, certDER []byte, err error) {
	if msg == nil {
		return false, "", nil, nil
	}
	m := msg.ProtoReflect()
	if !m.IsValid() {
		return false, "", nil, nil
	}
	authField := m.Descriptor().Fields().ByName("auth")
	if authField == nil || authField.Kind() != protoreflect.MessageKind || authField.IsList() || authField.IsMap() || !m.Has(authField) {
		return false, "", nil, nil
	}

	authMsg := m.Get(authField).Message()
	authDesc := authMsg.Descriptor()
	certField := authDesc.Fields().ByName("certificate")
	sigField := authDesc.Fields().ByName("signature")
	if certField == nil || sigField == nil ||
		certField.Kind() != protoreflect.BytesKind || certField.IsList() ||
		sigField.Kind() != protoreflect.BytesKind || sigField.IsList() {
		return false, "", nil, fmt.Errorf("auth message missing singular bytes certificate or signature field")
	}

	certBytes := authMsg.Get(certField).Bytes()
	sigBytes := authMsg.Get(sigField).Bytes()
	if len(certBytes) == 0 {
		return false, "", nil, fmt.Errorf("empty certificate in auth field")
	}
	if len(sigBytes) == 0 {
		return false, "", nil, fmt.Errorf("empty signature in auth field")
	}

	cert, err := x509.ParseCertificate(certBytes)
	if err != nil || len(cert.Raw) != len(certBytes) {
		cert, err = UnmarshalCertificate(certBytes)
		if err != nil {
			return false, "", nil, fmt.Errorf("failed to parse certificate: %w", err)
		}
	}
	if err := validate.VerifyAgentIdentityCert(cert, time.Now()); err != nil {
		return false, "", nil, fmt.Errorf("invalid signer certificate: %w", err)
	}

	if err := VerifyMessage(cert, msg, sigBytes); err != nil {
		return false, "", nil, err
	}

	signerID := (&Identity{Certificate: cert}).AgentID()
	if signerID == "" {
		return false, "", nil, fmt.Errorf("failed to derive agent_id from certificate")
	}
	if idField := m.Descriptor().Fields().ByName("agent_id"); idField != nil && idField.Kind() == protoreflect.StringKind && !idField.IsList() && !idField.IsMap() {
		if claimed := m.Get(idField).String(); claimed != "" && claimed != signerID {
			return false, "", nil, fmt.Errorf("claimed agent_id %q does not match certificate signer %q", claimed, signerID)
		}
	}

	der := append([]byte(nil), cert.Raw...)
	return true, signerID, der, nil
}

// VerifyAuthenticated inspects the singular message 'auth' field of msg and,
// if present, verifies the message signature against the attached X.509
// certificate (accepting either DER or PEM encoding) and any non-empty
// top-level singular string 'agent_id' field. Nested fields such as
// proposal_id.agent_id are not checked, and (true, nil) is returned even when
// 'agent_id' is absent or empty. It returns (false, nil) when msg is nil, has
// no singular message 'auth' field, or leaves 'auth' unset.
func VerifyAuthenticated(msg proto.Message) (bool, error) {
	verified, _, _, err := VerifyAuthenticatedSender(msg)
	return verified, err
}
