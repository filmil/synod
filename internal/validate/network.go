// SPDX-License-Identifier: Apache-2.0

// Package validate centralizes strict network, DNS hostname, canonical port,
// HTTP/HTTPS base URL, X.509 certificate, filesystem safety, JSON decoding,
// safe-text/identifier/key, and lock-timestamp validation across Synod packages.
package validate

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

const (
	maxDNSHostnameLen = 253
	maxDNSLabelLen    = 63
)

func hasControlOrWhitespace(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= 0x20 || c == 0x7f {
			return true
		}
	}
	return false
}

// ValidateDNSHostname validates host against strict RFC-1122/RFC-1123 rules:
// 1..253 ASCII characters, no leading/trailing dots, no empty labels (".."),
// each label 1..63 characters from [A-Za-z0-9-] with no leading or trailing '-',
// and no all-digit single label or final label (rejecting non-canonical numeric
// IPv4 forms such as "127.0.0.01", "256.0.0.1", or "2130706433").
//
// Parameters:
//   - host: hostname string to validate.
//
// Returns the lowercased canonical hostname, or an error if host is invalid.
func ValidateDNSHostname(host string) (string, error) {
	if len(host) == 0 || len(host) > maxDNSHostnameLen {
		return "", fmt.Errorf("invalid hostname length: %q", host)
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return "", fmt.Errorf("invalid hostname dot placement: %q", host)
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > maxDNSLabelLen {
			return "", fmt.Errorf("invalid DNS label length in %q", host)
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return "", fmt.Errorf("DNS label cannot start or end with '-': %q", host)
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
			isDigit := c >= '0' && c <= '9'
			if !isAlpha && !isDigit && c != '-' {
				return "", fmt.Errorf("invalid character in hostname %q", host)
			}
		}
	}
	last := labels[len(labels)-1]
	isAllNumericOrHex := func(label string) bool {
		if len(label) == 0 {
			return false
		}
		if len(label) > 2 && label[0] == '0' && (label[1] == 'x' || label[1] == 'X') {
			for i := 2; i < len(label); i++ {
				c := label[i]
				if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
					return false
				}
			}
			return true
		}
		for i := 0; i < len(label); i++ {
			if label[i] < '0' || label[i] > '9' {
				return false
			}
		}
		return true
	}
	if isAllNumericOrHex(last) {
		return "", fmt.Errorf("numeric hostname or non-canonical IP rejected: %q", host)
	}
	return strings.ToLower(host), nil
}

func validateCanonicalPort(portStr string, allowZero bool) error {
	if len(portStr) == 0 {
		return fmt.Errorf("port is required")
	}
	if allowZero && portStr == "0" {
		return nil
	}
	if portStr[0] < '1' || portStr[0] > '9' {
		return fmt.Errorf("non-canonical port %q", portStr)
	}
	for i := 1; i < len(portStr); i++ {
		if portStr[i] < '0' || portStr[i] > '9' {
			return fmt.Errorf("non-canonical port %q", portStr)
		}
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port > 65535 {
		return fmt.Errorf("port out of range: %q", portStr)
	}
	return nil
}

func validateHostPort(raw string, allowZeroPort bool) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("address is required")
	}
	if hasControlOrWhitespace(raw) {
		return "", fmt.Errorf("address contains control or whitespace characters: %q", raw)
	}
	host, portStr, err := net.SplitHostPort(raw)
	if err != nil {
		return "", fmt.Errorf("invalid host:port %q: %w", raw, err)
	}
	if host == "" {
		return "", fmt.Errorf("address host is required: %q", raw)
	}
	if err := validateCanonicalPort(portStr, allowZeroPort); err != nil {
		return "", fmt.Errorf("invalid port in %q: %w", raw, err)
	}
	if strings.Contains(host, "%") {
		return "", fmt.Errorf("IPv6 zone IDs are not allowed: %q", raw)
	}

	bracketed := strings.HasPrefix(raw, "[")
	if parsed, pErr := netip.ParseAddr(host); pErr == nil {
		if bracketed && !parsed.Is6() {
			return "", fmt.Errorf("IPv4 address must not be bracketed: %q", raw)
		}
		if !bracketed && parsed.Is6() {
			return "", fmt.Errorf("IPv6 address must be bracketed: %q", raw)
		}
		ip := parsed.Unmap()
		if ip.IsUnspecified() || (ip.Is4() && ip.As4()[0] == 0) {
			return "", fmt.Errorf("unspecified address not allowed: %q", raw)
		}
		if ip.IsMulticast() {
			return "", fmt.Errorf("multicast address not allowed: %q", raw)
		}
		if ip.Is4() && ip.As4() == [4]byte{255, 255, 255, 255} {
			return "", fmt.Errorf("broadcast address not allowed: %q", raw)
		}
		return net.JoinHostPort(ip.String(), portStr), nil
	}
	if bracketed {
		return "", fmt.Errorf("bracketed host must be an IPv6 literal: %q", raw)
	}
	canonicalHost, err := ValidateDNSHostname(host)
	if err != nil {
		return "", fmt.Errorf("invalid host in %q: %w", raw, err)
	}
	return net.JoinHostPort(canonicalHost, portStr), nil
}

// ValidatePeerAddr validates and canonicalizes a remote peer gRPC host:port.
// Ports must be canonical base-10 integers in [1, 65535]. IPv4-mapped IPv6
// addresses are unwrapped before class checks; unspecified (0.0.0.0/8, ::),
// multicast, broadcast (255.255.255.255), IPv6 zone IDs, and invalid RFC-1122
// hostnames are rejected.
//
// Parameters:
//   - raw: peer host:port string to validate.
//
// Returns the canonical host:port string (e.g. "[::ffff:127.0.0.1]:5000" becomes
// "127.0.0.1:5000"), or an error if raw violates any invariant.
func ValidatePeerAddr(raw string) (string, error) {
	return validateHostPort(raw, false)
}

// ValidateListenAddr validates and canonicalizes a local listen host:port.
// It applies the same host, IP-class, IPv4-mapped unwrapping, zone-ID, and
// RFC-1122 rules as ValidatePeerAddr, except port "0" is permitted for OS
// ephemeral port selection (non-canonical forms such as "00", "080", or "+80"
// are still rejected).
//
// Parameters:
//   - raw: listen host:port string to validate.
//
// Returns the canonical host:port string, or an error if raw is invalid.
func ValidateListenAddr(raw string) (string, error) {
	return validateHostPort(raw, true)
}

// CanonicalEndpointKey validates raw with ValidatePeerAddr and folds dual-stack
// loopback aliases (localhost, 127.0.0.0/8, ::1, and IPv4-mapped forms) to
// "loopback:<port>" for peer deduplication and Sybil-aliasing checks.
//
// Parameters:
//   - raw: peer host:port string to canonicalize.
//
// Returns the deduplication key, or an error if raw fails ValidatePeerAddr.
func CanonicalEndpointKey(raw string) (string, error) {
	canonical, err := ValidatePeerAddr(raw)
	if err != nil {
		return "", err
	}
	host, port, err := net.SplitHostPort(canonical)
	if err != nil {
		return "", err
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return "loopback:" + port, nil
	}
	if ip, pErr := netip.ParseAddr(host); pErr == nil && ip.Unmap().IsLoopback() {
		return "loopback:" + port, nil
	}
	return canonical, nil
}

// ValidateHTTPURL validates and canonicalizes an agent HTTP dashboard base URL.
// It requires scheme "http" or "https", no userinfo, no query or fragment, path
// "" or "/", and a host:port passing ValidatePeerAddr.
//
// Parameters:
//   - raw: HTTP or HTTPS URL string to validate.
//
// Returns the canonical "<scheme>://<host>:<port>" string (without trailing
// slash), or an error if raw is invalid.
func ValidateHTTPURL(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("HTTP URL is required")
	}
	if hasControlOrWhitespace(raw) {
		return "", fmt.Errorf("HTTP URL contains control or whitespace characters: %q", raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid HTTP URL %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("HTTP URL scheme must be http or https: %q", raw)
	}
	if u.User != nil {
		return "", fmt.Errorf("HTTP URL must not contain userinfo: %q", raw)
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", fmt.Errorf("HTTP URL must not contain query parameters: %q", raw)
	}
	if u.Fragment != "" || strings.Contains(raw, "#") {
		return "", fmt.Errorf("HTTP URL must not contain a fragment: %q", raw)
	}
	if u.Path != "" && u.Path != "/" {
		return "", fmt.Errorf("HTTP URL must not contain a path: %q", raw)
	}
	canonicalHost, err := ValidatePeerAddr(u.Host)
	if err != nil {
		return "", fmt.Errorf("invalid HTTP URL host in %q: %w", raw, err)
	}
	return u.Scheme + "://" + canonicalHost, nil
}

// CanonicalHTTPURLKey validates raw with ValidateHTTPURL and folds loopback
// host aliases via CanonicalEndpointKey while preserving the scheme.
//
// Parameters:
//   - raw: HTTP or HTTPS URL string to canonicalize.
//
// Returns "<scheme>://<endpointKey>", or an error if raw is invalid.
func CanonicalHTTPURLKey(raw string) (string, error) {
	canonical, err := ValidateHTTPURL(raw)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(canonical)
	if err != nil {
		return "", err
	}
	epKey, err := CanonicalEndpointKey(u.Host)
	if err != nil {
		return "", err
	}
	return u.Scheme + "://" + epKey, nil
}
