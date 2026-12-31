// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// MaxKeyBytes is the maximum permitted byte length of a KV key or prefix.
	MaxKeyBytes = 1024
	// MaxIdentifierBytes is the maximum byte length of an agent ID identifier.
	MaxIdentifierBytes = 128
	// MaxShortNameBytes is the maximum byte length of a node ShortName.
	MaxShortNameBytes = 128
	// MaxTokenBytes is the maximum byte length of an opID or nonce token.
	MaxTokenBytes = 256
)

func isDisallowedControlOrBiDi(r rune) bool {
	if r <= 0x1F || (r >= 0x7F && r <= 0x9F) {
		return true
	}
	switch r {
	case '\u061c', '\u200b', '\u200c', '\u200d', '\u200e', '\u200f',
		'\u202a', '\u202b', '\u202c', '\u202d', '\u202e',
		'\u2066', '\u2067', '\u2068', '\u2069', '\ufeff':
		return true
	}
	return false
}

// ValidateSafeText verifies that s is non-empty, valid UTF-8, within maxBytes,
// and free of C0/C1 control characters (including ANSI ESC and CSI), BiDi
// overrides, zero-width/BOM characters, and non-ASCII Unicode whitespace (such
// as NBSP).
//
// Parameters:
//   - s: text string to validate.
//   - maxBytes: maximum permitted byte length (must be > 0).
//
// Returns nil if s is safe, or an error describing the violated constraint.
func ValidateSafeText(s string, maxBytes int) error {
	if maxBytes <= 0 {
		return fmt.Errorf("invalid maxBytes %d", maxBytes)
	}
	if len(s) == 0 || len(s) > maxBytes {
		return fmt.Errorf("text length %d out of range [1, %d]", len(s), maxBytes)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("text is not valid UTF-8")
	}
	for _, r := range s {
		if isDisallowedControlOrBiDi(r) {
			return fmt.Errorf("text contains disallowed control or BiDi character U+%04X", r)
		}
		if unicode.IsSpace(r) && r != ' ' {
			return fmt.Errorf("text contains disallowed whitespace character U+%04X", r)
		}
	}
	return nil
}

// ValidateKey validates an absolute Unix-style KV key or prefix against a
// strict allowlist: starts with '/', valid UTF-8, <= MaxKeyBytes, no empty
// interior segments ("//"), no "." / ".." / substring "..", no leading '-' or
// '.', no trailing '.', no control/ANSI/BiDi/whitespace characters, and segment
// runes limited to Unicode letters/digits plus ASCII '_', '-', '.', ':'. '@' is
// excluded so user KV keys cannot collide with Paxos versioned slot keys
// ("<key>@<version>").
//
// Parameters:
//   - key: absolute key path or prefix to validate.
//
// Returns nil if key satisfies all invariants, or an error otherwise.
func ValidateKey(key string) error {
	if len(key) == 0 || len(key) > MaxKeyBytes {
		return fmt.Errorf("key length %d out of range [1, %d]", len(key), MaxKeyBytes)
	}
	if !utf8.ValidString(key) {
		return fmt.Errorf("key is not valid UTF-8")
	}
	if !strings.HasPrefix(key, "/") {
		return fmt.Errorf("key must be an absolute path (starting with /): %q", key)
	}
	for _, r := range key {
		if r <= 0x20 || isDisallowedControlOrBiDi(r) || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("key contains disallowed character U+%04X: %q", r, key)
		}
	}
	parts := strings.Split(key, "/")
	for i, part := range parts {
		if i == 0 {
			continue
		}
		if part == "" {
			if i < len(parts)-1 {
				return fmt.Errorf("key cannot contain empty segments: %q", key)
			}
			continue
		}
		if part == "." || part == ".." || strings.Contains(part, "..") {
			return fmt.Errorf("key cannot contain '.' or '..': %q", key)
		}
		if part[0] == '-' || part[0] == '.' || part[len(part)-1] == '.' {
			return fmt.Errorf("key segment cannot start with '-' or '.' or end with '.': %q", key)
		}
		for _, r := range part {
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.' || r == ':' {
				continue
			}
			return fmt.Errorf("key segment contains disallowed character %q: %q", r, key)
		}
	}
	return nil
}

// ValidateSlotKey validates a Paxos acceptor slot key, which is either a plain
// KV key passing ValidateKey or a versioned slot key of the form
// "<key>@<version>" where <key> passes ValidateKey and <version> is a canonical
// base-10 uint64 with no leading zeros (except "0" itself).
//
// Parameters:
//   - slotKey: plain KV key or versioned slot key to validate.
//
// Returns nil if slotKey is valid, or an error otherwise.
func ValidateSlotKey(slotKey string) error {
	const maxSlotVersionLen = 20 // len("18446744073709551615")
	if len(slotKey) > MaxKeyBytes+1+maxSlotVersionLen {
		return fmt.Errorf("slot key length %d exceeds maximum %d", len(slotKey), MaxKeyBytes+1+maxSlotVersionLen)
	}
	idx := strings.IndexByte(slotKey, '@')
	if idx < 0 {
		return ValidateKey(slotKey)
	}
	if idx == 0 {
		return fmt.Errorf("slot key missing base key before '@': %q", slotKey)
	}
	verStr := slotKey[idx+1:]
	if len(verStr) == 0 || len(verStr) > maxSlotVersionLen {
		return fmt.Errorf("slot key version length %d out of range [1, %d]: %q", len(verStr), maxSlotVersionLen, slotKey)
	}
	if len(verStr) > 1 && verStr[0] == '0' {
		return fmt.Errorf("slot key version must not have leading zeros: %q", slotKey)
	}
	for i := 0; i < len(verStr); i++ {
		if verStr[i] < '0' || verStr[i] > '9' {
			return fmt.Errorf("slot key version contains non-digit character %q: %q", verStr[i], slotKey)
		}
	}
	if _, err := strconv.ParseUint(verStr, 10, 64); err != nil {
		return fmt.Errorf("slot key version out of uint64 range: %w", err)
	}
	if err := ValidateKey(slotKey[:idx]); err != nil {
		return fmt.Errorf("invalid slot base key: %w", err)
	}
	return nil
}

// ValidateIdentifier validates an agent identifier against a strict ASCII
// allowlist: 1..MaxIdentifierBytes matching ^[A-Za-z0-9][A-Za-z0-9_:-]*$.
//
// Parameters:
//   - id: identifier string to validate.
//
// Returns nil if id is valid, or an error otherwise.
func ValidateIdentifier(id string) error {
	if len(id) == 0 || len(id) > MaxIdentifierBytes {
		return fmt.Errorf("identifier length %d out of range [1, %d]", len(id), MaxIdentifierBytes)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlnum {
			return fmt.Errorf("identifier must start with ASCII letter or digit: %q", id)
		}
		if !isAlnum && c != '_' && c != ':' && c != '-' {
			return fmt.Errorf("identifier contains disallowed character %q: %q", c, id)
		}
	}
	return nil
}

// ValidateShortName validates a human-readable agent ShortName with
// ValidateSafeText(name, MaxShortNameBytes), requiring a leading letter/digit,
// no trailing space, and runes limited to Unicode letters/digits plus ' ', '_',
// and '-' ('.' is disallowed).
//
// Parameters:
//   - name: agent ShortName to validate.
//
// Returns nil if name is valid, or an error otherwise.
func ValidateShortName(name string) error {
	if err := ValidateSafeText(name, MaxShortNameBytes); err != nil {
		return fmt.Errorf("invalid short name: %w", err)
	}
	first, _ := utf8.DecodeRuneInString(name)
	if !unicode.IsLetter(first) && !unicode.IsDigit(first) {
		return fmt.Errorf("short name must start with a letter or digit: %q", name)
	}
	last, _ := utf8.DecodeLastRuneInString(name)
	if last == ' ' {
		return fmt.Errorf("short name cannot end with space: %q", name)
	}
	for _, r := range name {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ' || r == '_' || r == '-' {
			continue
		}
		return fmt.Errorf("short name contains disallowed character %q: %q", r, name)
	}
	return nil
}

// ValidateToken validates an opaque non-empty ASCII token (such as opID or
// nonce): 1..MaxTokenBytes printable ASCII bytes (0x21..0x7E) with no leading
// '-' or '.', no trailing '.', and no "..".
//
// Parameters:
//   - tok: token string to validate.
//
// Returns nil if tok is valid, or an error otherwise.
func ValidateToken(tok string) error {
	if len(tok) == 0 || len(tok) > MaxTokenBytes {
		return fmt.Errorf("token length %d out of range [1, %d]", len(tok), MaxTokenBytes)
	}
	if tok[0] == '-' || tok[0] == '.' || tok[len(tok)-1] == '.' || strings.Contains(tok, "..") {
		return fmt.Errorf("invalid token boundary or '..': %q", tok)
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if c < 0x21 || c > 0x7E {
			return fmt.Errorf("token contains disallowed byte 0x%02x", c)
		}
	}
	return nil
}
