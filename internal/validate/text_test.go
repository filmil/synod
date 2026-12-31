// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"strings"
	"testing"
)

func TestValidateSafeText(t *testing.T) {
	valid := []string{"hello world", "node-1_alpha", "日本語テスト", "a b"}
	for _, s := range valid {
		if err := ValidateSafeText(s, 64); err != nil {
			t.Errorf("ValidateSafeText(%q) unexpected error: %v", s, err)
		}
	}

	invalid := []struct {
		name     string
		s        string
		maxBytes int
	}{
		{"zero_max", "ok", 0},
		{"empty", "", 64},
		{"too_long", strings.Repeat("a", 65), 64},
		{"invalid_utf8", "bad\xffutf8", 64},
		{"nul", "a\x00b", 64},
		{"bell", "a\x07b", 64},
		{"ansi_esc", "a\x1b[31mred", 64},
		{"tab", "a\tb", 64},
		{"newline", "a\nb", 64},
		{"del", "a\x7fb", 64},
		{"c1_nel", "a\u0085b", 64},
		{"c1_csi", "a\u009bb", 64},
		{"bidi_rlo", "a\u202eb", 64},
		{"bidi_lri", "a\u2066b", 64},
		{"zero_width", "a\u200bb", 64},
		{"bom", "\ufeffabc", 64},
		{"nbsp", "a\u00a0b", 64},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateSafeText(tc.s, tc.maxBytes); err == nil {
				t.Fatalf("ValidateSafeText(%q, %d) unexpectedly succeeded", tc.s, tc.maxBytes)
			}
		})
	}
}

func TestValidateKeyAndSlotKey(t *testing.T) {
	maxKey := "/" + strings.Repeat("a", MaxKeyBytes-1)
	validKeys := []string{
		"/", "/foo", "/foo/bar", "/_internal/peers", "/a/b/",
		"/svc:1/node-2/ok_3", "/a.b/c", "/日本語/キー", "/a\u00ff\u00ff/k", maxKey,
	}
	for _, k := range validKeys {
		if err := ValidateKey(k); err != nil {
			t.Errorf("ValidateKey(%q) unexpected error: %v", k, err)
		}
		if err := ValidateSlotKey(k); err != nil {
			t.Errorf("ValidateSlotKey(%q) unexpected error: %v", k, err)
		}
	}

	invalidKeys := []string{
		"",
		"relative",
		"//" + "a",
		"/foo//bar",
		"/.",
		"/..",
		"/foo/./bar",
		"/foo/../bar",
		"/foo/a..b",
		"/-flag",
		"/bad/-flag",
		"/.hidden",
		"/bad/dot.",
		"/bad/space here",
		"/bad/\x00nul",
		"/bad/\x07bell",
		"/bad/\x1b[31mred",
		"/bad/\x7fdel",
		"/bad/\u0085nel",
		"/bad/\u009bcsi",
		"/bad/\u202ebidi",
		"/bad/\u2066isolate",
		"/bad/\u200bzw",
		"/bad/\ufeffbom",
		"/bad/\u00a0nbsp",
		"/bad/\xffutf8",
		"/bad/slot@1",
		"/_internal/peers@evil",
		"/" + strings.Repeat("a", MaxKeyBytes),
	}
	for _, k := range invalidKeys {
		if err := ValidateKey(k); err == nil {
			t.Errorf("ValidateKey(%q) unexpectedly succeeded", k)
		}
	}

	validSlots := []string{
		"/foo@0",
		"/foo@1",
		"/_internal/peers@42",
		maxKey + "@1",
		maxKey + "@18446744073709551615",
	}
	for _, sk := range validSlots {
		if err := ValidateSlotKey(sk); err != nil {
			t.Errorf("ValidateSlotKey(%q) unexpected error: %v", sk, err)
		}
	}

	invalidSlots := []string{
		"@1",
		"/foo@",
		"/foo@01",
		"/foo@-1",
		"/foo@+1",
		"/foo@1@2",
		"/foo@evil",
		"/foo@18446744073709551616",
		"/foo@" + strings.Repeat("9", 21),
		maxKey + "@123456789012345678901",
		"relative@1",
		"/foo/../bar@1",
		"/bad/\x1b[31m@1",
	}
	for _, sk := range invalidSlots {
		if err := ValidateSlotKey(sk); err == nil {
			t.Errorf("ValidateSlotKey(%q) unexpectedly succeeded", sk)
		}
	}
}

func TestValidateIdentifierShortNameAndToken(t *testing.T) {
	for _, id := range []string{"a", "agent-1", "node_2:primary", "ABC123"} {
		if err := ValidateIdentifier(id); err != nil {
			t.Errorf("ValidateIdentifier(%q) unexpected error: %v", id, err)
		}
	}
	for _, id := range []string{"", "-lead", "_lead", ":lead", "has space", "a.b", "a/b", "a\x1b", "a\u00a0", strings.Repeat("a", MaxIdentifierBytes+1)} {
		if err := ValidateIdentifier(id); err == nil {
			t.Errorf("ValidateIdentifier(%q) unexpectedly succeeded", id)
		}
	}

	for _, sn := range []string{"Alpha", "Node 1", "peer_2-east", "Tokyo-α"} {
		if err := ValidateShortName(sn); err != nil {
			t.Errorf("ValidateShortName(%q) unexpected error: %v", sn, err)
		}
	}
	for _, sn := range []string{
		"", " lead", "trail ", "-lead", "dot.", "a.b", "a..b", "a/b",
		"ansi\x1b[31mname", "bidi\u202ename", "nbsp\u00a0name", "c1\u0085x",
		"bad\xff", strings.Repeat("a", MaxShortNameBytes+1),
	} {
		if err := ValidateShortName(sn); err == nil {
			t.Errorf("ValidateShortName(%q) unexpectedly succeeded", sn)
		}
	}

	for _, tok := range []string{"op-1", "nonce:abc_123", "550e8400-e29b-41d4-a716-446655440000", "a.b"} {
		if err := ValidateToken(tok); err != nil {
			t.Errorf("ValidateToken(%q) unexpected error: %v", tok, err)
		}
	}
	for _, tok := range []string{"", "-tok", ".tok", "tok.", "a..b", "has space", "a\x00b", "a\x01b", "a\x1bb", "a\x7fb", "a\u00a0b", strings.Repeat("t", MaxTokenBytes+1)} {
		if err := ValidateToken(tok); err == nil {
			t.Errorf("ValidateToken(%q) unexpectedly succeeded", tok)
		}
	}
}
