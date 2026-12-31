// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"strings"
	"testing"
)

func TestValidatePeerAddr(t *testing.T) {
	valid := []struct {
		raw  string
		want string
	}{
		{"127.0.0.1:50051", "127.0.0.1:50051"},
		{"[::1]:50051", "[::1]:50051"},
		{"[::ffff:127.0.0.1]:5000", "127.0.0.1:5000"},
		{"[::ffff:10.0.0.5]:443", "10.0.0.5:443"},
		{"Example.COM:8080", "example.com:8080"},
		{"localhost:1", "localhost:1"},
		{"node-1.cell.internal:65535", "node-1.cell.internal:65535"},
	}
	for _, tc := range valid {
		got, err := ValidatePeerAddr(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("ValidatePeerAddr(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}

	invalid := []string{
		"",
		":50051",
		"127.0.0.1:0",
		"127.0.0.1:00",
		"127.0.0.1:080",
		"127.0.0.1:+80",
		"127.0.0.1:-1",
		"127.0.0.1:65536",
		" 127.0.0.1:80",
		"127.0.0.1:80 ",
		"127.0.0.1:80\n",
		"0.0.0.0:5000",
		"0.0.0.1:5000",
		"0.255.255.255:5000",
		"[::]:5000",
		"[::ffff:0.0.0.0]:5000",
		"[::ffff:0.0.0.1]:5000",
		"224.0.0.1:5000",
		"[ff02::1]:5000",
		"[::ffff:224.0.0.1]:5000",
		"255.255.255.255:5000",
		"[::ffff:255.255.255.255]:5000",
		"[fe80::1%eth0]:5000",
		"::1:5000",
		"[127.0.0.1]:5000",
		"[localhost]:5000",
		"-bad.host:80",
		"bad-.host:80",
		"bad..host:80",
		"localhost.:80",
		".localhost:80",
		"127.0.0.01:80",
		"0177.0.0.1:80",
		"0x7f000001:5000",
		"0x0:5000",
		"0xffffffff:5000",
		"256.0.0.1:80",
		"2130706433:80",
		strings.Repeat("a", 64) + ".com:80",
		strings.Repeat("a.", 127) + "a:80",
		"bad_host:80",
	}
	for _, raw := range invalid {
		if got, err := ValidatePeerAddr(raw); err == nil {
			t.Errorf("ValidatePeerAddr(%q) succeeded with %q, want error", raw, got)
		}
	}
}

func TestValidateListenAddr(t *testing.T) {
	valid := []struct {
		raw  string
		want string
	}{
		{"127.0.0.1:0", "127.0.0.1:0"},
		{"[::1]:0", "[::1]:0"},
		{"[::ffff:127.0.0.1]:0", "127.0.0.1:0"},
		{"localhost:50051", "localhost:50051"},
	}
	for _, tc := range valid {
		got, err := ValidateListenAddr(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("ValidateListenAddr(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}

	invalid := []string{
		"",
		":0",
		":50051",
		"0.0.0.0:0",
		"0.0.0.1:50051",
		"[::]:0",
		"[::ffff:0.0.0.0]:50051",
		"[::ffff:224.0.0.1]:50051",
		"[::ffff:255.255.255.255]:50051",
		"127.0.0.1:00",
		"127.0.0.1:080",
		"127.0.0.1:+80",
	}
	for _, raw := range invalid {
		if got, err := ValidateListenAddr(raw); err == nil {
			t.Errorf("ValidateListenAddr(%q) succeeded with %q, want error", raw, got)
		}
	}
}

func TestCanonicalEndpointKeyAndHTTPURL(t *testing.T) {
	aliases := []string{
		"127.0.0.1:5000",
		"127.0.0.2:5000",
		"[::1]:5000",
		"[::ffff:127.0.0.1]:5000",
		"localhost:5000",
		"LOCALHOST:5000",
		"a.localhost:5000",
	}
	for _, raw := range aliases {
		got, err := CanonicalEndpointKey(raw)
		if err != nil || got != "loopback:5000" {
			t.Errorf("CanonicalEndpointKey(%q) = (%q, %v), want (\"loopback:5000\", nil)", raw, got, err)
		}
	}
	if got, err := CanonicalEndpointKey("10.0.0.5:5000"); err != nil || got != "10.0.0.5:5000" {
		t.Errorf("CanonicalEndpointKey non-loopback = (%q, %v)", got, err)
	}

	validURLs := []struct {
		raw  string
		want string
	}{
		{"http://127.0.0.1:8080", "http://127.0.0.1:8080"},
		{"http://127.0.0.1:8080/", "http://127.0.0.1:8080"},
		{"https://[::ffff:10.0.0.1]:8443/", "https://10.0.0.1:8443"},
	}
	for _, tc := range validURLs {
		got, err := ValidateHTTPURL(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("ValidateHTTPURL(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}

	invalidURLs := []string{
		"",
		"javascript:alert(1)",
		"ftp://127.0.0.1:21",
		"http://user:pass@127.0.0.1:8080",
		"http://127.0.0.1:8080?x=1",
		"http://127.0.0.1:8080?",
		"http://127.0.0.1:8080#frag",
		"http://127.0.0.1:8080#",
		"http://127.0.0.1:8080/subpath",
		"http://0.0.0.0:8080",
		"http://[::ffff:0.0.0.0]:8080",
		"http://127.0.0.1:080",
		"http://127.0.0.1",
		"http://127.0.0.1:8080\n",
	}
	for _, raw := range invalidURLs {
		if got, err := ValidateHTTPURL(raw); err == nil {
			t.Errorf("ValidateHTTPURL(%q) succeeded with %q, want error", raw, got)
		}
	}

	if k1, err := CanonicalHTTPURLKey("http://127.0.0.1:8080/"); err != nil || k1 != "http://loopback:8080" {
		t.Errorf("CanonicalHTTPURLKey loopback = (%q, %v)", k1, err)
	}
	if k2, err := CanonicalHTTPURLKey("https://localhost:8080"); err != nil || k2 != "https://loopback:8080" {
		t.Errorf("CanonicalHTTPURLKey localhost https = (%q, %v)", k2, err)
	}
}
