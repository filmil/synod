// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"testing"
)

func TestDecodeJSONStrict(t *testing.T) {
	type sample struct {
		A int    `json:"a"`
		B string `json:"b"`
	}

	var s sample
	if err := DecodeJSONStrict([]byte(`{"a":1,"b":"ok"}`), 128, &s); err != nil {
		t.Fatalf("valid struct decode failed: %v", err)
	}
	if s.A != 1 || s.B != "ok" {
		t.Fatalf("unexpected decoded struct: %+v", s)
	}

	var m map[string]int
	if err := DecodeJSONStrict([]byte(`{"x":42}`), 128, &m); err != nil || m["x"] != 42 {
		t.Fatalf("valid map decode failed: m=%v err=%v", m, err)
	}

	var mNull map[string]int
	if err := DecodeJSONStrict([]byte(`null`), 128, &mNull); err != nil || mNull != nil {
		t.Fatalf("null map decode failed: m=%v err=%v", mNull, err)
	}

	var sl []int
	if err := DecodeJSONStrict([]byte(`[1,2,3]`), 128, &sl); err != nil || len(sl) != 3 {
		t.Fatalf("valid slice decode failed: sl=%v err=%v", sl, err)
	}

	cases := []struct {
		name     string
		raw      string
		maxBytes int
	}{
		{"invalid_maxBytes_zero", `{"a":1}`, 0},
		{"invalid_maxBytes_neg", `{"a":1}`, -5},
		{"empty", ``, 128},
		{"oversized", `{"a":1,"b":"abcdef"}`, 10},
		{"unknown_field", `{"a":1,"extra":true}`, 128},
		{"trailing_object", `{"a":1}{"a":2}`, 128},
		{"trailing_null", `{"a":1} null`, 128},
		{"trailing_garbage", `{"a":1} trailing`, 128},
		{"malformed", `{"a":`, 128},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst sample
			if err := DecodeJSONStrict([]byte(tc.raw), tc.maxBytes, &dst); err == nil {
				t.Fatalf("DecodeJSONStrict(%q, %d) unexpectedly succeeded: %+v", tc.raw, tc.maxBytes, dst)
			}
		})
	}
}
