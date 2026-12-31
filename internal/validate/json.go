// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// DecodeJSONStrict decodes a single bounded JSON value into dst using
// DisallowUnknownFields and verifies that no trailing JSON tokens or bytes
// remain afterward.
//
// Parameters:
//   - raw: JSON bytes to decode (must be non-empty and at most maxBytes).
//   - maxBytes: maximum accepted input length in bytes (must be > 0).
//   - dst: pointer to destination Go value.
//
// Returns nil on success, or an error if raw is empty, oversized, malformed,
// contains unknown struct fields, or carries trailing tokens.
func DecodeJSONStrict(raw []byte, maxBytes int, dst any) error {
	if maxBytes <= 0 {
		return fmt.Errorf("invalid maxBytes %d", maxBytes)
	}
	if len(raw) == 0 {
		return fmt.Errorf("empty JSON payload")
	}
	if len(raw) > maxBytes {
		return fmt.Errorf("JSON payload exceeds maximum size (%d > %d bytes)", len(raw), maxBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("strict JSON decode failed: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON data")
	}
	return nil
}
