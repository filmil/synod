// SPDX-License-Identifier: Apache-2.0

package validate

import "strings"

// LockableSegment is the path segment name identifying a lockable hierarchy node.
const LockableSegment = "_lockable"

// LockPathsForKey returns all valid _lockable lock-record paths protecting
// keyPath in outer-to-inner order. When keyPath fails ValidateKey, it returns
// nil. Trailing slashes (e.g. "/a/_lockable/") refer to children beneath the
// lock segment, so the segment is included even when includeSelf is false.
//
// Parameters:
//   - keyPath: absolute Unix-style key path or prefix to inspect.
//   - includeSelf: when true, includes a final _lockable segment matching keyPath.
//
// Returns the ordered slice of ancestor (and optionally self) _lockable paths,
// or nil if keyPath is invalid or has no matching lock segments.
func LockPathsForKey(keyPath string, includeSelf bool) []string {
	if err := ValidateKey(keyPath); err != nil {
		return nil
	}
	parts := strings.Split(keyPath, "/")
	var lockPaths []string
	currentPath := ""
	for i, part := range parts {
		if part == "" {
			if i == 0 {
				continue
			}
			// Trailing slash: currentPath already ended at the parent segment,
			// which is strictly shorter than keyPath (so includeSelf is irrelevant).
			continue
		}
		currentPath += "/" + part
		if part == LockableSegment && (includeSelf || keyPath != currentPath) {
			lockPaths = append(lockPaths, currentPath)
		}
	}
	return lockPaths
}

// IsLockRecordKey reports whether keyPath is a valid key naming a _lockable
// lock-record itself (e.g. "/resource/_lockable"), excluding trailing-slash
// child prefixes (e.g. "/resource/_lockable/").
//
// Parameters:
//   - keyPath: absolute Unix-style key path to check.
//
// Returns true iff keyPath passes ValidateKey and its final segment is
// LockableSegment.
func IsLockRecordKey(keyPath string) bool {
	return ValidateKey(keyPath) == nil && strings.HasSuffix(keyPath, "/"+LockableSegment)
}
