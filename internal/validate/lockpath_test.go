// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"reflect"
	"testing"
)

func TestLockPathsForKeyAndIsLockRecordKey(t *testing.T) {
	cases := []struct {
		key         string
		includeSelf bool
		want        []string
	}{
		{"/", false, nil},
		{"/", true, nil},
		{"/_lockable/", false, []string{"/_lockable"}},
		{"/_lockable/", true, []string{"/_lockable"}},
		{"/a/b", false, nil},
		{"/a/b", true, nil},
		{"/a/_lockable", false, nil},
		{"/a/_lockable", true, []string{"/a/_lockable"}},
		{"/a/_lockable/", false, []string{"/a/_lockable"}},
		{"/a/_lockable/", true, []string{"/a/_lockable"}},
		{"/a/_lockable/leaf", false, []string{"/a/_lockable"}},
		{"/a/_lockable/b/_lockable", false, []string{"/a/_lockable"}},
		{"/a/_lockable/b/_lockable", true, []string{"/a/_lockable", "/a/_lockable/b/_lockable"}},
		{"/a/_lockable/b/_lockable/", false, []string{"/a/_lockable", "/a/_lockable/b/_lockable"}},
		{"/a//_lockable", true, nil},
		{"a/_lockable/reg", false, nil},
		{"/a/_lockable/../escape", true, nil},
	}
	for _, tc := range cases {
		got := LockPathsForKey(tc.key, tc.includeSelf)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("LockPathsForKey(%q, %v) = %v, want %v", tc.key, tc.includeSelf, got, tc.want)
		}
	}

	for _, ok := range []string{"/_lockable", "/a/_lockable", "/a/_lockable/b/_lockable"} {
		if !IsLockRecordKey(ok) {
			t.Errorf("IsLockRecordKey(%q) = false, want true", ok)
		}
	}
	for _, not := range []string{"", "relative/_lockable", "/a/_lockable/", "/a/_lockable/x", "/a//_lockable", "/a/_lockable_other", "/a/_lockable@1"} {
		if IsLockRecordKey(not) {
			t.Errorf("IsLockRecordKey(%q) = true, want false", not)
		}
	}
}
