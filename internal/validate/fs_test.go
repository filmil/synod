// SPDX-License-Identifier: Apache-2.0

package validate

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyDirSafeAndReadFileSafe(t *testing.T) {
	root := t.TempDir()

	// Grandparent symlink rejected.
	realGrand := filepath.Join(root, "real-grand")
	if err := os.Mkdir(realGrand, 0o700); err != nil {
		t.Fatalf("mkdir realGrand: %v", err)
	}
	linkGrand := filepath.Join(root, "link-grand")
	if err := os.Symlink(realGrand, linkGrand); err != nil {
		t.Fatalf("symlink linkGrand: %v", err)
	}
	if _, err := VerifyDirSafe(filepath.Join(linkGrand, "child"), true); err == nil {
		t.Errorf("expected VerifyDirSafe to reject symlinked grandparent")
	}
	if _, err := VerifyPathAncestorsSafe(filepath.Join(linkGrand, "child")); err == nil {
		t.Errorf("expected VerifyPathAncestorsSafe to reject symlinked grandparent")
	}

	// Relative path under symlinked CWD (via PWD env matching os.Chdir target) rejected.
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	origPWD, hadPWD := os.LookupEnv("PWD")
	t.Cleanup(func() {
		_ = os.Chdir(origWD)
		if hadPWD {
			_ = os.Setenv("PWD", origPWD)
		} else {
			_ = os.Unsetenv("PWD")
		}
	})
	if err := os.Chdir(linkGrand); err != nil {
		t.Fatalf("Chdir linkGrand: %v", err)
	}
	_ = os.Setenv("PWD", linkGrand)
	if _, err := VerifyPathAncestorsSafe("rel-state"); err == nil {
		t.Errorf("expected VerifyPathAncestorsSafe to reject relative path under symlinked CWD")
	}
	_ = os.Chdir(origWD)
	if hadPWD {
		_ = os.Setenv("PWD", origPWD)
	} else {
		_ = os.Unsetenv("PWD")
	}

	// World-writable non-sticky directory rejected.
	openDir := filepath.Join(root, "open")
	if err := os.Mkdir(openDir, 0o777); err != nil {
		t.Fatalf("mkdir open: %v", err)
	}
	_ = os.Chmod(openDir, 0o777)
	if _, err := VerifyDirSafe(openDir, false); err == nil {
		t.Errorf("expected VerifyDirSafe to reject 0777 non-sticky dir")
	}

	// Newly created directory gets mode 0700.
	newDir := filepath.Join(root, "fresh")
	absNew, err := VerifyDirSafe(newDir, true)
	if err != nil {
		t.Fatalf("VerifyDirSafe create failed: %v", err)
	}
	if fi, err := os.Stat(absNew); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("expected created dir mode 0700, got %v (err=%v)", fi.Mode().Perm(), err)
	}

	// ReadFileSafe accepts 0600 regular file and rejects symlink, 0666, 0620, and 0410.
	goodFile := filepath.Join(newDir, "secret.pem")
	if err := os.WriteFile(goodFile, []byte("ok"), 0o600); err != nil {
		t.Fatalf("write good: %v", err)
	}
	if got, err := ReadFileSafe(goodFile); err != nil || string(got) != "ok" {
		t.Fatalf("ReadFileSafe valid = (%q, %v)", got, err)
	}
	symFile := filepath.Join(newDir, "sym.pem")
	_ = os.Symlink(goodFile, symFile)
	if _, err := ReadFileSafe(symFile); err == nil {
		t.Errorf("expected ReadFileSafe to reject symlink")
	}
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"world_write", 0o666},
		{"group_write", 0o620},
		{"exec_bit", 0o410},
		{"owner_exec", 0o700},
	} {
		p := filepath.Join(newDir, tc.name)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", tc.name, err)
		}
		if err := os.Chmod(p, tc.mode); err != nil {
			t.Fatalf("chmod %s: %v", tc.name, err)
		}
		if _, err := ReadFileSafe(p); err == nil {
			t.Errorf("expected ReadFileSafe to reject mode %04o (%s)", tc.mode, tc.name)
		}
	}

	// EnsureSafeSQLitePath enforces 0600 on new DB and rejects unsafe pre-existing DB/WAL.
	dbDir := filepath.Join(root, "db-fresh")
	dbPath, err := EnsureSafeSQLitePath(dbDir, "paxos.db")
	if err != nil {
		t.Fatalf("EnsureSafeSQLitePath fresh failed: %v", err)
	}
	if fi, err := os.Stat(dbPath); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected created db mode 0600, got %v (err=%v)", fi.Mode().Perm(), err)
	}
	badWAL := dbPath + "-wal"
	_ = os.Symlink(goodFile, badWAL)
	if _, err := EnsureSafeSQLitePath(dbDir, "paxos.db"); err == nil {
		t.Errorf("expected EnsureSafeSQLitePath to reject symlinked -wal sidecar")
	}
	_ = os.Remove(badWAL)
	_ = os.Chmod(dbPath, 0o666)
	if _, err := EnsureSafeSQLitePath(dbDir, "paxos.db"); err == nil {
		t.Errorf("expected EnsureSafeSQLitePath to reject 0666 paxos.db")
	}
}
