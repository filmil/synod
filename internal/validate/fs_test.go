// SPDX-License-Identifier: Apache-2.0
//go:build unix

package validate

import (
	"os"
	"path/filepath"
	"syscall"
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

	// Relative path under symlinked CWD (when $PWD preserves symlink) rejected.
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	origPWD, hadPWD := os.LookupEnv("PWD")
	restoreWD := func() {
		_ = os.Chdir(origWD)
		if hadPWD {
			_ = os.Setenv("PWD", origPWD)
		} else {
			_ = os.Unsetenv("PWD")
		}
	}
	t.Cleanup(restoreWD)
	if err := os.Chdir(linkGrand); err != nil {
		t.Fatalf("Chdir linkGrand: %v", err)
	}
	_ = os.Setenv("PWD", linkGrand)
	if _, err := VerifyPathAncestorsSafe("rel-state"); err == nil {
		t.Errorf("expected VerifyPathAncestorsSafe to reject relative path under symlinked CWD")
	}
	restoreWD()

	// World-writable non-sticky, sticky leaf (1777), and group-writable leaf (0775) rejected.
	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{"open_0777", 0o777},
		{"sticky_leaf_1777", os.ModeSticky | 0o777},
		{"group_write_0775", 0o775},
	} {
		d := filepath.Join(root, tc.name)
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", tc.name, err)
		}
		if err := os.Chmod(d, tc.mode); err != nil {
			t.Fatalf("chmod %s: %v", tc.name, err)
		}
		if _, err := VerifyDirSafe(d, false); err == nil {
			t.Errorf("expected VerifyDirSafe to reject leaf dir mode %v (%s)", tc.mode, tc.name)
		}
	}

	// Newly created directory gets mode 0700.
	newDir := filepath.Join(root, "fresh")
	absNew, err := VerifyDirSafe(newDir, true)
	if err != nil {
		t.Fatalf("VerifyDirSafe create failed: %v", err)
	}
	fiNew, err := os.Stat(absNew)
	if err != nil {
		t.Fatalf("stat %s: %v", absNew, err)
	}
	if fiNew.Mode().Perm() != 0o700 {
		t.Fatalf("expected created dir mode 0700, got %04o", fiNew.Mode().Perm())
	}

	// ReadFileSafe accepts 0600 regular file and rejects symlink, FIFO (without hanging), 0666, 0620, and 0410.
	goodFile := filepath.Join(newDir, "secret.pem")
	if err := os.WriteFile(goodFile, []byte("ok"), 0o600); err != nil {
		t.Fatalf("write good: %v", err)
	}
	if got, err := ReadFileSafe(goodFile); err != nil || string(got) != "ok" {
		t.Fatalf("ReadFileSafe valid = (%q, %v)", got, err)
	}
	if got, err := ReadPrivateKeyFileSafe(goodFile); err != nil || string(got) != "ok" {
		t.Fatalf("ReadPrivateKeyFileSafe valid 0600 = (%q, %v)", got, err)
	}
	symFile := filepath.Join(newDir, "sym.pem")
	_ = os.Symlink(goodFile, symFile)
	if _, err := ReadFileSafe(symFile); err == nil {
		t.Errorf("expected ReadFileSafe to reject symlink")
	}
	fifoPath := filepath.Join(newDir, "pipe")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if _, err := ReadFileSafe(fifoPath); err == nil {
		t.Errorf("expected ReadFileSafe to reject FIFO immediately")
	}
	if _, err := ReadFileSafe(newDir); err == nil {
		t.Errorf("expected ReadFileSafe to reject directory")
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
	for _, mode := range []os.FileMode{0o644, 0o640, 0o444} {
		p := filepath.Join(newDir, "key-perm")
		_ = os.Remove(p)
		if err := os.WriteFile(p, []byte("k"), 0o600); err != nil {
			t.Fatalf("write key-perm: %v", err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatalf("chmod key-perm: %v", err)
		}
		if _, err := ReadPrivateKeyFileSafe(p); err == nil {
			t.Errorf("expected ReadPrivateKeyFileSafe to reject mode %04o", mode)
		}
	}

	// EnsureSafeSQLitePath enforces 0600 on new DB and rejects unsafe pre-existing DB/WAL/SHM/journal.
	dbDir := filepath.Join(root, "db-fresh")
	dbPath, err := EnsureSafeSQLitePath(dbDir, "paxos.db")
	if err != nil {
		t.Fatalf("EnsureSafeSQLitePath fresh failed: %v", err)
	}
	fiDB, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat %s: %v", dbPath, err)
	}
	if fiDB.Mode().Perm() != 0o600 {
		t.Fatalf("expected created db mode 0600, got %04o", fiDB.Mode().Perm())
	}
	// TightenSQLiteSidecars tightens 0644 -wal, -shm, and -journal to 0600.
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		sp := dbPath + suffix
		if err := os.WriteFile(sp, []byte("s"), 0o600); err != nil {
			t.Fatalf("write %s: %v", sp, err)
		}
		if err := os.Chmod(sp, 0o644); err != nil {
			t.Fatalf("chmod %s: %v", sp, err)
		}
	}
	if err := TightenSQLiteSidecars(dbPath); err != nil {
		t.Fatalf("TightenSQLiteSidecars failed: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		sp := dbPath + suffix
		fi, err := os.Stat(sp)
		if err != nil {
			t.Fatalf("stat %s: %v", sp, err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected %s tightened to 0600, got %04o", sp, fi.Mode().Perm())
		}
	}
	// Unsafe -wal/-shm/-journal sidecars rejected.
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		sp := dbPath + suffix
		_ = os.Remove(sp)
		_ = os.Symlink(goodFile, sp)
		if _, err := EnsureSafeSQLitePath(dbDir, "paxos.db"); err == nil {
			t.Errorf("expected EnsureSafeSQLitePath to reject symlinked %s sidecar", suffix)
		}
		_ = os.Remove(sp)
	}
	_ = os.Chmod(dbPath, 0o666)
	if _, err := EnsureSafeSQLitePath(dbDir, "paxos.db"); err == nil {
		t.Errorf("expected EnsureSafeSQLitePath to reject 0666 paxos.db")
	}
}
