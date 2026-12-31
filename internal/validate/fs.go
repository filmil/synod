// SPDX-License-Identifier: Apache-2.0
//go:build unix

package validate

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const maxSafeReadBytes = 16 << 20 // 16 MiB

func checkDirStat(path string, fi os.FileInfo, isLeaf bool) error {
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink not allowed in directory path %q", path)
	}
	if !fi.IsDir() {
		return fmt.Errorf("path component %q is not a directory", path)
	}
	perm := fi.Mode().Perm()
	if isLeaf {
		if perm&0o022 != 0 {
			return fmt.Errorf("group/world-writable leaf directory rejected: %q (mode %04o)", path, perm)
		}
		return nil
	}
	if perm&0o002 != 0 && fi.Mode()&os.ModeSticky == 0 {
		return fmt.Errorf("world-writable non-sticky directory rejected: %q (mode %04o)", path, perm)
	}
	return nil
}

func checkSensitiveFileStat(path string, fi os.FileInfo, disallowGroupOther bool) error {
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink not allowed for file %q", path)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("file %q must be a regular file", path)
	}
	perm := fi.Mode().Perm()
	if disallowGroupOther && perm&0o077 != 0 {
		return fmt.Errorf("private file must not be accessible to group or others: %q (mode %04o)", path, perm)
	}
	if perm&0o022 != 0 {
		return fmt.Errorf("group/world-writable file rejected: %q (mode %04o)", path, perm)
	}
	if perm&0o111 != 0 {
		return fmt.Errorf("executable file rejected: %q (mode %04o)", path, perm)
	}
	return nil
}

func pathAncestors(absPath string) []string {
	cleaned := filepath.Clean(absPath)
	if cleaned == string(filepath.Separator) {
		return []string{cleaned}
	}
	trimmed := strings.TrimPrefix(cleaned, string(filepath.Separator))
	parts := strings.Split(trimmed, string(filepath.Separator))
	out := make([]string, 0, len(parts)+1)
	cur := string(filepath.Separator)
	out = append(out, cur)
	for _, p := range parts {
		if p == "" {
			continue
		}
		cur = filepath.Join(cur, p)
		out = append(out, cur)
	}
	return out
}

// VerifyPathAncestorsSafe resolves path via filepath.Abs (catching symlinked
// relative CWDs when $PWD preserves the symlink path and matches '.') and walks
// every existing component from '/' through the resolved target without
// creating directories, rejecting symlinks, non-directories, world-writable
// non-sticky ancestors, and group/world-writable target directories.
//
// Parameters:
//   - path: filesystem path to inspect (relative or absolute).
//
// Returns the cleaned absolute path, or an error if path is empty or any
// existing component violates symlink, directory, or permission invariants.
func VerifyPathAncestorsSafe(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("path is required")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve absolute path for %q: %w", path, err)
	}
	ancestors := pathAncestors(absPath)
	for i, cur := range ancestors {
		fi, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return "", fmt.Errorf("lstat %q: %w", cur, err)
		}
		if err := checkDirStat(cur, fi, i == len(ancestors)-1); err != nil {
			return "", err
		}
	}
	return absPath, nil
}

// VerifyDirSafe resolves path via filepath.Abs and walks every component from
// '/' through absPath, rejecting symlinks, non-directories, world-writable
// non-sticky ancestors, and group/world-writable leaf directories. When create
// is true, missing components are created with mode 0700 and tightened via an
// O_NOFOLLOW directory file descriptor.
//
// Parameters:
//   - path: directory path to verify (and optionally create).
//   - create: when true, creates missing directory components with mode 0700.
//
// Returns the cleaned absolute directory path, or an error on violation.
func VerifyDirSafe(path string, create bool) (string, error) {
	if path == "" {
		return "", fmt.Errorf("directory path is required")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve absolute directory path %q: %w", path, err)
	}
	ancestors := pathAncestors(absPath)
	for i, cur := range ancestors {
		isLeaf := i == len(ancestors)-1
		fi, err := os.Lstat(cur)
		if err == nil {
			if err := checkDirStat(cur, fi, isLeaf); err != nil {
				return "", err
			}
			continue
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("lstat %q: %w", cur, err)
		}
		if !create {
			return "", fmt.Errorf("directory does not exist: %q", cur)
		}
		if err := os.Mkdir(cur, 0o700); err != nil && !os.IsExist(err) {
			return "", fmt.Errorf("mkdir %q: %w", cur, err)
		}
		fd, oErr := syscall.Open(cur, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		if oErr != nil {
			return "", fmt.Errorf("open created directory %q safely: %w", cur, oErr)
		}
		f := os.NewFile(uintptr(fd), cur)
		sfi, sErr := f.Stat()
		if sErr != nil {
			_ = f.Close()
			return "", fmt.Errorf("stat created directory %q: %w", cur, sErr)
		}
		if err := checkDirStat(cur, sfi, isLeaf); err != nil {
			_ = f.Close()
			return "", err
		}
		if sfi.Mode().Perm()&0o077 != 0 {
			if err := f.Chmod(0o700); err != nil {
				_ = f.Close()
				return "", fmt.Errorf("chmod %q to 0700: %w", cur, err)
			}
		}
		_ = f.Close()
	}
	return absPath, nil
}

func readFileSafeWithMode(path string, disallowGroupOther bool) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("file path is required")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve absolute file path %q: %w", path, err)
	}
	if _, err := VerifyDirSafe(filepath.Dir(absPath), false); err != nil {
		return nil, err
	}
	fiPre, err := os.Lstat(absPath)
	if err != nil {
		return nil, fmt.Errorf("lstat %q: %w", absPath, err)
	}
	if err := checkSensitiveFileStat(absPath, fiPre, disallowGroupOther); err != nil {
		return nil, err
	}
	// Pass O_NONBLOCK so a FIFO swapped in between Lstat and Open cannot hang.
	fd, err := syscall.Open(absPath, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %q safely: %w", absPath, err)
	}
	f := os.NewFile(uintptr(fd), absPath)
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %q: %w", absPath, err)
	}
	if err := checkSensitiveFileStat(absPath, fi, disallowGroupOther); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSafeReadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", absPath, err)
	}
	if len(data) > maxSafeReadBytes {
		return nil, fmt.Errorf("file %q exceeds maximum safe read size (%d bytes)", absPath, maxSafeReadBytes)
	}
	return data, nil
}

// ReadFileSafe resolves path via filepath.Abs, verifies every ancestor
// directory from '/' to filepath.Dir(absPath) via VerifyDirSafe, opens the
// target with O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC, rejects symlinks, non-regular
// files (including FIFOs), group/world-writable modes (0022), and executable
// modes (0111), and reads up to maxSafeReadBytes (16 MiB).
//
// Parameters:
//   - path: path to the file to read.
//
// Returns the file bytes, or an error if any safety check or read fails.
func ReadFileSafe(path string) ([]byte, error) {
	return readFileSafeWithMode(path, false)
}

// ReadPrivateKeyFileSafe performs the same ancestor-symlink, O_NOFOLLOW,
// O_NONBLOCK, regular-file, and size checks as ReadFileSafe, and additionally
// rejects any group or other permission bits (mode & 0077 != 0, allowing e.g.
// 0600 or 0400).
//
// Parameters:
//   - path: path to the private key file to read.
//
// Returns the private key file bytes, or an error if any check or read fails.
func ReadPrivateKeyFileSafe(path string) ([]byte, error) {
	return readFileSafeWithMode(path, true)
}

// EnsureSafeSQLitePath verifies/creates stateDir with mode 0700 (rejecting
// symlink ancestors, world-writable non-sticky ancestors, and
// group/world-writable leaf directories), validates any pre-existing SQLite
// database and sidecar files (-wal, -shm, -journal) via Lstat against symlinks,
// non-regular files, 0022 write bits, and 0111 exec bits, and opens/creates
// dbFilename with O_NOFOLLOW|O_CLOEXEC at mode 0600.
//
// Parameters:
//   - stateDir: state directory containing the SQLite database.
//   - dbFilename: base filename inside stateDir (must contain no path separators).
//
// Returns the safe absolute database file path, or an error on violation.
func EnsureSafeSQLitePath(stateDir, dbFilename string) (string, error) {
	if dbFilename == "" || strings.ContainsRune(dbFilename, filepath.Separator) || dbFilename == "." || dbFilename == ".." {
		return "", fmt.Errorf("invalid SQLite database filename %q", dbFilename)
	}
	absDir, err := VerifyDirSafe(stateDir, true)
	if err != nil {
		return "", err
	}
	dbPath := filepath.Join(absDir, dbFilename)
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm", dbPath + "-journal"} {
		fi, err := os.Lstat(p)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("lstat %q: %w", p, err)
		}
		if err := checkSensitiveFileStat(p, fi, false); err != nil {
			return "", err
		}
	}
	fd, err := syscall.Open(dbPath, syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return "", fmt.Errorf("open SQLite file %q safely: %w", dbPath, err)
	}
	f := os.NewFile(uintptr(fd), dbPath)
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat SQLite file %q: %w", dbPath, err)
	}
	if err := checkSensitiveFileStat(dbPath, fi, false); err != nil {
		return "", err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		if err := f.Chmod(0o600); err != nil {
			return "", fmt.Errorf("chmod SQLite file %q to 0600: %w", dbPath, err)
		}
	}
	return dbPath, nil
}

// TightenSQLiteSidecars checks dbPath and any existing WAL, SHM, and journal
// sidecar files via Lstat and O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC, rejects
// symlinks, non-regular files (including FIFOs), group/world-writable modes
// (0022), and executable modes (0111), and tightens newly created 0644 SQLite
// sidecars to mode 0600.
//
// Parameters:
//   - dbPath: absolute path to the SQLite database file.
//
// Returns nil if dbPath and all present sidecars satisfy safety invariants.
func TightenSQLiteSidecars(dbPath string) error {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm", dbPath + "-journal"} {
		fi, err := os.Lstat(p)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat %q: %w", p, err)
		}
		if err := checkSensitiveFileStat(p, fi, false); err != nil {
			return err
		}
		fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
		if err != nil {
			return fmt.Errorf("open %q safely: %w", p, err)
		}
		f := os.NewFile(uintptr(fd), p)
		sfi, sErr := f.Stat()
		if sErr != nil {
			_ = f.Close()
			return fmt.Errorf("stat %q: %w", p, sErr)
		}
		if err := checkSensitiveFileStat(p, sfi, false); err != nil {
			_ = f.Close()
			return err
		}
		if sfi.Mode().Perm()&0o077 != 0 {
			if err := f.Chmod(0o600); err != nil {
				_ = f.Close()
				return fmt.Errorf("chmod %q to 0600: %w", p, err)
			}
		}
		_ = f.Close()
	}
	return nil
}
