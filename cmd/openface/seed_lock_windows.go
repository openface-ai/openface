//go:build windows

package main

import (
	"os"
	"path/filepath"
)

func seedLockPath(home string) string { return filepath.Join(home, "daemon.lock") }

func acquireDaemonLock(home string) (*os.File, error) {
	if err := os.MkdirAll(home, 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(seedLockPath(home), os.O_CREATE|os.O_RDWR, 0o600)
}

func releaseDaemonLock(f *os.File) {
	if f != nil {
		_ = f.Close()
	}
}

func isDaemonLockHeld(home string) (bool, bool) {
	// Fall back to PID liveness check on Windows.
	return false, false
}
