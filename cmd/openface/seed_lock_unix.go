//go:build !windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

func seedLockPath(home string) string { return filepath.Join(home, "daemon.lock") }

func acquireDaemonLock(home string) (*os.File, error) {
	if err := os.MkdirAll(home, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(seedLockPath(home), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func releaseDaemonLock(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

// isDaemonLockHeld reports (hasLockFile, isHeld). When hasLockFile is true, isHeld is authoritative
// and completely immune to PID recycling after an unclean crash.
func isDaemonLockHeld(home string) (bool, bool) {
	f, err := os.OpenFile(seedLockPath(home), os.O_RDWR, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return false, false
		}
		return true, false
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		return true, false
	}
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return true, true
	}
	return true, false
}
