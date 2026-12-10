package hfclient

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestScanLocalCacheAndPackSafety(t *testing.T) {
	hub := t.TempDir()

	// 1. Repo whose name contains "--" should split only on the first "--" -> org/my--model.
	snap1 := filepath.Join(hub, "models--org--my--model", "snapshots", "rev123")
	if err := os.MkdirAll(snap1, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(snap1, "config.json"), []byte(`{"ok":true}`), 0o644)
	_ = os.WriteFile(filepath.Join(snap1, "weights.safetensors.incomplete"), []byte("partial"), 0o644)
	_ = os.WriteFile(filepath.Join(snap1, "download.lock"), []byte("lock"), 0o644)

	// 2. Empty snapshot and hidden .no_exist dir must be skipped.
	_ = os.MkdirAll(filepath.Join(hub, "models--org--empty", "snapshots", "emptyrev"), 0o755)
	_ = os.MkdirAll(filepath.Join(hub, "models--org--my--model", "snapshots", ".hidden"), 0o755)

	// 3. Symlink loop inside snapshot must NOT cause infinite recursion in PackDirectory!
	_ = os.Symlink(snap1, filepath.Join(snap1, "loop"))

	snaps, err := ScanLocalCache(hub)
	if err != nil {
		t.Fatalf("ScanLocalCache failed: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("expected 1 valid snapshot, got %d: %+v", len(snaps), snaps)
	}
	if snaps[0].RepoID != "org/my--model" || snaps[0].Revision != "rev123" {
		t.Fatalf("unexpected parsed snapshot: %+v", snaps[0])
	}

	// PackDirectory must exclude .incomplete/.lock AND safely break symlink loops!
	pack, err := torrentpack.PackDirectory(snaps[0].SnapshotPath, torrentpack.PackOptions{
		Name: torrentpack.CanonicalRepoName(snaps[0].RepoID, snaps[0].Revision),
	})
	if err != nil {
		t.Fatalf("PackDirectory failed: %v", err)
	}
	if len(pack.Files) != 1 || pack.Files[0].Path != "config.json" {
		t.Fatalf("expected only config.json packed (excluding .incomplete/.lock/loop), got %+v", pack.Files)
	}
}
