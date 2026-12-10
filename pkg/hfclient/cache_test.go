package hfclient

import (
	"crypto/sha256"
	"encoding/hex"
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

func TestMultiCacheDirsDedupAndBlobCorruptionDetection(t *testing.T) {
	// Cache 1: direct hub directory with modelA + sharedModel
	cache1 := t.TempDir()
	// Cache 2: HF_HOME parent directory (with hub/ subfolder!) with modelB + duplicate sharedModel
	hfHome2 := t.TempDir()
	cache2Hub := filepath.Join(hfHome2, "hub")

	makeSnap := func(hub, folder, rev, filename string, data []byte, corruptBlob bool) string {
		blobs := filepath.Join(hub, folder, "blobs")
		snap := filepath.Join(hub, folder, "snapshots", rev)
		_ = os.MkdirAll(blobs, 0o755)
		_ = os.MkdirAll(snap, 0o755)
		sum := sha256.Sum256(data)
		blobName := hex.EncodeToString(sum[:])
		blobPath := filepath.Join(blobs, blobName)
		if corruptBlob {
			// Flip a byte inside a content-addressed HF LFS blob to simulate disk bit-rot / tampering!
			corrupted := append([]byte(nil), data...)
			corrupted[0] ^= 0xff
			_ = os.WriteFile(blobPath, corrupted, 0o644)
		} else {
			_ = os.WriteFile(blobPath, data, 0o644)
		}
		_ = os.Symlink(blobPath, filepath.Join(snap, filename))
		return snap
	}

	goodSnap := makeSnap(cache1, "models--Qwen--Good", "revA", "model.safetensors", []byte("good-weights-data"), false)
	_ = makeSnap(cache1, "models--Qwen--Shared", "revS", "model.safetensors", []byte("shared-data"), false)
	_ = makeSnap(cache2Hub, "models--Qwen--Shared", "revS", "model.safetensors", []byte("shared-data"), false)
	corruptSnap := makeSnap(cache2Hub, "models--Qwen--Corrupt", "revC", "model.safetensors", []byte("expected-good-shard"), true)

	// Pass cache1 and hfHome2 (comma-separated AND auto-detecting hfHome2/hub!).
	snaps, err := ScanLocalCaches([]string{cache1 + "," + hfHome2})
	if err != nil {
		t.Fatalf("ScanLocalCaches failed: %v", err)
	}
	// Expect exactly 3 unique snapshots (Good, Shared deduplicated, Corrupt).
	if len(snaps) != 3 {
		t.Fatalf("expected 3 deduplicated snapshots across 2 caches, got %d: %+v", len(snaps), snaps)
	}

	// Verify intact LFS blob passes integrity check.
	goodPack, err := torrentpack.PackDirectory(goodSnap, torrentpack.PackOptions{Name: "Qwen--Good@revA"})
	if err != nil {
		t.Fatal(err)
	}
	if probs := VerifySnapshotBlobIntegrity(goodSnap, goodPack.Files); len(probs) != 0 {
		t.Fatalf("expected 0 integrity problems for healthy blob, got %v", probs)
	}

	// Verify corrupted/bit-rotted LFS blob is IMMEDIATELY caught offline!
	badPack, err := torrentpack.PackDirectory(corruptSnap, torrentpack.PackOptions{Name: "Qwen--Corrupt@revC"})
	if err != nil {
		t.Fatal(err)
	}
	if probs := VerifySnapshotBlobIntegrity(corruptSnap, badPack.Files); len(probs) != 1 {
		t.Fatalf("expected 1 integrity problem for corrupted HF blob, got %v", probs)
	}
}
