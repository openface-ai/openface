package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestParseUploadCap(t *testing.T) {
	cases := []struct {
		in      string
		want    int64
		wantErr bool
	}{
		{"", 0, false},
		{"0", 0, false},
		{"unlimited", 0, false},
		{"5MB", 5_000_000, false},
		{"10MB/s", 10_000_000, false},
		{"2MiB/S", 2 << 20, false},
		{"-5MB", 0, true},
		{"bogus", 0, true},
	}
	for _, tc := range cases {
		got, err := parseUploadCap(tc.in)
		if (err != nil) != tc.wantErr {
			t.Fatalf("parseUploadCap(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
		}
		if !tc.wantErr && got != tc.want {
			t.Fatalf("parseUploadCap(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestSeedConfigAndRegistryZeroCopySymlinks(t *testing.T) {
	home := t.TempDir()
	cfg := loadSeedConfig(home)
	if cfg.Enabled || cfg.Prompted || cfg.PeerID == "" {
		t.Fatalf("unexpected initial seed config: %+v", cfg)
	}
	cfg.Enabled = true
	cfg.Prompted = true
	cfg.MaxUploadBytesPerS = 5_000_000
	if err := saveSeedConfig(home, cfg); err != nil {
		t.Fatalf("saveSeedConfig: %v", err)
	}
	reloaded := loadSeedConfig(home)
	if !reloaded.Enabled || !reloaded.Prompted || reloaded.PeerID != cfg.PeerID || reloaded.MaxUploadBytesPerS != 5_000_000 {
		t.Fatalf("reloaded config mismatch: got=%+v want=%+v", reloaded, cfg)
	}

	// Build a real deterministic local repo + canonical .torrent
	srcDir := filepath.Join(t.TempDir(), "org--mini-model")
	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "config.json"), []byte(`{"arch":"demo"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "sub", "weights.bin"), []byte("deterministic-weights-payload-123456"), 0o644); err != nil {
		t.Fatal(err)
	}

	packed, err := torrentpack.PackDirectory(srcDir, torrentpack.PackOptions{
		Name: torrentpack.CanonicalSubsetName("org/mini-model", "", "abc1234567890"),
	})
	if err != nil {
		t.Fatalf("PackDirectory: %v", err)
	}

	// Pre-populate cached torrent blob so registerPulledRepoForSeeding runs offline.
	if err := os.MkdirAll(seedTorrentsDir(home), 0o755); err != nil {
		t.Fatal(err)
	}
	tPath := filepath.Join(seedTorrentsDir(home), packed.InfoHashV2+".torrent")
	if err := os.WriteFile(tPath, packed.TorrentBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	mFiles := make([]manifest.FileEntry, 0, len(packed.Files))
	for _, pf := range packed.Files {
		mFiles = append(mFiles, manifest.FileEntry{Path: pf.Path, SizeBytes: pf.SizeBytes, SHA256: pf.SHA256Hex})
	}
	entry := &catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:         "org/mini-model",
			RepoType:       "model",
			Revision:       "abc1234567890",
			InfoHashV1:     packed.InfoHashV1,
			InfoHashV2:     packed.InfoHashV2,
			TotalSizeBytes: packed.TotalBytes,
			Files:          mFiles,
		},
	}

	if err := registerPulledRepoForSeeding(context.Background(), home, "https://openface.co", entry, srcDir); err != nil {
		t.Fatalf("registerPulledRepoForSeeding: %v", err)
	}

	reg := loadSeedRegistry(home)
	if len(reg) != 1 || reg[0].RepoID != "org/mini-model" || reg[0].InfoHashV2 != packed.InfoHashV2 {
		t.Fatalf("unexpected registry: %+v", reg)
	}

	// Verify zero-copy symlink points directly to original pulled file.
	linkPath := filepath.Join(seedDataDir(home), reg[0].TorrentName, "sub", "weights.bin")
	fi, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatalf("expected linked file at %s: %v", linkPath, err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected symlink for zero-copy seeding at %s, got mode %v", linkPath, fi.Mode())
	}

	// Tampered torrent blob must be rejected.
	if err := os.WriteFile(tPath, []byte("not-a-valid-torrent"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := registerPulledRepoForSeeding(context.Background(), home, "https://openface.co", entry, srcDir); err == nil {
		t.Fatalf("expected tampered torrent blob to be rejected")
	}

	// Removing from registry must leave user's downloaded files intact.
	if err := cmdSeedRemove([]string{"--home", home, "org/mini-model"}); err != nil {
		t.Fatalf("cmdSeedRemove: %v", err)
	}
	if len(loadSeedRegistry(home)) != 0 {
		t.Fatalf("expected empty registry after remove")
	}
	if _, err := os.Stat(filepath.Join(srcDir, "sub", "weights.bin")); err != nil {
		t.Fatalf("source downloaded file must never be deleted: %v", err)
	}
}

func TestPrepareAndCleanupSeedLinkTreeRejectsTraversal(t *testing.T) {
	base := t.TempDir()
	if err := prepareSeedLinkTree(base, "../escape", base, nil); err == nil {
		t.Fatalf("expected path traversal torrent name to be rejected")
	}
	outside := filepath.Join(filepath.Dir(base), "sentinel-keep")
	_ = os.MkdirAll(outside, 0o755)
	defer os.RemoveAll(outside)
	cleanupSeedLinkTree(base, "../sentinel-keep")
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("cleanupSeedLinkTree escaped root directory!")
	}
}
