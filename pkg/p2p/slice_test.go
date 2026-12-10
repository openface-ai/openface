package p2p

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestSeedArchiveSliceAppliesExactFilePriorities(t *testing.T) {
	// Create a canonical BEP-47/BEP-52 multi-file hybrid torrent with 3 files.
	files := []torrentpack.FileSpec{
		{
			RelPath: "data/000.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("A"), 32*1024))), nil },
		},
		{
			RelPath: "data/001.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("B"), 32*1024))), nil },
		},
		{
			RelPath: "data/002.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("C"), 32*1024))), nil },
		},
	}
	res, err := torrentpack.PackStream(files, torrentpack.PackOptions{
		Name:        "org--dataset@abc123",
		PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("PackStream failed: %v", err)
	}

	dir := t.TempDir()
	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = dir
	tc.DefaultStorage = storage.NewFile(dir)
	tc.NoDHT = true
	tc.DisableTCP = true
	tc.DisableUTP = true
	tc.NoDefaultPortForwarding = true
	cl, err := torrent.NewClient(tc)
	if err != nil {
		t.Fatalf("torrent.NewClient failed: %v", err)
	}
	eng := &Engine{client: cl, dataDir: dir}
	defer eng.Close()

	// Select ONLY data/001.parquet (middle slice!).
	allowed := map[string]bool{"data/001.parquet": true}
	tor, err := eng.SeedArchiveSlice(res.TorrentBytes, "", allowed)
	if err != nil {
		t.Fatalf("SeedArchiveSlice failed: %v", err)
	}

	select {
	case <-tor.GotInfo():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for torrent info")
	}
	// Apply synchronously as well to assert exact deterministic per-file piece priority state.
	selected := applySlicePriorities(tor, allowed)
	if selected != 1 {
		t.Fatalf("expected exactly 1 selected file, got %d", selected)
	}

	for _, f := range tor.Files() {
		rel := normalizeTorrentRelPath(tor.Name(), f.DisplayPath())
		prio := f.Priority()
		if rel == "data/001.parquet" {
			if prio != torrent.PiecePriorityNormal {
				t.Fatalf("assigned slice file %s priority=%v want Normal", rel, prio)
			}
		} else {
			if prio != torrent.PiecePriorityNone {
				t.Fatalf("unassigned/pad file %s priority=%v want None", rel, prio)
			}
		}
	}
}

func TestSeedExistingLocalZeroCopySymlinkTree(t *testing.T) {
	// Simulate ~/.cache/huggingface/hub/models--Qwen--Tiny/{blobs,snapshots/<rev>}/
	hfCache := t.TempDir()
	blobsDir := filepath.Join(hfCache, "models--Qwen--Tiny", "blobs")
	snapDir := filepath.Join(hfCache, "models--Qwen--Tiny", "snapshots", "abc123def456")
	if err := os.MkdirAll(blobsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}

	blob1 := filepath.Join(blobsDir, "blob_cfg")
	blob2 := filepath.Join(blobsDir, "blob_weights")
	_ = os.WriteFile(blob1, []byte(`{"arch":"qwen3"}`), 0o644)
	_ = os.WriteFile(blob2, bytes.Repeat([]byte("W"), 40*1024), 0o644)
	if err := os.Symlink(blob1, filepath.Join(snapDir, "config.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(blob2, filepath.Join(snapDir, "model.safetensors")); err != nil {
		t.Fatal(err)
	}

	// Pack canonical torrent directly from HF snapshot (zero-copy dereferenced).
	res, err := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalRepoName("Qwen/Tiny", "abc123def456"),
		PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("PackDirectory failed: %v", err)
	}

	// Stage zero-copy symlink tree under a separate seedRoot so hfCache is NEVER mutated.
	seedRoot := t.TempDir()
	repoRoot := filepath.Join(seedRoot, res.Name)
	if err := os.MkdirAll(repoRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range res.Files {
		realSrc, err := filepath.EvalSymlinks(filepath.Join(snapDir, filepath.FromSlash(f.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realSrc, filepath.Join(repoRoot, filepath.FromSlash(f.Path))); err != nil {
			t.Fatal(err)
		}
	}

	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = seedRoot
	tc.DefaultStorage = storage.NewFile(seedRoot)
	tc.Seed = true
	tc.NoDHT = true
	tc.DisableTCP = true
	tc.DisableUTP = true
	tc.NoDefaultPortForwarding = true
	cl, err := torrent.NewClient(tc)
	if err != nil {
		t.Fatal(err)
	}
	eng := &Engine{client: cl, dataDir: seedRoot}
	defer eng.Close()

	tor, err := eng.SeedExistingLocal(res.TorrentBytes)
	if err != nil {
		t.Fatalf("SeedExistingLocal failed: %v", err)
	}
	if tor.BytesCompleted() != tor.Length() {
		t.Fatalf("expected 100%% verified local completion for zero-copy seeding, got %d / %d", tor.BytesCompleted(), tor.Length())
	}

	// Verify ~/.cache/huggingface/hub snapshot dir was NEVER polluted with .pad or temp files!
	snapEntries, err := os.ReadDir(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapEntries) != 2 {
		t.Fatalf("expected HF snapshot dir untouched with 2 entries, got %d", len(snapEntries))
	}
}

func TestSeedExistingLocalPartialFromPretrainedCache(t *testing.T) {
	// Canonical archive has 3 files: README.md (not downloaded by transformers.from_pretrained),
	// config.json, and model.safetensors (64 KiB, pieceLen = 16 KiB).
	readmeBytes := bytes.Repeat([]byte("R"), 5000)
	cfgBytes := []byte(`{"model_type":"qwen4"}`)
	weightBytes := bytes.Repeat([]byte("W"), 64*1024)

	canonicalPack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "README.md", Size: int64(len(readmeBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(readmeBytes)), nil }},
		{RelPath: "config.json", Size: int64(len(cfgBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(cfgBytes)), nil }},
		{RelPath: "model.safetensors", Size: int64(len(weightBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(weightBytes)), nil }},
	}, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalRepoName("Qwen/PartialTest", "abc123def456"),
		PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("PackStream failed: %v", err)
	}

	gotName, err := TorrentName(canonicalPack.TorrentBytes)
	if err != nil || gotName != canonicalPack.Name {
		t.Fatalf("TorrentName got %q err=%v, want %q", gotName, err, canonicalPack.Name)
	}

	// Simulate partial from_pretrained() local HF cache (ONLY config.json + model.safetensors, NO README.md!).
	hfCache := t.TempDir()
	localCfg := filepath.Join(hfCache, "config.json")
	localWeights := filepath.Join(hfCache, "model.safetensors")
	_ = os.WriteFile(localCfg, cfgBytes, 0o644)
	_ = os.WriteFile(localWeights, weightBytes, 0o644)

	seedRoot := t.TempDir()
	repoRoot := filepath.Join(seedRoot, gotName)
	if err := os.MkdirAll(repoRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(localCfg, filepath.Join(repoRoot, "config.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(localWeights, filepath.Join(repoRoot, "model.safetensors")); err != nil {
		t.Fatal(err)
	}

	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = seedRoot
	tc.DefaultStorage = storage.NewFile(seedRoot)
	tc.Seed = true
	tc.NoDHT = true
	tc.DisableTCP = true
	tc.DisableUTP = true
	tc.NoDefaultPortForwarding = true
	cl, err := torrent.NewClient(tc)
	if err != nil {
		t.Fatal(err)
	}
	eng := &Engine{client: cl, dataDir: seedRoot}
	defer eng.Close()

	tor, err := eng.SeedExistingLocal(canonicalPack.TorrentBytes)
	if err != nil {
		t.Fatalf("SeedExistingLocal on partial from_pretrained cache failed: %v", err)
	}
	// Because BEP-47/BEP-52 aligns every file to a piece boundary, 100% of config.json + model.safetensors
	// MUST verify as complete and seedable even though README.md is absent!
	wantMinCompleted := int64(len(cfgBytes) + len(weightBytes))
	if tor.BytesCompleted() < wantMinCompleted {
		t.Fatalf("expected >= %d verified seedable bytes for partial cache, got %d / %d",
			wantMinCompleted, tor.BytesCompleted(), tor.Length())
	}
	if tor.BytesCompleted() >= tor.Length() {
		t.Fatalf("expected README.md to remain incomplete, got full %d / %d", tor.BytesCompleted(), tor.Length())
	}
}
