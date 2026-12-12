package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestReorderFlagsParsesPositionalBeforeFlags(t *testing.T) {
	raw := []string{"Qwen/Qwen3-0.6B-FP8", "--out", "./qwen", "--p2p", "--subset", "isl_Latn", "--type=dataset"}
	reordered := reorderFlags(raw, map[string]bool{"p2p": true})

	fs := flag.NewFlagSet("pull", flag.ContinueOnError)
	out := fs.String("out", "", "")
	p2pFlag := fs.Bool("p2p", false, "")
	subset := fs.String("subset", "", "")
	repoType := fs.String("type", "model", "")
	if err := fs.Parse(reordered); err != nil {
		t.Fatalf("flag parse failed: %v", err)
	}
	if fs.Arg(0) != "Qwen/Qwen3-0.6B-FP8" || *out != "./qwen" || !*p2pFlag || *subset != "isl_Latn" || *repoType != "dataset" {
		t.Fatalf("unexpected parsed values: arg=%q out=%q p2p=%v subset=%q type=%q",
			fs.Arg(0), *out, *p2pFlag, *subset, *repoType)
	}
}

func TestStageZeroCopySymlinkTree(t *testing.T) {
	src := t.TempDir()
	nested := filepath.Join(src, "weights")
	_ = os.MkdirAll(nested, 0o755)
	_ = os.WriteFile(filepath.Join(nested, "part.bin"), []byte("hello-zero-copy"), 0o644)

	dst := filepath.Join(t.TempDir(), "staged")
	err := stageZeroCopySymlinkTree(src, dst, []torrentpack.PackedFile{
		{Path: "weights/part.bin", SizeBytes: 15},
	})
	if err != nil {
		t.Fatalf("stageZeroCopySymlinkTree failed: %v", err)
	}
	linkPath := filepath.Join(dst, "weights", "part.bin")
	fi, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatalf("Lstat failed: %v", err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected symlink for zero-copy staging, got mode %v", fi.Mode())
	}
	got, err := os.ReadFile(linkPath)
	if err != nil || string(got) != "hello-zero-copy" {
		t.Fatalf("read via symlink failed: %q err=%v", string(got), err)
	}
}

func TestMatchSnapshotToCanonicalManifestPartialCrossRevAndCorruption(t *testing.T) {
	shaReadme := strings.Repeat("1", 64)
	shaCfg := strings.Repeat("2", 64)
	shaWeights := strings.Repeat("3", 64)
	shaNewReadme := strings.Repeat("9", 64)
	shaCorrupt := strings.Repeat("f", 64)

	verified := manifest.Manifest{
		RepoID:   "org/model",
		Revision: "revAAA111",
		Files: []manifest.FileEntry{
			{Path: "README.md", SizeBytes: 100, SHA256: shaReadme},
			{Path: "config.json", SizeBytes: 50, SHA256: shaCfg},
			{Path: "model.safetensors", SizeBytes: 50000, SHA256: shaWeights},
		},
	}

	// 1. Partial from_pretrained() cache (missing README.md) on same revision -> matches 2/3 files, 0 corruptions.
	mPartial := matchSnapshotToCanonicalManifest("revAAA111", []torrentpack.PackedFile{
		{Path: "config.json", SizeBytes: 50, SHA256Hex: shaCfg},
		{Path: "model.safetensors", SizeBytes: 50000, SHA256Hex: shaWeights},
	}, verified)
	if len(mPartial.CorruptedFiles) != 0 || mPartial.FullMatch || len(mPartial.MatchedFiles) != 2 || mPartial.MatchedBytes != 50050 {
		t.Fatalf("unexpected partial match result: %+v", mPartial)
	}

	// 2. Cross-revision cache (newer README.md edited on revBBB222, weights unchanged) -> matches unchanged files, 0 corruptions!
	mCross := matchSnapshotToCanonicalManifest("revBBB222", []torrentpack.PackedFile{
		{Path: "README.md", SizeBytes: 120, SHA256Hex: shaNewReadme},
		{Path: "config.json", SizeBytes: 50, SHA256Hex: shaCfg},
		{Path: "model.safetensors", SizeBytes: 50000, SHA256Hex: shaWeights},
	}, verified)
	if len(mCross.CorruptedFiles) != 0 || !mCross.DifferentRevision || len(mCross.MatchedFiles) != 2 {
		t.Fatalf("unexpected cross-revision match result: %+v", mCross)
	}

	// 3. Same-revision corrupted model.safetensors -> MUST flag CorruptedFiles!
	mCorrupt := matchSnapshotToCanonicalManifest("revAAA111", []torrentpack.PackedFile{
		{Path: "config.json", SizeBytes: 50, SHA256Hex: shaCfg},
		{Path: "model.safetensors", SizeBytes: 50000, SHA256Hex: shaCorrupt},
	}, verified)
	if len(mCorrupt.CorruptedFiles) != 1 || mCorrupt.CorruptedFiles[0] != "model.safetensors" {
		t.Fatalf("expected corrupted model.safetensors to be flagged, got %+v", mCorrupt)
	}
}

func TestEvaluateCachedSnapshotPartialAndAutoSubmitEndToEnd(t *testing.T) {
	// Build canonical 3-file archive in memory.
	readmeBytes := []byte("# Model Card\n")
	cfgBytes := []byte(`{"arch":"ink"}`)
	weightBytes := bytes.Repeat([]byte("Z"), 32*1024)
	canonPack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "README.md", Size: int64(len(readmeBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(readmeBytes)), nil }},
		{RelPath: "config.json", Size: int64(len(cfgBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(cfgBytes)), nil }},
		{RelPath: "model.safetensors", Size: int64(len(weightBytes)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(weightBytes)), nil }},
	}, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalRepoName("org/demo", "abc123def456"),
		PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}

	var manifestFiles []manifest.FileEntry
	for _, f := range canonPack.Files {
		manifestFiles = append(manifestFiles, manifest.FileEntry{
			Path: f.Path, SizeBytes: f.SizeBytes, SHA256: f.SHA256Hex, PiecesRoot: f.PiecesRootHex,
		})
	}
	verifiedEntry := catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:         "org/demo",
			RepoType:       "model",
			Revision:       "abc123def456",
			TotalSizeBytes: canonPack.TotalBytes,
			PieceLength:    canonPack.PieceLength,
			InfoHashV1:     canonPack.InfoHashV1,
			InfoHashV2:     canonPack.InfoHashV2,
			MagnetURI:      canonPack.MagnetURI,
			Files:          manifestFiles,
		},
	}

	indexed := false
	submittedRepo := ""
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/model/org/demo":
			if !indexed {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(verifiedEntry)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/torrents/"+canonPack.InfoHashV2+".torrent":
			_, _ = w.Write(canonPack.TorrentBytes)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/archive/jobs":
			var req struct {
				RepoID   string `json:"repo_id"`
				Revision string `json:"revision"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			submittedRepo = req.RepoID + "@" + req.Revision
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(catalog.ArchiveJob{ID: "job12345", RepoID: req.RepoID, Status: "queued"})
		default:
			http.NotFound(w, r)
		}
	})
	client := &http.Client{Transport: handlerRoundTripper(handler)}
	apiBase := "https://openface.test"

	// Create partial local HF snapshot (config.json + model.safetensors, missing README.md).
	snapDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(snapDir, "config.json"), cfgBytes, 0o644)
	_ = os.WriteFile(filepath.Join(snapDir, "model.safetensors"), weightBytes, 0o644)
	localPack, err := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
		Name: torrentpack.CanonicalRepoName("org/demo", "abc123def456"),
	})
	if err != nil {
		t.Fatal(err)
	}
	snap := hfclient.CachedSnapshot{RepoType: "model", RepoID: "org/demo", Revision: "abc123def456", SnapshotPath: snapDir}

	// Phase 1: Repo not yet indexed -> detected as unindexed and auto-submits exact revision!
	_, unindexed, corrupted, err := evaluateCachedSnapshot(context.Background(), client, apiBase, snap, localPack, "", false)
	if err != nil || !unindexed || corrupted != "" {
		t.Fatalf("expected unindexed=true corrupted=\"\" err=nil, got unindexed=%v corrupted=%q err=%v", unindexed, corrupted, err)
	}
	jobID, _ := submitArchiveJobToCatalog(context.Background(), client, apiBase, snap.RepoType, snap.RepoID, snap.Revision)
	if jobID != "job12345" || submittedRepo != "org/demo@abc123def456" {
		t.Fatalf("auto-submit failed: jobID=%q submittedRepo=%q", jobID, submittedRepo)
	}

	// Phase 2: Witness finishes indexing -> partial local cache seamlessly matches canonical .torrent!
	indexed = true
	cand, unindexed, corrupted, err := evaluateCachedSnapshot(context.Background(), client, apiBase, snap, localPack, "", false)
	if err != nil || unindexed || corrupted != "" {
		t.Fatalf("post-index match failed: unindexed=%v corrupted=%q err=%v", unindexed, corrupted, err)
	}
	if !cand.matchedSwarm || cand.infoHashV2 != canonPack.InfoHashV2 || cand.torrentName != canonPack.Name || len(cand.stageFiles) != 2 {
		t.Fatalf("expected partial canonical swarm match with 2 staged files, got %+v", cand)
	}
}

type handlerRoundTripper http.HandlerFunc

func (h handlerRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h(rec, r)
	return rec.Result(), nil
}

func TestSprint1CLISafeJoinSymlinkAndHFVerify(t *testing.T) {
	base := t.TempDir()
	// 1. safeJoinUnder MUST reject raw traversal segments BEFORE cleaning!
	for _, bad := range []string{"../escape", "a/../../escape", "/etc/passwd", "a\\b", "./file"} {
		if _, err := safeJoinUnder(base, bad); err == nil {
			t.Fatalf("expected safeJoinUnder to reject %q", bad)
		}
	}
	if got, err := safeJoinUnder(base, "weights/shard.safetensors"); err != nil || !strings.HasSuffix(got, filepath.Join("weights", "shard.safetensors")) {
		t.Fatalf("expected clean nested path to pass, got %q err=%v", got, err)
	}

	// 2. stageZeroCopySymlinkTree MUST reject symlinks escaping the HF cache root!
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outsideFile, []byte("top-secret"), 0o600)
	snapDir := filepath.Join(t.TempDir(), "models--org--demo", "snapshots", "rev1")
	_ = os.MkdirAll(snapDir, 0o755)
	if err := os.Symlink(outsideFile, filepath.Join(snapDir, "leak.bin")); err == nil {
		err = stageZeroCopySymlinkTree(snapDir, filepath.Join(t.TempDir(), "staged"), []torrentpack.PackedFile{
			{Path: "leak.bin", SizeBytes: 10},
		})
		if err == nil {
			t.Fatal("SECURITY: stageZeroCopySymlinkTree allowed external symlink outside HF cache root!")
		}
	}

	// 3. verifyManifestAgainstHF MUST catch 0-byte size spoofing and missing LFS SHA-256!
	treePayload := `[{"type":"file","path":"model.safetensors","size":1024,"lfs":{"oid":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size":1024}}]`
	hfMock := hfclient.NewClient("")
	hfMock.BaseURL = "https://huggingface.test"
	hfMock.HTTPClient = &http.Client{
		Transport: handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(treePayload))
		}),
	}
	// Forged manifest claiming SizeBytes=0 or empty SHA256 MUST fail!
	if err := verifyManifestAgainstHF(context.Background(), hfMock, "model", "org/demo", manifest.Manifest{
		Revision: "rev1",
		Files:    []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 0, SHA256: ""}},
	}); err == nil {
		t.Fatal("verifyManifestAgainstHF must reject 0-byte size / empty SHA-256 bypass")
	}
	// Matching manifest MUST pass!
	if err := verifyManifestAgainstHF(context.Background(), hfMock, "model", "org/demo", manifest.Manifest{
		Revision: "rev1",
		Files:    []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 1024, SHA256: strings.Repeat("a", 64)}},
	}); err != nil {
		t.Fatalf("expected valid HF cross-check to pass, got %v", err)
	}
}
