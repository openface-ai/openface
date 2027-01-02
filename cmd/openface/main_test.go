package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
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
	_, unindexed, corrupted, err := evaluateCachedSnapshot(context.Background(), client, apiBase, snap, localPack, "", true)
	if err != nil || !unindexed || corrupted != "" {
		t.Fatalf("expected unindexed=true corrupted=\"\" err=nil, got unindexed=%v corrupted=%q err=%v", unindexed, corrupted, err)
	}
	jobID, _ := submitArchiveJobToCatalog(context.Background(), client, apiBase, snap.RepoType, snap.RepoID, snap.Revision)
	if jobID != "job12345" || submittedRepo != "org/demo@abc123def456" {
		t.Fatalf("auto-submit failed: jobID=%q submittedRepo=%q", jobID, submittedRepo)
	}

	// Phase 2: Witness finishes indexing -> partial local cache seamlessly matches canonical .torrent!
	indexed = true
	cand, unindexed, corrupted, err := evaluateCachedSnapshot(context.Background(), client, apiBase, snap, localPack, "", true)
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

func TestSeedHFCacheAutoAlignsToV1_0CatalogDefaultsV1_1UnindexedAndStagesPad(t *testing.T) {
	rev := "1111111111111111111111111111111111111111"

	// Create a cached HF snapshot directory containing .gitattributes (included in v1.0, excluded in v1.1),
	// config.json, and a non-piece-aligned weight file.
	snapDir := t.TempDir()
	gitAttrs := []byte("*.safetensors filter=lfs diff=lfs merge=lfs -text\n")
	cfgBytes := []byte(`{"arch":"qwen3"}`)
	weightBytes := bytes.Repeat([]byte("W"), 300*1024) // 300 KiB (non-multiple of 256 KiB -> needs .pad!)
	if err := os.WriteFile(filepath.Join(snapDir, ".gitattributes"), gitAttrs, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapDir, "config.json"), cfgBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapDir, "model.safetensors"), weightBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	// Build expected canonical v1.0 and v1.1 packs for the same snapshot.
	v10Repo := "org/legacy-v10"
	v10Pack, err := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName(v10Repo, rev),
		Profile: torrentpack.PackProfileV1,
	})
	if err != nil {
		t.Fatalf("PackDirectory v1.0: %v", err)
	}
	v11UnindexedRepo := "org/new-unindexed"
	v11PackExpected, err := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName(v11UnindexedRepo, rev),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackDirectory v1.1: %v", err)
	}

	// Verify v1.0 includes .gitattributes (3 files) while v1.1 excludes it (2 files).
	if len(v10Pack.Files) != 3 || len(v11PackExpected.Files) != 2 {
		t.Fatalf("expected v1.0=3 files (incl .gitattributes) and v1.1=2 files, got %d vs %d", len(v10Pack.Files), len(v11PackExpected.Files))
	}

	var v10ManifestFiles []manifest.FileEntry
	for _, f := range v10Pack.Files {
		v10ManifestFiles = append(v10ManifestFiles, manifest.FileEntry{
			Path: f.Path, SizeBytes: f.SizeBytes, SHA256: f.SHA256Hex, PiecesRoot: f.PiecesRootHex,
		})
	}
	v10Entry := catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			PackingVersion: "", // Legacy v1.0 omits packing_version
			RepoID:         v10Repo,
			RepoType:       "model",
			Revision:       rev,
			TotalSizeBytes: v10Pack.TotalBytes,
			PieceLength:    v10Pack.PieceLength,
			InfoHashV1:     v10Pack.InfoHashV1,
			InfoHashV2:     v10Pack.InfoHashV2,
			MagnetURI:      v10Pack.MagnetURI,
			Files:          v10ManifestFiles,
		},
	}

	var v11ManifestFiles []manifest.FileEntry
	for _, f := range v11PackExpected.Files {
		v11ManifestFiles = append(v11ManifestFiles, manifest.FileEntry{
			Path: f.Path, SizeBytes: f.SizeBytes, SHA256: f.SHA256Hex, PiecesRoot: f.PiecesRootHex,
		})
	}
	v11PartialRepo := "org/partial-v11"
	v11PartialPack, err := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName(v11PartialRepo, rev),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackDirectory partial v1.1: %v", err)
	}
	v11PartialEntry := catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			PackingVersion: torrentpack.PackProfileV1_1,
			RepoID:         v11PartialRepo,
			RepoType:       "model",
			Revision:       rev,
			TotalSizeBytes: v11PartialPack.TotalBytes,
			PieceLength:    v11PartialPack.PieceLength,
			InfoHashV1:     v11PartialPack.InfoHashV1,
			InfoHashV2:     v11PartialPack.InfoHashV2,
			MagnetURI:      v11PartialPack.MagnetURI,
			Files:          v11ManifestFiles,
		},
	}

	deferredIndexed := false
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/repos/model/"+v10Repo:
			_ = json.NewEncoder(w).Encode(v10Entry)
		case r.URL.Path == "/api/v1/torrents/"+v10Pack.InfoHashV2+".torrent":
			_, _ = w.Write(v10Pack.TorrentBytes)
		case r.URL.Path == "/api/v1/repos/model/"+v11UnindexedRepo:
			if !deferredIndexed {
				http.NotFound(w, r)
				return
			}
			// Simulate a legacy worker later indexing it as v1.0!
			lateV10, _ := torrentpack.PackDirectory(snapDir, torrentpack.PackOptions{
				Name:    torrentpack.CanonicalRepoName(v11UnindexedRepo, rev),
				Profile: torrentpack.PackProfileV1,
			})
			var lf []manifest.FileEntry
			for _, f := range lateV10.Files {
				lf = append(lf, manifest.FileEntry{Path: f.Path, SizeBytes: f.SizeBytes, SHA256: f.SHA256Hex, PiecesRoot: f.PiecesRootHex})
			}
			_ = json.NewEncoder(w).Encode(catalog.Entry{
				HasTorrentBlob: true,
				Manifest: manifest.Manifest{
					SchemaVersion:  manifest.SchemaVersion,
					PackingVersion: "1.0",
					RepoID:         v11UnindexedRepo,
					RepoType:       "model",
					Revision:       rev,
					TotalSizeBytes: lateV10.TotalBytes,
					PieceLength:    lateV10.PieceLength,
					InfoHashV1:     lateV10.InfoHashV1,
					InfoHashV2:     lateV10.InfoHashV2,
					MagnetURI:      lateV10.MagnetURI,
					Files:          lf,
				},
			})
		case r.URL.Path == "/api/v1/repos/model/"+v11PartialRepo:
			_ = json.NewEncoder(w).Encode(v11PartialEntry)
		case r.URL.Path == "/api/v1/torrents/"+v11PartialPack.InfoHashV2+".torrent":
			_, _ = w.Write(v11PartialPack.TorrentBytes)
		default:
			http.NotFound(w, r)
		}
	})
	client := &http.Client{Transport: handlerRoundTripper(handler)}
	hashCache, err := torrentpack.NewDirHashCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Live v1.0 catalog entry: automatically aligns to v1.0 (incl. .gitattributes) -> exact FullMatch + prehashed!
	snapV10 := hfclient.CachedSnapshot{RepoType: "model", RepoID: v10Repo, Revision: rev, SnapshotPath: snapDir}
	packRes, usedProfile, _, cand, unindexed, corruptedMsg, err := packAndEvaluateCachedSnapshot(context.Background(), snapV10, cacheSnapshotPackOptions{
		APIURL:                 "https://openface.test",
		DefaultProfile:         torrentpack.DefaultPackProfile,
		PackingVersionExplicit: false,
		HashCache:              hashCache,
		AllowUnverified:        true,
		HTTPClient:             client,
	})
	if err != nil || unindexed || corruptedMsg != "" {
		t.Fatalf("v1.0 auto-align failed: err=%v unindexed=%v corrupted=%q", err, unindexed, corruptedMsg)
	}
	if usedProfile != torrentpack.PackProfileV1 {
		t.Fatalf("expected auto-aligned profile %q, got %q", torrentpack.PackProfileV1, usedProfile)
	}
	if packRes.InfoHashV2 != v10Pack.InfoHashV2 || !cand.matchedSwarm || !cand.fullMatch || !cand.prehashed || len(cand.stageFiles) != 3 {
		t.Fatalf("expected exact v1.0 full match with prehashed=true and 3 files (incl .gitattributes), got cand=%+v", cand)
	}

	// 2. Unindexed repo: defaults cleanly to Packing Standard v1.1 (excludes .gitattributes).
	snapNew := hfclient.CachedSnapshot{RepoType: "model", RepoID: v11UnindexedRepo, Revision: rev, SnapshotPath: snapDir}
	newPack, newProfile, webSeeds, newCand, newUnindexed, newCorrupt, err := packAndEvaluateCachedSnapshot(context.Background(), snapNew, cacheSnapshotPackOptions{
		APIURL:                 "https://openface.test",
		DefaultProfile:         torrentpack.DefaultPackProfile,
		PackingVersionExplicit: false,
		HashCache:              hashCache,
		AllowUnverified:        true,
		HTTPClient:             client,
	})
	if err != nil || !newUnindexed || newCorrupt != "" {
		t.Fatalf("unindexed repo default v1.1 failed: err=%v unindexed=%v corrupt=%q", err, newUnindexed, newCorrupt)
	}
	if newProfile != torrentpack.PackProfileV1_1 || newPack.InfoHashV2 != v11PackExpected.InfoHashV2 || newCand.matchedSwarm {
		t.Fatalf("expected unindexed repo to default to v1.1 (%s), got profile=%q ih2=%s matched=%v",
			v11PackExpected.InfoHashV2, newProfile, newPack.InfoHashV2, newCand.matchedSwarm)
	}

	// 2b. Deferred indexing (syncTicker): when the previously unindexed repo is later indexed as v1.0,
	//     evaluateCachedSnapshotWithAlignment repacks to v1.0 reusing HashCache and achieves exact FullMatch + prehashed!
	deferredIndexed = true
	lateCand, lateUnindexed, lateCorrupt, err := evaluateCachedSnapshotWithAlignment(
		context.Background(), client, "https://openface.test", snapNew, newPack, newProfile, webSeeds,
		true, hashCache, "", true,
	)
	if err != nil || lateUnindexed || lateCorrupt != "" {
		t.Fatalf("deferred v1.0 alignment failed: err=%v unindexed=%v corrupt=%q", err, lateUnindexed, lateCorrupt)
	}
	if !lateCand.matchedSwarm || !lateCand.fullMatch || !lateCand.prehashed || len(lateCand.stageFiles) != 3 {
		t.Fatalf("expected deferred v1.0 repack to yield exact FullMatch + prehashed=true (3 files), got %+v", lateCand)
	}

	// 3. Partial match staging via stageCacheSeedCandidate materializes sparse .pad/* files from item.torrentBytes!
	partialSnapDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(partialSnapDir, "model.safetensors"), weightBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	snapPartial := hfclient.CachedSnapshot{RepoType: "model", RepoID: v11PartialRepo, Revision: rev, SnapshotPath: partialSnapDir}
	_, _, _, partialCand, pUnindexed, pCorrupt, err := packAndEvaluateCachedSnapshot(context.Background(), snapPartial, cacheSnapshotPackOptions{
		APIURL:                 "https://openface.test",
		DefaultProfile:         torrentpack.DefaultPackProfile,
		PackingVersionExplicit: false,
		HashCache:              hashCache,
		AllowUnverified:        true,
		HTTPClient:             client,
	})
	if err != nil || pUnindexed || pCorrupt != "" || !partialCand.matchedSwarm || partialCand.fullMatch {
		t.Fatalf("expected partial v1.1 swarm match, got cand=%+v unindexed=%v corrupt=%q err=%v", partialCand, pUnindexed, pCorrupt, err)
	}
	seedRoot := t.TempDir()
	stagedRoot, err := stageCacheSeedCandidate(seedRoot, partialCand)
	if err != nil {
		t.Fatalf("stageCacheSeedCandidate failed: %v", err)
	}
	padEntries, err := os.ReadDir(filepath.Join(stagedRoot, ".pad"))
	if err != nil || len(padEntries) == 0 {
		t.Fatalf("expected stageCacheSeedCandidate to materialize .pad/* files from torrent, got entries=%v err=%v", padEntries, err)
	}
}

func TestIsCanonicalVerifyPadFileSizeAndSyntax(t *testing.T) {
	maxPad := torrentpack.MaxPieceLength - 1
	cases := []struct {
		name string
		norm string
		size int64
		want bool
	}{
		{"valid_v10_16", ".pad/16", 16, true},
		{"valid_v11_1_16", ".pad/1-16", 16, true},
		{"valid_max_pad", ".pad/" + strconv.FormatInt(maxPad, 10), maxPad, true},
		{"valid_v11_max_pad", ".pad/42-" + strconv.FormatInt(maxPad, 10), maxPad, true},
		{"tampered_size_1_1_500B", ".pad/1-1", 500, false},
		{"tampered_size_v10_mismatch", ".pad/16", 15, false},
		{"tampered_size_zero", ".pad/16", 0, false},
		{"tampered_size_negative", ".pad/16", -1, false},
		{"invalid_zero_idx", ".pad/0-16", 16, false},
		{"invalid_zero_len", ".pad/1-0", 0, false},
		{"invalid_plus_idx", ".pad/+1-16", 16, false},
		{"invalid_plus_len", ".pad/1-+16", 16, false},
		{"invalid_minus_idx", ".pad/-1-16", 16, false},
		{"invalid_leading_zero_idx", ".pad/01-16", 16, false},
		{"invalid_leading_zero_len", ".pad/1-016", 16, false},
		{"invalid_whitespace", ".pad/ 1-16", 16, false},
		{"invalid_exceeds_max_pad", ".pad/" + strconv.FormatInt(torrentpack.MaxPieceLength, 10), torrentpack.MaxPieceLength, false},
		{"invalid_nested_subdir", ".pad/sub/16", 16, false},
		{"invalid_non_pad_path", "weights/.pad/16", 16, false},
	}
	for _, tc := range cases {
		if got := isCanonicalVerifyPadFile(tc.norm, tc.size); got != tc.want {
			t.Fatalf("%s: isCanonicalVerifyPadFile(%q, %d) = %v, want %v", tc.name, tc.norm, tc.size, got, tc.want)
		}
	}

	// End-to-end check via hashLocalTargetParallel: valid .pad/16 (16B) and .pad/1-16 (16B) are skipped,
	// while tampered .pad/1-1 (500B) is hashed and reported as an unexpected file.
	dir := t.TempDir()
	padDir := filepath.Join(dir, ".pad")
	if err := os.MkdirAll(padDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "model.gguf"), []byte("weights-payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(padDir, "16"), make([]byte, 16), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(padDir, "1-16"), make([]byte, 16), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(padDir, "1-1"), bytes.Repeat([]byte("X"), 500), 0o644); err != nil {
		t.Fatal(err)
	}

	hashed, _, isDir, err := hashLocalTargetParallel(context.Background(), dir)
	if err != nil || !isDir {
		t.Fatalf("hashLocalTargetParallel failed: isDir=%v err=%v", isDir, err)
	}
	gotPaths := make(map[string]int64, len(hashed))
	for _, h := range hashed {
		gotPaths[h.RelPath] = h.SizeBytes
	}
	if _, ok := gotPaths[".pad/16"]; ok {
		t.Fatalf("expected valid .pad/16 (16B) to be skipped, got %+v", gotPaths)
	}
	if _, ok := gotPaths[".pad/1-16"]; ok {
		t.Fatalf("expected valid .pad/1-16 (16B) to be skipped, got %+v", gotPaths)
	}
	if sz, ok := gotPaths[".pad/1-1"]; !ok || sz != 500 {
		t.Fatalf("SECURITY: tampered .pad/1-1 (500B) MUST NOT be skipped by verify scan; got %+v", gotPaths)
	}
	if _, ok := gotPaths["model.gguf"]; !ok {
		t.Fatalf("expected model.gguf in hashed files, got %+v", gotPaths)
	}
}

func TestVerifyPadFileZeroByteCheckRejectsNonZeroPayload(t *testing.T) {
	pub, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)

	payload := []byte("verified-safetensors-weights")
	sum := sha256.Sum256(payload)
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/pad-verify-test",
		RepoType:       "model",
		Revision:       strings.Repeat("a", 40),
		TotalSizeBytes: int64(len(payload)),
		InfoHashV2:     strings.Repeat("b", 64),
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: int64(len(payload)), SHA256: hex.EncodeToString(sum[:])},
		},
	}
	if err := m.Sign("test-witness", priv); err != nil {
		t.Fatal(err)
	}
	snapLine, err := json.Marshal(catalog.Entry{HasTorrentBlob: true, Manifest: m})
	if err != nil {
		t.Fatal(err)
	}
	mockClient := &http.Client{
		Transport: handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/snapshot/catalog.jsonl" {
				_, _ = w.Write(append(snapLine, '\n'))
				return
			}
			http.NotFound(w, r)
		}),
	}

	// 1. Directory with valid .pad/1-16 containing 16 zero bytes + 128 KiB sparse pad passes `openface verify <dir>`.
	dir := t.TempDir()
	padDir := filepath.Join(dir, ".pad")
	if err := os.MkdirAll(padDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	pad16 := filepath.Join(padDir, "1-16")
	if err := os.WriteFile(pad16, make([]byte, 16), 0o644); err != nil {
		t.Fatal(err)
	}
	sparsePad := filepath.Join(padDir, "2-131072")
	sf, err := os.Create(sparsePad)
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Truncate(131072); err != nil {
		_ = sf.Close()
		t.Fatal(err)
	}
	_ = sf.Close()

	rep, err := verifyLocalTargetAgainstCatalog(context.Background(), zeroConfigVerifyOptions{
		TargetPath:          dir,
		APIURL:              "https://catalog.test",
		CacheDir:            t.TempDir(),
		TrustedWitnessesCSV: pubHex,
		HTTPClient:          mockClient,
		Out:                 &bytes.Buffer{},
	})
	if err != nil || len(rep.Matches) != 1 || len(rep.UnmatchedFiles) != 0 {
		t.Fatalf("expected all-zero .pad/1-16 and sparse .pad/2-131072 to pass verify, err=%v rep=%+v", err, rep)
	}

	// 2. Replace .pad/1-16 with 16 NON-ZERO bytes (exact declared length!) -> MUST NOT be skipped and MUST FAIL verify!
	if err := os.WriteFile(pad16, bytes.Repeat([]byte("X"), 16), 0o644); err != nil {
		t.Fatal(err)
	}
	hashed, _, _, hErr := hashLocalTargetParallel(context.Background(), dir)
	if hErr != nil {
		t.Fatalf("hashLocalTargetParallel: %v", hErr)
	}
	foundTampered := false
	for _, hf := range hashed {
		if hf.RelPath == ".pad/1-16" {
			foundTampered = true
		}
	}
	if !foundTampered {
		t.Fatal("SECURITY: non-zero .pad/1-16 MUST NOT be skipped by hashLocalTargetParallel")
	}
	if _, err := verifyLocalTargetAgainstCatalog(context.Background(), zeroConfigVerifyOptions{
		TargetPath:          dir,
		APIURL:              "https://catalog.test",
		CacheDir:            t.TempDir(),
		TrustedWitnessesCSV: pubHex,
		HTTPClient:          mockClient,
		Out:                 &bytes.Buffer{},
	}); err == nil {
		t.Fatal("SECURITY: openface verify MUST fail when .pad/1-16 contains 16 non-zero bytes")
	}

	// 3. Restore .pad/1-16 to zeros, then smuggle 1 non-zero byte into >64 KiB .pad/2-131072 -> MUST FAIL!
	if err := os.WriteFile(pad16, make([]byte, 16), 0o644); err != nil {
		t.Fatal(err)
	}
	dirtyBig := make([]byte, 131072)
	dirtyBig[100000] = 0x42
	if err := os.WriteFile(sparsePad, dirtyBig, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyLocalTargetAgainstCatalog(context.Background(), zeroConfigVerifyOptions{
		TargetPath:          dir,
		APIURL:              "https://catalog.test",
		CacheDir:            t.TempDir(),
		TrustedWitnessesCSV: pubHex,
		HTTPClient:          mockClient,
		Out:                 &bytes.Buffer{},
	}); err == nil {
		t.Fatal("SECURITY: openface verify MUST fail when >64 KiB .pad/2-131072 contains a non-zero byte")
	}

	// 4. Directly verify isAllZeroRegularFile always reads >64 KiB and >256 KiB chunk-boundary files
	//    (no st.Blocks == 0 shortcut), catching a single non-zero byte at the very last offset.
	for _, sz := range []int{128 << 10, 300 << 10} {
		cleanPath := filepath.Join(t.TempDir(), fmt.Sprintf("clean-%d.pad", sz))
		cf, err := os.Create(cleanPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := cf.Truncate(int64(sz)); err != nil {
			_ = cf.Close()
			t.Fatal(err)
		}
		_ = cf.Close()
		cfi, err := os.Stat(cleanPath)
		if err != nil {
			t.Fatal(err)
		}
		if !isAllZeroRegularFile(cleanPath, cfi) {
			t.Fatalf("expected clean %d-byte sparse pad file to pass isAllZeroRegularFile", sz)
		}

		dirtyBuf := make([]byte, sz)
		dirtyBuf[sz-1] = 0x01
		dirtyPath := filepath.Join(t.TempDir(), fmt.Sprintf("dirty-%d.pad", sz))
		if err := os.WriteFile(dirtyPath, dirtyBuf, 0o644); err != nil {
			t.Fatal(err)
		}
		dfi, err := os.Stat(dirtyPath)
		if err != nil {
			t.Fatal(err)
		}
		if isAllZeroRegularFile(dirtyPath, dfi) {
			t.Fatalf("SECURITY: isAllZeroRegularFile must reject %d-byte file with non-zero byte at final offset %d", sz, sz-1)
		}
	}
}

type verifyStubRoundTripper func(*http.Request) (*http.Response, error)

func (f verifyStubRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestVerifyDirSuppressesBoilerplateSharedFileSpam(t *testing.T) {
	gitattr := []byte("*.safetensors filter=lfs diff=lfs merge=lfs -text\n")
	weights := []byte("unique-verified-mlx-safetensors-weights-payload")
	gaSum := sha256.Sum256(gitattr)
	wSum := sha256.Sum256(weights)
	otherW := []byte("different-model-weights-other-repo")
	owSum := sha256.Sum256(otherW)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)

	makeEntry := func(repoID string, ih string, files []manifest.FileEntry) catalog.Entry {
		var tot int64
		for _, f := range files {
			tot += f.SizeBytes
		}
		m := manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			RepoID:         repoID,
			RepoType:       "model",
			Revision:       strings.Repeat("a", 40),
			TotalSizeBytes: tot,
			InfoHashV2:     ih,
			Files:          files,
			Security:       manifest.AuditSecurity(files),
		}
		if err := m.Sign("test-witness", priv); err != nil {
			t.Fatal(err)
		}
		return catalog.Entry{Manifest: m, HasTorrentBlob: true}
	}

	eTarget := makeEntry("mlx-community/Target-0.5B-4bit", strings.Repeat("11", 32), []manifest.FileEntry{
		{Path: ".gitattributes", SizeBytes: int64(len(gitattr)), SHA256: hex.EncodeToString(gaSum[:])},
		{Path: "model.safetensors", SizeBytes: int64(len(weights)), SHA256: hex.EncodeToString(wSum[:])},
	})
	var lines []string
	raw1, _ := json.Marshal(eTarget)
	lines = append(lines, string(raw1))
	for i := 0; i < 25; i++ {
		eOther := makeEntry(fmt.Sprintf("org/Unrelated-Repo-%02d", i), fmt.Sprintf("%064x", i+2), []manifest.FileEntry{
			{Path: ".gitattributes", SizeBytes: int64(len(gitattr)), SHA256: hex.EncodeToString(gaSum[:])},
			{Path: "model.safetensors", SizeBytes: int64(len(otherW)), SHA256: hex.EncodeToString(owSum[:])},
		})
		raw, _ := json.Marshal(eOther)
		lines = append(lines, string(raw))
	}
	snapBody := strings.Join(lines, "\n") + "\n"

	client := &http.Client{
		Transport: verifyStubRoundTripper(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/x-ndjson"}},
				Body:       io.NopCloser(strings.NewReader(snapBody)),
				Request:    req,
			}, nil
		}),
	}

	targetDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(targetDir, ".gitattributes"), gitattr, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(targetDir, "model.safetensors"), weights, 0o644); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	rep, err := verifyLocalTargetAgainstCatalog(context.Background(), zeroConfigVerifyOptions{
		TargetPath:          targetDir,
		APIURL:              "https://catalog.test",
		CacheDir:            t.TempDir(),
		TrustedWitnessesCSV: pubHex,
		HTTPClient:          client,
		Out:                 &out,
	})
	if err != nil {
		t.Fatalf("verifyLocalTargetAgainstCatalog failed: %v\noutput:\n%s", err, out.String())
	}
	if len(rep.Matches) != 1 || rep.Matches[0].RepoID != "mlx-community/Target-0.5B-4bit" {
		t.Fatalf("expected exactly 1 complete match (omitting 25 .gitattributes-only partial matches), got %d: %+v", len(rep.Matches), rep.Matches)
	}
	if strings.Contains(out.String(), "Unrelated-Repo-") {
		t.Fatalf("expected boilerplate .gitattributes spam omitted from output, got:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "Omitted 25 partial shared-file match(es)") {
		t.Fatalf("expected clean omitted-count info line, got:\n%s", out.String())
	}
}
