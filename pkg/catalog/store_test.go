package catalog

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestStoreSeedSearchHealthAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	seedPath := filepath.Join("..", "..", "spec", "seed_tier0_noahs_ark.json")
	n, err := store.SeedFromFile(seedPath)
	if err != nil {
		t.Fatalf("SeedFromFile failed: %v", err)
	}
	if n < 10 {
		t.Fatalf("expected at least 10 seeded Noah's Ark entries, got %d", n)
	}

	// Verify endangered-first prioritization puts Tier-0 low-seeder models first.
	endangered := store.Search(QueryFilters{
		Health: "endangered",
		Tier:   0,
		SortBy: "endangered",
	})
	if len(endangered) == 0 {
		t.Fatal("expected endangered Tier-0 repos for volunteer rescue")
	}
	for _, e := range endangered {
		if e.Health != HealthEndangered || e.SeederCount >= 3 {
			t.Fatalf("unexpected non-endangered item: %+v", e)
		}
	}

	// Search by keyword.
	qwen := store.Search(QueryFilters{Query: "qwen", Tier: -1})
	if len(qwen) == 0 {
		t.Fatal("expected Qwen search results")
	}

	// Submit an archive job and verify it shows up in stats.
	job, err := store.SubmitArchiveJob("model", "meta-llama/Llama-3.3-70B-Instruct", "main", "tester")
	if err != nil {
		t.Fatalf("SubmitArchiveJob failed: %v", err)
	}
	if job.Status != "queued" {
		t.Fatalf("expected queued job, got %s", job.Status)
	}

	st := store.Stats()
	if st.TotalRepos != n || st.QueuedJobs != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// Export JSONL catalog snapshot and verify anti-shutdown mirror import!
	snap, err := store.ExportSnapshotJSONL()
	if err != nil {
		t.Fatalf("ExportSnapshotJSONL failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(snap)), "\n")
	if len(lines) != n {
		t.Fatalf("expected %d JSONL snapshot lines, got %d", n, len(lines))
	}

	mirrorStore, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	imported, err := mirrorStore.ImportSnapshotJSONL(snap)
	if err != nil || imported != n {
		t.Fatalf("ImportSnapshotJSONL failed: imported=%d want=%d err=%v", imported, n, err)
	}

	// Verify atomic worker claim & completion lifecycle.
	claimed, ok := store.ClaimNextArchiveJob("worker-eu-1")
	if !ok || claimed.ID != job.ID || claimed.Status != "indexing" {
		t.Fatalf("expected claimed job %s in indexing state, got ok=%v job=%+v", job.ID, ok, claimed)
	}
	if _, ok2 := store.ClaimNextArchiveJob("worker-us-2"); ok2 {
		t.Fatal("second worker should not reclaim an actively indexing job")
	}
	// L-6: Omitting worker_id on an owned claimed job MUST fail with ErrArchiveJobOwnership.
	if _, err := store.CompleteArchiveJob(job.ID, "completed", ""); !errors.Is(err, ErrArchiveJobOwnership) {
		t.Fatalf("SECURITY (L-6): CompleteArchiveJob with empty worker_id must return ErrArchiveJobOwnership, got %v", err)
	}
	doneJob, err := store.CompleteArchiveJobForWorker(job.ID, "worker-eu-1", "completed", "")
	if err != nil || doneJob.Status != "completed" {
		t.Fatalf("CompleteArchiveJobForWorker failed: job=%+v err=%v", doneJob, err)
	}
}

func TestSearchPaginatedMultiTokenFacetsAndStatus(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join("..", "..", "spec", "seed_tier0_noahs_ark.json")
	added, err := store.SeedFromFile(seedPath)
	if err != nil || added < 30 {
		t.Fatalf("SeedFromFile failed: added=%d err=%v", added, err)
	}

	// 1. Pagination math across 2 pages of limit=15 (exact non-overlapping pages, accurate totals).
	p1 := store.SearchPaginated(QueryFilters{Tier: -1, Limit: 15, Offset: 0})
	p2 := store.SearchPaginated(QueryFilters{Tier: -1, Limit: 15, Offset: 15})
	if p1.Total != added || p1.Count != 15 || p1.Page != 1 || p1.TotalPages < 3 {
		t.Fatalf("unexpected page 1 metadata: total=%d count=%d page=%d pages=%d", p1.Total, p1.Count, p1.Page, p1.TotalPages)
	}
	if p2.Total != added || p2.Count != 15 || p2.Page != 2 {
		t.Fatalf("unexpected page 2 metadata: total=%d count=%d page=%d", p2.Total, p2.Count, p2.Page)
	}
	if p1.Items[0].Manifest.RepoID == p2.Items[0].Manifest.RepoID {
		t.Fatal("page 1 and page 2 overlapped on first element")
	}
	if len(p1.Facets.Licenses) == 0 || len(p1.Facets.Tags) == 0 {
		t.Fatalf("expected non-empty license and tag facets, got %+v", p1.Facets)
	}

	// 2. Multi-token search ("qwen apache" and "deepseek 1m") MUST match accurately.
	qwenApache := store.SearchPaginated(QueryFilters{Query: "qwen apache", Tier: -1, Limit: 25})
	if qwenApache.Total == 0 {
		t.Fatal("expected multi-token search 'qwen apache' to return Qwen Apache-2.0 models")
	}
	for _, e := range qwenApache.Items {
		if !strings.Contains(strings.ToLower(e.Manifest.RepoID), "qwen") || !strings.Contains(strings.ToLower(e.Manifest.License), "apache") {
			t.Fatalf("unexpected match for 'qwen apache': %s (%s)", e.Manifest.RepoID, e.Manifest.License)
		}
	}

	ds1m := store.SearchPaginated(QueryFilters{Query: "deepseek 1m", Tier: -1, Limit: 25})
	if ds1m.Total < 2 {
		t.Fatalf("expected 'deepseek 1m' to match DeepSeek 1M-context models (V4-Pro & V4.1-Flash-1214), got total=%d", ds1m.Total)
	}
	dsPro1m := store.SearchPaginated(QueryFilters{Query: "deepseek pro 1m", Tier: -1, Limit: 25})
	if dsPro1m.Total != 1 || dsPro1m.Items[0].Manifest.RepoID != "deepseek-ai/DeepSeek-V4-Pro" {
		t.Fatalf("expected 'deepseek pro 1m' to uniquely match DeepSeek-V4-Pro, got total=%d items=%+v", dsPro1m.Total, dsPro1m.Items)
	}
	ds1214 := store.SearchPaginated(QueryFilters{Query: "deepseek 1214 1m", Tier: -1, Limit: 25})
	if ds1214.Total != 1 || ds1214.Items[0].Manifest.RepoID != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("expected 'deepseek 1214 1m' to uniquely match DeepSeek-V4.1-Flash-1214, got total=%d items=%+v", ds1214.Total, ds1214.Items)
	}

	// 3. Tag + Status server-side filtering + out-of-range offset returns empty non-nil slice.
	tagRes := store.SearchPaginated(QueryFilters{Tag: "muse", Status: "target", Tier: -1, Limit: 25})
	if tagRes.Total < 2 {
		t.Fatalf("expected >= 2 muse target repos, got %d", tagRes.Total)
	}
	verRes := store.SearchPaginated(QueryFilters{Status: "verified", Tier: -1, Limit: 25})
	if verRes.Total != 0 || verRes.Items == nil {
		t.Fatalf("expected 0 verified repos (non-nil slice), got total=%d items=%v", verRes.Total, verRes.Items)
	}
	emptyPage := store.SearchPaginated(QueryFilters{Tier: -1, Limit: 25, Offset: 9999})
	if emptyPage.Count != 0 || emptyPage.Items == nil {
		t.Fatalf("expected empty non-nil slice past end of catalog, got count=%d items=%v", emptyPage.Count, emptyPage.Items)
	}
}

func TestTrackerScrapePreservedAcrossHeartbeatsAndDecays(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Build a real verified torrent entry so UpsertManifest & RecordHeartbeatFromSource accept it.
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "weights.safetensors"), []byte("openface-test-weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	packRes, err := torrentpack.PackDirectory(srcDir, torrentpack.PackOptions{
		Name: "org--demo@rev1",
	})
	if err != nil {
		t.Fatalf("PackDirectory failed: %v", err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/demo",
		RepoType:       "model",
		Revision:       "rev1",
		License:        "MIT",
		Tier:           0,
		TotalSizeBytes: packRes.TotalBytes,
		PieceLength:    packRes.PieceLength,
		InfoHashV1:     packRes.InfoHashV1,
		InfoHashV2:     packRes.InfoHashV2,
		MagnetURI:      packRes.MagnetURI,
		Files: []manifest.FileEntry{{
			Path:      "weights.safetensors",
			SizeBytes: packRes.TotalBytes,
		}},
	}
	if _, err := store.UpsertManifest(m, packRes.TorrentBytes); err != nil {
		t.Fatalf("UpsertManifest failed: %v", err)
	}

	// 1. Live multi-tracker scrape sees 7 BitTorrent seeders & 11 active leechers.
	changed := store.UpdateTrackerScrapeBatch(map[string]TrackerCounts{
		packRes.InfoHashV1: {Seeders: 7, Leechers: 11},
	})
	if changed != 1 {
		t.Fatalf("expected 1 changed entry from tracker batch, got %d", changed)
	}

	// 2. Subsequent HTTP heartbeats from 2 OpenFace nodes MUST NOT wipe out the 7 tracker seeders!
	store.RecordHeartbeatFromSource("node-a", "eu-north", "198.51.100.10", []string{packRes.InfoHashV2}, nil)
	store.RecordHeartbeatFromSource("node-b", "us-east", "203.0.113.20", []string{packRes.InfoHashV2}, nil)

	entry, ok := store.Get("model", "org/demo")
	if !ok {
		t.Fatal("expected entry org/demo")
	}
	if entry.SeederCount != 7 || entry.TrackerSeeders != 7 || entry.TrackerLeechers != 11 || entry.Health != HealthVulnerable {
		t.Fatalf("heartbeat wiped or miscomputed tracker counts: seeder=%d ts=%d tl=%d health=%s",
			entry.SeederCount, entry.TrackerSeeders, entry.TrackerLeechers, entry.Health)
	}
	st := store.Stats()
	if st.ActiveSeedNodes != 2 || st.MaxSwarmSeeders != 7 || st.ActiveSwarmSeeders != 7 || st.ActiveSwarmLeechers != 11 {
		t.Fatalf("unexpected stats after tracker+heartbeat: %+v", st)
	}

	// 3. When tracker seeders drop below heartbeat nodes (e.g. down to 1), SeederCount stays at heartbeat floor (2).
	store.UpdateTrackerScrapeBatch(map[string]TrackerCounts{
		packRes.InfoHashV1: {Seeders: 1, Leechers: 3},
	})
	entry, _ = store.Get("model", "org/demo")
	if entry.SeederCount != 2 || entry.TrackerSeeders != 1 || entry.TrackerLeechers != 3 {
		t.Fatalf("expected heartbeat floor 2 with tracker 1/3, got seeder=%d ts=%d tl=%d",
			entry.SeederCount, entry.TrackerSeeders, entry.TrackerLeechers)
	}

	// 4. Stale tracker scrapes (>45m old) decay cleanly to 0 on recompute.
	store.mu.Lock()
	rawEntry := store.entries[entryKey("model", "org/demo")]
	rawEntry.TrackerSeeders = 9
	rawEntry.TrackerLeechers = 4
	rawEntry.TrackerScrapedAt = time.Now().UTC().Add(-60 * time.Minute)
	store.recomputeEntryHealthLocked(rawEntry, time.Now().UTC())
	store.mu.Unlock()

	entry, _ = store.Get("model", "org/demo")
	if entry.SeederCount != 2 || entry.TrackerSeeders != 0 || entry.TrackerLeechers != 0 {
		t.Fatalf("expected stale tracker counts to decay to 0 (keeping heartbeat floor 2), got seeder=%d ts=%d tl=%d",
			entry.SeederCount, entry.TrackerSeeders, entry.TrackerLeechers)
	}
}

func TestStoreCompactJSONAndDebouncedFlush(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Flush() }()

	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "model.safetensors"), []byte("compact-persistence-test"), 0o644); err != nil {
		t.Fatal(err)
	}
	packRes, err := torrentpack.PackDirectory(srcDir, torrentpack.PackOptions{Name: "org--compact@r1"})
	if err != nil {
		t.Fatal(err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/compact",
		RepoType:       "model",
		Revision:       "r1",
		License:        "Apache-2.0",
		Tier:           0,
		TotalSizeBytes: packRes.TotalBytes,
		PieceLength:    packRes.PieceLength,
		InfoHashV1:     packRes.InfoHashV1,
		InfoHashV2:     packRes.InfoHashV2,
		MagnetURI:      packRes.MagnetURI,
		Files:          []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: packRes.TotalBytes}},
	}
	if _, err := store.UpsertManifest(m, packRes.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	// Verify compact JSON (no multi-line pretty-print indentation bloat).
	raw, err := os.ReadFile(filepath.Join(dir, "catalog.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "\n  ") {
		t.Fatalf("expected compact JSON catalog.json without pretty indentation")
	}

	// Telemetry updates debounce instead of synchronously blocking on disk; Flush() persists them cleanly.
	store.RecordHeartbeatFromSource("node-fast", "eu-north", "198.51.100.5", []string{packRes.InfoHashV2}, nil)
	store.UpdateTrackerScrapeBatch(map[string]TrackerCounts{
		packRes.InfoHashV1: {Seeders: 5, Leechers: 9},
	})
	if err := store.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	reloaded, err := NewStore(dir)
	if err != nil {
		t.Fatalf("reload NewStore failed: %v", err)
	}
	e, ok := reloaded.Get("model", "org/compact")
	if !ok || e.SeederCount != 5 || e.TrackerSeeders != 5 || e.TrackerLeechers != 9 {
		t.Fatalf("reloaded entry did not preserve flushed telemetry: ok=%v entry=%+v", ok, e)
	}
	if st := reloaded.Stats(); st.ActiveSeedNodes != 1 || st.MaxSwarmSeeders != 5 || st.ActiveSwarmLeechers != 9 {
		t.Fatalf("reloaded stats mismatch: %+v", st)
	}
}

func TestComputeMinQuantBytesZeroAllocIncompleteShardsAndImatrix(t *testing.T) {
	// 1. Non-GGUF repos MUST return 0 with ZERO heap allocations!
	nonGGUF := []manifest.FileEntry{
		{Path: "README.md", SizeBytes: 4096},
		{Path: "Config.json", SizeBytes: 1024},
		{Path: "Model-00001-of-00010.safetensors", SizeBytes: 4_500_000_000},
		{Path: "Model-00002-of-00010.safetensors", SizeBytes: 4_500_000_000},
	}
	if got := ComputeMinQuantBytes(nonGGUF); got != 0 {
		t.Fatalf("expected 0 for non-GGUF repo, got %d", got)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_ = ComputeMinQuantBytes(nonGGUF)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocations for non-GGUF repo, got %.1f allocs/run", allocs)
	}

	// 2. Skip imatrix*.gguf calibration files, incomplete split shard sets, and invalid shard indices (idx==0 or idx>total).
	const (
		gb = int64(1_000_000_000)
		mb = int64(1_000_000)
	)
	files := []manifest.FileEntry{
		{Path: "imatrix.gguf", SizeBytes: 15 * mb},
		{Path: "calibration/IMATRIX_unsloth.gguf", SizeBytes: 12 * mb},
		// Invalid shard indices: MUST be skipped, never treated as standalone quants!
		{Path: "Llama-70B-Q2_K-00000-of-00002.gguf", SizeBytes: 1 * gb},
		{Path: "Llama-70B-Q2_K-00003-of-00002.gguf", SizeBytes: 1 * gb},
		{Path: "Llama-70B-Q2_K-00001-of-00000.gguf", SizeBytes: 1 * gb},
		// Incomplete 1-of-2 split set (missing shard 2): MUST be ignored!
		{Path: "Llama-70B-IQ3_XS-00001-of-00002.gguf", SizeBytes: 14 * gb},
		// Duplicate shard index 1 (4-digit + 5-digit) missing shard 2: MUST be ignored!
		{Path: "Llama-70B-IQ3_M-0001-of-00002.gguf", SizeBytes: 10 * gb},
		{Path: "Llama-70B-IQ3_M-00001-of-00002.gguf", SizeBytes: 10 * gb},
		// Complete 2-of-2 split set (40 GB total) -> smallest valid quant!
		{Path: "Q4_K_M/Llama-70B-Q4_K_M-00001-of-00002.gguf", SizeBytes: 20 * gb},
		{Path: "Q4_K_M/Llama-70B-Q4_K_M-00002-of-00002.gguf", SizeBytes: 20 * gb},
		// Larger valid single-file quant (70 GB)
		{Path: "Llama-70B-Q8_0.gguf", SizeBytes: 70 * gb},
		// VLM vision projectors -> smallest (500 MB) added to min quant
		{Path: "mmproj-F16.gguf", SizeBytes: 900 * mb},
		{Path: "mmproj-Q8_0.gguf", SizeBytes: 500 * mb},
	}
	want := 40*gb + 500*mb
	if got := ComputeMinQuantBytes(files); got != want {
		t.Fatalf("ComputeMinQuantBytes = %d, want %d", got, want)
	}

	// 3. Repo containing ONLY imatrix.gguf and mmproj.gguf has no viable model quant -> returns 0!
	onlyAux := []manifest.FileEntry{
		{Path: "imatrix.gguf", SizeBytes: 15 * mb},
		{Path: "mmproj-F16.gguf", SizeBytes: 500 * mb},
		{Path: "broken-00001-of-00003.gguf", SizeBytes: 5 * gb},
	}
	if got := ComputeMinQuantBytes(onlyAux); got != 0 {
		t.Fatalf("expected 0 when only imatrix/mmproj/incomplete shards exist, got %d", got)
	}
}

func TestMaxPadLengthForRepoSupportsV1_1PieceLengthsAndPerRepoCeiling(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		repoID   string
		pieceLen int64
		wantMax  int64
	}{
		{"org/small-256k", 256 << 10, (256 << 10) - 1},
		{"org/large-64m", 64 << 20, (64 << 20) - 1},
		{"org/huge-128m", 128 << 20, (128 << 20) - 1},
		{"org/mega-256m", 256 << 20, (256 << 20) - 1},
	}
	for _, tc := range cases {
		pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
			{
				RelPath: "model.safetensors",
				Size:    16,
				Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 16))), nil },
			},
		}, torrentpack.PackOptions{
			Name:        torrentpack.CanonicalRepoName(tc.repoID, "rev1"),
			Profile:     torrentpack.PackProfileV1_1,
			PieceLength: tc.pieceLen,
		})
		if err != nil {
			t.Fatalf("PackStream(%s): %v", tc.repoID, err)
		}
		if _, err := store.UpsertManifest(manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			PackingVersion: torrentpack.PackProfileV1_1,
			RepoID:         tc.repoID,
			RepoType:       "model",
			Revision:       "rev1",
			TotalSizeBytes: pack.TotalBytes,
			PieceLength:    pack.PieceLength,
			InfoHashV1:     pack.InfoHashV1,
			InfoHashV2:     pack.InfoHashV2,
			MagnetURI:      pack.MagnetURI,
		}, pack.TorrentBytes); err != nil {
			t.Fatalf("UpsertManifest(%s): %v", tc.repoID, err)
		}

		gotMax, ok := store.MaxPadLengthForRepo("model", tc.repoID, "rev1")
		if !ok || gotMax != tc.wantMax {
			t.Fatalf("MaxPadLengthForRepo(%s) = (%d, %v), want (%d, true)", tc.repoID, gotMax, ok, tc.wantMax)
		}
	}

	// Clamp defensive test: legacy/corrupt tiny positive PieceLength (< BlockSize) clamps up to BlockSize-1,
	// and oversized PieceLength (> MaxPieceLength) clamps down to MaxPieceLength-1.
	store.mu.Lock()
	eSmall := store.entries[entrySubsetKey("model", "org/small-256k", "")]
	eSmall.Manifest.PieceLength = 1
	eMega := store.entries[entrySubsetKey("model", "org/mega-256m", "")]
	eMega.Manifest.PieceLength = 512 << 20
	store.mu.Unlock()

	if got, ok := store.MaxPadLengthForRepo("model", "org/small-256k", "rev1"); !ok || got != torrentpack.BlockSize-1 {
		t.Fatalf("expected tiny PieceLength clamped to BlockSize-1 (%d), got (%d, %v)", torrentpack.BlockSize-1, got, ok)
	}
	if got, ok := store.MaxPadLengthForRepo("model", "org/mega-256m", "rev1"); !ok || got != torrentpack.MaxPieceLength-1 {
		t.Fatalf("expected oversized PieceLength clamped to MaxPieceLength-1 (%d), got (%d, %v)", torrentpack.MaxPieceLength-1, got, ok)
	}
}

func TestValidateAndSanitizeManifestPackingVersionAndPieceLength(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("z"), 16))), nil },
		},
	}, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName("org/validate-test", "rev1"),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream: %v", err)
	}

	base := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		PackingVersion: torrentpack.PackProfileV1_1,
		RepoID:         "org/validate-test",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}

	// 1. Non-canonical PackingVersion MUST be rejected even when NormalizePackProfile would accept aliases.
	for _, badPV := range []string{"v1.1", "1.1 ", " 1.1", "v1.2", " 1.2", "1.2 ", "1.3", "1", "v1.0", "1.0 ", "2.0"} {
		m := base
		m.PackingVersion = badPV
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err == nil {
			t.Fatalf("expected UpsertManifest to reject non-canonical packing_version %q", badPV)
		}
	}

	// 2. Invalid PieceLength with hasTorrent=true MUST be rejected (0, negative, <16KiB, non-pow2, >256MiB).
	for _, badPL := range []int64{0, -1, 8192, 300000, (256 << 20) + 1, 512 << 20} {
		m := base
		m.PieceLength = badPL
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err == nil {
			t.Fatalf("expected UpsertManifest(hasTorrent=true) to reject piece_length=%d", badPL)
		}
	}

	// 3. Invalid non-zero PieceLength with hasTorrent=false MUST be rejected, while 0 is allowed for unverified targets.
	for _, badPL := range []int64{-1, 8192, 300000, 512 << 20} {
		m := base
		m.PieceLength = badPL
		if _, err := store.UpsertManifest(m, nil); err == nil {
			t.Fatalf("expected UpsertManifest(hasTorrent=false) to reject invalid piece_length=%d", badPL)
		}
	}
	unverifiedTarget := base
	unverifiedTarget.RepoID = "org/unverified-target"
	unverifiedTarget.PieceLength = 0
	if _, err := store.UpsertManifest(unverifiedTarget, nil); err != nil {
		t.Fatalf("expected unverified target without torrent and piece_length=0 to succeed, got %v", err)
	}

	// 4. Canonical "", "1.0", and "1.1" with valid power-of-2 PieceLength succeed.
	for _, okPV := range []string{"", "1.0", "1.1", "1.2"} {
		m := base
		m.PackingVersion = okPV
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
			t.Fatalf("expected canonical packing_version %q to succeed, got %v", okPV, err)
		}
	}
}

func TestUpsertManifestRepublishWithoutTorrentEnforcesVerifiedValidation(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    32,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("m"), 32))), nil },
		},
	}, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName("org/republish-verified", "rev1"),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream: %v", err)
	}

	valid := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		PackingVersion: torrentpack.PackProfileV1_1,
		RepoID:         "org/republish-verified",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}
	if _, err := store.UpsertManifest(valid, pack.TorrentBytes); err != nil {
		t.Fatalf("initial verified UpsertManifest: %v", err)
	}

	// 1. Re-publishing existing verified entry with torrentBytes==nil and PieceLength: 0 MUST be rejected
	//    and leave the stored verified entry completely untouched.
	badPiece := valid
	badPiece.PieceLength = 0
	if _, err := store.UpsertManifest(badPiece, nil); err == nil {
		t.Fatal("SECURITY: re-publishing verified entry with torrentBytes=nil and PieceLength=0 succeeded")
	}
	got, ok := store.Get("model", "org/republish-verified")
	if !ok || !got.HasTorrentBlob || got.Manifest.PieceLength != pack.PieceLength {
		t.Fatalf("stored entry corrupted after rejected PieceLength=0 republish: ok=%v entry=%+v", ok, got)
	}

	// 2. Re-publishing existing verified entry with torrentBytes==nil and mismatched MagnetURI MUST be rejected
	//    and preserve the stored MagnetURI.
	badMagnet := valid
	badMagnet.MagnetURI = "magnet:?xt=urn:btmh:1220" + strings.Repeat("f", 64) + "&dn=poisoned"
	if _, err := store.UpsertManifest(badMagnet, nil); err == nil {
		t.Fatal("SECURITY: re-publishing verified entry with torrentBytes=nil and mismatched MagnetURI succeeded")
	}
	got, ok = store.Get("model", "org/republish-verified")
	if !ok || !got.HasTorrentBlob || got.Manifest.MagnetURI != pack.MagnetURI {
		t.Fatalf("stored entry corrupted after rejected MagnetURI republish: ok=%v magnet=%q", ok, got.Manifest.MagnetURI)
	}

	// 3. Re-publishing existing verified entry with torrentBytes==nil and valid PieceLength + matching MagnetURI succeeds
	//    and preserves HasTorrentBlob=true.
	if res, err := store.UpsertManifest(valid, nil); err != nil || !res.HasTorrentBlob || res.Manifest.PieceLength != pack.PieceLength {
		t.Fatalf("expected valid verified republish without torrentBytes to succeed, got res=%+v err=%v", res, err)
	}
}

func TestUpsertManifestPreventsUnverifiedDowngradeAndInfoHashV1Desync(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack1, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    64,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 64))), nil },
		},
	}, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName("org/verified-guard", "rev1"),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream pack1: %v", err)
	}
	pack2, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    64,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("b"), 64))), nil },
		},
	}, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName("org/verified-guard", "rev2"),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream pack2: %v", err)
	}
	if pack1.InfoHashV2 == pack2.InfoHashV2 || pack1.InfoHashV1 == pack2.InfoHashV1 {
		t.Fatal("test setup error: expected distinct pack1 and pack2 infohashes")
	}

	m1 := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		PackingVersion: torrentpack.PackProfileV1_1,
		RepoID:         "org/verified-guard",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack1.TotalBytes,
		PieceLength:    pack1.PieceLength,
		InfoHashV1:     pack1.InfoHashV1,
		InfoHashV2:     pack1.InfoHashV2,
		MagnetURI:      pack1.MagnetURI,
		License:        "mit",
		Files:          []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: pack1.TotalBytes}},
	}
	if _, err := store.UpsertManifest(m1, pack1.TorrentBytes); err != nil {
		t.Fatalf("initial verified UpsertManifest: %v", err)
	}
	store.RecordHeartbeatFromSource("seed-node-1", "eu-west", "198.51.100.1", []string{pack1.InfoHashV2}, nil)
	store.UpdateTrackerScrapeBatch(map[string]TrackerCounts{
		pack1.InfoHashV1: {Seeders: 7, Leechers: 2},
	})

	blobPath1 := store.torrentPath(pack1.InfoHashV2)
	origDiskBytes, err := os.ReadFile(blobPath1)
	if err != nil || !bytes.Equal(origDiskBytes, pack1.TorrentBytes) {
		t.Fatalf("expected verified .torrent blob on disk before tests, err=%v", err)
	}

	// (a) Unverified UpsertManifest(m2, nil) with a DIFFERENT InfoHashV2 MUST fail and leave
	//     the verified entry, .torrent file on disk, heartbeats, and tracker counts completely intact.
	m2Different := m1
	m2Different.Revision = "rev2"
	m2Different.InfoHashV1 = pack2.InfoHashV1
	m2Different.InfoHashV2 = pack2.InfoHashV2
	m2Different.MagnetURI = pack2.MagnetURI
	if _, err := store.UpsertManifest(m2Different, nil); err == nil || !strings.Contains(err.Error(), "cannot replace a verified archive with a different infohash_v2 without uploading the matching .torrent blob") {
		t.Fatalf("SECURITY: expected unverified hash-change downgrade error, got err=%v", err)
	}
	got, ok := store.Get("model", "org/verified-guard")
	if !ok || !got.HasTorrentBlob || got.Manifest.InfoHashV2 != pack1.InfoHashV2 || got.Manifest.InfoHashV1 != pack1.InfoHashV1 {
		t.Fatalf("verified entry corrupted after rejected unverified hash change: ok=%v entry=%+v", ok, got)
	}
	if got.SeederCount != 7 || got.TrackerSeeders != 7 {
		t.Fatalf("expected heartbeats/tracker counts preserved (7), got seeder=%d tracker=%d", got.SeederCount, got.TrackerSeeders)
	}
	store.hbMu.Lock()
	hbCount := len(store.heartbeats[pack1.InfoHashV2])
	store.hbMu.Unlock()
	if hbCount != 1 {
		t.Fatalf("SECURITY: heartbeats for %s were wiped on rejected unverified upsert (got %d)", pack1.InfoHashV2, hbCount)
	}
	if afterBytes, rErr := os.ReadFile(blobPath1); rErr != nil || !bytes.Equal(afterBytes, pack1.TorrentBytes) {
		t.Fatalf("SECURITY: .torrent blob on disk deleted or modified on rejected unverified upsert (err=%v)", rErr)
	}

	// (b) Same InfoHashV2 with MISMATCHED InfoHashV1 and torrentBytes==nil MUST fail and preserve original entry.
	mBadV1 := m1
	mBadV1.InfoHashV1 = pack2.InfoHashV1
	mBadV1.MagnetURI = "magnet:?xt=urn:btmh:1220" + pack1.InfoHashV2 + "&xt=urn:btih:" + pack2.InfoHashV1
	if _, err := store.UpsertManifest(mBadV1, nil); err == nil || !strings.Contains(err.Error(), "infohash_v1 does not match existing verified torrent blob") {
		t.Fatalf("SECURITY: expected infohash_v1 mismatch rejection, got err=%v", err)
	}
	got, ok = store.Get("model", "org/verified-guard")
	if !ok || !got.HasTorrentBlob || got.Manifest.InfoHashV1 != pack1.InfoHashV1 || got.Manifest.MagnetURI != pack1.MagnetURI {
		t.Fatalf("original entry corrupted after rejected InfoHashV1 desync: ok=%v entry=%+v", ok, got)
	}

	// (b2) Same InfoHashV2 with empty InfoHashV1 and a poisoned v1 MagnetURI MUST fail because
	//      existing.Manifest.InfoHashV1 is preserved before verified magnet validation.
	mEmptyV1PoisonMagnet := m1
	mEmptyV1PoisonMagnet.InfoHashV1 = ""
	mEmptyV1PoisonMagnet.MagnetURI = "magnet:?xt=urn:btmh:1220" + pack1.InfoHashV2 + "&xt=urn:btih:" + pack2.InfoHashV1
	if _, err := store.UpsertManifest(mEmptyV1PoisonMagnet, nil); err == nil {
		t.Fatal("SECURITY: empty InfoHashV1 bypassed MagnetURI urn:btih validation against existing verified InfoHashV1")
	}

	// (b3) Same InfoHashV2 metadata-only update omitting InfoHashV1 preserves existing InfoHashV1 & TrackerSeeders.
	mEmptyV1Meta := m1
	mEmptyV1Meta.InfoHashV1 = ""
	mEmptyV1Meta.License = "apache-2.0"
	resEmptyV1, err := store.UpsertManifest(mEmptyV1Meta, nil)
	if err != nil {
		t.Fatalf("expected same-hash metadata update omitting InfoHashV1 to preserve InfoHashV1 and succeed, got %v", err)
	}
	if !resEmptyV1.HasTorrentBlob || resEmptyV1.Manifest.InfoHashV1 != pack1.InfoHashV1 || resEmptyV1.Manifest.License != "apache-2.0" || resEmptyV1.TrackerSeeders != 7 {
		t.Fatalf("unexpected entry after empty-InfoHashV1 metadata update: %+v", resEmptyV1)
	}

	// (c) Same InfoHashV2 with matching InfoHashV1 (case-insensitive) and valid metadata update succeeds.
	mMatchV1Meta := m1
	mMatchV1Meta.InfoHashV1 = strings.ToUpper(pack1.InfoHashV1)
	mMatchV1Meta.Tags = []string{"llm", "verified"}
	resMatch, err := store.UpsertManifest(mMatchV1Meta, nil)
	if err != nil {
		t.Fatalf("expected same-hash update with matching InfoHashV1 to succeed, got %v", err)
	}
	if !resMatch.HasTorrentBlob || len(resMatch.Manifest.Tags) != 2 || resMatch.TrackerSeeders != 7 {
		t.Fatalf("unexpected entry after matching-InfoHashV1 metadata update: %+v", resMatch)
	}
	if _, err := os.Stat(blobPath1); err != nil {
		t.Fatalf("expected .torrent blob preserved on same-hash metadata update: %v", err)
	}

	// (d) Replacing with a DIFFERENT InfoHashV2 WITH the matching new .torrent blob still succeeds cleanly,
	//     and with immutable append-only revision history the superseded pack1 snapshot + .torrent blob are
	//     preserved in Entry.Revisions rather than destroyed. Explicit Delete() GCs both blobs cleanly.
	resReplaced, err := store.UpsertManifest(m2Different, pack2.TorrentBytes)
	if err != nil {
		t.Fatalf("expected verified replacement with new matching .torrent blob to succeed, got %v", err)
	}
	if !resReplaced.HasTorrentBlob || resReplaced.Manifest.InfoHashV2 != pack2.InfoHashV2 || resReplaced.Manifest.InfoHashV1 != pack2.InfoHashV1 {
		t.Fatalf("unexpected entry after verified replacement: %+v", resReplaced)
	}
	if len(resReplaced.Revisions) != 1 || resReplaced.Revisions[0].Manifest.InfoHashV2 != pack1.InfoHashV2 {
		t.Fatalf("expected superseded pack1 archived in Entry.Revisions, got %+v", resReplaced.Revisions)
	}
	if _, err := os.Stat(blobPath1); err != nil {
		t.Fatalf("expected superseded pack1 .torrent blob preserved on disk under append-only history, stat err=%v", err)
	}
	if deleted, err := store.Delete("model", "org/verified-guard", ""); err != nil || !deleted {
		t.Fatalf("Delete: deleted=%v err=%v", deleted, err)
	}
	if _, err := os.Stat(blobPath1); !os.IsNotExist(err) {
		t.Fatalf("expected archived pack1 blob garbage-collected after Delete, stat err=%v", err)
	}
	if _, err := os.Stat(store.torrentPath(pack2.InfoHashV2)); !os.IsNotExist(err) {
		t.Fatalf("expected active pack2 blob garbage-collected after Delete, stat err=%v", err)
	}
}

func TestComputeMinQuantBytesExcludesAuxiliaryMTPDraftGGUFs(t *testing.T) {
	files := []manifest.FileEntry{
		{Path: "MTP/dflash-Qwen4-35B-A3B-Q4_K_M.gguf", SizeBytes: 230 << 20},
		{Path: "MTP/mtp-Qwen4-35B-A3B-BF16.gguf", SizeBytes: 3 << 30},
		{Path: "mtp-Qwen4-35B-A3B-Q8_0.gguf", SizeBytes: 2 << 30},
		{Path: "imatrix.gguf", SizeBytes: 4 << 20},
		{Path: "UD-Q4_K_M/Qwen4-35B-A3B-UD-Q4_K_M-00001-of-00002.gguf", SizeBytes: 22 << 30},
		{Path: "UD-Q4_K_M/Qwen4-35B-A3B-UD-Q4_K_M-00002-of-00002.gguf", SizeBytes: 11 << 30},
		{Path: "mmproj-F16.gguf", SizeBytes: 850 << 20},
	}
	got := ComputeMinQuantBytes(files)
	want := int64(33<<30) + int64(850<<20)
	if got != want {
		t.Fatalf("ComputeMinQuantBytes = %d, want %d (must exclude MTP/dflash/imatrix sidecars)", got, want)
	}
}

func TestStatsIncludesHeartbeatSeedersAndPartialSliceRepos(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	makePack := func(name string, payload []byte) *torrentpack.PackResult {
		t.Helper()
		res, err := torrentpack.PackStream([]torrentpack.FileSpec{
			{
				RelPath: "model.safetensors",
				Size:    int64(len(payload)),
				Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(payload)), nil },
			},
		}, torrentpack.PackOptions{Name: name, PieceLength: 256 << 10})
		if err != nil {
			t.Fatalf("PackStream %s: %v", name, err)
		}
		return res
	}

	// Repo 1: heartbeat-only seeder (0 tracker seeders) -> must count in ActiveSwarmSeeders & MaxSwarmSeeders.
	p1 := makePack("org--hb-only@111111111111", bytes.Repeat([]byte("a"), 512))
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/hb-only",
		RepoType:       "model",
		Revision:       "1111111111111111111111111111111111111111",
		TotalSizeBytes: p1.TotalBytes,
		PieceLength:    p1.PieceLength,
		InfoHashV1:     p1.InfoHashV1,
		InfoHashV2:     p1.InfoHashV2,
		MagnetURI:      p1.MagnetURI,
		Files:          []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: p1.TotalBytes, SHA256: p1.Files[0].SHA256Hex}},
	}, p1.TorrentBytes); err != nil {
		t.Fatalf("Upsert p1: %v", err)
	}
	store.RecordHeartbeatFromSource("node-a", "eu", "198.51.100.1", []string{p1.InfoHashV2}, nil)
	store.RecordHeartbeatFromSource("node-b", "us", "203.0.113.1", []string{p1.InfoHashV2}, nil)

	// Repo 2: both heartbeat (1) and tracker (5) -> must use max(1, 5) = 5, never sum to 6.
	p2 := makePack("org--both@222222222222", bytes.Repeat([]byte("b"), 512))
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/both",
		RepoType:       "model",
		Revision:       "2222222222222222222222222222222222222222",
		TotalSizeBytes: p2.TotalBytes,
		PieceLength:    p2.PieceLength,
		InfoHashV1:     p2.InfoHashV1,
		InfoHashV2:     p2.InfoHashV2,
		MagnetURI:      p2.MagnetURI,
		Files:          []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: p2.TotalBytes, SHA256: p2.Files[0].SHA256Hex}},
	}, p2.TorrentBytes); err != nil {
		t.Fatalf("Upsert p2: %v", err)
	}
	store.RecordHeartbeatFromSource("node-a", "eu", "198.51.100.1", []string{p2.InfoHashV2}, nil)
	store.UpdateTrackerScrapeBatch(map[string]TrackerCounts{p2.InfoHashV1: {Seeders: 5, Leechers: 9}})

	// Repo 3: multi-slice archive with only 1 of 2 slices covered -> stays Endangered (seeder_count=0), increments PartialSliceRepos.
	p3 := makePack("org--partial@333333333333", bytes.Repeat([]byte("c"), 512))
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/partial",
		RepoType:       "model",
		Revision:       "3333333333333333333333333333333333333333",
		TotalSizeBytes: 120 << 30,
		PieceLength:    16 << 20,
		InfoHashV1:     p3.InfoHashV1,
		InfoHashV2:     p3.InfoHashV2,
		MagnetURI:      p3.MagnetURI,
		Files: []manifest.FileEntry{
			{Path: "shard-1.safetensors", SizeBytes: 60 << 30, SHA256: p3.Files[0].SHA256Hex},
			{Path: "shard-2.safetensors", SizeBytes: 60 << 30, SHA256: p3.Files[0].SHA256Hex},
		},
	}, p3.TorrentBytes); err != nil {
		t.Fatalf("Upsert p3: %v", err)
	}
	e3, ok := store.Get("model", "org/partial")
	if !ok || e3.SliceHealth == nil || len(e3.SliceHealth.Slices) < 2 {
		t.Fatalf("expected multi-slice layout on org/partial, got %+v", e3.SliceHealth)
	}
	store.RecordHeartbeatFromSource("node-c", "ap", "192.0.2.5", nil, []SliceReport{
		{InfoHash: p3.InfoHashV2, SliceIDs: []string{e3.SliceHealth.Slices[0].SliceID}},
	})

	st := store.Stats()
	if st.ActiveSwarmSeeders != 7 {
		t.Fatalf("ActiveSwarmSeeders = %d, want 7 (2 heartbeat-only + max(1,5)=5 + 0 partial)", st.ActiveSwarmSeeders)
	}
	if st.MaxSwarmSeeders != 5 {
		t.Fatalf("MaxSwarmSeeders = %d, want 5", st.MaxSwarmSeeders)
	}
	if st.PartialSliceRepos != 1 {
		t.Fatalf("PartialSliceRepos = %d, want 1", st.PartialSliceRepos)
	}
	if st.EndangeredCount != 2 {
		t.Fatalf("EndangeredCount = %d, want 2 (org/hb-only has 2<3, org/partial stays strictly Endangered with 0 full copies)", st.EndangeredCount)
	}
	if st.ActiveSeedNodes != 3 {
		t.Fatalf("ActiveSeedNodes = %d, want 3 (node-a, node-b, node-c)", st.ActiveSeedNodes)
	}

	// Expire tracker scrape on p2 -> must drop back to heartbeat count (1), never keep stale tracker 5.
	store.mu.Lock()
	for _, e := range store.entries {
		if e.Manifest.InfoHashV2 == p2.InfoHashV2 {
			e.TrackerScrapedAt = time.Now().UTC().Add(-(trackerScrapeTTL + time.Minute))
		}
	}
	store.mu.Unlock()
	stExpired := store.Stats()
	if stExpired.ActiveSwarmSeeders != 3 {
		t.Fatalf("after tracker TTL expiry, ActiveSwarmSeeders = %d, want 3 (2 on p1 + 1 heartbeat on p2)", stExpired.ActiveSwarmSeeders)
	}
	if stExpired.MaxSwarmSeeders != 2 {
		t.Fatalf("after tracker TTL expiry, MaxSwarmSeeders = %d, want 2", stExpired.MaxSwarmSeeders)
	}

	// Nil SliceHealth fallback: when TrackerSeeders=1 (fresh) and SeederCount=3, Stats() must use 3 (not undercount as 1).
	storeNilSH, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p4 := makePack("org--nil-slice-health@444444444444", bytes.Repeat([]byte("d"), 256))
	if _, err := storeNilSH.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/nil-slice-health",
		RepoType:       "model",
		Revision:       "4444444444444444444444444444444444444444",
		TotalSizeBytes: p4.TotalBytes,
		PieceLength:    p4.PieceLength,
		InfoHashV1:     p4.InfoHashV1,
		InfoHashV2:     p4.InfoHashV2,
		MagnetURI:      p4.MagnetURI,
	}, p4.TorrentBytes); err != nil {
		t.Fatalf("Upsert p4: %v", err)
	}
	storeNilSH.mu.Lock()
	for _, e := range storeNilSH.entries {
		e.SliceHealth = nil
		e.TrackerSeeders = 1
		e.TrackerScrapedAt = time.Now().UTC()
		e.SeederCount = 3
	}
	storeNilSH.mu.Unlock()
	stFresh := storeNilSH.Stats()
	if stFresh.ActiveSwarmSeeders != 3 || stFresh.MaxSwarmSeeders != 3 {
		t.Fatalf("nil SliceHealth fresh tracker fallback: got ActiveSwarmSeeders=%d MaxSwarmSeeders=%d, want 3/3",
			stFresh.ActiveSwarmSeeders, stFresh.MaxSwarmSeeders)
	}
	// Once tracker scrape expires, stale SeederCount must NOT be counted when SliceHealth is nil.
	storeNilSH.mu.Lock()
	for _, e := range storeNilSH.entries {
		e.TrackerScrapedAt = time.Now().UTC().Add(-(trackerScrapeTTL + time.Minute))
	}
	storeNilSH.mu.Unlock()
	stStale := storeNilSH.Stats()
	if stStale.ActiveSwarmSeeders != 0 || stStale.MaxSwarmSeeders != 0 {
		t.Fatalf("nil SliceHealth expired tracker fallback: got ActiveSwarmSeeders=%d MaxSwarmSeeders=%d, want 0/0",
			stStale.ActiveSwarmSeeders, stStale.MaxSwarmSeeders)
	}
}
