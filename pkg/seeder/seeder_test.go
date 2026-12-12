package seeder

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestParseByteSize(t *testing.T) {
	cases := map[string]int64{
		"500GB": 500_000_000_000,
		"2TB":   2_000_000_000_000,
		"100MB": 100_000_000,
	}
	for in, want := range cases {
		got, err := ParseByteSize(in)
		if err != nil {
			t.Fatalf("ParseByteSize(%q) err=%v", in, err)
		}
		if got != want {
			t.Fatalf("ParseByteSize(%q)=%d want=%d", in, got, want)
		}
	}
}

func makeTestTorrent(t *testing.T, name string, payload []byte) *torrentpack.PackResult {
	t.Helper()
	res, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    int64(len(payload)),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(payload)), nil
			},
		},
	}, torrentpack.PackOptions{Name: name})
	if err != nil {
		t.Fatalf("PackStream failed: %v", err)
	}
	return res
}

func TestSeederSkipsUnindexedAndAdoptsVerifiedWithinBudget(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Seed unindexed placeholder targets (must NOT consume seeder budget!).
	if _, err := store.SeedFromFile(filepath.Join("..", "..", "spec", "seed_tier0_noahs_ark.json")); err != nil {
		t.Fatal(err)
	}

	packSmall := makeTestTorrent(t, "Qwen--Qwen3-0.6B-FP8@rev1", []byte("small-weights-blob"))
	packHuge := makeTestTorrent(t, "Qwen--Qwen4-35B-A3B@rev2", []byte("huge-weights-blob"))

	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen3-0.6B-FP8",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: 1_078_000_000,
		InfoHashV1:     packSmall.InfoHashV1,
		InfoHashV2:     packSmall.InfoHashV2,
		MagnetURI:      packSmall.MagnetURI,
	}, packSmall.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen4-35B-A3B",
		RepoType:       "model",
		Revision:       "rev2",
		Tier:           0,
		TotalSizeBytes: 50_000_000_000,
		InfoHashV1:     packHuge.InfoHashV1,
		InfoHashV2:     packHuge.InfoHashV2,
		MagnetURI:      packHuge.MagnetURI,
	}, packHuge.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	heartbeatsReceived := 0
	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/swarm/endangered":
			items := store.Search(catalog.QueryFilters{Tier: -1, SortBy: "endangered", Limit: 50})
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case strings.HasPrefix(r.URL.Path, "/api/v1/torrents/"):
			ih := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/torrents/"), ".torrent")
			raw, err := store.ReadTorrentBytes(ih)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(raw)
		case r.URL.Path == "/api/v1/swarm/heartbeat":
			heartbeatsReceived++
			var req struct {
				PeerID     string   `json:"peer_id"`
				Region     string   `json:"region"`
				InfoHashes []string `json:"infohashes"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			store.RecordHeartbeat(req.PeerID, req.Region, req.InfoHashes)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "recorded"})
		default:
			http.NotFound(w, r)
		}
	})

	dataDir := t.TempDir()
	watchDir := t.TempDir()
	d, err := NewDaemon(Config{
		PeerID:        "test-volunteer-node",
		Region:        "eu-central",
		CatalogAPI:    "https://openface.local",
		DataDir:       dataDir,
		WatchDir:      watchDir,
		StorageBudget: 20_000_000_000, // 20GB: fits Qwen3-0.6B-FP8 (~1.08GB), skips 50GB Qwen4 and all unindexed placeholders!
		Strategy:      "endangered-first",
	})
	if err != nil {
		t.Fatal(err)
	}
	d.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mockHandler.ServeHTTP(rec, r)
			return rec.Result(), nil
		}),
	}

	if err := d.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}
	if len(d.adopted) != 1 {
		t.Fatalf("expected exactly 1 verified repo adopted (skipping unindexed + oversized), got %d", len(d.adopted))
	}
	if _, ok := d.adopted[packSmall.InfoHashV2]; !ok {
		t.Fatalf("expected %s to be adopted", packSmall.InfoHashV2)
	}
	if d.usedBytes != 1_078_000_000 {
		t.Fatalf("unexpected usedBytes=%d want=1078000000", d.usedBytes)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "torrents", packSmall.InfoHashV2+".torrent")); err != nil {
		t.Fatalf("expected persisted .torrent file for restart recovery: %v", err)
	}
	if heartbeatsReceived != 1 {
		t.Fatalf("expected 1 swarm heartbeat, got %d", heartbeatsReceived)
	}
}

func TestSeederPartialSliceAdoptionAndEndangeredSelection(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Build a 4-file verified archive whose manifest totals 24GB (4 x 6GB -> 4 deterministic 8GB-capped slices).
	pack := makeTestTorrent(t, "HuggingFaceFW--fineweb-sample@rev1", []byte("multi-file-placeholder"))
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-sample",
		RepoType:       "dataset",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: 24_000_000_000, // 24 GB total -> 4 slices of 6 GB each under DefaultSliceTargetBytes(24GB)=8GB
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		Files: []manifest.FileEntry{
			{Path: "data/000.parquet", SizeBytes: 6_000_000_000},
			{Path: "data/001.parquet", SizeBytes: 6_000_000_000},
			{Path: "data/002.parquet", SizeBytes: 6_000_000_000},
			{Path: "data/003.parquet", SizeBytes: 6_000_000_000},
		},
	}
	if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	// Pre-seed s00 (2 peers) and s01 (1 peer), leaving s02 and s03 at 0 seeders (most endangered!).
	store.RecordHeartbeatV2("other-1", "us", nil, []catalog.SliceReport{{InfoHash: pack.InfoHashV2, SliceIDs: []string{"s00", "s01"}}})
	store.RecordHeartbeatV2("other-2", "eu", nil, []catalog.SliceReport{{InfoHash: pack.InfoHashV2, SliceIDs: []string{"s00"}}})

	var lastSliceReports []catalog.SliceReport
	var lastFullHashes []string
	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/swarm/endangered":
			items := store.Search(catalog.QueryFilters{Tier: -1, VerifiedOnly: true, SortBy: "endangered", Limit: 50})
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case strings.HasPrefix(r.URL.Path, "/api/v1/torrents/"):
			ih := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/torrents/"), ".torrent")
			raw, err := store.ReadTorrentBytes(ih)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(raw)
		case r.URL.Path == "/api/v1/swarm/heartbeat":
			var req struct {
				PeerID     string                `json:"peer_id"`
				Region     string                `json:"region"`
				InfoHashes []string              `json:"infohashes"`
				Slices     []catalog.SliceReport `json:"slices"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			lastFullHashes = req.InfoHashes
			lastSliceReports = req.Slices
			store.RecordHeartbeatV2(req.PeerID, req.Region, req.InfoHashes, req.Slices)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "recorded"})
		default:
			http.NotFound(w, r)
		}
	})

	dataDir := t.TempDir()
	watchDir := t.TempDir()
	d, err := NewDaemon(Config{
		PeerID:        "slice-volunteer-1",
		Region:        "ap-east",
		CatalogAPI:    "https://openface.local",
		DataDir:       dataDir,
		WatchDir:      watchDir,
		StorageBudget: 14_000_000_000, // 14 GB budget (< 24 GB whole archive, fits exactly 2 x 6 GB slices!)
		Strategy:      "endangered-first",
	})
	if err != nil {
		t.Fatal(err)
	}
	d.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mockHandler.ServeHTTP(rec, r)
			return rec.Result(), nil
		}),
	}
	// Simulate embedded P2P mode reporting verified slice completion (without binding real sockets)
	// while WatchDir is also configured, matching default ENABLE_P2P=true production behavior.
	d.progressFn = func() []p2p.TorrentProgress {
		return []p2p.TorrentProgress{
			{InfoHash: pack.InfoHashV1, Name: "HuggingFaceFW--fineweb-sample@rev1", Seeding: true},
		}
	}

	if err := d.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}

	rec, ok := d.adopted[pack.InfoHashV2]
	if !ok {
		t.Fatal("expected partial slice adoption for 24GB archive on 14GB budget")
	}
	if rec.Full {
		t.Fatal("expected Full=false for partial slice adoption")
	}
	if len(rec.Slices) != 2 || rec.Slices[0] != "s02" || rec.Slices[1] != "s03" {
		t.Fatalf("expected endangered 0-seeder slices [s02 s03], got %v", rec.Slices)
	}
	if d.usedBytes != 12_000_000_000 {
		t.Fatalf("expected usedBytes=12GB, got %d", d.usedBytes)
	}
	// External watchDir must NOT receive full .torrent for partial slice adoption!
	watchFiles, _ := os.ReadDir(watchDir)
	if len(watchFiles) != 0 {
		t.Fatalf("partial slice adoption must not drop full torrent into external watchDir, found %d files", len(watchFiles))
	}
	if len(lastFullHashes) != 0 || len(lastSliceReports) != 1 || len(lastSliceReports[0].SliceIDs) != 2 {
		t.Fatalf("unexpected v0.2 heartbeat: full=%v slices=%+v", lastFullHashes, lastSliceReports)
	}

	// Catalog must now show 100% (4/4) slice coverage with 0 full seeders and 3 partial seeders!
	updated, _ := store.Get("dataset", "HuggingFaceFW/fineweb-sample")
	if updated.SliceHealth.CoveredSlices != 4 || updated.SliceHealth.CoveragePct != 100 || updated.SliceHealth.FullSeeders != 0 || updated.SliceHealth.PartialSeeders != 3 {
		t.Fatalf("unexpected catalog slice health after volunteer rescue: %+v", updated.SliceHealth)
	}
}

func TestSeederV01StateMigration(t *testing.T) {
	dataDir := t.TempDir()
	legacyJSON := `[{"repo_id":"Qwen/Qwen3-0.6B-FP8","repo_type":"model","infohash_v2":"` + strings.Repeat("a", 64) + `","size_bytes":1078885538}]`
	if err := os.WriteFile(filepath.Join(dataDir, "seeder_state.json"), []byte(legacyJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := NewDaemon(Config{
		PeerID:        "migrated-node",
		DataDir:       dataDir,
		StorageBudget: 80_000_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, ok := d.adopted[strings.Repeat("a", 64)]
	if !ok || !rec.Full {
		t.Fatalf("expected v0.1 state file to migrate cleanly to Full=true, got %+v (ok=%v)", rec, ok)
	}
}

func TestSeederSelfHealingRebalanceAndNoRemoteWipe(t *testing.T) {
	packOver := makeTestTorrent(t, "org--over-replicated@rev1", []byte("popular-weights"))
	packDelisted := makeTestTorrent(t, "org--delisted-sovereign@rev1", []byte("sovereign-weights"))
	packEndangered := makeTestTorrent(t, "org--tier0-endangered@rev1", []byte("rare-tier0-weights"))

	dataDir := t.TempDir()
	watchDir := t.TempDir()

	// Pre-populate local swarm directory for over-replicated repo so we verify disk reclamation too.
	overSwarmDir := filepath.Join(dataDir, "swarm", "org--over-replicated@rev1")
	if err := os.MkdirAll(overSwarmDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overSwarmDir, "model.safetensors"), []byte("weights"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Mock API returning ONLY the over-replicated repo (30 seeders) and the endangered Tier-0 repo (1 seeder).
	// Notice packDelisted is ABSENT from the API (simulating a gateway delisting) — seeder must NOT wipe it!
	mockEntries := []catalog.Entry{
		{
			Manifest: manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				RepoID:         "org/tier0-endangered",
				RepoType:       "model",
				Revision:       "rev1",
				Tier:           0,
				TotalSizeBytes: 7_000_000_000, // 7 GB
				InfoHashV1:     packEndangered.InfoHashV1,
				InfoHashV2:     packEndangered.InfoHashV2,
				MagnetURI:      packEndangered.MagnetURI,
			},
			SeederCount:    1, // < 3 -> triggers rescue!
			Health:         catalog.HealthEndangered,
			HasTorrentBlob: true,
		},
		{
			Manifest: manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				RepoID:         "org/over-replicated",
				RepoType:       "model",
				Revision:       "rev1",
				Tier:           1,
				TotalSizeBytes: 8_000_000_000, // 8 GB
				InfoHashV1:     packOver.InfoHashV1,
				InfoHashV2:     packOver.InfoHashV2,
				MagnetURI:      packOver.MagnetURI,
			},
			SeederCount:    30, // > 25 -> eligible for swap!
			Health:         catalog.HealthImmortal,
			HasTorrentBlob: true,
		},
	}

	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/swarm/endangered":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": mockEntries})
		case r.URL.Path == "/api/v1/torrents/"+packEndangered.InfoHashV2+".torrent":
			_, _ = w.Write(packEndangered.TorrentBytes)
		case r.URL.Path == "/api/v1/swarm/heartbeat":
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "recorded"})
		default:
			http.NotFound(w, r)
		}
	})

	d, err := NewDaemon(Config{
		PeerID:                  "rebalance-node-1",
		CatalogAPI:              "https://openface.local",
		DataDir:                 dataDir,
		WatchDir:                watchDir,
		StorageBudget:           10_000_000_000, // 10 GB total
		Strategy:                "endangered-first",
		OverReplicatedThreshold: 25,
		EndangeredThreshold:     3,
		MinHoldDuration:         -1, // Instant eligibility for unit test
	})
	if err != nil {
		t.Fatal(err)
	}
	d.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mockHandler.ServeHTTP(rec, r)
			return rec.Result(), nil
		}),
	}

	// Pre-load node with 8GB over-replicated repo + 1GB delisted repo (9GB / 10GB used -> 1GB free, too small for 7GB Tier-0!).
	d.adopted[packOver.InfoHashV2] = adoptedRepo{
		RepoID:      "org/over-replicated",
		RepoType:    "model",
		InfoHashV1:  packOver.InfoHashV1,
		InfoHashV2:  packOver.InfoHashV2,
		TorrentName: "org--over-replicated@rev1",
		SizeBytes:   8_000_000_000,
		Full:        true,
	}
	d.adopted[packDelisted.InfoHashV2] = adoptedRepo{
		RepoID:      "org/delisted-sovereign",
		RepoType:    "model",
		InfoHashV1:  packDelisted.InfoHashV1,
		InfoHashV2:  packDelisted.InfoHashV2,
		TorrentName: "org--delisted-sovereign@rev1",
		SizeBytes:   1_000_000_000,
		Full:        true,
	}
	d.usedBytes = 9_000_000_000

	if err := d.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}

	// 1. Over-replicated (30 seeders) repo must be evicted and its swarm dir cleaned!
	if _, stillHeld := d.adopted[packOver.InfoHashV2]; stillHeld {
		t.Fatal("expected over-replicated 30-seeder repo to be evicted during rebalance")
	}
	if _, err := os.Stat(overSwarmDir); !os.IsNotExist(err) {
		t.Fatalf("expected evicted swarm directory to be removed, stat err=%v", err)
	}

	// 2. Delisted repo MUST still be preserved (zero remote kill switch / full volunteer sovereignty!).
	if _, stillHeld := d.adopted[packDelisted.InfoHashV2]; !stillHeld {
		t.Fatal("SOVEREIGNTY VIOLATION: delisted repo was remotely wiped from volunteer node!")
	}

	// 3. Endangered Tier-0 (1 seeder) repo MUST now be adopted within budget (1GB + 7GB = 8GB <= 10GB)!
	if rec, ok := d.adopted[packEndangered.InfoHashV2]; !ok || !rec.Full {
		t.Fatalf("expected endangered Tier-0 repo to be adopted after rebalance, got %+v (ok=%v)", rec, ok)
	}
	if d.usedBytes != 8_000_000_000 {
		t.Fatalf("expected usedBytes=8GB after swap, got %d", d.usedBytes)
	}
}

func TestSeederVerifiedVsSyncingHeartbeat(t *testing.T) {
	packDone := makeTestTorrent(t, "Qwen--VerifiedDone@rev1", []byte("done-weights"))
	packSync := makeTestTorrent(t, "Qwen--StillDownloading@rev1", []byte("sync-weights"))

	var gotFull, gotSyncing []string
	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/swarm/heartbeat" {
			var req struct {
				InfoHashes        []string `json:"infohashes"`
				SyncingInfoHashes []string `json:"syncing_infohashes"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotFull = req.InfoHashes
			gotSyncing = req.SyncingInfoHashes
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "recorded"})
			return
		}
		http.NotFound(w, r)
	})

	d, err := NewDaemon(Config{
		PeerID:        "p2p-honest-node",
		Region:        "ap-southeast",
		CatalogAPI:    "https://openface.local",
		DataDir:       t.TempDir(),
		StorageBudget: 50_000_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	d.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mockHandler.ServeHTTP(rec, r)
			return rec.Result(), nil
		}),
	}
	d.adopted[packDone.InfoHashV2] = adoptedRepo{
		RepoID:      "Qwen/VerifiedDone",
		InfoHashV1:  packDone.InfoHashV1,
		InfoHashV2:  packDone.InfoHashV2,
		TorrentName: "Qwen--VerifiedDone@rev1",
		Full:        true,
	}
	d.adopted[packSync.InfoHashV2] = adoptedRepo{
		RepoID:      "Qwen/StillDownloading",
		InfoHashV1:  packSync.InfoHashV1,
		InfoHashV2:  packSync.InfoHashV2,
		TorrentName: "Qwen--StillDownloading@rev1",
		Full:        true,
	}

	// Simulate embedded P2P: packDone is 100% verified (Seeding=true), packSync is at 40% (Seeding=false).
	d.progressFn = func() []p2p.TorrentProgress {
		return []p2p.TorrentProgress{
			{InfoHash: packDone.InfoHashV1, Name: "Qwen--VerifiedDone@rev1", Seeding: true},
			{InfoHash: packSync.InfoHashV1, Name: "Qwen--StillDownloading@rev1", Seeding: false},
		}
	}
	if err := d.sendHeartbeat(context.Background()); err != nil {
		t.Fatalf("sendHeartbeat failed: %v", err)
	}
	if len(gotFull) != 1 || gotFull[0] != packDone.InfoHashV2 {
		t.Fatalf("expected only verified packDone in infohashes, got %v", gotFull)
	}
	if len(gotSyncing) != 1 || gotSyncing[0] != packSync.InfoHashV2 {
		t.Fatalf("expected incomplete packSync in syncing_infohashes, got %v", gotSyncing)
	}

	// Simulate watch-dir handoff mode (progressFn=nil, WatchDir set): full handoffs must report as syncing!
	d.progressFn = nil
	d.cfg.WatchDir = t.TempDir()
	if err := d.sendHeartbeat(context.Background()); err != nil {
		t.Fatalf("watch-dir sendHeartbeat failed: %v", err)
	}
	if len(gotFull) != 0 || len(gotSyncing) != 2 {
		t.Fatalf("expected watch-dir handoffs in syncing_infohashes only, got full=%v syncing=%v", gotFull, gotSyncing)
	}
}

func TestSprint1RebalanceVerifiesTargetBeforeEvictionAndWatchDirNoGhostSlices(t *testing.T) {
	packOver := makeTestTorrent(t, "org--healthy-held@rev1", []byte("healthy-weights"))
	packUnverified := makeTestTorrent(t, "org--forged-tier0@rev1", []byte("forged-weights"))

	trustedPub, _, _ := manifest.GenerateKeypair()
	trustedSet := map[string]bool{strings.ToLower(string(hexEncode(trustedPub))): true}

	mockEntries := []catalog.Entry{
		{
			Manifest: manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				RepoID:         "org/forged-tier0",
				RepoType:       "model",
				Revision:       "rev1",
				Tier:           0,
				TotalSizeBytes: 7_000_000_000,
				InfoHashV1:     packUnverified.InfoHashV1,
				InfoHashV2:     packUnverified.InfoHashV2,
				MagnetURI:      packUnverified.MagnetURI,
				// Unsigned! Must NOT trigger eviction of held archive.
			},
			SeederCount:    0,
			Health:         catalog.HealthEndangered,
			HasTorrentBlob: true,
		},
		{
			Manifest: manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				RepoID:         "org/healthy-held",
				RepoType:       "model",
				Revision:       "rev1",
				Tier:           1,
				TotalSizeBytes: 8_000_000_000,
				InfoHashV1:     packOver.InfoHashV1,
				InfoHashV2:     packOver.InfoHashV2,
				MagnetURI:      packOver.MagnetURI,
			},
			SeederCount:    40,
			Health:         catalog.HealthImmortal,
			HasTorrentBlob: true,
		},
	}

	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/swarm/endangered":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": mockEntries})
		case "/api/v1/torrents/" + packUnverified.InfoHashV2 + ".torrent":
			_, _ = w.Write(packUnverified.TorrentBytes)
		case "/api/v1/swarm/heartbeat":
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "recorded"})
		default:
			http.NotFound(w, r)
		}
	})

	d, err := NewDaemon(Config{
		PeerID:                  "rebalance-safe-node",
		CatalogAPI:              "https://openface.local",
		DataDir:                 t.TempDir(),
		StorageBudget:           10_000_000_000,
		OverReplicatedThreshold: 25,
		EndangeredThreshold:     3,
		MinHoldDuration:         -1,
		TrustedWitnesses:        trustedSet,
	})
	if err != nil {
		t.Fatal(err)
	}
	d.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mockHandler.ServeHTTP(rec, r)
			return rec.Result(), nil
		}),
	}
	d.adopted[packOver.InfoHashV2] = adoptedRepo{
		RepoID:     "org/healthy-held",
		InfoHashV1: packOver.InfoHashV1,
		InfoHashV2: packOver.InfoHashV2,
		SizeBytes:  8_000_000_000,
		Full:       true,
	}
	d.usedBytes = 8_000_000_000

	if err := d.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}
	if _, stillHeld := d.adopted[packOver.InfoHashV2]; !stillHeld {
		t.Fatal("SECURITY: rebalance evicted healthy held archive even though rescue target failed Ed25519 witness check!")
	}
	if _, adoptedForged := d.adopted[packUnverified.InfoHashV2]; adoptedForged {
		t.Fatal("forged Tier-0 target must not be adopted")
	}

	// Pure external watch-dir mode (no embedded P2P) must NOT adopt phantom partial slices.
	watchOnly, err := NewDaemon(Config{
		PeerID:        "watch-only-node",
		CatalogAPI:    "https://openface.local",
		DataDir:       t.TempDir(),
		WatchDir:      t.TempDir(),
		StorageBudget: 10_000_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	largeEntry := catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:         "HuggingFaceFW/huge",
			RepoType:       "dataset",
			Revision:       "rev1",
			TotalSizeBytes: 24_000_000_000,
			InfoHashV2:     strings.Repeat("c", 64),
			Files: []manifest.FileEntry{
				{Path: "0.parquet", SizeBytes: 6_000_000_000},
				{Path: "1.parquet", SizeBytes: 6_000_000_000},
				{Path: "2.parquet", SizeBytes: 6_000_000_000},
				{Path: "3.parquet", SizeBytes: 6_000_000_000},
			},
		},
	}
	if watchOnly.tryAdoptEntry(context.Background(), largeEntry) {
		t.Fatal("external watch-dir-only mode must not adopt partial slices without embedded P2P")
	}
}

func hexEncode(b []byte) []byte {
	const hexDigits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexDigits[v>>4]
		out[i*2+1] = hexDigits[v&0x0f]
	}
	return out
}
