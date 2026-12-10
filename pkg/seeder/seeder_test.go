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
