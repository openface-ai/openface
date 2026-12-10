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
