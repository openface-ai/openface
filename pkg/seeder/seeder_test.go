package seeder

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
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

func TestSeederAdoptsEndangeredWithinBudgetAndHeartbeats(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SeedFromFile(filepath.Join("..", "..", "spec", "seed_tier0_noahs_ark.json")); err != nil {
		t.Fatal(err)
	}

	heartbeatsReceived := 0
	mockHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/swarm/endangered":
			items := store.Search(catalog.QueryFilters{Tier: -1, SortBy: "endangered", Limit: 50})
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case "/api/v1/swarm/heartbeat":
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

	// Allocate 150GB budget — adopts endangered models that fit (e.g., CLIP 3.9GB, OLMo-2 27.4GB, Mixtral 93.4GB)
	// while skipping 2.4TB/4.3TB datasets that exceed 150GB!
	d, err := NewDaemon(Config{
		PeerID:        "test-volunteer-node",
		Region:        "eu-central",
		CatalogAPI:    "https://openface.local",
		DataDir:       t.TempDir(),
		WatchDir:      t.TempDir(),
		StorageBudget: 150_000_000_000,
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
	if len(d.adopted) == 0 {
		t.Fatal("expected seeder to adopt endangered Tier-0 models fitting within 150GB budget")
	}
	if d.usedBytes > 150_000_000_000 {
		t.Fatalf("seeder exceeded storage budget: used=%d", d.usedBytes)
	}
	if heartbeatsReceived != 1 {
		t.Fatalf("expected 1 swarm heartbeat, got %d", heartbeatsReceived)
	}
}
