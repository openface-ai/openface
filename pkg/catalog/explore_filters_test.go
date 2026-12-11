package catalog

import (
	"testing"

	"github.com/openface-ai/openface/pkg/manifest"
)

func TestExploreOrgFormatAndSizeFilters(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	mustUpsert := func(m manifest.Manifest) {
		t.Helper()
		if _, err := store.UpsertManifest(m, nil); err != nil {
			t.Fatalf("UpsertManifest(%s): %v", m.RepoID, err)
		}
	}

	mustUpsert(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "unsloth/Qwen4-35B-A3B-GGUF",
		RepoType:       "model",
		Revision:       "aaa111",
		InfoHashV2:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		TotalSizeBytes: 22_000_000_000,
		Tier:           1,
		Tags:           []string{"gguf", "qwen"},
		Files: []manifest.FileEntry{
			{Path: "Qwen4-35B-A3B-Q4_K_M.gguf", SizeBytes: 22_000_000_000},
		},
	})
	mustUpsert(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen3-VL-8B-Instruct",
		RepoType:       "model",
		Revision:       "bbb222",
		InfoHashV2:     "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		TotalSizeBytes: 16_000_000_000,
		Tier:           1,
		Tags:           []string{"safetensors", "vision"},
		Files: []manifest.FileEntry{
			{Path: "model-00001-of-00004.safetensors", SizeBytes: 4_000_000_000},
		},
	})
	mustUpsert(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-2",
		RepoType:       "dataset",
		Subset:         "eng_Latn",
		Revision:       "ccc333",
		InfoHashV2:     "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		TotalSizeBytes: 240_000_000_000,
		Tier:           0,
		Files: []manifest.FileEntry{
			{Path: "data/eng_Latn/train/000_00000.parquet", SizeBytes: 240_000_000_000},
		},
	})

	// Org filter
	res := store.SearchPaginated(QueryFilters{Org: "qwen", Tier: -1})
	if res.Total != 1 || res.Items[0].Manifest.RepoID != "Qwen/Qwen3-VL-8B-Instruct" {
		t.Fatalf("org filter expected Qwen/Qwen3-VL-8B-Instruct, got %d items", res.Total)
	}

	// Format=gguf
	res = store.SearchPaginated(QueryFilters{Format: "gguf", Tier: -1})
	if res.Total != 1 || res.Items[0].Manifest.RepoID != "unsloth/Qwen4-35B-A3B-GGUF" {
		t.Fatalf("gguf filter expected 1 item, got %d", res.Total)
	}

	// Format=multimodal
	res = store.SearchPaginated(QueryFilters{Format: "multimodal", Tier: -1})
	if res.Total != 1 || res.Items[0].Manifest.RepoID != "Qwen/Qwen3-VL-8B-Instruct" {
		t.Fatalf("multimodal filter expected 1 item, got %d", res.Total)
	}

	// Format=parquet
	res = store.SearchPaginated(QueryFilters{Format: "parquet", Tier: -1})
	if res.Total != 1 || res.Items[0].Manifest.RepoID != "HuggingFaceFW/fineweb-2" {
		t.Fatalf("parquet filter expected 1 item, got %d", res.Total)
	}

	// Size bucket (50GB..250GB)
	res = store.SearchPaginated(QueryFilters{MinBytes: 50_000_000_000, MaxBytes: 250_000_000_000, Tier: -1})
	if res.Total != 1 || res.Items[0].Manifest.RepoID != "HuggingFaceFW/fineweb-2" {
		t.Fatalf("size range expected 1 item (240GB), got %d", res.Total)
	}
}
