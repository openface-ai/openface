package catalog

import (
	"path/filepath"
	"strings"
	"testing"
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
	doneJob, err := store.CompleteArchiveJob(job.ID, "completed", "")
	if err != nil || doneJob.Status != "completed" {
		t.Fatalf("CompleteArchiveJob failed: job=%+v err=%v", doneJob, err)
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
	if ds1m.Total != 1 || ds1m.Items[0].Manifest.RepoID != "deepseek-ai/DeepSeek-V4-Pro" {
		t.Fatalf("expected 'deepseek 1m' to uniquely match DeepSeek-V4-Pro, got total=%d items=%+v", ds1m.Total, ds1m.Items)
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
