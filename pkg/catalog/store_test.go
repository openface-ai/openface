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
