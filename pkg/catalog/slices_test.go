package catalog

import (
	"bytes"
	"io"
	"testing"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func buildTestArchive(t *testing.T, name string, fileSizes map[string]int) (*torrentpack.PackResult, []manifest.FileEntry) {
	t.Helper()
	var specs []torrentpack.FileSpec
	for p, sz := range fileSizes {
		data := bytes.Repeat([]byte{byte(sz%251 + 1)}, sz)
		specs = append(specs, torrentpack.FileSpec{
			RelPath: p,
			Size:    int64(sz),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			},
		})
	}
	pack, err := torrentpack.PackStream(specs, torrentpack.PackOptions{Name: name})
	if err != nil {
		t.Fatalf("PackStream: %v", err)
	}
	files := make([]manifest.FileEntry, 0, len(pack.Files))
	for _, f := range pack.Files {
		files = append(files, manifest.FileEntry{
			Path:       f.Path,
			SizeBytes:  f.SizeBytes,
			SHA256:     f.SHA256Hex,
			PiecesRoot: f.PiecesRootHex,
			Format:     manifest.DetectFormat(f.Path),
		})
	}
	return pack, files
}

func TestSliceHealthFullVsPartialHeartbeatsAndWitnessSurvival(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Force deterministic 100-byte slice buckets for clean 4-slice testing.
	store.sliceTargetBytes = 100

	pack, files := buildTestArchive(t, "HuggingFaceFW--fineweb-2@rev1", map[string]int{
		"data/000.parquet": 80,
		"data/001.parquet": 80,
		"data/002.parquet": 80,
		"data/003.parquet": 80,
	})

	_, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-2",
		RepoType:       "dataset",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		Files:          files,
	}
	// Sign BEFORE catalog attaches editorial Summary (reproduces production bug fix!).
	if err := m.Sign("witness-1", priv); err != nil {
		t.Fatal(err)
	}
	// Pre-populate a Noah's Ark target entry with a human summary.
	store.entries[entryKey("dataset", "HuggingFaceFW/fineweb-2")] = &Entry{
		Manifest: manifest.Manifest{
			RepoID:   "HuggingFaceFW/fineweb-2",
			RepoType: "dataset",
			Summary:  "Multilingual open pretraining corpus.",
			Tier:     0,
		},
	}

	entry, err := store.UpsertManifest(m, pack.TorrentBytes)
	if err != nil {
		t.Fatalf("UpsertManifest: %v", err)
	}
	if entry.VerifiedWitness != 1 {
		t.Fatalf("expected Ed25519 witness attestation to stay valid after Summary merge, got %d", entry.VerifiedWitness)
	}
	if entry.SliceHealth == nil || entry.SliceHealth.TotalSlices != 4 {
		t.Fatalf("expected 4 deterministic slices, got %+v", entry.SliceHealth)
	}
	if entry.SliceHealth.CoveredSlices != 0 || entry.SliceHealth.CoveragePct != 0 || entry.SeederCount != 0 {
		t.Fatalf("expected 0 initial coverage, got %+v", entry.SliceHealth)
	}

	// Peer 1 seeds s00, Peer 2 seeds s01 -> 50% partial coverage, 0 full seeders, bottleneck = 0!
	store.RecordHeartbeatV2("peer-1", "eu", nil, []SliceReport{{InfoHash: pack.InfoHashV2, SliceIDs: []string{"s00"}}})
	store.RecordHeartbeatV2("peer-2", "us", nil, []SliceReport{{InfoHash: pack.InfoHashV2, SliceIDs: []string{"s01"}}})

	got, ok := store.Get("dataset", "HuggingFaceFW/fineweb-2")
	if !ok {
		t.Fatal("entry not found")
	}
	if got.SliceHealth.FullSeeders != 0 || got.SliceHealth.PartialSeeders != 2 || got.SliceHealth.CoveredSlices != 2 || got.SliceHealth.CoveragePct != 50 {
		t.Fatalf("unexpected 50%% slice health: %+v", got.SliceHealth)
	}
	if got.SeederCount != 0 || got.Health != HealthEndangered {
		t.Fatalf("partial 50%% coverage must NOT fake full SeederCount: seeders=%d health=%s", got.SeederCount, got.Health)
	}
	if st := store.Stats(); st.ActiveSeedNodes != 2 {
		t.Fatalf("expected 2 active partial seed nodes in Stats, got %d", st.ActiveSeedNodes)
	}

	// Peer 3 seeds s02 & s03 -> 100% slice coverage with 0 single full nodes! Bottleneck rises to 1x!
	store.RecordHeartbeatV2("peer-3", "ap", nil, []SliceReport{{InfoHash: pack.InfoHashV2, SliceIDs: []string{"s02", "s03"}}})
	got, _ = store.Get("dataset", "HuggingFaceFW/fineweb-2")
	if got.SliceHealth.CoveredSlices != 4 || got.SliceHealth.CoveragePct != 100 || got.SliceHealth.MinSliceSeeders != 1 || got.SeederCount != 1 {
		t.Fatalf("expected 100%% slice coverage with MinSliceSeeders=1, got %+v (seederCount=%d)", got.SliceHealth, got.SeederCount)
	}

	// v0.1 Full seeder heartbeat (peer-full) -> FullSeeders=1, every slice >= 2!
	store.RecordHeartbeat("peer-full", "eu", []string{pack.InfoHashV2})
	got, _ = store.Get("dataset", "HuggingFaceFW/fineweb-2")
	if got.SliceHealth.FullSeeders != 1 || got.SliceHealth.MinSliceSeeders != 2 || got.SeederCount != 2 {
		t.Fatalf("expected FullSeeders=1 and MinSliceSeeders=2, got %+v", got.SliceHealth)
	}

	// Subset coexistence: eng_Latn subset does not overwrite main fineweb-2 entry!
	subPack, subFiles := buildTestArchive(t, "HuggingFaceFW--fineweb-2--eng_Latn@rev1", map[string]int{
		"data/eng_Latn/000.parquet": 50,
	})
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-2",
		RepoType:       "dataset",
		Revision:       "rev1",
		Subset:         "eng_Latn",
		TotalSizeBytes: subPack.TotalBytes,
		PieceLength:    subPack.PieceLength,
		InfoHashV1:     subPack.InfoHashV1,
		InfoHashV2:     subPack.InfoHashV2,
		MagnetURI:      subPack.MagnetURI,
		Files:          subFiles,
	}, subPack.TorrentBytes)
	if err != nil {
		t.Fatalf("UpsertManifest subset failed: %v", err)
	}
	if _, ok := store.Get("dataset", "HuggingFaceFW/fineweb-2"); !ok {
		t.Fatal("main entry lost after publishing subset")
	}
	subEntry, ok := store.GetSubset("dataset", "HuggingFaceFW/fineweb-2", "eng_Latn")
	if !ok || subEntry.Manifest.Subset != "eng_Latn" {
		t.Fatalf("GetSubset failed: %+v", subEntry)
	}
}
