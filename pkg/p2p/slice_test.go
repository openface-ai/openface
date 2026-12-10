package p2p

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestSeedArchiveSliceAppliesExactFilePriorities(t *testing.T) {
	// Create a canonical BEP-47/BEP-52 multi-file hybrid torrent with 3 files.
	files := []torrentpack.FileSpec{
		{
			RelPath: "data/000.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("A"), 32*1024))), nil },
		},
		{
			RelPath: "data/001.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("B"), 32*1024))), nil },
		},
		{
			RelPath: "data/002.parquet",
			Size:    32 * 1024,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("C"), 32*1024))), nil },
		},
	}
	res, err := torrentpack.PackStream(files, torrentpack.PackOptions{
		Name:        "org--dataset@abc123",
		PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("PackStream failed: %v", err)
	}

	dir := t.TempDir()
	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = dir
	tc.DefaultStorage = storage.NewFile(dir)
	tc.NoDHT = true
	tc.DisableTCP = true
	tc.DisableUTP = true
	tc.NoDefaultPortForwarding = true
	cl, err := torrent.NewClient(tc)
	if err != nil {
		t.Fatalf("torrent.NewClient failed: %v", err)
	}
	eng := &Engine{client: cl, dataDir: dir}
	defer eng.Close()

	// Select ONLY data/001.parquet (middle slice!).
	allowed := map[string]bool{"data/001.parquet": true}
	tor, err := eng.SeedArchiveSlice(res.TorrentBytes, "", allowed)
	if err != nil {
		t.Fatalf("SeedArchiveSlice failed: %v", err)
	}

	select {
	case <-tor.GotInfo():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for torrent info")
	}
	// Apply synchronously as well to assert exact deterministic per-file piece priority state.
	selected := applySlicePriorities(tor, allowed)
	if selected != 1 {
		t.Fatalf("expected exactly 1 selected file, got %d", selected)
	}

	for _, f := range tor.Files() {
		rel := normalizeTorrentRelPath(tor.Name(), f.DisplayPath())
		prio := f.Priority()
		if rel == "data/001.parquet" {
			if prio != torrent.PiecePriorityNormal {
				t.Fatalf("assigned slice file %s priority=%v want Normal", rel, prio)
			}
		} else {
			if prio != torrent.PiecePriorityNone {
				t.Fatalf("unassigned/pad file %s priority=%v want None", rel, prio)
			}
		}
	}
}
