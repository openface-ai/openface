package torrentpack

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/bencode"
)

func TestMergeTrackersInTorrentPreservesInfoHashes(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "weights.safetensors"), []byte("openface-v029-tracker-test"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := PackDirectory(dir, PackOptions{
		Name:     "test--repo@abc123",
		Trackers: []string{"udp://tracker.opentrackr.org:1337/announce"},
	})
	if err != nil {
		t.Fatalf("PackDirectory: %v", err)
	}

	merged, err := MergeTrackersInTorrent(res.TorrentBytes, DefaultTrackers)
	if err != nil {
		t.Fatalf("MergeTrackersInTorrent: %v", err)
	}

	v1, v2, err := VerifyTorrentInfoHashes(merged)
	if err != nil {
		t.Fatalf("VerifyTorrentInfoHashes: %v", err)
	}
	if !strings.EqualFold(v1, res.InfoHashV1) || !strings.EqualFold(v2, res.InfoHashV2) {
		t.Fatalf("infohash mismatch after merge: got v1=%s v2=%s want v1=%s v2=%s", v1, v2, res.InfoHashV1, res.InfoHashV2)
	}

	decoded, err := bencode.Unmarshal(merged)
	if err != nil {
		t.Fatalf("bencode.Unmarshal: %v", err)
	}
	root := decoded.(map[string]any)
	ann := string(root["announce"].([]byte))
	if ann != DefaultTrackers[0] {
		t.Fatalf("expected primary announce %q, got %q", DefaultTrackers[0], ann)
	}
	al := root["announce-list"].([]any)
	if len(al) < len(DefaultTrackers) {
		t.Fatalf("expected at least %d tracker tiers, got %d", len(DefaultTrackers), len(al))
	}
}
