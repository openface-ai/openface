package crossseed

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/bencode"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// StagePadFiles must create the pad files the torrent itself lists. Under Packing Standard v1.2
// a pad's number counts the pads before it, including pads of files that are not matched
// locally, and skips piece-aligned and 0-byte files; under v1.1 it is the real file's index.
func TestStagePadFilesNamesPadsLikeTheTorrentV1_1AndV1_2(t *testing.T) {
	const pieceLen = int64(262144)
	contents := map[string][]byte{
		"a.bin": bytes.Repeat([]byte("a"), int(pieceLen)), // piece-aligned: no pad
		"b.txt": nil,                                      // 0-byte: no pad
		"c.bin": bytes.Repeat([]byte("c"), 100),           // padded, not matched locally
		"d.bin": bytes.Repeat([]byte("d"), 200),           // padded, matched
	}
	var specs []torrentpack.FileSpec
	var files []manifest.FileEntry
	for _, p := range []string{"a.bin", "b.txt", "c.bin", "d.bin"} {
		data := contents[p]
		specs = append(specs, torrentpack.FileSpec{
			RelPath: p,
			Size:    int64(len(data)),
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
		})
		files = append(files, manifest.FileEntry{Path: p, SizeBytes: int64(len(data))})
	}
	matched := []MatchedFile{{ManifestPath: "d.bin", SizeBytes: 200}}

	for _, tc := range []struct {
		profile string
		wantPad string
	}{
		{torrentpack.PackProfileV1_2, "2-261944"},
		{torrentpack.PackProfileV1_1, "4-261944"},
	} {
		t.Run(tc.profile, func(t *testing.T) {
			res, err := torrentpack.PackStream(specs, torrentpack.PackOptions{Name: "org--pads@0123456789ab", Profile: tc.profile})
			if err != nil {
				t.Fatalf("PackStream failed: %v", err)
			}
			if res.PieceLength != pieceLen {
				t.Fatalf("piece length got=%d want=%d", res.PieceLength, pieceLen)
			}
			if last := lastPadName(t, res.TorrentBytes); last != tc.wantPad {
				t.Fatalf("torrent's pad after d.bin got=%q want=%q", last, tc.wantPad)
			}

			linkRoot := t.TempDir()
			if err := StagePadFiles(linkRoot, manifest.Manifest{
				PackingVersion: tc.profile,
				PieceLength:    pieceLen,
				Files:          files,
			}, matched); err != nil {
				t.Fatalf("StagePadFiles failed: %v", err)
			}
			entries, err := os.ReadDir(filepath.Join(linkRoot, ".pad"))
			if err != nil {
				t.Fatalf("ReadDir .pad failed: %v", err)
			}
			if len(entries) != 1 || entries[0].Name() != tc.wantPad {
				var got []string
				for _, e := range entries {
					got = append(got, e.Name())
				}
				t.Fatalf("staged pads got=%v want=[%s]", got, tc.wantPad)
			}
		})
	}
}

func lastPadName(t *testing.T, torrentBytes []byte) string {
	t.Helper()
	decoded, err := bencode.Unmarshal(torrentBytes)
	if err != nil {
		t.Fatalf("bencode.Unmarshal failed: %v", err)
	}
	info := decoded.(map[string]any)["info"].(map[string]any)
	last := ""
	for _, raw := range info["files"].([]any) {
		m := raw.(map[string]any)
		if attr, ok := m["attr"].([]byte); ok && string(attr) == "p" {
			last = string(m["path"].([]any)[1].([]byte))
		}
	}
	return last
}
