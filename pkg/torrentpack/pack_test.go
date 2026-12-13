package torrentpack

import (
	"bytes"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
)

// naiveBEP52Reference computes the exact BEP-52 pieces root and piece layer using a full
// in-memory leaf array so we can prove our O(numPieces) streaming MerkleBuilder matches bit-for-bit.
func naiveBEP52Reference(data []byte, pieceLen int64) ([]byte, []byte) {
	if len(data) == 0 {
		return nil, nil
	}
	blocksPerPiece := int(pieceLen / BlockSize)
	numBlocks := (len(data) + BlockSize - 1) / BlockSize
	leaves := make([][32]byte, numBlocks)
	for i := 0; i < numBlocks; i++ {
		start := i * BlockSize
		end := start + BlockSize
		if end > len(data) {
			end = len(data)
		}
		leaves[i] = sha256.Sum256(data[start:end])
	}

	if int64(len(data)) <= pieceLen {
		root := foldBalanced(leaves, zeroHash)
		return root[:], nil
	}

	numPieces := (len(data) + int(pieceLen) - 1) / int(pieceLen)
	totalLeaves := nextPow2(numPieces) * blocksPerPiece
	full := make([][32]byte, totalLeaves)
	copy(full, leaves)

	// Fold up to piece layer first to capture exact piece layer hashes.
	layer := full
	for stride := 1; stride < blocksPerPiece; stride <<= 1 {
		next := make([][32]byte, len(layer)/2)
		for i := 0; i < len(layer); i += 2 {
			next[i/2] = hashPair(layer[i], layer[i+1])
		}
		layer = next
	}
	pieceLayer := make([]byte, numPieces*32)
	for i := 0; i < numPieces; i++ {
		copy(pieceLayer[i*32:(i+1)*32], layer[i][:])
	}

	// Continue folding to root.
	for len(layer) > 1 {
		next := make([][32]byte, len(layer)/2)
		for i := 0; i < len(layer); i += 2 {
			next[i/2] = hashPair(layer[i], layer[i+1])
		}
		layer = next
	}
	root := layer[0]
	return root[:], pieceLayer
}

func TestStreamingMerkleMatchesNaiveBEP52(t *testing.T) {
	pieceLen := int64(64 * 1024) // 4 blocks per piece
	sizes := []int{
		0,
		1,
		16383,
		16384,
		16385,
		65535,
		65536,
		65537,
		65536*2 + 12345,
		65536*3 + 1,
		65536 * 5,
		65536*5 + 9999,
	}

	for _, sz := range sizes {
		data := make([]byte, sz)
		for i := range data {
			data[i] = byte((i*31 + 17) & 0xff)
		}
		wantRoot, wantLayer := naiveBEP52Reference(data, pieceLen)

		mb := NewMerkleBuilder(pieceLen)
		// Feed in irregular chunk sizes to stress-test buffering.
		pos := 0
		chunkSizes := []int{7, 4099, 16384, 50000, 13}
		ci := 0
		for pos < len(data) {
			n := chunkSizes[ci%len(chunkSizes)]
			ci++
			if pos+n > len(data) {
				n = len(data) - pos
			}
			_, _ = mb.Write(data[pos : pos+n])
			pos += n
		}
		gotRoot, gotLayer := mb.Finalize()

		if !bytes.Equal(gotRoot, wantRoot) {
			t.Fatalf("size=%d pieces root mismatch:\n got: %x\nwant: %x", sz, gotRoot, wantRoot)
		}
		if !bytes.Equal(gotLayer, wantLayer) {
			t.Fatalf("size=%d piece layer mismatch:\n got len=%d\nwant len=%d", sz, len(gotLayer), len(wantLayer))
		}
	}
}

func TestCanonicalPackingDeterminismAcrossIndependentNodes(t *testing.T) {
	// Simulate two completely independent machines with the same model files,
	// different timestamps, different trackers, and different WebSeeds.
	// Per OpenFace Spec v1, both MUST derive the exact same infohash_v1 and infohash_v2.
	dirA := t.TempDir()
	dirB := t.TempDir()

	files := map[string][]byte{
		"config.json":                   []byte(`{"model_type":"llama","vocab_size":32000}`),
		"tokenizer/tokenizer.json":      bytes.Repeat([]byte("tok"), 30000),
		"model-00001-of-00001.safetensors": bytes.Repeat([]byte{0x42, 0x13, 0x37, 0x99}, 100000),
		"empty.txt":                     {},
	}

	for rel, content := range files {
		for _, root := range []string{dirA, dirB} {
			full := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, content, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Add excluded noise files to dirB only (must be ignored by canonical packer).
	_ = os.WriteFile(filepath.Join(dirB, ".DS_Store"), []byte("mac-junk"), 0o644)
	_ = os.MkdirAll(filepath.Join(dirB, ".git"), 0o755)
	_ = os.WriteFile(filepath.Join(dirB, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644)

	name := CanonicalRepoName("Qwen/Qwen2.5-7B-Instruct", "a09a35458c702b33eeacc393d103063234e8bc28")

	resA, err := PackDirectory(dirA, PackOptions{
		Name:      name,
		Trackers:  []string{"udp://trackerA.example:1337/announce"},
		WebSeeds:  []string{"https://huggingface.co/Qwen/Qwen2.5-7B-Instruct/resolve/a09a35458c70/"},
		CreatedAt: time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("PackDirectory A failed: %v", err)
	}

	resB, err := PackDirectory(dirB, PackOptions{
		Name:      name,
		Trackers:  []string{"udp://trackerB.example:6969/announce"},
		WebSeeds:  []string{"https://mirror.university.edu/openface/"},
		CreatedAt: time.Unix(1800000000, 0),
	})
	if err != nil {
		t.Fatalf("PackDirectory B failed: %v", err)
	}

	if resA.InfoHashV2 != resB.InfoHashV2 {
		t.Fatalf("InfoHashV2 not deterministic: A=%s B=%s", resA.InfoHashV2, resB.InfoHashV2)
	}
	if resA.InfoHashV1 != resB.InfoHashV1 {
		t.Fatalf("InfoHashV1 not deterministic: A=%s B=%s", resA.InfoHashV1, resB.InfoHashV1)
	}

	// Verify round-trip extraction from raw .torrent bytes.
	v1, v2, err := VerifyTorrentInfoHashes(resA.TorrentBytes)
	if err != nil {
		t.Fatalf("VerifyTorrentInfoHashes failed: %v", err)
	}
	if v1 != resA.InfoHashV1 || v2 != resA.InfoHashV2 {
		t.Fatalf("extracted infohashes mismatch: got (%s, %s), want (%s, %s)", v1, v2, resA.InfoHashV1, resA.InfoHashV2)
	}
}

// TestHybridV1FileOrderMatchesFileTree is a regression test for hybrid
// torrents being rejected when one directory name is a prefix of another
// (e.g. "20231101.be" vs "20231101.be-x-old"): sorting the v1 "files" list by
// joined path string puts the "-x-old" directory first ('-' < '/'), but the
// v2 file tree orders by path component, and BEP-52 requires both to agree.
func TestHybridV1FileOrderMatchesFileTree(t *testing.T) {
	spec := func(rel string, size int) FileSpec {
		data := bytes.Repeat([]byte{byte(len(rel))}, size)
		return FileSpec{
			RelPath: rel,
			Size:    int64(size),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			},
		}
	}
	// Deliberately not in canonical order.
	res, err := PackStream([]FileSpec{
		spec("20231101.be-x-old/weights.bin", 100),
		spec("20231101.be/sub-old/a.bin", 10),
		spec("20231101.be/sub/b.bin", 20),
		spec("20231101.be/weights.bin", 50),
	}, PackOptions{Name: "prefix-dirs", PieceLength: BlockSize})
	if err != nil {
		t.Fatalf("PackStream: %v", err)
	}

	wantOrder := []string{
		"20231101.be/sub/b.bin",
		"20231101.be/sub-old/a.bin",
		"20231101.be/weights.bin",
		"20231101.be-x-old/weights.bin",
	}
	if len(res.Files) != len(wantOrder) {
		t.Fatalf("packed %d files, want %d", len(res.Files), len(wantOrder))
	}
	for i, want := range wantOrder {
		if res.Files[i].Path != want {
			t.Fatalf("packed file %d = %q, want %q (full order %v)", i, res.Files[i].Path, want, res.Files)
		}
	}

	decoded, err := bencode.Unmarshal(res.TorrentBytes)
	if err != nil {
		t.Fatalf("bencode.Unmarshal: %v", err)
	}
	info := decoded.(map[string]any)["info"].(map[string]any)

	// v1 "files": each non-empty file except the last is followed by its
	// BEP-47 padding file aligning the next file to a piece boundary.
	var v1Order []string
	files := info["files"].([]any)
	for i, entry := range files {
		f := entry.(map[string]any)
		var parts []string
		for _, p := range f["path"].([]any) {
			parts = append(parts, string(p.([]byte)))
		}
		joined := strings.Join(parts, "/")
		if attr, ok := f["attr"]; ok && string(attr.([]byte)) == "p" {
			prev := files[i-1].(map[string]any)
			if got, want := prev["length"].(int64)+f["length"].(int64), int64(BlockSize); got != want {
				t.Fatalf("pad after %v: file+pad = %d, want piece length %d", prev["path"], got, want)
			}
			continue
		}
		v1Order = append(v1Order, joined)
	}
	if strings.Join(v1Order, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("v1 files order = %v, want %v", v1Order, wantOrder)
	}
	// 4 files, each padded to exactly one piece except the last (unpadded,
	// still one partial piece): 4 SHA-1 piece hashes.
	if pieces := info["pieces"].([]byte); len(pieces) != 4*20 {
		t.Fatalf("v1 pieces length = %d, want %d", len(pieces), 4*20)
	}

	// The v2 file tree, traversed depth-first with sorted keys, must yield
	// the same order as the v1 list.
	var treeOrder []string
	var walk func(node map[string]any, prefix string)
	walk = func(node map[string]any, prefix string) {
		keys := make([]string, 0, len(node))
		for k := range node {
			if k != "" {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			child := node[k].(map[string]any)
			path := k
			if prefix != "" {
				path = prefix + "/" + k
			}
			if _, isFile := child[""]; isFile {
				treeOrder = append(treeOrder, path)
			} else {
				walk(child, path)
			}
		}
	}
	walk(info["file tree"].(map[string]any), "")
	if strings.Join(treeOrder, ",") != strings.Join(v1Order, ",") {
		t.Fatalf("file tree order %v != v1 files order %v", treeOrder, v1Order)
	}
}

func TestCompareRelPathComponentWise(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"x/a", "x-y/b", -1}, // joined-string order would give +1 ('-' < '/')
		{"x-y/b", "x/a", 1},
		{"a/b/c", "a/b-c/d", -1},
		{"a/b", "a/b", 0},
		{"a", "a/b", -1},
		{"a/b", "a", 1},
		{"config.json", "tokenizer/tokenizer.json", -1},
	}
	for _, tc := range cases {
		if got := compareRelPath(tc.a, tc.b); got != tc.want {
			t.Errorf("compareRelPath(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}
