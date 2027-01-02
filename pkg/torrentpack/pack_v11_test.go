package torrentpack

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
)

func TestPackingStandardV1_1GoldenConformanceVector(t *testing.T) {
	fileAB := bytes.Repeat([]byte("x"), 16385)
	fileATxt := []byte("hello")

	// Intentionally pass out-of-order specs to prove per-component UTF-8 sort ("a/b" before "a.txt").
	specs := []FileSpec{
		{
			RelPath: "a.txt",
			Size:    int64(len(fileATxt)),
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(fileATxt)), nil },
		},
		{
			RelPath: "a/b",
			Size:    int64(len(fileAB)),
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(fileAB)), nil },
		},
	}

	for _, conc := range []int{1, 4} {
		res, err := PackStream(specs, PackOptions{
			Name:        "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0",
			Profile:     PackProfileV1_1,
			Concurrency: conc,
			CreatedAt:   time.Unix(1700000000, 0).UTC(),
		})
		if err != nil {
			t.Fatalf("PackStream(conc=%d) failed: %v", conc, err)
		}

		infoRaw, err := bencode.ExtractInfoRaw(res.TorrentBytes)
		if err != nil {
			t.Fatalf("ExtractInfoRaw failed: %v", err)
		}
		if len(infoRaw) != 477 {
			t.Fatalf("conc=%d: info dict length got=%d want=477", conc, len(infoRaw))
		}
		if res.PieceLength != 262144 {
			t.Fatalf("conc=%d: piece length got=%d want=262144", conc, res.PieceLength)
		}
		const wantV1 = "74315edc8eadb7c1473b4d10134190175f932a36"
		const wantV2 = "d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815"
		if res.InfoHashV1 != wantV1 {
			t.Fatalf("conc=%d: InfoHashV1 got=%s want=%s", conc, res.InfoHashV1, wantV1)
		}
		if res.InfoHashV2 != wantV2 {
			t.Fatalf("conc=%d: InfoHashV2 got=%s want=%s", conc, res.InfoHashV2, wantV2)
		}

		// Inspect decoded v1 info.files to verify indexed BEP-47 .pad/<n>-<len> entries on BOTH files.
		decoded, err := bencode.Unmarshal(res.TorrentBytes)
		if err != nil {
			t.Fatalf("bencode.Unmarshal failed: %v", err)
		}
		info := decoded.(map[string]any)["info"].(map[string]any)
		v1Files := info["files"].([]any)
		if len(v1Files) != 4 {
			t.Fatalf("expected 4 v1 file entries (2 real + 2 indexed pads), got %d", len(v1Files))
		}
		assertPadEntry(t, v1Files[1], "1-245759", 245759)
		assertPadEntry(t, v1Files[3], "2-262139", 262139)
	}
}

func assertPadEntry(t *testing.T, raw any, wantName string, wantLen int64) {
	t.Helper()
	m := raw.(map[string]any)
	if attr, ok := m["attr"].([]byte); !ok || string(attr) != "p" {
		t.Fatalf("expected attr='p', got %#v", m["attr"])
	}
	if length, ok := m["length"].(int64); !ok || length != wantLen {
		t.Fatalf("expected pad length=%d, got %#v", wantLen, m["length"])
	}
	pathList := m["path"].([]any)
	if len(pathList) != 2 || string(pathList[0].([]byte)) != ".pad" || string(pathList[1].([]byte)) != wantName {
		t.Fatalf("expected pad path [.pad %s], got %#v", wantName, pathList)
	}
}

func TestPackingStandardV1_1SingleFileNoPad(t *testing.T) {
	payload := []byte("single-file-unaligned-payload")
	res, err := PackStream([]FileSpec{
		{
			RelPath: "model-Q4_K_M.gguf",
			Size:    int64(len(payload)),
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(payload)), nil },
		},
	}, PackOptions{
		Name:      "bartowski--single-gguf@123456789abc",
		Profile:   PackProfileV1_1,
		CreatedAt: time.Unix(1700000000, 0).UTC(),
	})
	if err != nil {
		t.Fatalf("PackStream single-file v1.1 failed: %v", err)
	}

	decoded, err := bencode.Unmarshal(res.TorrentBytes)
	if err != nil {
		t.Fatalf("bencode.Unmarshal failed: %v", err)
	}
	info := decoded.(map[string]any)["info"].(map[string]any)
	v1Files := info["files"].([]any)
	if len(v1Files) != 1 {
		t.Fatalf("single-file v1.1 torrent must emit 0 pad entries (got %d info.files entries)", len(v1Files))
	}

	// Final (and only) v1 piece SHA-1 MUST NOT be zero-padded!
	wantSHA1 := sha1.Sum(payload)
	gotPieces := info["pieces"].([]byte)
	if !bytes.Equal(gotPieces, wantSHA1[:]) {
		t.Fatalf("single-file v1.1 pieces hash mismatch: got=%s want=%s (must not zero-pad)",
			hex.EncodeToString(gotPieces), hex.EncodeToString(wantSHA1[:]))
	}
}

func TestPackingStandardV1_1ZeroByteFilesPreserveRealFileIndex(t *testing.T) {
	mid := []byte("middle-non-empty")
	specs := []FileSpec{
		{
			RelPath: "00-empty-leading.txt",
			Size:    0,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(nil)), nil },
		},
		{
			RelPath: "01-weights.bin",
			Size:    int64(len(mid)),
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(mid)), nil },
		},
		{
			RelPath: "99-empty-trailing.txt",
			Size:    0,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(nil)), nil },
		},
	}

	res, err := PackStream(specs, PackOptions{
		Name:    "org--empty-v11@abcdef012345",
		Profile: PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream failed: %v", err)
	}

	decoded, err := bencode.Unmarshal(res.TorrentBytes)
	if err != nil {
		t.Fatalf("bencode.Unmarshal failed: %v", err)
	}
	info := decoded.(map[string]any)["info"].(map[string]any)
	v1Files := info["files"].([]any)
	// 3 real files + 1 pad entry (only 01-weights.bin is non-empty; its 1-based real-file index is 2!).
	if len(v1Files) != 4 {
		t.Fatalf("expected 4 v1 file entries, got %d", len(v1Files))
	}
	wantPad := int64(262144 - len(mid))
	assertPadEntry(t, v1Files[2], "2-262128", wantPad)

	// Zero-byte files omit pieces_root.
	if res.Files[0].PiecesRootHex != "" || res.Files[2].PiecesRootHex != "" {
		t.Fatalf("expected zero-byte files to omit pieces_root, got %+v", res.Files)
	}

	// Non-empty middle file's v1 SHA-1 IS zero-padded to pieceLen because len(sorted) > 1.
	h := sha1.New()
	_, _ = h.Write(mid)
	_, _ = h.Write(make([]byte, wantPad))
	wantPieces := h.Sum(nil)
	if got := info["pieces"].([]byte); !bytes.Equal(got, wantPieces) {
		t.Fatalf("expected zero-padded v1 SHA-1 for multi-file v1.1, got=%x want=%x", got, wantPieces)
	}
}

func TestCanonicalPieceLengthV1_1AllBoundaries(t *testing.T) {
	const (
		KiB = 1024
		MiB = 1024 * KiB
	)
	cases := []struct {
		totalBytes int64
		want       int64
	}{
		{0, 256 * KiB},
		{1, 256 * KiB},
		{524_288_000, 256 * KiB},
		{524_288_001, 512 * KiB},
		{1_048_576_000, 512 * KiB},
		{1_048_576_001, 1 * MiB},
		{2_097_152_000, 1 * MiB},
		{2_097_152_001, 2 * MiB},
		{4_194_304_000, 2 * MiB},
		{4_194_304_001, 4 * MiB},
		{8_388_608_000, 4 * MiB},
		{8_388_608_001, 8 * MiB},
		{16_777_216_000, 8 * MiB},
		{16_777_216_001, 16 * MiB},
		{33_554_432_000, 16 * MiB},
		{33_554_432_001, 32 * MiB},
		{67_108_864_000, 32 * MiB},
		{67_108_864_001, 64 * MiB},
		{3_825_205_248_000, 64 * MiB},
		{3_825_205_248_001, 128 * MiB},
		{7_650_410_496_000, 128 * MiB},
		{7_650_410_496_001, 256 * MiB},
		{100_000_000_000_000, 256 * MiB}, // 100 TB
	}

	for _, tc := range cases {
		if got := CanonicalPieceLengthV1_1(tc.totalBytes); got != tc.want {
			t.Errorf("CanonicalPieceLengthV1_1(%d) = %d, want %d", tc.totalBytes, got, tc.want)
		}
		if got := CanonicalPieceLengthForProfile(PackProfileV1_1, tc.totalBytes); got != tc.want {
			t.Errorf("CanonicalPieceLengthForProfile(1.1, %d) = %d, want %d", tc.totalBytes, got, tc.want)
		}
	}

	// Verify v1.0 legacy curve remains completely untouched (e.g. 100 GB -> 16 MiB in v1.0, 64 MiB in v1.1).
	if got := CanonicalPieceLengthForProfile("", 100_000_000_000); got != 16*MiB {
		t.Fatalf("legacy v1.0 100GB piece length changed: got=%d want=%d", got, 16*MiB)
	}
	if got := CanonicalPieceLengthForProfile(PackProfileV1, 100_000_000_000); got != 16*MiB {
		t.Fatalf("v1.0 100GB piece length changed: got=%d want=%d", got, 16*MiB)
	}
	if got := CanonicalPieceLengthForProfile(PackProfileV1_1, 100_000_000_000); got != 64*MiB {
		t.Fatalf("v1.1 100GB piece length got=%d want=%d", got, 64*MiB)
	}
}

func TestNormalizePackProfile(t *testing.T) {
	valid := map[string]string{
		"":       PackProfileV1,
		"1":      PackProfileV1,
		"1.0":    PackProfileV1,
		"v1":     PackProfileV1,
		"V1.0":   PackProfileV1,
		" 1.0 ":  PackProfileV1,
		"1.1":    PackProfileV1_1,
		"v1.1":   PackProfileV1_1,
		" V1.1 ": PackProfileV1_1,
		"1.2":    PackProfileV1_2,
		"v1.2":   PackProfileV1_2,
		" V1.2 ": PackProfileV1_2,
	}
	for in, want := range valid {
		got, err := NormalizePackProfile(in)
		if err != nil || got != want {
			t.Errorf("NormalizePackProfile(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}
	for _, bad := range []string{"0.9", "1.3", "2", "2.0", "latest", "v2"} {
		if got, err := NormalizePackProfile(bad); err == nil {
			t.Errorf("expected NormalizePackProfile(%q) to fail, got %q", bad, got)
		}
	}
}

func TestShouldExcludePathV1_1AndCollectDirectory(t *testing.T) {
	excluded := []string{
		".git",
		".git/HEAD",
		".gitattributes",
		".gitignore",
		".DS_Store",
		".pad/1-245759",
		".huggingface/download/model.safetensors.metadata",
		".no_exist/abc/config.json",
		"sub/.hidden",
		"sub/.env/secret",
		"__pycache__",
		"__pycache__/mod.cpython-312.pyc",
		"pkg/__pycache__/helper.pyc",
		"id_rsa",
		"id_rsa.pub",
		"keys/id_rsa",
		"keys/id_rsa_backup",
		"certs/server.pem",
		"tls/private.key",
		"model.safetensors.incomplete",
		"weights.lock",
		"shard.part",
		"Thumbs.db",
		"sub/Thumbs.db",
		"temp.tmp",
		"blob.metadata",
		"archive.openface.torrent",
		"openface.manifest.v1.json",
	}
	for _, p := range excluded {
		if !ShouldExcludePathV1_1(p) {
			t.Errorf("ShouldExcludePathV1_1(%q) = false, want true", p)
		}
	}

	included := []string{
		"README.md",
		"config.json",
		"model-00001-of-00002.safetensors",
		"20231101.be/train-00000.parquet",
		"a/b",
		"a.txt",
		"notes/my_id_rsa_guide.txt",
		"keys/cert.pem.txt",
		"data/part-00001.parquet",
		"foo.lock.json",
		"weights.PEM", // case-sensitive POSIX suffix
		"custom_model.py",
	}
	for _, p := range included {
		if ShouldExcludePathV1_1(p) {
			t.Errorf("ShouldExcludePathV1_1(%q) = true, want false", p)
		}
	}

	// Verify CollectDirectoryFilesWithProfile distinguishes v1.0 (.gitattributes included) vs v1.1 (excluded).
	dir := t.TempDir()
	tree := map[string]string{
		"README.md":                     "# model\n",
		".gitattributes":                "*.safetensors filter=lfs\n",
		"__pycache__/mod.pyc":           "bytecode",
		"keys/id_rsa":                   "private-key",
		"certs/ca.pem":                  "pem-data",
		"weights/model.safetensors":     "weights-bytes",
		"sub/.env":                      "SECRET=1",
		"sub/config.json":               `{"ok":true}`,
		"scratch/shard.part":            "partial",
		"scratch/model.bin.incomplete":  "incomplete",
	}
	for rel, body := range tree {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	specsV11, err := CollectDirectoryFilesWithProfile(dir, PackProfileV1_1)
	if err != nil {
		t.Fatalf("CollectDirectoryFilesWithProfile(1.1) failed: %v", err)
	}
	wantV11 := []string{"README.md", "sub/config.json", "weights/model.safetensors"}
	if len(specsV11) != len(wantV11) {
		t.Fatalf("v1.1 collected %d files (%+v), want %v", len(specsV11), specsV11, wantV11)
	}
	for i, w := range wantV11 {
		if specsV11[i].RelPath != w {
			t.Fatalf("v1.1 file[%d] = %q, want %q", i, specsV11[i].RelPath, w)
		}
	}

	// Legacy v1.0 still keeps .gitattributes for backward compatibility with existing swarms.
	specsV10, err := CollectDirectoryFilesWithProfile(dir, PackProfileV1)
	if err != nil {
		t.Fatalf("CollectDirectoryFilesWithProfile(1.0) failed: %v", err)
	}
	foundGitAttr := false
	for _, s := range specsV10 {
		if s.RelPath == ".gitattributes" {
			foundGitAttr = true
		}
	}
	if !foundGitAttr {
		t.Fatal("expected legacy v1.0 CollectDirectoryFilesWithProfile to retain .gitattributes")
	}

	// Verify HashCache never collides between v1.0 and v1.1 on the same directory.
	cache, err := NewDirHashCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dirClean := t.TempDir()
	_ = os.WriteFile(filepath.Join(dirClean, "a.bin"), bytes.Repeat([]byte("A"), 5000), 0o644)
	_ = os.WriteFile(filepath.Join(dirClean, "z.bin"), bytes.Repeat([]byte("Z"), 7000), 0o644)

	v10NoCache, err := PackDirectory(dirClean, PackOptions{Name: "org--cache@rev1", Profile: PackProfileV1})
	if err != nil {
		t.Fatal(err)
	}
	v11NoCache, err := PackDirectory(dirClean, PackOptions{Name: "org--cache@rev1", Profile: PackProfileV1_1})
	if err != nil {
		t.Fatal(err)
	}
	if v10NoCache.InfoHashV2 == v11NoCache.InfoHashV2 {
		t.Fatal("expected v1.0 and v1.1 multi-file infohashes to differ")
	}

	v10Cached, err := PackDirectory(dirClean, PackOptions{Name: "org--cache@rev1", Profile: PackProfileV1, HashCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	v11Cached, err := PackDirectory(dirClean, PackOptions{Name: "org--cache@rev1", Profile: PackProfileV1_1, HashCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	if v10Cached.InfoHashV1 != v10NoCache.InfoHashV1 || v10Cached.InfoHashV2 != v10NoCache.InfoHashV2 {
		t.Fatal("v1.0 cached infohash mismatch")
	}
	if v11Cached.InfoHashV1 != v11NoCache.InfoHashV1 || v11Cached.InfoHashV2 != v11NoCache.InfoHashV2 {
		t.Fatal("v1.1 cached infohash mismatch (cache collision with v1.0)")
	}
}

func TestCanonicalRepoNameOrgAndBare(t *testing.T) {
	if got := CanonicalRepoName("unsloth/Qwen4-35B-A3B-GGUF", "3ef64303abd01234567890abcdef"); got != "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0" {
		t.Fatalf("org/repo canonical name got=%q", got)
	}
	if got := CanonicalRepoName("gpt2", "abcdef1234567890"); got != "gpt2@abcdef123456" {
		t.Fatalf("bare model canonical name got=%q", got)
	}
	if got := CanonicalSubsetName("HuggingFaceFW/fineweb-2", "eng_Latn", "0123456789abcdef"); got != "HuggingFaceFW--fineweb-2--eng_Latn@0123456789ab" {
		t.Fatalf("subset canonical name got=%q", got)
	}
}
