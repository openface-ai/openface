package torrentpack

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/bencode"
)

// Packing Standard v1.2 (pirateface/pirateface_cli docs/PACKING_SPEC.md section 5) names pads
// .pad/<n>-<len> with n = the 1-based count of pad entries emitted so far. v1.1 numbers them by
// the 1-based index of the real file, so the two differ once a 0-byte or piece-aligned file comes
// before a padded one.

func bytesSpec(path string, data []byte) FileSpec {
	return FileSpec{
		RelPath: path,
		Size:    int64(len(data)),
		Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil },
	}
}

func padNames(t *testing.T, torrentBytes []byte) []string {
	t.Helper()
	decoded, err := bencode.Unmarshal(torrentBytes)
	if err != nil {
		t.Fatalf("bencode.Unmarshal failed: %v", err)
	}
	info := decoded.(map[string]any)["info"].(map[string]any)
	var names []string
	for _, raw := range info["files"].([]any) {
		m := raw.(map[string]any)
		if attr, ok := m["attr"].([]byte); ok && string(attr) == "p" {
			p := m["path"].([]any)
			names = append(names, string(p[0].([]byte))+"/"+string(p[1].([]byte)))
		}
	}
	return names
}

// The "Pad counter" vector of PACKING_SPEC.md section 6: a piece-aligned file and a 0-byte file
// come before the only file that needs a pad.
func TestPackingStandardV1_2PadCounterSpecVector(t *testing.T) {
	specs := []FileSpec{
		bytesSpec("c.txt", []byte("hello")),
		bytesSpec("a.bin", bytes.Repeat([]byte("x"), 262144)),
		bytesSpec("b.txt", nil),
	}
	for _, conc := range []int{1, 4} {
		res, err := PackStream(specs, PackOptions{
			Name:        "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0",
			Profile:     PackProfileV1_2,
			Concurrency: conc,
		})
		if err != nil {
			t.Fatalf("PackStream(conc=%d) failed: %v", conc, err)
		}
		infoRaw, err := bencode.ExtractInfoRaw(res.TorrentBytes)
		if err != nil {
			t.Fatalf("ExtractInfoRaw failed: %v", err)
		}
		if len(infoRaw) != 480 {
			t.Fatalf("conc=%d: info dict length got=%d want=480", conc, len(infoRaw))
		}
		if got := padNames(t, res.TorrentBytes); len(got) != 1 || got[0] != ".pad/1-262139" {
			t.Fatalf("conc=%d: pads got=%v want=[.pad/1-262139]", conc, got)
		}
		const wantV1 = "bfcf7fc58a7ca0990bb5dc9c6df7385d97604158"
		const wantV2 = "bd44994903a99ee8b5dbbe2b28eb005279ddac7ecbed4d83da00325ff6da2531"
		if res.InfoHashV1 != wantV1 || res.InfoHashV2 != wantV2 {
			t.Fatalf("conc=%d: infohashes got=%s/%s want=%s/%s", conc, res.InfoHashV1, res.InfoHashV2, wantV1, wantV2)
		}
	}

	// v1.1 stays frozen: the same files keep the real-file index (3) and a different torrent.
	v11, err := PackStream(specs, PackOptions{Name: "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0", Profile: PackProfileV1_1})
	if err != nil {
		t.Fatalf("PackStream v1.1 failed: %v", err)
	}
	if got := padNames(t, v11.TorrentBytes); len(got) != 1 || got[0] != ".pad/3-262139" {
		t.Fatalf("v1.1 pads got=%v want=[.pad/3-262139]", got)
	}
	if v11.InfoHashV2 == "bd44994903a99ee8b5dbbe2b28eb005279ddac7ecbed4d83da00325ff6da2531" {
		t.Fatal("v1.1 must keep numbering pads by real-file index")
	}
}

// digestContent builds the "digest" file content of pirateface_cli tests/packing/v1.2.json:
// SHA-256(path + "\n" + n) for n = 0, 1, 2, ..., joined and cut to size.
func digestContent(path string, size int) []byte {
	var buf bytes.Buffer
	for n := 0; buf.Len() < size; n++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d", path, n)))
		buf.Write(sum[:])
	}
	return buf.Bytes()[:size]
}

// The two cases of pirateface_cli tests/packing/v1.2.json that fail when pads are numbered by
// real-file position (expected infohashes copied from that frozen file).
func TestPackingStandardV1_2MatchesPirateFaceV1_2Cases(t *testing.T) {
	type file struct {
		path string
		size int
	}
	cases := []struct {
		id       string
		files    []file
		wantPads []string
		wantV1   string
		wantV2   string
	}{
		{
			id: "empty-files",
			files: []file{
				{"a-empty.txt", 0}, {"b.bin", 5000}, {"c-empty.txt", 0},
				{"sub/__init__.py", 0}, {"z.bin", 262144}, {"zz-empty", 0},
			},
			wantPads: []string{".pad/1-257144"},
			wantV1:   "98f4cde1325b59a51818c03c6aecbebd159b9414",
			wantV2:   "ae8df2975c4737d6ab8d467fb75f489fac8a696107d0131ae89f1381b149715f",
		},
		{
			id: "sizes-and-padding",
			files: []file{
				{"01.bin", 16383}, {"02.bin", 16384}, {"03.bin", 16385}, {"04.bin", 32768},
				{"05.bin", 49153}, {"06.bin", 262143}, {"07.bin", 262144}, {"08.bin", 262145},
				{"09.bin", 524288}, {"10.bin", 540672}, {"11.bin", 16384}, {"12.bin", 1},
			},
			wantPads: []string{
				".pad/1-245761", ".pad/2-245760", ".pad/3-245759", ".pad/4-229376", ".pad/5-212991",
				".pad/6-1", ".pad/7-262143", ".pad/8-245760", ".pad/9-245760", ".pad/10-262143",
			},
			wantV1: "eb923a4dca86eb9619de1595dcc9cbb39bd6da33",
			wantV2: "19f9f961c061f007be8c913dc64ca3fec30e3cd334b42344b6e411cab104e662",
		},
	}
	for _, tc := range cases {
		t.Run(tc.id, func(t *testing.T) {
			var specs []FileSpec
			for _, f := range tc.files {
				specs = append(specs, bytesSpec(f.path, digestContent(f.path, f.size)))
			}
			res, err := PackStream(specs, PackOptions{
				Name:    CanonicalRepoName("acme/model", "0123456789abcdef0123456789abcdef01234567"),
				Profile: PackProfileV1_2,
			})
			if err != nil {
				t.Fatalf("PackStream failed: %v", err)
			}
			if got := padNames(t, res.TorrentBytes); strings.Join(got, " ") != strings.Join(tc.wantPads, " ") {
				t.Fatalf("pads got=%v want=%v", got, tc.wantPads)
			}
			if res.InfoHashV1 != tc.wantV1 || res.InfoHashV2 != tc.wantV2 {
				t.Fatalf("infohashes got=%s/%s want=%s/%s", res.InfoHashV1, res.InfoHashV2, tc.wantV1, tc.wantV2)
			}
		})
	}
}

func TestPadFileName(t *testing.T) {
	for _, tc := range []struct {
		profile string
		want    string
	}{
		{PackProfileV1, "262139"},
		{PackProfileV1_1, "3-262139"},
		{PackProfileV1_2, "1-262139"},
		// Callers outside the packer may pass an unnormalized profile.
		{"v1.2", "1-262139"},
		{" 1.2", "1-262139"},
		{"V1.1 ", "3-262139"},
		{"", "262139"},
	} {
		if got := PadFileName(tc.profile, 3, 1, 262139); got != tc.want {
			t.Errorf("PadFileName(%q, 3, 1, 262139) = %q, want %q", tc.profile, got, tc.want)
		}
	}
}

func TestIsPackingStandardProfileNormalizes(t *testing.T) {
	for _, p := range []string{"1.1", "1.2", "v1.1", "v1.2", " 1.2", "V1.2 "} {
		if !IsPackingStandardProfile(p) {
			t.Errorf("IsPackingStandardProfile(%q) = false, want true", p)
		}
	}
	for _, p := range []string{"", "1.0", "v1", "1.3", "2.0", "latest"} {
		if IsPackingStandardProfile(p) {
			t.Errorf("IsPackingStandardProfile(%q) = true, want false", p)
		}
	}
}
