package hfclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestSubsetFilteringAndPartitioning(t *testing.T) {
	entries := []TreeEntry{
		{Type: "file", Path: "README.md", Size: 100},
		{Type: "file", Path: "data/fra_Latn/000.parquet", Size: 500},
		{Type: "file", Path: "data/eng_Latn/002.parquet", Size: 600},
		{Type: "file", Path: "data/eng_Latn/000.parquet", Size: 500},
		{Type: "file", Path: "data/eng_Latn/001.parquet", Size: 500},
	}

	eng := FilterEntriesByPrefixes(entries, []string{"data/eng_Latn/"})
	if len(eng) != 3 {
		t.Fatalf("expected 3 eng_Latn files, got %d", len(eng))
	}
	if eng[0].Path != "data/eng_Latn/000.parquet" || eng[2].Path != "data/eng_Latn/002.parquet" {
		t.Fatalf("expected lexicographical sort, got %+v", eng)
	}

	parts := PartitionTreeEntries(eng, 1000) // 000+001=1000 (part 1), 002=600 (part 2)
	if len(parts) != 2 {
		t.Fatalf("expected 2 partitions, got %d", len(parts))
	}
	if len(parts[0]) != 2 || len(parts[1]) != 1 {
		t.Fatalf("unexpected partition counts: %d, %d", len(parts[0]), len(parts[1]))
	}

	if got := DeriveSubsetName("", nil, 1, 1); got != "" {
		t.Fatalf("v0.1 unfiltered subset should be empty, got %q", got)
	}
	if got := DeriveSubsetName("eng_Latn", []string{"data/eng_Latn/"}, 1, 2); got != "eng_Latn-p001-of-002" {
		t.Fatalf("unexpected subset name: %q", got)
	}
	if got := DeriveSubsetName("", []string{"data/eng_Latn/"}, 1, 1); got != "eng_Latn" {
		t.Fatalf("unexpected auto-derived subset name: %q", got)
	}
}

func TestStreamIndexPartitionsPaginationAndParallelPart(t *testing.T) {
	fileBodies := map[string]string{
		"data/eng_Latn/000.parquet": strings.Repeat("A", 1200),
		"data/eng_Latn/001.parquet": strings.Repeat("B", 1200),
		"data/eng_Latn/002.parquet": strings.Repeat("C", 1200),
		"data/fra_Latn/000.parquet": strings.Repeat("F", 1200),
	}
	shaHex := func(s string) string {
		h := sha256.Sum256([]byte(s))
		return hex.EncodeToString(h[:])
	}

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		u := req.URL.String()
		hdr := make(http.Header)
		switch {
		case req.URL.Path == "/api/datasets/HuggingFaceFW/fineweb-2":
			body, _ := json.Marshal(RepoMeta{
				ID:   "HuggingFaceFW/fineweb-2",
				SHA:  "abc1234567890000",
				Tags: []string{"license:odc-by"},
			})
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(string(body))), Request: req}, nil

		case strings.HasPrefix(req.URL.Path, "/api/datasets/HuggingFaceFW/fineweb-2/tree/abc1234567890000/data/eng_Latn"):
			if req.URL.Query().Get("cursor") == "" {
				// Page 1 + RFC 5988 next link!
				hdr.Set("Link", `<https://hf.mock/api/datasets/HuggingFaceFW/fineweb-2/tree/abc1234567890000/data/eng_Latn?recursive=true&cursor=p2>; rel="next"`)
				page1 := []TreeEntry{
					{Type: "file", Path: "data/eng_Latn/000.parquet", Size: 1200, LFS: &struct {
						OID         string `json:"oid"`
						Size        int64  `json:"size"`
						PointerSize int64  `json:"pointerSize"`
					}{OID: shaHex(fileBodies["data/eng_Latn/000.parquet"]), Size: 1200}},
					{Type: "file", Path: "data/eng_Latn/001.parquet", Size: 1200, LFS: &struct {
						OID         string `json:"oid"`
						Size        int64  `json:"size"`
						PointerSize int64  `json:"pointerSize"`
					}{OID: shaHex(fileBodies["data/eng_Latn/001.parquet"]), Size: 1200}},
				}
				b, _ := json.Marshal(page1)
				return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(string(b))), Request: req}, nil
			}
			page2 := []TreeEntry{
				{Type: "file", Path: "data/eng_Latn/002.parquet", Size: 1200, LFS: &struct {
					OID         string `json:"oid"`
					Size        int64  `json:"size"`
					PointerSize int64  `json:"pointerSize"`
				}{OID: shaHex(fileBodies["data/eng_Latn/002.parquet"]), Size: 1200}},
			}
			b, _ := json.Marshal(page2)
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(string(b))), Request: req}, nil

		case strings.HasPrefix(req.URL.Path, "/datasets/HuggingFaceFW/fineweb-2/resolve/abc1234567890000/"):
			rel := strings.TrimPrefix(req.URL.Path, "/datasets/HuggingFaceFW/fineweb-2/resolve/abc1234567890000/")
			body, ok := fileBodies[rel]
			if !ok {
				return &http.Response{StatusCode: 404, Header: hdr, Body: io.NopCloser(strings.NewReader("not found")), Request: req}, nil
			}
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
		default:
			t.Fatalf("unexpected request: %s", u)
			return nil, nil
		}
	})

	c := &Client{BaseURL: "https://hf.mock", HTTPClient: &http.Client{Transport: transport}}
	results, err := c.StreamIndexPartitions(context.Background(), IndexOptions{
		RepoType:        "dataset",
		RepoID:          "HuggingFaceFW/fineweb-2",
		IncludePrefixes: []string{"data/eng_Latn/"},
		Subset:          "eng_Latn",
		MaxArchiveSize:  2500, // Part 1: 000+001 (2400B), Part 2: 002 (1200B)
		WebSeedGateway:  "https://openface.co",
	})
	if err != nil {
		t.Fatalf("StreamIndexPartitions failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 partitioned archives, got %d", len(results))
	}
	if results[0].Manifest.Subset != "eng_Latn-p001-of-002" || results[0].Manifest.PartIndex != 1 || results[0].Manifest.PartTotal != 2 {
		t.Fatalf("unexpected part 1 manifest metadata: %+v", results[0].Manifest)
	}
	if results[1].Manifest.Subset != "eng_Latn-p002-of-002" || results[1].Manifest.PartIndex != 2 {
		t.Fatalf("unexpected part 2 manifest metadata: %+v", results[1].Manifest)
	}
	// WebSeeds must point to the real parent HF repo so BEP-19 works seamlessly!
	if !strings.Contains(results[0].Manifest.WebSeeds[0], "https://openface.co/ws/dataset/HuggingFaceFW/fineweb-2/abc1234567890000/") {
		t.Fatalf("unexpected WebSeed gateway URL: %v", results[0].Manifest.WebSeeds)
	}

	// Parallel worker indexing ONLY --part 2 must derive the EXACT same infohash_v2!
	part2Only, err := c.StreamIndexPartitions(context.Background(), IndexOptions{
		RepoType:        "dataset",
		RepoID:          "HuggingFaceFW/fineweb-2",
		IncludePrefixes: []string{"data/eng_Latn/"},
		Subset:          "eng_Latn",
		MaxArchiveSize:  2500,
		PartNumber:      2,
		WebSeedGateway:  "https://openface.co",
	})
	if err != nil {
		t.Fatalf("parallel --part 2 failed: %v", err)
	}
	if len(part2Only) != 1 || part2Only[0].Pack.InfoHashV2 != results[1].Pack.InfoHashV2 {
		t.Fatalf("parallel --part 2 infohash mismatch: got=%s want=%s", part2Only[0].Pack.InfoHashV2, results[1].Pack.InfoHashV2)
	}
}

func TestNextLinkURLBlocksCrossHostSSRF(t *testing.T) {
	base := "https://huggingface.co"
	sameHost := `<https://huggingface.co/api/datasets/org/repo/tree/main?cursor=abc>; rel="next"`
	if got := nextLinkURL(sameHost, base); got == "" {
		t.Fatal("expected same-host rel=next link to be allowed")
	}
	evilHost := `<http://169.254.169.254/latest/meta-data/>; rel="next"`
	if got := nextLinkURL(evilHost, base); got != "" {
		t.Fatalf("expected cross-host SSRF link to be rejected, got %q", got)
	}
	downgrade := `<http://huggingface.co/api/datasets/org/repo/tree/main?cursor=abc>; rel="next"`
	if got := nextLinkURL(downgrade, base); got != "" {
		t.Fatalf("expected scheme downgrade link to be rejected, got %q", got)
	}
}
