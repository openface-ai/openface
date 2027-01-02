package hfclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestStreamIndexDefaultsToPackingV1_1AndExcludesV1_1Paths(t *testing.T) {
	fileBodies := map[string][]byte{
		"a/b":                  bytes.Repeat([]byte("x"), 16385),
		"a.txt":                []byte("hello"),
		".gitattributes":       []byte("*.gguf filter=lfs\n"),
		"__pycache__/mod.pyc":  []byte("bytecode"),
		"keys/id_rsa":          []byte("secret-key"),
		"certs/server.pem":     []byte("pem-cert"),
		"tmp/weights.part":     []byte("partial"),
		"tmp/file.incomplete":  []byte("incomplete"),
	}
	shaHex := func(b []byte) string {
		sum := sha256.Sum256(b)
		return hex.EncodeToString(sum[:])
	}
	rev := "3ef64303abd00000000000000000000000000000"

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hdr := make(http.Header)
		switch {
		case req.URL.Path == "/api/models/unsloth/Qwen4-35B-A3B-GGUF":
			body, _ := json.Marshal(RepoMeta{
				ID:   "unsloth/Qwen4-35B-A3B-GGUF",
				SHA:  rev,
				Tags: []string{"gguf"},
			})
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, nil

		case strings.HasPrefix(req.URL.Path, "/api/models/unsloth/Qwen4-35B-A3B-GGUF/tree/"):
			var tree []TreeEntry
			for p, b := range fileBodies {
				tree = append(tree, TreeEntry{
					Type: "file",
					Path: p,
					Size: int64(len(b)),
					OID:  shaHex(b),
				})
			}
			body, _ := json.Marshal(tree)
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, nil

		case strings.HasPrefix(req.URL.Path, "/unsloth/Qwen4-35B-A3B-GGUF/resolve/"+rev+"/"):
			rel := strings.TrimPrefix(req.URL.Path, "/unsloth/Qwen4-35B-A3B-GGUF/resolve/"+rev+"/")
			b, ok := fileBodies[rel]
			if !ok {
				return &http.Response{StatusCode: 404, Header: hdr, Body: io.NopCloser(strings.NewReader("not found")), Request: req}, nil
			}
			return &http.Response{StatusCode: 200, Header: hdr, Body: io.NopCloser(bytes.NewReader(b)), Request: req}, nil

		default:
			t.Fatalf("unexpected request: %s", req.URL.String())
			return nil, nil
		}
	})

	c := &Client{BaseURL: "https://hf.mock", HTTPClient: &http.Client{Transport: transport}}

	// 1. Default PackingVersion (empty) MUST cut over to Packing Standard v1.1 and reproduce
	//    the exact golden conformance hashes after excluding dotfiles/__pycache__/id_rsa/.pem/.part/.incomplete!
	resV11, err := c.StreamIndexRepo(context.Background(), IndexOptions{
		RepoType:       "model",
		RepoID:         "unsloth/Qwen4-35B-A3B-GGUF",
		WebSeedGateway: "https://openface.co",
	})
	if err != nil {
		t.Fatalf("StreamIndexRepo default v1.1 failed: %v", err)
	}
	if resV11.Manifest.PackingVersion != torrentpack.PackProfileV1_1 {
		t.Fatalf("expected Manifest.PackingVersion=%q, got %q", torrentpack.PackProfileV1_1, resV11.Manifest.PackingVersion)
	}
	if len(resV11.Manifest.Files) != 2 {
		t.Fatalf("expected 2 included files after v1.1 exclusions, got %d (%+v)", len(resV11.Manifest.Files), resV11.Manifest.Files)
	}
	const wantV1 = "74315edc8eadb7c1473b4d10134190175f932a36"
	const wantV2 = "d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815"
	if resV11.Pack.InfoHashV1 != wantV1 || resV11.Pack.InfoHashV2 != wantV2 {
		t.Fatalf("v1.1 golden infohash mismatch: got=(%s, %s) want=(%s, %s)",
			resV11.Pack.InfoHashV1, resV11.Pack.InfoHashV2, wantV1, wantV2)
	}

	// 2. Explicit legacy v1.0 override omits PackingVersion from Manifest and keeps legacy v1.0 inclusion rules.
	resV10, err := c.StreamIndexRepo(context.Background(), IndexOptions{
		RepoType:       "model",
		RepoID:         "unsloth/Qwen4-35B-A3B-GGUF",
		PackingVersion: torrentpack.PackProfileV1,
		WebSeedGateway: "https://openface.co",
	})
	if err != nil {
		t.Fatalf("StreamIndexRepo legacy v1.0 failed: %v", err)
	}
	if resV10.Manifest.PackingVersion != "" {
		t.Fatalf("expected legacy v1.0 Manifest.PackingVersion to be empty, got %q", resV10.Manifest.PackingVersion)
	}
	if resV10.Pack.InfoHashV2 == resV11.Pack.InfoHashV2 {
		t.Fatal("expected legacy v1.0 and v1.1 infohashes to differ")
	}

	// 3. Invalid PackingVersion fails fast before contacting upstream.
	if _, err := c.StreamIndexRepo(context.Background(), IndexOptions{
		RepoType:       "model",
		RepoID:         "unsloth/Qwen4-35B-A3B-GGUF",
		PackingVersion: "9.9",
	}); err == nil {
		t.Fatal("expected unsupported PackingVersion to fail")
	}
}
