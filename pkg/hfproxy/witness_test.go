package hfproxy

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
)

type witnessStubRT func(*http.Request) (*http.Response, error)

func (f witnessStubRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLookupEntryEnforcesWitnessPinningAndRepoBinding(t *testing.T) {
	trustedPub, trustedPriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}

	makeServerWithEntry := func(entry catalog.Entry) *Server {
		raw, _ := json.Marshal(entry)
		srv, err := NewServer("https://openface.co", t.TempDir(), nil)
		if err != nil {
			t.Fatal(err)
		}
		srv.TrustedWitnesses = map[string]bool{hex.EncodeToString(trustedPub): true}
		srv.HTTPClient = &http.Client{
			Transport: witnessStubRT(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(raw)),
				}, nil
			}),
		}
		return srv
	}

	base := manifest.Manifest{
		SchemaVersion: manifest.SchemaVersion,
		RepoID:        "Qwen/Qwen3-0.6B-FP8",
		RepoType:      "model",
		Revision:      "abc123",
		InfoHashV2:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Files:         []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 100, SHA256: "1111"}},
		CreatedAt:     time.Now().UTC().Truncate(time.Second),
	}

	// 1. Valid trusted witness + matching repo passes.
	valid := base
	_ = valid.Sign("official", trustedPriv)
	if _, ok := makeServerWithEntry(catalog.Entry{Manifest: valid, HasTorrentBlob: true}).lookupEntry(context.Background(), "model", "Qwen/Qwen3-0.6B-FP8"); !ok {
		t.Fatal("expected valid trusted manifest to be accepted by hfproxy")
	}

	// 2. Repo-substitution attack: valid signature for Qwen returned when caller asked for google/gemma -> REJECTED!
	if _, ok := makeServerWithEntry(catalog.Entry{Manifest: valid, HasTorrentBlob: true}).lookupEntry(context.Background(), "model", "google/gemma-4-31B-it"); ok {
		t.Fatal("expected hfproxy to reject substituted repo manifest")
	}

	// 3. Rogue-signed manifest -> REJECTED!
	rogue := base
	_ = rogue.Sign("rogue", roguePriv)
	if _, ok := makeServerWithEntry(catalog.Entry{Manifest: rogue, HasTorrentBlob: true}).lookupEntry(context.Background(), "model", "Qwen/Qwen3-0.6B-FP8"); ok {
		t.Fatal("expected hfproxy to reject rogue-signed manifest")
	}

	// 4. Tampered manifest -> REJECTED!
	tampered := valid
	tampered.Files = []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 100, SHA256: "evil"}}
	if _, ok := makeServerWithEntry(catalog.Entry{Manifest: tampered, HasTorrentBlob: true}).lookupEntry(context.Background(), "model", "Qwen/Qwen3-0.6B-FP8"); ok {
		t.Fatal("expected hfproxy to reject tampered manifest")
	}
}
