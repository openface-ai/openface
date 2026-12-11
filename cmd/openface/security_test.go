package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/manifest"
)

type stubTransport func(*http.Request) (*http.Response, error)

func (f stubTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestVerifyEntryWitnessPinning(t *testing.T) {
	t.Setenv("OPENFACE_TRUSTED_WITNESSES", "")

	trustedPub, trustedPriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	trustedHex := hex.EncodeToString(trustedPub)

	baseManifest := manifest.Manifest{
		SchemaVersion: manifest.SchemaVersion,
		RepoID:        "Qwen/Qwen3-0.6B-FP8",
		RepoType:      "model",
		Revision:      "abc123",
		InfoHashV2:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Files:         []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 100, SHA256: "1111"}},
		CreatedAt:     time.Now().UTC().Truncate(time.Second),
	}

	// 1. Validly signed manifest with explicit trusted key passes.
	good := baseManifest
	if err := good.Sign("test-witness", trustedPriv); err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	if err := verifyEntryWitness(&catalog.Entry{Manifest: good, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "https://openface.co", trustedHex, false, &logBuf); err != nil {
		t.Fatalf("expected valid witness to pass, got %v", err)
	}

	// 2. Repo substitution attack: validly signed manifest for evil/backdoor returned when user asked for Qwen/Qwen3-0.6B-FP8 MUST fail!
	if err := verifyEntryWitness(&catalog.Entry{Manifest: good, HasTorrentBlob: true}, "model", "deepseek-ai/DeepSeek-R1", "", "https://openface.co", trustedHex, false, &logBuf); err == nil || !strings.Contains(err.Error(), "substituted manifest") {
		t.Fatalf("expected repo-substitution attack to be rejected, got %v", err)
	}

	// 3. Tampered manifest fails closed.
	tampered := good
	tampered.InfoHashV2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if err := verifyEntryWitness(&catalog.Entry{Manifest: tampered, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "https://openface.co", trustedHex, false, &logBuf); err == nil {
		t.Fatal("expected tampered manifest to fail closed")
	}

	// 4. Unsigned manifest with has_torrent_blob=false + injected files/webseeds MUST still fail closed on openface.co!
	if err := verifyEntryWitness(&catalog.Entry{Manifest: baseManifest, HasTorrentBlob: false}, "model", "Qwen/Qwen3-0.6B-FP8", "", "https://openface.co", trustedHex, false, &logBuf); err == nil {
		t.Fatal("expected unsigned has_torrent_blob=false manifest with files to fail closed")
	}

	// 5. Rogue-signed manifest from openface.co fails closed unless --allow-unverified.
	rogue := baseManifest
	if err := rogue.Sign("rogue", roguePriv); err != nil {
		t.Fatal(err)
	}
	if err := verifyEntryWitness(&catalog.Entry{Manifest: rogue, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "https://openface.co", "", false, &logBuf); err == nil {
		t.Fatal("expected rogue-signed manifest from openface.co to fail closed")
	}
	if err := verifyEntryWitness(&catalog.Entry{Manifest: rogue, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "https://openface.co", "", true, &logBuf); err != nil {
		t.Fatalf("expected --allow-unverified to allow override, got %v", err)
	}

	// 6. Custom localhost gateway stays compatible for unsigned manifests, but still rejects forged signatures.
	if err := verifyEntryWitness(&catalog.Entry{Manifest: baseManifest, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "http://127.0.0.1:8080", "", false, &logBuf); err != nil {
		t.Fatalf("expected custom localhost gateway unsigned manifest to stay compatible, got %v", err)
	}
	if err := verifyEntryWitness(&catalog.Entry{Manifest: tampered, HasTorrentBlob: true}, "model", "Qwen/Qwen3-0.6B-FP8", "", "http://127.0.0.1:8080", "", false, &logBuf); err == nil {
		t.Fatal("expected forged/tampered signature to fail even on localhost gateway")
	}
}

func TestVerifyManifestAgainstHF(t *testing.T) {
	hf := hfclient.NewClient("")
	hf.HTTPClient = &http.Client{
		Transport: stubTransport(func(r *http.Request) (*http.Response, error) {
			body := `[
				{"type":"file","path":"config.json","size":120},
				{"type":"file","path":"model.safetensors","size":1048576,"lfs":{"oid":"deadbeef00112233","size":1048576}}
			]`
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		}),
	}

	good := manifest.Manifest{
		RepoID:   "Qwen/Qwen3-0.6B-FP8",
		RepoType: "model",
		Revision: "rev123",
		Files: []manifest.FileEntry{
			{Path: "config.json", SizeBytes: 120, SHA256: "abc"},
			{Path: "model.safetensors", SizeBytes: 1048576, SHA256: "deadbeef00112233"},
		},
	}
	if err := verifyManifestAgainstHF(context.Background(), hf, "model", "Qwen/Qwen3-0.6B-FP8", good); err != nil {
		t.Fatalf("expected matching HF tree to pass: %v", err)
	}

	badSHA := good
	badSHA.Files = []manifest.FileEntry{
		{Path: "model.safetensors", SizeBytes: 1048576, SHA256: "0000000000000000"},
	}
	if err := verifyManifestAgainstHF(context.Background(), hf, "model", "Qwen/Qwen3-0.6B-FP8", badSHA); err == nil || !strings.Contains(err.Error(), "LFS SHA-256 mismatch") {
		t.Fatalf("expected LFS SHA-256 mismatch rejection, got %v", err)
	}

	missingFile := good
	missingFile.Files = []manifest.FileEntry{
		{Path: "injected_backdoor.py", SizeBytes: 50, SHA256: "ffff"},
	}
	if err := verifyManifestAgainstHF(context.Background(), hf, "model", "Qwen/Qwen3-0.6B-FP8", missingFile); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected missing file rejection, got %v", err)
	}
}
