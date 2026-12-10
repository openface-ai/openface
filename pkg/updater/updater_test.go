package updater

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCompareSemverAndTagSafety(t *testing.T) {
	if CompareSemver("0.2.5", "0.2.6") >= 0 {
		t.Fatal("expected 0.2.5 < 0.2.6")
	}
	if CompareSemver("v0.2.6", "0.2.6") != 0 {
		t.Fatal("expected v0.2.6 == 0.2.6")
	}
	if CompareSemver("0.10.0", "0.2.9") <= 0 {
		t.Fatal("expected 0.10.0 > 0.2.9")
	}
	if !IsSafeReleaseTag("v0.2.6") || !IsSafeReleaseTag("v1.0.0-rc1") {
		t.Fatal("expected valid tags to pass")
	}
	if IsSafeReleaseTag("../v0.2.6") || IsSafeReleaseTag("v0.2.6?x=1") || IsSafeReleaseTag("") {
		t.Fatal("expected unsafe tags to fail")
	}
}

func TestCheckLatestCachingAndVerifiedInstall(t *testing.T) {
	payload := []byte("#!/bin/sh\necho upgraded-v0.2.7\n")
	sumBytes := sha256.Sum256(payload)
	sumHex := hex.EncodeToString(sumBytes[:])
	asset := AssetName("openface", "linux", "amd64")

	hits := 0
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			hits++
			switch r.URL.Path {
			case "/latest":
				body := `{"tag_name":"v0.2.7","html_url":"https://github.com/openface-ai/openface/releases/tag/v0.2.7"}`
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(body)), Header: make(http.Header)}, nil
			case "/dl/v0.2.7/SHA256SUMS.txt":
				body := fmt.Sprintf("%s  %s\n", sumHex, asset)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(body)), Header: make(http.Header)}, nil
			case "/dl/v0.2.7/" + asset:
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(payload)), Header: make(http.Header)}, nil
			case "/dl/v0.2.7/tampered":
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("evil-bytes")), Header: make(http.Header)}, nil
			default:
				return &http.Response{StatusCode: 404, Body: io.NopCloser(bytes.NewBufferString("not found")), Header: make(http.Header)}, nil
			}
		}),
	}

	cacheDir := t.TempDir()
	opts := Options{
		CurrentVersion:  "0.2.6",
		CacheDir:        cacheDir,
		LatestAPIURL:    "https://mock.local/latest",
		DownloadBaseURL: "https://mock.local/dl",
		HTTPClient:      client,
		GOOS:            "linux",
		GOARCH:          "amd64",
	}

	res1, err := CheckLatest(context.Background(), opts)
	if err != nil || !res1.UpdateAvailable || res1.LatestVersion != "0.2.7" || res1.FromCache {
		t.Fatalf("unexpected first check: %+v err=%v", res1, err)
	}
	res2, err := CheckLatest(context.Background(), opts)
	if err != nil || !res2.FromCache || hits != 1 {
		t.Fatalf("expected second check to use 24h cache (hits=%d): %+v err=%v", hits, res2, err)
	}

	sums, err := FetchChecksums(context.Background(), "v0.2.7", opts)
	if err != nil {
		t.Fatalf("FetchChecksums: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "openface")
	if err := os.WriteFile(dest, []byte("old-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	gotSHA, err := InstallVerifiedBinary(context.Background(), "v0.2.7", "openface", dest, sums, opts)
	if err != nil || gotSHA != sumHex {
		t.Fatalf("InstallVerifiedBinary failed: sha=%s err=%v", gotSHA, err)
	}
	gotBytes, _ := os.ReadFile(dest)
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("binary was not atomically replaced")
	}

	// Tampered SHA-256 mismatch must fail and preserve existing binary untouched.
	badSums := map[string]string{asset: "0000000000000000000000000000000000000000000000000000000000000000"}
	if _, err := InstallVerifiedBinary(context.Background(), "v0.2.7", "openface", dest, badSums, opts); err == nil {
		t.Fatal("expected SHA-256 mismatch to reject install")
	}
	afterBad, _ := os.ReadFile(dest)
	if !bytes.Equal(afterBad, payload) {
		t.Fatal("existing binary was corrupted after rejected update")
	}
}
