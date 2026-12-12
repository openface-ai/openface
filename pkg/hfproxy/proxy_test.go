package hfproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHFEndpointProxyServesAndVerifiesFiles(t *testing.T) {
	payload := []byte(`{"architectures":["LlamaForCausalLM"],"hidden_size":4096}`)
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	originAlive := true
	mockTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		if !originAlive {
			rec.WriteHeader(http.StatusServiceUnavailable)
			return rec.Result(), nil
		}
		if r.URL.Path == "/config.json" {
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write(payload)
			return rec.Result(), nil
		}
		rec.WriteHeader(http.StatusNotFound)
		return rec.Result(), nil
	})

	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "openface-test/tiny-llama",
		RepoType:       "model",
		Revision:       "abc1234",
		InfoHashV1:     "1111111111111111111111111111111111111111",
		InfoHashV2:     "2222222222222222222222222222222222222222222222222222222222222222",
		MagnetURI:      "magnet:?xt=urn:btmh:12202222222222222222222222222222222222222222222222222222222222222222",
		WebSeeds:       []string{"https://webseed.example/"},
		TotalSizeBytes: int64(len(payload)),
		PieceLength:    262144,
		Files: []manifest.FileEntry{
			{Path: "config.json", SizeBytes: int64(len(payload)), SHA256: wantSHA, Format: "json"},
		},
		Security: manifest.SecurityAudit{Status: "safe"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer("", t.TempDir(), store)
	if err != nil {
		t.Fatal(err)
	}
	srv.HTTPClient = &http.Client{Transport: mockTransport}
	handler := srv.Handler()

	// 1. Check HF-compatible metadata API endpoint.
	recMeta := httptest.NewRecorder()
	handler.ServeHTTP(recMeta, httptest.NewRequest(http.MethodGet, "/api/models/openface-test/tiny-llama", nil))
	if recMeta.Code != http.StatusOK || recMeta.Header().Get("X-OpenFace-Source") != "catalog" {
		t.Fatalf("unexpected meta response: status=%d source=%s", recMeta.Code, recMeta.Header().Get("X-OpenFace-Source"))
	}
	var meta map[string]any
	if err := json.Unmarshal(recMeta.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta["id"] != "openface-test/tiny-llama" {
		t.Fatalf("unexpected model id: %v", meta["id"])
	}

	// 2. First file resolve fetches from WebSeed, verifies SHA-256, and caches locally.
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/openface-test/tiny-llama/resolve/abc1234/config.json", nil))
	if rec1.Code != http.StatusOK || rec1.Header().Get("X-OpenFace-Cache") != "MISS-VERIFIED" {
		t.Fatalf("first fetch expected MISS-VERIFIED, got status=%d header=%s", rec1.Code, rec1.Header().Get("X-OpenFace-Cache"))
	}

	// 3. Second file resolve serves directly from local verified cache (HIT) even after origin shuts down!
	originAlive = false
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/openface-test/tiny-llama/resolve/abc1234/config.json", nil))
	if rec2.Code != http.StatusOK || rec2.Header().Get("X-OpenFace-Cache") != "HIT" {
		t.Fatalf("second fetch expected HIT after origin shutdown, got status=%d header=%s", rec2.Code, rec2.Header().Get("X-OpenFace-Cache"))
	}
	if rec2.Body.String() != string(payload) {
		t.Fatalf("cached body mismatch: got %q", rec2.Body.String())
	}

	// 4. Path traversal via revision or filePath must be rejected cleanly.
	if _, err := srv.localFilePath("model", "openface-test/tiny-llama", "../escape", "config.json"); err == nil {
		t.Fatal("expected path traversal rejection for rev=../escape")
	}
	if _, err := srv.localFilePath("model", "../../etc", "main", "passwd"); err == nil {
		t.Fatal("expected path traversal rejection for repoID=../../etc")
	}
}

type mockP2PFetcher struct {
	payload []byte
	called  int
}

func (m *mockP2PFetcher) FetchFile(ctx context.Context, entry *catalog.Entry, relPath, destPath string) error {
	m.called++
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(destPath, m.payload, 0o644)
}

func TestOfflineTreeHeadAndP2PFailover(t *testing.T) {
	payload := []byte(`{"offline_p2p":"recovered"}`)
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	// Pack real tiny torrent so HasTorrentBlob == true.
	srcDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(srcDir, "config.json"), payload, 0o644)
	pack, err := torrentpack.PackDirectory(srcDir, torrentpack.PackOptions{Name: "openface-test--offline@rev1"})
	if err != nil {
		t.Fatal(err)
	}

	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "openface-test/offline",
		RepoType:       "model",
		Revision:       "rev1",
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		WebSeeds:       []string{"https://dead-origin.example/"},
		TotalSizeBytes: int64(len(payload)),
		PieceLength:    pack.PieceLength,
		Files: []manifest.FileEntry{
			{Path: "config.json", SizeBytes: int64(len(payload)), SHA256: wantSHA, Format: "json"},
		},
		Security: manifest.SecurityAudit{Status: "safe"},
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate only 1 seeder (previously <3 prevented P2P failover!).
	store.RecordHeartbeat("sole-seeder", "eu", []string{pack.InfoHashV2})

	srv, err := NewServer("", t.TempDir(), store)
	if err != nil {
		t.Fatal(err)
	}
	// Upstream HTTP completely offline (503).
	srv.HTTPClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusServiceUnavailable)
			return rec.Result(), nil
		}),
	}
	mockP2P := &mockP2PFetcher{payload: payload}
	srv.P2P = mockP2P
	h := srv.Handler()

	// 1. /api/models/.../tree/main must work 100% offline from catalog!
	recTree := httptest.NewRecorder()
	h.ServeHTTP(recTree, httptest.NewRequest(http.MethodGet, "/api/models/openface-test/offline/tree/main", nil))
	if recTree.Code != http.StatusOK || recTree.Header().Get("X-OpenFace-Source") != "catalog" {
		t.Fatalf("offline /tree failed: status=%d body=%s", recTree.Code, recTree.Body.String())
	}
	var tree []map[string]any
	if err := json.Unmarshal(recTree.Body.Bytes(), &tree); err != nil || len(tree) != 1 || tree[0]["path"] != "config.json" {
		t.Fatalf("unexpected tree response: %v (err=%v)", tree, err)
	}

	// 2. HEAD /resolve/... must work 100% offline from catalog!
	recHead := httptest.NewRecorder()
	h.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/openface-test/offline/resolve/rev1/config.json", nil))
	if recHead.Code != http.StatusOK || recHead.Header().Get("X-Repo-Commit") != "rev1" || recHead.Header().Get("ETag") != `"`+wantSHA+`"` {
		t.Fatalf("offline HEAD failed: status=%d headers=%+v", recHead.Code, recHead.Header())
	}

	// 3. GET /resolve/... with dead upstream MUST automatically failover to P2P even with only 1 seeder!
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, httptest.NewRequest(http.MethodGet, "/openface-test/offline/resolve/rev1/config.json", nil))
	if recGet.Code != http.StatusOK || recGet.Header().Get("X-OpenFace-Cache") != "MISS-P2P-FAILOVER" || mockP2P.called != 1 {
		t.Fatalf("expected P2P failover success, got status=%d cache=%s p2pCalls=%d",
			recGet.Code, recGet.Header().Get("X-OpenFace-Cache"), mockP2P.called)
	}
	if recGet.Body.String() != string(payload) {
		t.Fatalf("failover body mismatch: got %q", recGet.Body.String())
	}
}

func TestSprint1ProxySymlinkTraversalAndCacheInvalidation(t *testing.T) {
	// 1. NewServer MUST refuse a symlink cache directory.
	realDir := t.TempDir()
	linkDir := filepath.Join(t.TempDir(), "symlink-cache")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Skip("symlinks unsupported")
	}
	if _, err := NewServer("", linkDir, nil); err == nil {
		t.Fatal("NewServer must refuse symlink cacheDir")
	}

	// 2. localFilePath MUST reject raw traversal segments BEFORE cleaning (not silently clamp them).
	srv, err := NewServer("", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, badPath := range []string{"../etc/passwd", "a/../../etc/passwd", "/abs/path", "a\\b", "dir/./file"} {
		if _, err := srv.localFilePath("model", "org/demo", "main", badPath); err == nil {
			t.Fatalf("expected localFilePath to reject %q", badPath)
		}
	}

	// 3. Stale/tampered cached file MUST be invalidated and re-fetched when SHA-256 mismatches!
	goodPayload := []byte(`{"version":"v2"}`)
	sum := sha256.Sum256(goodPayload)
	goodSHA := hex.EncodeToString(sum[:])

	store, _ := catalog.NewStore(t.TempDir())
	_, _ = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/cache-test",
		RepoType:       "model",
		Revision:       "main",
		InfoHashV2:     "3333333333333333333333333333333333333333333333333333333333333333",
		WebSeeds:       []string{"https://webseed.example/"},
		TotalSizeBytes: int64(len(goodPayload)),
		Files:          []manifest.FileEntry{{Path: "config.json", SizeBytes: int64(len(goodPayload)), SHA256: goodSHA}},
	}, nil)
	srv.LocalStore = store
	srv.HTTPClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write(goodPayload)
			return rec.Result(), nil
		}),
	}

	// Plant a poisoned file of identical byte length in cache!
	cacheFile, err := srv.localFilePath("model", "org/cache-test", "main", "config.json")
	if err != nil {
		t.Fatal(err)
	}
	_ = os.MkdirAll(filepath.Dir(cacheFile), 0o700)
	_ = os.WriteFile(cacheFile, []byte(`{"version":"XX"}`), 0o600)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/org/cache-test/resolve/main/config.json", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != string(goodPayload) || rec.Header().Get("X-OpenFace-Cache") != "MISS-VERIFIED" {
		t.Fatalf("expected poisoned cache to be invalidated and re-fetched, got status=%d header=%s body=%q",
			rec.Code, rec.Header().Get("X-OpenFace-Cache"), rec.Body.String())
	}

	// 4. isHFTargetHost MUST reject cleartext http://huggingface.co!
	if isHFTargetHost("http://huggingface.co/api/models/x") {
		t.Fatal("isHFTargetHost must require https://")
	}
	if !isHFTargetHost("https://huggingface.co/api/models/x") {
		t.Fatal("isHFTargetHost should accept https://huggingface.co")
	}
}
