package hfproxy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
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
