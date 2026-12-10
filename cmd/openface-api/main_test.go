package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
)

func TestBEP19WebSeedRedirector(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// Standard BitTorrent client requests <ws_base>/<torrent_root>/<file_path>
	req := httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/Qwen4-35B-A3B/abc123def/Qwen--Qwen4-35B-A3B@abc123def/weights/model-00001.safetensors", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("expected 302 Found, got %d (%s)", rec.Code, rec.Body.String())
	}
	wantLoc := "https://huggingface.co/Qwen/Qwen4-35B-A3B/resolve/abc123def/weights/model-00001.safetensors"
	if got := rec.Header().Get("Location"); got != wantLoc {
		t.Fatalf("redirect location mismatch:\n got: %s\nwant: %s", got, wantLoc)
	}

	// BEP-47 padding files must return 404 cleanly.
	padReq := httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/Qwen4-35B-A3B/abc123def/Qwen--Qwen4-35B-A3B@abc123def/.pad/12345", nil)
	padRec := httptest.NewRecorder()
	h.ServeHTTP(padRec, padReq)
	if padRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for .pad file, got %d", padRec.Code)
	}
}

func TestTrustedWitnessPublishEnforcement(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)

	h := buildRouter(store, "", apiConfig{
		trustedWitnesses: map[string]bool{pubHex: true},
		upstreamHF:       "https://huggingface.co",
	})

	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen4-35B-A3B",
		RepoType:       "model",
		Revision:       "abc123",
		InfoHashV1:     "1111111111111111111111111111111111111111",
		InfoHashV2:     "2222222222222222222222222222222222222222222222222222222222222222",
		MagnetURI:      "magnet:?xt=urn:btmh:12202222222222222222222222222222222222222222222222222222222222222222",
		TotalSizeBytes: 1000,
		PieceLength:    262144,
		Security:       manifest.SecurityAudit{Status: "safe"},
		CreatedAt:      time.Now().UTC(),
	}

	// 1. Unsigned publish MUST be rejected (403 Forbidden).
	unsignedBody, _ := json.Marshal(map[string]any{"manifest": m})
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(unsignedBody)))
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unsigned publish, got %d", rec1.Code)
	}

	// 2. Signed by trusted witness key MUST succeed (201 Created).
	if err := m.Sign("founder-witness", priv); err != nil {
		t.Fatal(err)
	}
	signedBody, _ := json.Marshal(map[string]any{"manifest": m})
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(signedBody)))
	if rec2.Code != http.StatusCreated {
		t.Fatalf("expected 201 for trusted witness publish, got %d (%s)", rec2.Code, rec2.Body.String())
	}
}

func TestWorkerAuthAndTorrentHashValidation(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = store.SubmitArchiveJob("model", "Qwen/Qwen4-35B-A3B", "main", "user")

	h := buildRouter(store, "", apiConfig{
		publishToken: "super-secret-worker-token",
		upstreamHF:   "https://huggingface.co",
	})

	// Unauthorized worker claim must be rejected (403).
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/api/v1/archive/jobs/claim", bytes.NewReader([]byte(`{"worker_id":"evil"}`))))
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthorized worker claim, got %d", rec1.Code)
	}

	// Authorized worker claim succeeds (200) and includes defense-in-depth security headers.
	reqAuth := httptest.NewRequest(http.MethodPost, "/api/v1/archive/jobs/claim", bytes.NewReader([]byte(`{"worker_id":"trusted-worker"}`)))
	reqAuth.Header.Set("Authorization", "Bearer super-secret-worker-token")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, reqAuth)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 for authorized worker claim, got %d", rec2.Code)
	}
	if rec2.Header().Get("X-Content-Type-Options") != "nosniff" || rec2.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatalf("missing security headers: %+v", rec2.Header())
	}

	// Malformed infohash in /api/v1/torrents/ must return 400 Bad Request.
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/api/v1/torrents/not-a-valid-hex64.torrent", nil))
	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid torrent hash, got %d", rec3.Code)
	}
}
