package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestBEP19WebSeedRedirector(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "weights/model-00001.safetensors",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 16))), nil },
		},
	}, torrentpack.PackOptions{Name: "Qwen--Qwen4-35B-A3B@abc123def"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen4-35B-A3B",
		RepoType:       "model",
		Revision:       "abc123def",
		TotalSizeBytes: pack.TotalBytes,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}

	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// Standard BitTorrent client requests <ws_base>/<torrent_root>/<file_path> for verified repo -> 302 Found.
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

	// Unindexed/unknown repo MUST return 404 (blocks open-redirector abuse).
	unindexedReq := httptest.NewRequest(http.MethodGet, "/ws/model/evil/unindexed/abc123/root/file.bin", nil)
	unindexedRec := httptest.NewRecorder()
	h.ServeHTTP(unindexedRec, unindexedReq)
	if unindexedRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unindexed repo on /ws/, got %d", unindexedRec.Code)
	}

	// BEP-47 padding files for verified repos serve synthetic zero bytes with RFC 7233 206 Range support
	// so legacy v1 WebSeed clients (e.g. Ubuntu 24.04 transmission-cli 4.0.5) complete boundary pieces cleanly.
	padReq := httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/Qwen4-35B-A3B/abc123def/Qwen--Qwen4-35B-A3B@abc123def/.pad/12345", nil)
	padReq.Header.Set("Range", "bytes=0-1023")
	padRec := httptest.NewRecorder()
	h.ServeHTTP(padRec, padReq)
	if padRec.Code != http.StatusPartialContent {
		t.Fatalf("expected 206 Partial Content for verified .pad file Range request, got %d", padRec.Code)
	}
	if padRec.Header().Get("Content-Range") != "bytes 0-1023/12345" {
		t.Fatalf("unexpected Content-Range: %q", padRec.Header().Get("Content-Range"))
	}
	if !bytes.Equal(padRec.Body.Bytes(), make([]byte, 1024)) {
		t.Fatalf("expected 1024 zero bytes for .pad range, got len=%d", padRec.Body.Len())
	}

	// Unindexed repo .pad request and oversized/malformed .pad lengths MUST return 404.
	badPadUnindexed := httptest.NewRecorder()
	h.ServeHTTP(badPadUnindexed, httptest.NewRequest(http.MethodGet, "/ws/model/evil/unindexed/abc123/root/.pad/1024", nil))
	if badPadUnindexed.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unindexed .pad request, got %d", badPadUnindexed.Code)
	}
	badPadHuge := httptest.NewRecorder()
	h.ServeHTTP(badPadHuge, httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/Qwen4-35B-A3B/abc123def/Qwen--Qwen4-35B-A3B@abc123def/.pad/999999999", nil))
	if badPadHuge.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for oversized .pad length, got %d", badPadHuge.Code)
	}

	// Slim list projection omits manifest.files while preserving file_count.
	slimRec := httptest.NewRecorder()
	h.ServeHTTP(slimRec, httptest.NewRequest(http.MethodGet, "/api/v1/repos?slim=1&limit=10", nil))
	if slimRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for slim repos, got %d", slimRec.Code)
	}
	var slimPage catalog.SearchPage
	if err := json.NewDecoder(slimRec.Body).Decode(&slimPage); err != nil {
		t.Fatalf("decode slim page: %v", err)
	}
	if len(slimPage.Items) != 1 || len(slimPage.Items[0].Manifest.Files) != 0 {
		t.Fatalf("expected 1 slim item with empty manifest.files, got count=%d files=%d", len(slimPage.Items), len(slimPage.Items[0].Manifest.Files))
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
		publishToken:     "test-publish-secret",
		upstreamHF:       "https://huggingface.co",
	})

	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen4-35B-A3B",
		RepoType:       "model",
		Revision:       "abc123",
		Summary:        "Legitimate editorial summary",
		Tier:           1,
		InfoHashV1:     "1111111111111111111111111111111111111111",
		InfoHashV2:     "2222222222222222222222222222222222222222222222222222222222222222",
		MagnetURI:      "magnet:?xt=urn:btmh:12202222222222222222222222222222222222222222222222222222222222222222",
		TotalSizeBytes: 1000,
		PieceLength:    262144,
		Security:       manifest.SecurityAudit{Status: "safe"},
		CreatedAt:      time.Now().UTC(),
	}

	// 1. Unsigned publish with valid Bearer token MUST be rejected (403 Forbidden).
	unsignedBody, _ := json.Marshal(map[string]any{"manifest": m})
	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(unsignedBody))
	req1.Header.Set("Authorization", "Bearer test-publish-secret")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unsigned publish, got %d", rec1.Code)
	}

	// 2. Signed by trusted witness key WITHOUT Bearer token MUST be rejected (403 — defeats GHSA-fcjf-85w2-g7qf replay!).
	if err := m.Sign("founder-witness", priv); err != nil {
		t.Fatal(err)
	}
	signedBody, _ := json.Marshal(map[string]any{"manifest": m})
	recNoTok := httptest.NewRecorder()
	h.ServeHTTP(recNoTok, httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(signedBody)))
	if recNoTok.Code != http.StatusForbidden {
		t.Fatalf("SECURITY: signed manifest without Bearer token MUST be rejected (403), got %d", recNoTok.Code)
	}

	// 3. Signed by trusted witness key WITH Bearer token MUST succeed (201 Created).
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(signedBody))
	req2.Header.Set("Authorization", "Bearer test-publish-secret")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusCreated {
		t.Fatalf("expected 201 for trusted witness + Bearer token publish, got %d (%s)", rec2.Code, rec2.Body.String())
	}

	// 4. GHSA-fcjf-85w2-g7qf Issue 1+2+3 attack chain: re-POSTing a public signed manifest with
	// renamed witness_id, forged small-order attestations, and defaced Summary MUST be rejected!
	tampered := m
	tampered.Summary = "DEFACED BY REPLAY"
	tampered.Attestations = append([]manifest.Attestation(nil), m.Attestations...)
	tampered.Attestations[0].WitnessID = "spoofed-witness"
	tampered.Attestations = append(tampered.Attestations, manifest.Attestation{
		WitnessID:    "keyless-identity",
		PublicKeyHex: "01" + strings.Repeat("00", 31),
		SignatureHex: "01" + strings.Repeat("00", 63),
	})
	tamperedBody, _ := json.Marshal(map[string]any{"manifest": tampered})
	// Without token -> 403
	recReplayNoTok := httptest.NewRecorder()
	h.ServeHTTP(recReplayNoTok, httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(tamperedBody)))
	if recReplayNoTok.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on unauthenticated replay, got %d", recReplayNoTok.Code)
	}
	// Even with token -> 400 because HasInvalidAttestation catches renamed v2 witness & small-order key!
	reqReplayTok := httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(tamperedBody))
	reqReplayTok.Header.Set("Authorization", "Bearer test-publish-secret")
	recReplayTok := httptest.NewRecorder()
	h.ServeHTTP(recReplayTok, reqReplayTok)
	if recReplayTok.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on tampered/small-order attestations, got %d (%s)", recReplayTok.Code, recReplayTok.Body.String())
	}

	// 5. Worker claim without Bearer token MUST fail closed (403).
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/api/v1/archive/jobs/claim", bytes.NewReader([]byte(`{"worker_id":"unauth"}`))))
	if rec3.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthenticated worker claim, got %d", rec3.Code)
	}

	// 6. Witness-only gateway config (no publishToken) MUST ALSO reject unauthenticated POST /api/v1/repos!
	hWitnessOnly := buildRouter(store, "", apiConfig{
		trustedWitnesses: map[string]bool{pubHex: true},
		upstreamHF:       "https://huggingface.co",
	})
	recWO := httptest.NewRecorder()
	hWitnessOnly.ServeHTTP(recWO, httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(signedBody)))
	if recWO.Code != http.StatusForbidden {
		t.Fatalf("SECURITY: witness-only config without publishToken must fail closed (403), got %d", recWO.Code)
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

func TestV02SubsetEndpointAndSliceHeartbeat(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "data/eng_Latn/000.parquet",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 16))), nil },
		},
	}, torrentpack.PackOptions{Name: "HuggingFaceFW--fineweb-2--eng_Latn@rev1"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-2",
		RepoType:       "dataset",
		Revision:       "rev1",
		Subset:         "eng_Latn",
		Tier:           0,
		TotalSizeBytes: 24_000_000_000,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		Files: []manifest.FileEntry{
			{Path: "data/eng_Latn/000.parquet", SizeBytes: 12_000_000_000},
			{Path: "data/eng_Latn/001.parquet", SizeBytes: 12_000_000_000},
		},
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}

	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// Post v0.2 slice heartbeat covering only s00 (50% coverage).
	hbPayload, _ := json.Marshal(map[string]any{
		"peer_id":    "node-slice-1",
		"region":     "eu",
		"infohashes": []string{},
		"slices": []map[string]any{
			{"infohash": pack.InfoHashV2, "slice_ids": []string{"s00"}},
		},
	})
	recHB := httptest.NewRecorder()
	h.ServeHTTP(recHB, httptest.NewRequest(http.MethodPost, "/api/v1/swarm/heartbeat", bytes.NewReader(hbPayload)))
	if recHB.Code != http.StatusOK {
		t.Fatalf("slice heartbeat failed: %d %s", recHB.Code, recHB.Body.String())
	}

	// Fetch subset via /api/v1/repos/dataset/HuggingFaceFW/fineweb-2?subset=eng_Latn
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, httptest.NewRequest(http.MethodGet, "/api/v1/repos/dataset/HuggingFaceFW/fineweb-2?subset=eng_Latn", nil))
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET subset failed: %d %s", recGet.Code, recGet.Body.String())
	}
	var got catalog.Entry
	if err := json.NewDecoder(recGet.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Manifest.Subset != "eng_Latn" {
		t.Fatalf("expected subset=eng_Latn, got %q", got.Manifest.Subset)
	}
	if got.SliceHealth == nil || got.SliceHealth.TotalSlices != 2 || got.SliceHealth.CoveredSlices != 1 || got.SliceHealth.CoveragePct != 50 || got.SliceHealth.PartialSeeders != 1 {
		t.Fatalf("unexpected API slice_health: %+v", got.SliceHealth)
	}

	// Check /api/v1/swarm/endangered?verified=true returns the verified subset with slice_health.
	recEnd := httptest.NewRecorder()
	h.ServeHTTP(recEnd, httptest.NewRequest(http.MethodGet, "/api/v1/swarm/endangered?verified=true", nil))
	if recEnd.Code != http.StatusOK {
		t.Fatalf("GET endangered failed: %d", recEnd.Code)
	}
	var endResp struct {
		Count int             `json:"count"`
		Items []catalog.Entry `json:"items"`
	}
	if err := json.NewDecoder(recEnd.Body).Decode(&endResp); err != nil {
		t.Fatal(err)
	}
	if endResp.Count != 1 || endResp.Items[0].SliceHealth == nil || len(endResp.Items[0].SliceHealth.Slices) != 2 {
		t.Fatalf("unexpected endangered response: %+v", endResp)
	}
}

func TestAdminPatchDeleteAndTakedownDisablesWebSeed(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("z"), 16))), nil },
		},
	}, torrentpack.PackOptions{Name: "org--demo@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	_, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/demo",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           1,
		TotalSizeBytes: pack.TotalBytes,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		CreatedAt:      time.Now().UTC(),
	}
	if err := m.Sign("witness-1", priv); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	// 1. Fail-closed check: even when publishToken is empty, PATCH and DELETE MUST return 403!
	hNoToken := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})
	recNoTok := httptest.NewRecorder()
	hNoToken.ServeHTTP(recNoTok, httptest.NewRequest(http.MethodDelete, "/api/v1/repos/model/org/demo", nil))
	if recNoTok.Code != http.StatusForbidden {
		t.Fatalf("expected fail-closed 403 on DELETE when publishToken unset, got %d", recNoTok.Code)
	}

	h := buildRouter(store, "", apiConfig{publishToken: "admin-secret", upstreamHF: "https://huggingface.co"})

	// 2. Unauthorized PATCH returns 403.
	recUnauth := httptest.NewRecorder()
	h.ServeHTTP(recUnauth, httptest.NewRequest(http.MethodPatch, "/api/v1/repos/model/org/demo", bytes.NewReader([]byte(`{"tier":0}`))))
	if recUnauth.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthorized PATCH, got %d", recUnauth.Code)
	}

	// 3. Authorized PATCH flips Tier 1 -> Tier 0 and updates Summary while keeping Ed25519 witness valid!
	reqPatch := httptest.NewRequest(http.MethodPatch, "/api/v1/repos/model/org/demo", bytes.NewReader([]byte(`{"tier":0,"summary":"Promoted to Noah's Ark Tier 0"}`)))
	reqPatch.Header.Set("Authorization", "Bearer admin-secret")
	recPatch := httptest.NewRecorder()
	h.ServeHTTP(recPatch, reqPatch)
	if recPatch.Code != http.StatusOK {
		t.Fatalf("expected 200 on PATCH, got %d (%s)", recPatch.Code, recPatch.Body.String())
	}
	var patched catalog.Entry
	if err := json.NewDecoder(recPatch.Body).Decode(&patched); err != nil {
		t.Fatal(err)
	}
	if patched.Manifest.Tier != 0 || patched.Manifest.Summary != "Promoted to Noah's Ark Tier 0" || patched.VerifiedWitness != 1 {
		t.Fatalf("unexpected PATCH result: tier=%d summary=%q witnesses=%d", patched.Manifest.Tier, patched.Manifest.Summary, patched.VerifiedWitness)
	}

	// 4. WebSeed redirect works BEFORE delete.
	recWSBefore := httptest.NewRecorder()
	h.ServeHTTP(recWSBefore, httptest.NewRequest(http.MethodGet, "/ws/model/org/demo/rev1/org--demo@rev1/model.safetensors", nil))
	if recWSBefore.Code != http.StatusFound {
		t.Fatalf("expected 302 before DELETE, got %d", recWSBefore.Code)
	}

	// 5. Authorized DELETE removes entry, deletes .torrent blob, and disables /ws/ redirect immediately!
	reqDel := httptest.NewRequest(http.MethodDelete, "/api/v1/repos/model/org/demo", nil)
	reqDel.Header.Set("Authorization", "Bearer admin-secret")
	recDel := httptest.NewRecorder()
	h.ServeHTTP(recDel, reqDel)
	if recDel.Code != http.StatusOK {
		t.Fatalf("expected 200 on DELETE, got %d (%s)", recDel.Code, recDel.Body.String())
	}

	recWSAfter := httptest.NewRecorder()
	h.ServeHTTP(recWSAfter, httptest.NewRequest(http.MethodGet, "/ws/model/org/demo/rev1/org--demo@rev1/model.safetensors", nil))
	if recWSAfter.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on /ws/ after DELETE takedown, got %d", recWSAfter.Code)
	}
	recTorAfter := httptest.NewRecorder()
	h.ServeHTTP(recTorAfter, httptest.NewRequest(http.MethodGet, "/api/v1/torrents/"+pack.InfoHashV2+".torrent", nil))
	if recTorAfter.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on .torrent after DELETE takedown, got %d", recTorAfter.Code)
	}
}

func TestHardeningClientIPSpoofingDotfilesCSPAndJobValidation(t *testing.T) {
	// 1. Spoofed X-Forwarded-For leftmost IP & untrusted CF-Connecting-IP must NOT bypass clientIP!
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.RemoteAddr = "172.18.0.5:43210"
	req.Header.Set("CF-Connecting-IP", "1.1.1.1")
	req.Header.Set("X-Forwarded-For", "9.9.9.9, 203.0.113.42")
	if got := clientIP(req, apiConfig{trustProxy: true, trustCloudflare: false}); got != "203.0.113.42" {
		t.Fatalf("expected rightmost proxy-appended IP 203.0.113.42, got %q", got)
	}
	// X-Real-IP set directly by Caddy takes precedence over XFF when not behind Cloudflare.
	req.Header.Set("X-Real-IP", "198.51.100.7")
	if got := clientIP(req, apiConfig{trustProxy: true, trustCloudflare: false}); got != "198.51.100.7" {
		t.Fatalf("expected X-Real-IP 198.51.100.7, got %q", got)
	}
	// Even when trustCloudflare=true, CF-Connecting-IP MUST be ignored if X-Real-IP is NOT a Cloudflare edge IP.
	if got := clientIP(req, apiConfig{trustProxy: true, trustCloudflare: true}); got != "198.51.100.7" {
		t.Fatalf("expected non-Cloudflare X-Real-IP 198.51.100.7 to ignore forged CF-Connecting-IP, got %q", got)
	}
	// When X-Real-IP IS a Cloudflare edge IP, CF-Connecting-IP is honored.
	req.Header.Set("X-Real-IP", "172.70.114.12")
	if got := clientIP(req, apiConfig{trustProxy: true, trustCloudflare: true}); got != "1.1.1.1" {
		t.Fatalf("expected CF-Connecting-IP 1.1.1.1 from Cloudflare edge IP, got %q", got)
	}

	// 2. Static server must reject dotfiles (.env) and serve CSP + Permissions-Policy headers.
	webDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(webDir, ".env"), []byte("SECRET=1"), 0o644)
	_ = os.WriteFile(filepath.Join(webDir, "agent-setup.txt"), []byte("hello"), 0o644)
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := buildRouter(store, webDir, apiConfig{upstreamHF: "https://huggingface.co"})

	recDot := httptest.NewRecorder()
	h.ServeHTTP(recDot, httptest.NewRequest(http.MethodGet, "/.env", nil))
	if recDot.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for dotfile /.env, got %d", recDot.Code)
	}

	recTxt := httptest.NewRecorder()
	h.ServeHTTP(recTxt, httptest.NewRequest(http.MethodGet, "/agent-setup.txt", nil))
	if recTxt.Code != http.StatusOK || !strings.HasPrefix(recTxt.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("expected 200 text/plain for /agent-setup.txt, got %d %q", recTxt.Code, recTxt.Header().Get("Content-Type"))
	}
	if !strings.Contains(recTxt.Header().Get("Content-Security-Policy"), "script-src 'self'") {
		t.Fatalf("missing strict CSP header: %q", recTxt.Header().Get("Content-Security-Policy"))
	}

	// 3. Invalid archive job repo_id / revision must return 400.
	recBadJob := httptest.NewRecorder()
	h.ServeHTTP(recBadJob, httptest.NewRequest(http.MethodPost, "/api/v1/archive/jobs", bytes.NewReader([]byte(`{"repo_id":"../etc/passwd","revision":"main"}`))))
	if recBadJob.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malicious repo_id job, got %d", recBadJob.Code)
	}
}

func TestMirrorSyncTransfersCatalogAndVerifiedTorrents(t *testing.T) {
	// 1. Set up upstream openface-api with a verified repository and .torrent blob.
	upStore, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "config.json",
			Size:    18,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte(`{"model":"mirror"}`))), nil },
		},
	}, torrentpack.PackOptions{Name: "Qwen--MirrorDemo@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = upStore.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/MirrorDemo",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}
	upHandler := buildRouter(upStore, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// 2. Sync into a fresh independent mirror store via in-process RoundTripper (no host socket needed).
	mirrorStore, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Transport: roundTripHandler{h: upHandler},
	}
	nEntries, nTorrents, err := syncMirrorOnce(context.Background(), client, mirrorStore, "https://upstream.openface.test")
	if err != nil {
		t.Fatalf("syncMirrorOnce failed: %v", err)
	}
	if nEntries != 1 || nTorrents != 1 {
		t.Fatalf("expected 1 entry and 1 mirrored torrent, got entries=%d torrents=%d", nEntries, nTorrents)
	}

	// 3. Independent mirror must now serve the exact .torrent blob and /ws/ redirect on its own!
	mirrorHandler := buildRouter(mirrorStore, "", apiConfig{upstreamHF: "https://huggingface.co"})
	recTor := httptest.NewRecorder()
	mirrorHandler.ServeHTTP(recTor, httptest.NewRequest(http.MethodGet, "/api/v1/torrents/"+pack.InfoHashV2+".torrent", nil))
	if recTor.Code != http.StatusOK || !bytes.Equal(recTor.Body.Bytes(), pack.TorrentBytes) {
		t.Fatalf("mirror .torrent response mismatch: status=%d len=%d", recTor.Code, recTor.Body.Len())
	}

	recWS := httptest.NewRecorder()
	mirrorHandler.ServeHTTP(recWS, httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/MirrorDemo/rev1/Qwen--MirrorDemo@rev1/config.json", nil))
	if recWS.Code != http.StatusFound {
		t.Fatalf("expected 302 from mirror /ws/, got %d", recWS.Code)
	}

	// 4. Second sync must be idempotent (0 new torrents needed).
	_, nTorrents2, err := syncMirrorOnce(context.Background(), client, mirrorStore, "https://upstream.openface.test")
	if err != nil || nTorrents2 != 0 {
		t.Fatalf("expected 0 new torrents on second sync, got %d (err=%v)", nTorrents2, err)
	}

	// 5. Tampered torrent blob with mismatched infohash MUST be rejected!
	if err := mirrorStore.SaveTorrentBlob(strings.Repeat("a", 64), pack.TorrentBytes); err == nil {
		t.Fatal("expected SaveTorrentBlob to reject mismatched infohash_v2")
	}
}

func TestReposSearchPaginationAndFacetsAPI(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SeedFromFile(filepath.Join("..", "..", "spec", "seed_tier0_noahs_ark.json")); err != nil {
		t.Fatal(err)
	}
	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/repos?page=2&limit=10&sort=name_asc", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	var page2 catalog.SearchPage
	if err := json.Unmarshal(rec.Body.Bytes(), &page2); err != nil {
		t.Fatal(err)
	}
	if page2.Page != 2 || page2.Limit != 10 || page2.Count != 10 || page2.Total < 30 || page2.TotalPages < 4 {
		t.Fatalf("unexpected page 2 response: page=%d limit=%d count=%d total=%d total_pages=%d",
			page2.Page, page2.Limit, page2.Count, page2.Total, page2.TotalPages)
	}
	if len(page2.Facets.Licenses) == 0 || len(page2.Facets.Tags) == 0 {
		t.Fatalf("expected non-empty facets in /api/v1/repos response")
	}

	recQ := httptest.NewRecorder()
	h.ServeHTTP(recQ, httptest.NewRequest(http.MethodGet, "/api/v1/repos?q=qwen+apache&status=target&limit=25", nil))
	if recQ.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for multi-token query, got %d", recQ.Code)
	}
	var qRes catalog.SearchPage
	if err := json.Unmarshal(recQ.Body.Bytes(), &qRes); err != nil {
		t.Fatal(err)
	}
	if qRes.Total < 3 {
		t.Fatalf("expected >= 3 Qwen Apache-2.0 targets, got %d", qRes.Total)
	}
}

func TestClientIPBlocksDirectOriginCloudflareSpoofing(t *testing.T) {
	cfg := apiConfig{trustProxy: true, trustCloudflare: true}

	// 1. Legitimate request arriving from a real Cloudflare edge IP -> honor CF-Connecting-IP.
	reqCF := httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
	reqCF.RemoteAddr = "172.18.0.2:50000"
	reqCF.Header.Set("X-Real-IP", "172.70.114.12") // inside Cloudflare 172.64.0.0/13
	reqCF.Header.Set("CF-Connecting-IP", "203.0.113.55")
	if got := clientIP(reqCF, cfg); got != "203.0.113.55" {
		t.Fatalf("expected CF-Connecting-IP 203.0.113.55 from real Cloudflare edge, got %q", got)
	}

	// 2. Attacker bypassing Cloudflare and connecting directly to VPS origin IP with forged CF-Connecting-IP -> MUST IGNORE!
	reqSpoof := httptest.NewRequest(http.MethodPost, "/api/v1/swarm/heartbeat", nil)
	reqSpoof.RemoteAddr = "172.18.0.2:50001"
	reqSpoof.Header.Set("X-Real-IP", "198.51.100.77") // attacker's real IP (NOT Cloudflare!)
	reqSpoof.Header.Set("CF-Connecting-IP", "1.2.3.4")
	if got := clientIP(reqSpoof, cfg); got != "198.51.100.77" {
		t.Fatalf("SECURITY: direct-to-origin attacker spoofed CF-Connecting-IP! got %q want 198.51.100.77", got)
	}

	// 3. Cloudflare IPv6 edge -> honor CF-Connecting-IP.
	reqCF6 := httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
	reqCF6.Header.Set("X-Real-IP", "2a06:98c0:3600::103")
	reqCF6.Header.Set("CF-Connecting-IP", "198.51.100.99")
	if got := clientIP(reqCF6, cfg); got != "198.51.100.99" {
		t.Fatalf("expected CF-Connecting-IP from Cloudflare IPv6 edge, got %q", got)
	}
}

func TestV032SlimSlicesOfficialDedupeAndScopedFacets(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	makePack := func(name, file string) *torrentpack.PackResult {
		p, err := torrentpack.PackStream([]torrentpack.FileSpec{
			{
				RelPath: file,
				Size:    16,
				Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("m"), 16))), nil },
			},
		}, torrentpack.PackOptions{Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	pModelOfficial := makePack("Qwen--Qwen3-32B@rev1", "model.safetensors")
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen3-32B",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		License:        "apache-2.0",
		Tags:           []string{"reasoning", "moe"},
		TotalSizeBytes: 32_000_000_000,
		InfoHashV1:     pModelOfficial.InfoHashV1,
		InfoHashV2:     pModelOfficial.InfoHashV2,
		MagnetURI:      pModelOfficial.MagnetURI,
		Files: []manifest.FileEntry{
			{Path: "model-00001.safetensors", SizeBytes: 16_000_000_000},
			{Path: "model-00002.safetensors", SizeBytes: 16_000_000_000},
		},
	}, pModelOfficial.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	pModelCommunity := makePack("random-user--tiny-eval@rev1", "weights.safetensors")
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "random-user/tiny-eval",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           2,
		License:        "mit",
		Tags:           []string{"eval"},
		TotalSizeBytes: 5_000_000_000,
		InfoHashV1:     pModelCommunity.InfoHashV1,
		InfoHashV2:     pModelCommunity.InfoHashV2,
		MagnetURI:      pModelCommunity.MagnetURI,
		Files:          []manifest.FileEntry{{Path: "weights.safetensors", SizeBytes: 5_000_000_000}},
	}, pModelCommunity.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	// Two subsets of the same official dataset -> tests dedupe=1 (subset_count=2) + dataset-scoped facets.
	for _, sub := range []string{"rus_Cyrl-part01", "rus_Cyrl-part02"} {
		pk := makePack("HuggingFaceFW--fineweb-2--"+sub+"@rev1", "data/"+sub+".parquet")
		if _, err := store.UpsertManifest(manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			RepoID:         "HuggingFaceFW/fineweb-2",
			RepoType:       "dataset",
			Subset:         sub,
			Revision:       "rev1",
			Tier:           0,
			License:        "odc-by",
			Tags:           []string{"web-corpus", "multilingual"},
			TotalSizeBytes: 24_000_000_000,
			InfoHashV1:     pk.InfoHashV1,
			InfoHashV2:     pk.InfoHashV2,
			MagnetURI:      pk.MagnetURI,
			Files: []manifest.FileEntry{
				{Path: "data/" + sub + "-000.parquet", SizeBytes: 12_000_000_000},
				{Path: "data/" + sub + "-001.parquet", SizeBytes: 12_000_000_000},
			},
		}, pk.TorrentBytes); err != nil {
			t.Fatal(err)
		}
	}

	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// 1. slim=1 strips BOTH manifest.files AND slice_health.slices, while preserving file_count and slice_health.total_slices.
	recSlim := httptest.NewRecorder()
	h.ServeHTTP(recSlim, httptest.NewRequest(http.MethodGet, "/api/v1/repos?type=model&official=1&slim=1", nil))
	if recSlim.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", recSlim.Code)
	}
	var slimRes catalog.SearchPage
	if err := json.NewDecoder(recSlim.Body).Decode(&slimRes); err != nil {
		t.Fatal(err)
	}
	if slimRes.Total != 1 || len(slimRes.Items) != 1 || slimRes.Items[0].Manifest.RepoID != "Qwen/Qwen3-32B" {
		t.Fatalf("expected only official Qwen model, got total=%d items=%+v", slimRes.Total, slimRes.Items)
	}
	it := slimRes.Items[0]
	if len(it.Manifest.Files) != 0 || it.FileCount != 2 {
		t.Fatalf("expected slim files stripped with file_count=2, got files=%d count=%d", len(it.Manifest.Files), it.FileCount)
	}
	if it.SliceHealth == nil || it.SliceHealth.TotalSlices != 2 || len(it.SliceHealth.Slices) != 0 {
		t.Fatalf("expected slice_health summary preserved but slices[] stripped in slim=1, got %+v", it.SliceHealth)
	}

	// Verify model-scoped facets normalize casing ("Apache-2.0", "MIT") and exclude dataset-only "ODC-BY" / "web-corpus".
	foundApache, foundMIT, foundODC := false, false, false
	for _, lf := range slimRes.Facets.Licenses {
		if lf.Value == "Apache-2.0" {
			foundApache = true
		}
		if lf.Value == "MIT" {
			foundMIT = true
		}
		if strings.EqualFold(lf.Value, "odc-by") {
			foundODC = true
		}
	}
	if !foundApache || !foundMIT || foundODC {
		t.Fatalf("unexpected model-scoped license facets: %+v", slimRes.Facets.Licenses)
	}
	for _, tf := range slimRes.Facets.Tags {
		if tf.Value == "web-corpus" {
			t.Fatalf("dataset-only tag leaked into model facets: %+v", slimRes.Facets.Tags)
		}
	}

	// 2. slim=1&include_slices=1 keeps slice_health.slices intact for the Swarm Pledge simulator!
	recInc := httptest.NewRecorder()
	h.ServeHTTP(recInc, httptest.NewRequest(http.MethodGet, "/api/v1/repos?type=model&official=1&slim=1&include_slices=1", nil))
	var incRes catalog.SearchPage
	if err := json.NewDecoder(recInc.Body).Decode(&incRes); err != nil {
		t.Fatal(err)
	}
	if len(incRes.Items) != 1 || incRes.Items[0].SliceHealth == nil || len(incRes.Items[0].SliceHealth.Slices) != 2 {
		t.Fatalf("expected include_slices=1 to preserve 2 slices, got %+v", incRes.Items)
	}

	// 3. dedupe=1 collapses multi-subset repos and reports subset_count=2 while keeping dataset-scoped ODC-BY facet.
	recDed := httptest.NewRecorder()
	h.ServeHTTP(recDed, httptest.NewRequest(http.MethodGet, "/api/v1/repos?type=dataset&dedupe=1&slim=1", nil))
	var dedRes catalog.SearchPage
	if err := json.NewDecoder(recDed.Body).Decode(&dedRes); err != nil {
		t.Fatal(err)
	}
	if dedRes.Total != 1 || len(dedRes.Items) != 1 || dedRes.Items[0].SubsetCount != 2 {
		t.Fatalf("expected dedupe=1 to collapse 2 fineweb-2 subsets into 1 entry with subset_count=2, got total=%d items=%+v", dedRes.Total, dedRes.Items)
	}
	if len(dedRes.Facets.Licenses) != 1 || dedRes.Facets.Licenses[0].Value != "ODC-BY" {
		t.Fatalf("expected dataset-scoped license facet ODC-BY, got %+v", dedRes.Facets.Licenses)
	}

	// 4. Without dedupe=1, both subsets are returned (backward compatibility).
	recAll := httptest.NewRecorder()
	h.ServeHTTP(recAll, httptest.NewRequest(http.MethodGet, "/api/v1/repos?type=dataset&slim=1", nil))
	var allRes catalog.SearchPage
	if err := json.NewDecoder(recAll.Body).Decode(&allRes); err != nil {
		t.Fatal(err)
	}
	if allRes.Total != 2 || len(allRes.Items) != 2 {
		t.Fatalf("expected 2 dataset subsets without dedupe, got total=%d", allRes.Total)
	}
}

func TestV033SyncingHeartbeatHonestyAndTransition(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("s"), 16))), nil },
		},
	}, torrentpack.PackOptions{Name: "Qwen--SyncDemo@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/SyncDemo",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: 50_000_000_000,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}, pack.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	// 1. Node reports archive in syncing_infohashes (still downloading): seeder_count MUST remain 0,
	// syncing_count MUST be 1, and active_seed_nodes in /api/v1/stats MUST count the syncing node!
	hbSync, _ := json.Marshal(map[string]any{
		"peer_id":            "node-sync-1",
		"region":             "ap-southeast",
		"infohashes":         []string{},
		"syncing_infohashes": []string{pack.InfoHashV2},
	})
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/api/v1/swarm/heartbeat", bytes.NewReader(hbSync)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("syncing heartbeat failed: %d %s", rec1.Code, rec1.Body.String())
	}

	got1, ok := store.Get("model", "Qwen/SyncDemo")
	if !ok || got1.SeederCount != 0 || got1.SyncingCount != 1 {
		t.Fatalf("expected seeder_count=0 syncing_count=1 while downloading, got seeders=%d syncing=%d", got1.SeederCount, got1.SyncingCount)
	}
	st1 := store.Stats()
	if st1.ActiveSeedNodes != 1 {
		t.Fatalf("expected syncing node to count in active_seed_nodes=1, got %d", st1.ActiveSeedNodes)
	}

	// 2. Once download completes & verifies, same node moves hash to infohashes -> seeder_count=1, syncing_count=0 immediately!
	hbDone, _ := json.Marshal(map[string]any{
		"peer_id":    "node-sync-1",
		"region":     "ap-southeast",
		"infohashes": []string{pack.InfoHashV2},
	})
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/swarm/heartbeat", bytes.NewReader(hbDone)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("completed heartbeat failed: %d", rec2.Code)
	}
	got2, _ := store.Get("model", "Qwen/SyncDemo")
	if got2.SeederCount != 1 || got2.SyncingCount != 0 {
		t.Fatalf("expected immediate transition to seeder_count=1 syncing_count=0, got seeders=%d syncing=%d", got2.SeederCount, got2.SyncingCount)
	}

	// 3. Upgrade cleanup: if same peer later reports the hash in syncing_infohashes (e.g., upgraded watch-dir node),
	// stale optimistic full-seeder count clears immediately without waiting for TTL decay.
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/api/v1/swarm/heartbeat", bytes.NewReader(hbSync)))
	if rec3.Code != http.StatusOK {
		t.Fatalf("downgrade-to-syncing heartbeat failed: %d", rec3.Code)
	}
	got3, _ := store.Get("model", "Qwen/SyncDemo")
	if got3.SeederCount != 0 || got3.SyncingCount != 1 {
		t.Fatalf("expected stale full heartbeat cleared on syncing report, got seeders=%d syncing=%d", got3.SeederCount, got3.SyncingCount)
	}
}

func TestSprint1HardeningReadOnlyCIDRRateLimitPadAndWitnessPublish(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Read-only mode blocks POST /api/v1/archive/jobs and POST /api/v1/repos.
	ro := buildRouter(store, "", apiConfig{readOnly: true, upstreamHF: "https://huggingface.co"})
	recRO := httptest.NewRecorder()
	ro.ServeHTTP(recRO, httptest.NewRequest(http.MethodPost, "/api/v1/archive/jobs", strings.NewReader(`{"repo_id":"Qwen/Qwen3-0.6B-FP8","repo_type":"model"}`)))
	if recRO.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on read-only archive job submit, got %d", recRO.Code)
	}

	// 2. clientIP validates proxy peer CIDR AND rejects garbage X-Real-IP headers!
	proxyCfg := apiConfig{
		trustProxy:        true,
		trustedProxyCIDRs: parseCIDRs([]string{"127.0.0.0/8", "::1/128"}),
	}
	reqUntrustedPeer := httptest.NewRequest(http.MethodGet, "/", nil)
	reqUntrustedPeer.RemoteAddr = "198.51.100.77:54321"
	reqUntrustedPeer.Header.Set("X-Real-IP", "1.2.3.4")
	if got := clientIP(reqUntrustedPeer, proxyCfg); got != "198.51.100.77" {
		t.Fatalf("untrusted peer spoofed clientIP: got %q want 198.51.100.77", got)
	}
	reqBadHeader := httptest.NewRequest(http.MethodGet, "/", nil)
	reqBadHeader.RemoteAddr = "127.0.0.1:54321"
	reqBadHeader.Header.Set("X-Real-IP", "not-an-ip-spoof")
	if got := clientIP(reqBadHeader, proxyCfg); got != "127.0.0.1" {
		t.Fatalf("invalid X-Real-IP was accepted as rate-limit key: got %q want 127.0.0.1", got)
	}

	// 3. IPv6 /64 rate-limit key normalization defeats single-host /64 rotation.
	k1 := rateLimitKey("2001:db8:abcd:1234::1")
	k2 := rateLimitKey("2001:db8:abcd:1234:ffff:eeee:dddd:cccc")
	if k1 != k2 || !strings.HasSuffix(k1, "/64") {
		t.Fatalf("IPv6 addresses in same /64 must share rate-limit bucket: %q vs %q", k1, k2)
	}

	// 4. When trustedWitnesses is configured, publishToken ALONE cannot publish an unsigned manifest!
	trustedPub, trustedPriv, _ := manifest.GenerateKeypair()
	trustedSet := map[string]bool{hex.EncodeToString(trustedPub): true}
	hAuth := buildRouter(store, "", apiConfig{
		publishToken:     "secret-publish-token",
		trustedWitnesses: trustedSet,
		upstreamHF:       "https://huggingface.co",
	})
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "config.json", Size: 12, Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(`{"ok":true}` + "\n")), nil }},
	}, torrentpack.PackOptions{Name: "Qwen--WitnessReq@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	unsignedManifest := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/WitnessReq",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}
	bodyUnsigned, _ := json.Marshal(map[string]any{
		"manifest":       unsignedManifest,
		"torrent_base64": base64.StdEncoding.EncodeToString(pack.TorrentBytes),
	})
	reqUnsigned := httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(bodyUnsigned))
	reqUnsigned.Header.Set("Authorization", "Bearer secret-publish-token")
	recUnsigned := httptest.NewRecorder()
	hAuth.ServeHTTP(recUnsigned, reqUnsigned)
	if recUnsigned.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unsigned publish when trusted witnesses configured, got %d (%s)", recUnsigned.Code, recUnsigned.Body.String())
	}

	// Signed by trusted witness MUST succeed!
	signedManifest := unsignedManifest
	_ = signedManifest.Sign("official-w1", trustedPriv)
	bodySigned, _ := json.Marshal(map[string]any{
		"manifest":       signedManifest,
		"torrent_base64": base64.StdEncoding.EncodeToString(pack.TorrentBytes),
	})
	reqSigned := httptest.NewRequest(http.MethodPost, "/api/v1/repos", bytes.NewReader(bodySigned))
	reqSigned.Header.Set("Authorization", "Bearer secret-publish-token")
	recSigned := httptest.NewRecorder()
	hAuth.ServeHTTP(recSigned, reqSigned)
	if recSigned.Code != http.StatusCreated {
		t.Fatalf("expected 201 for trusted-witness signed publish, got %d (%s)", recSigned.Code, recSigned.Body.String())
	}

	// 5. Synthetic .pad/<len> exceeding repo's PieceLength (256 KiB) MUST return 404!
	recPadBad := httptest.NewRecorder()
	hAuth.ServeHTTP(recPadBad, httptest.NewRequest(http.MethodGet, "/ws/model/Qwen/WitnessReq/rev1/Qwen--WitnessReq@rev1/.pad/524288", nil))
	if recPadBad.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for .pad length >= piece_length, got %d", recPadBad.Code)
	}
}

type roundTripHandler struct{ h http.Handler }

func (rt roundTripHandler) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	rt.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}
