package main

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/openface-ai/openface/pkg/bencode"
	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestWebSeedRawRedirectProbingAndOnionIsolation(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: ".gitattributes", Size: 16, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 16))), nil
		}},
		{RelPath: "README.md", Size: 64, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("r"), 64))), nil
		}},
		{RelPath: "small-lfs.bin", Size: 128, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("l"), 128))), nil
		}},
		{RelPath: "flaky.py", Size: 32, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("p"), 32))), nil
		}},
	}, torrentpack.PackOptions{
		Name: "legacy-datasets--wiki-test@rev1",
		WebSeeds: []string{
			"https://openface.co/ws/dataset/legacy-datasets/wiki-test/rev1/",
			"https://huggingface.co/datasets/legacy-datasets/wiki-test/resolve/rev1/",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	files := make([]manifest.FileEntry, 0, len(pack.Files)+1)
	for _, pf := range pack.Files {
		files = append(files, manifest.FileEntry{
			Path:       pf.Path,
			SizeBytes:  pf.SizeBytes,
			SHA256:     pf.SHA256Hex,
			PiecesRoot: pf.PiecesRootHex,
		})
	}
	// Add a >10 MiB manifest entry to confirm oversized files skip HEAD probing entirely.
	files = append(files, manifest.FileEntry{
		Path:      "data/train.parquet",
		SizeBytes: (10 << 20) + 1,
		SHA256:    strings.Repeat("b", 64),
	})
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "legacy-datasets/wiki-test",
		RepoType:       "dataset",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes + (10 << 20) + 1,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		Files:          files,
		WebSeeds: []string{
			"https://openface.co/ws/dataset/legacy-datasets/wiki-test/rev1/",
			"https://huggingface.co/datasets/legacy-datasets/wiki-test/resolve/rev1/",
		},
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}

	var headCount atomic.Int64
	probeClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodHead {
				t.Errorf("expected HEAD probe, got %s", r.Method)
			}
			headCount.Add(1)
			resp := &http.Response{
				Header: make(http.Header),
				Body:   io.NopCloser(strings.NewReader("")),
			}
			switch r.URL.Path {
			case "/datasets/legacy-datasets/wiki-test/resolve/rev1/README.md",
				"/datasets/legacy-datasets/wiki-test/resolve/rev1/.gitattributes":
				resp.StatusCode = http.StatusTemporaryRedirect
				resp.Header.Set("Location", "/api/resolve-cache/datasets/legacy-datasets/wiki-test/rev1/README.md?etag=%22abc%22")
			case "/datasets/legacy-datasets/wiki-test/resolve/rev1/small-lfs.bin":
				resp.StatusCode = http.StatusFound
				resp.Header.Set("Location", "https://us.aws.cdn.hf.co/xet-bridge-us/obj?sig=1")
			case "/datasets/legacy-datasets/wiki-test/resolve/rev1/flaky.py":
				resp.StatusCode = http.StatusServiceUnavailable
			default:
				resp.StatusCode = http.StatusNotFound
			}
			return resp, nil
		}),
	}

	h := buildRouter(store, "", apiConfig{
		upstreamHF:    "https://huggingface.co",
		wsProbeClient: probeClient,
	})

	// 1. Concurrent requests for README.md share 1 singleflight HEAD probe and redirect to /raw/.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/README.md", nil))
			if rec.Code != http.StatusFound {
				t.Errorf("README.md status=%d want 302", rec.Code)
				return
			}
			wantLoc := "https://huggingface.co/datasets/legacy-datasets/wiki-test/raw/rev1/README.md"
			if got := rec.Header().Get("Location"); got != wantLoc {
				t.Errorf("README.md Location=%q want %q", got, wantLoc)
			}
			if got := rec.Header().Get("X-OpenFace-WebSeed"); got != "bep19-raw-redirect" {
				t.Errorf("README.md X-OpenFace-WebSeed=%q want bep19-raw-redirect", got)
			}
			if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
				t.Errorf("README.md Referrer-Policy=%q want no-referrer", got)
			}
		}()
	}
	wg.Wait()
	if got := headCount.Load(); got != 1 {
		t.Fatalf("expected 1 singleflight HEAD probe for 16 concurrent README.md requests, got %d", got)
	}

	// 2. Subsequent cached hit issues 0 upstream HEAD probes.
	recCached := httptest.NewRecorder()
	h.ServeHTTP(recCached, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/README.md", nil))
	if recCached.Header().Get("Location") != "https://huggingface.co/datasets/legacy-datasets/wiki-test/raw/rev1/README.md" || headCount.Load() != 1 {
		t.Fatalf("expected cached /raw/ redirect with 0 extra HEAD probes, got loc=%q heads=%d", recCached.Header().Get("Location"), headCount.Load())
	}

	// 3. Small LFS file redirects to /resolve/ (NEVER /raw/ pointer!).
	recLFS := httptest.NewRecorder()
	h.ServeHTTP(recLFS, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/small-lfs.bin", nil))
	if want := "https://huggingface.co/datasets/legacy-datasets/wiki-test/resolve/rev1/small-lfs.bin"; recLFS.Header().Get("Location") != want {
		t.Fatalf("LFS file MUST stay on /resolve/, got %q want %q", recLFS.Header().Get("Location"), want)
	}
	if recLFS.Header().Get("X-OpenFace-WebSeed") != "bep19-redirect" {
		t.Fatalf("LFS header=%q want bep19-redirect", recLFS.Header().Get("X-OpenFace-WebSeed"))
	}

	// 4. Oversized file (> 10 MiB) skips HEAD probing completely.
	beforeLarge := headCount.Load()
	recLarge := httptest.NewRecorder()
	h.ServeHTTP(recLarge, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/data/train.parquet", nil))
	if recLarge.Code != http.StatusFound || headCount.Load() != beforeLarge {
		t.Fatalf("expected oversized file to skip HEAD probe: code=%d probes_before=%d probes_after=%d", recLarge.Code, beforeLarge, headCount.Load())
	}

	// 5. Unarchived filename not in manifest skips HEAD probing completely.
	beforeUnlisted := headCount.Load()
	recUnlisted := httptest.NewRecorder()
	h.ServeHTTP(recUnlisted, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/not-in-manifest.txt", nil))
	if recUnlisted.Code != http.StatusFound || headCount.Load() != beforeUnlisted {
		t.Fatalf("expected unlisted filename to skip HEAD probe: code=%d probes=%d", recUnlisted.Code, headCount.Load()-beforeUnlisted)
	}

	// 6. Upstream 503 fails open cleanly to /resolve/ AND sets Cache-Control: no-store (no 24h CDN poisoning!).
	recFlaky := httptest.NewRecorder()
	h.ServeHTTP(recFlaky, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/flaky.py", nil))
	if want := "https://huggingface.co/datasets/legacy-datasets/wiki-test/resolve/rev1/flaky.py"; recFlaky.Header().Get("Location") != want {
		t.Fatalf("503 probe must fail open to /resolve/, got %q", recFlaky.Header().Get("Location"))
	}
	if cc := recFlaky.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("SECURITY: transient 503 probe must emit Cache-Control: no-store, got %q", cc)
	}

	// 6b. HIGH-1: Mixed-case repoID/rev collapse to canonical cache key (0 extra probes); whitespace-padded filename does NOT match or probe; >2048 filePath returns 400.
	beforeCanon := headCount.Load()
	recMixed := httptest.NewRecorder()
	h.ServeHTTP(recMixed, httptest.NewRequest(http.MethodGet, "/ws/dataset/LEGACY-DATASETS/WIKI-TEST/REV1/legacy-datasets--wiki-test@rev1/README.md", nil))
	if recMixed.Code != http.StatusFound || recMixed.Header().Get("Location") != "https://huggingface.co/datasets/legacy-datasets/wiki-test/raw/rev1/README.md" {
		t.Fatalf("expected canonicalized /raw/ redirect for mixed-case repo/rev, got code=%d loc=%q", recMixed.Code, recMixed.Header().Get("Location"))
	}
	if headCount.Load() != beforeCanon {
		t.Fatalf("SECURITY: mixed-case repo/rev caused cache miss / extra probe (%d != %d)", headCount.Load(), beforeCanon)
	}
	recPadded := httptest.NewRecorder()
	h.ServeHTTP(recPadded, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/README.md%20%20", nil))
	if headCount.Load() != beforeCanon {
		t.Fatalf("SECURITY: whitespace-padded filename triggered probe (%d != %d)", headCount.Load(), beforeCanon)
	}
	recTooLong := httptest.NewRecorder()
	h.ServeHTTP(recTooLong, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/"+strings.Repeat("a", 2100), nil))
	if recTooLong.Code != http.StatusBadRequest {
		t.Fatalf("SECURITY: expected 400 for >2048-byte filePath, got %d", recTooLong.Code)
	}

	// 6c. MEDIUM-1: Dual-homed .onion request skips outbound probe AND sets Cache-Control: private, no-store (no CDN spoof poisoning).
	beforeDualOnion := headCount.Load()
	reqDualOnion := httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/.gitattributes", nil)
	reqDualOnion.Header.Set("X-Forwarded-Host", "khhesi4kbuidv7rxsrvxhzfltwpfycnfhqu6ss2tlml347o7xlu5krid.onion")
	recDualOnion := httptest.NewRecorder()
	h.ServeHTTP(recDualOnion, reqDualOnion)
	if headCount.Load() != beforeDualOnion {
		t.Fatalf("SECURITY: dual-homed .onion request triggered outbound HEAD probe")
	}
	if cc := recDualOnion.Header().Get("Cache-Control"); cc != "private, no-store" {
		t.Fatalf("SECURITY: dual-homed .onion request must set private, no-store, got %q", cc)
	}

	// 7. Cross-host spoofed /api/resolve-cache/ Location MUST be rejected.
	if isHFResolveCacheRedirect(http.StatusTemporaryRedirect, "https://evil.example/api/resolve-cache/foo", "https://huggingface.co") {
		t.Fatal("SECURITY: cross-host /api/resolve-cache/ redirect must be rejected")
	}
	if !isHFResolveCacheRedirect(http.StatusTemporaryRedirect, "/api/resolve-cache/datasets/a/b/rev/README.md?etag=1", "https://huggingface.co") {
		t.Fatal("expected relative same-host /api/resolve-cache/ redirect to match")
	}

	// 8. Onion mode MUST completely disable outbound HEAD probes and clearnet fallback WebSeeds.
	var onionProbes atomic.Int64
	onionHandler := buildRouter(store, "", apiConfig{
		upstreamHF: "https://huggingface.co",
		onionMode:  true,
		wsProbeClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				onionProbes.Add(1)
				return nil, io.EOF
			}),
		},
	})
	recOnionWS := httptest.NewRecorder()
	onionHandler.ServeHTTP(recOnionWS, httptest.NewRequest(http.MethodGet, "/ws/dataset/legacy-datasets/wiki-test/rev1/legacy-datasets--wiki-test@rev1/README.md", nil))
	if onionProbes.Load() != 0 {
		t.Fatalf("SECURITY: onionMode triggered %d outbound HEAD probes", onionProbes.Load())
	}
	if want := "https://huggingface.co/datasets/legacy-datasets/wiki-test/resolve/rev1/README.md"; recOnionWS.Header().Get("Location") != want {
		t.Fatalf("onionMode Location=%q want %q", recOnionWS.Header().Get("Location"), want)
	}
}

func TestTorrentFallbackWebSeedsPreserveInfoHashesAndOnionIsolation(t *testing.T) {
	store, err := catalog.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "README.md", Size: 64, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 64))), nil
		}},
	}, torrentpack.PackOptions{
		Name: "legacy-datasets--wiki-fb@rev1",
		WebSeeds: []string{
			"https://openface.co/ws/dataset/legacy-datasets/wiki-fb/rev1/",
			"https://huggingface.co/datasets/legacy-datasets/wiki-fb/resolve/rev1/",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "legacy-datasets/wiki-fb",
		RepoType:       "dataset",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		WebSeeds: []string{
			"https://openface.co/ws/dataset/legacy-datasets/wiki-fb/rev1/",
			"https://huggingface.co/datasets/legacy-datasets/wiki-fb/resolve/rev1/",
		},
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}

	h := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co"})

	for _, u := range []string{
		"/api/v1/torrents/" + pack.InfoHashV2 + ".torrent",
		"/api/v1/repos/dataset/legacy-datasets/wiki-fb/torrent",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, u, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s code=%d", u, rec.Code)
		}
		served := rec.Body.Bytes()
		sum := sha256.Sum256(served)
		wantETag := `"` + pack.InfoHashV2 + `-ws` + hex.EncodeToString(sum[:6]) + `"`
		if got := rec.Header().Get("ETag"); got != wantETag {
			t.Fatalf("GET %s ETag=%q want %q", u, got, wantETag)
		}

		// Verify raw info dict and both infohash_v1 / infohash_v2 are BIT-FOR-BIT identical.
		infoRaw, err := bencode.ExtractInfoRaw(served)
		if err != nil {
			t.Fatalf("ExtractInfoRaw(%s): %v", u, err)
		}
		h1 := sha1.Sum(infoRaw)
		h2 := sha256.Sum256(infoRaw)
		if hex.EncodeToString(h1[:]) != pack.InfoHashV1 || hex.EncodeToString(h2[:]) != pack.InfoHashV2 {
			t.Fatalf("SECURITY: %s mutated infohash: got v1=%x v2=%x want v1=%s v2=%s", u, h1, h2, pack.InfoHashV1, pack.InfoHashV2)
		}

		// Verify url-list contains openface.co, openface.fi, openface.cx, and huggingface.co in order.
		rawUL, ok, err := bencode.ExtractRootKeyRaw(served, "url-list")
		if err != nil || !ok {
			t.Fatalf("%s missing url-list: ok=%v err=%v", u, ok, err)
		}
		val, err := bencode.Unmarshal(rawUL)
		if err != nil {
			t.Fatalf("Unmarshal url-list: %v", err)
		}
		items := val.([]any)
		gotURLs := make([]string, len(items))
		for i, it := range items {
			gotURLs[i] = string(it.([]byte))
		}
		wantURLs := []string{
			"https://openface.co/ws/dataset/legacy-datasets/wiki-fb/rev1/",
			"https://openface.fi/ws/dataset/legacy-datasets/wiki-fb/rev1/",
			"https://openface.cx/ws/dataset/legacy-datasets/wiki-fb/rev1/",
			"https://huggingface.co/datasets/legacy-datasets/wiki-fb/resolve/rev1/",
		}
		if len(gotURLs) != len(wantURLs) {
			t.Fatalf("%s url-list=%v want %v", u, gotURLs, wantURLs)
		}
		for i := range wantURLs {
			if gotURLs[i] != wantURLs[i] {
				t.Fatalf("%s url-list[%d]=%q want %q", u, i, gotURLs[i], wantURLs[i])
			}
		}

		// Verify idempotency: running augment again returns (served, false).
		if _, again := augmentTorrentFallbackWebSeeds(served, false); again {
			t.Fatalf("expected augmentTorrentFallbackWebSeeds to be idempotent on %s", u)
		}

		// Verify HEAD Content-Length and 304 Not Modified on augmented ETag.
		recHead := httptest.NewRecorder()
		h.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, u, nil))
		if recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || recHead.Header().Get("Content-Length") != strconv.Itoa(len(served)) {
			t.Fatalf("HEAD %s mismatch: code=%d body=%d cl=%q want %d", u, recHead.Code, recHead.Body.Len(), recHead.Header().Get("Content-Length"), len(served))
		}
		req304 := httptest.NewRequest(http.MethodGet, u, nil)
		req304.Header.Set("If-None-Match", wantETag)
		rec304 := httptest.NewRecorder()
		h.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
			t.Fatalf("304 %s mismatch: code=%d body=%d", u, rec304.Code, rec304.Body.Len())
		}
	}

	// Onion mode MUST NOT inject clearnet openface.fi/openface.cx fallback WebSeeds.
	onionH := buildRouter(store, "", apiConfig{upstreamHF: "https://huggingface.co", onionMode: true})
	recOnion := httptest.NewRecorder()
	onionH.ServeHTTP(recOnion, httptest.NewRequest(http.MethodGet, "/api/v1/torrents/"+pack.InfoHashV2+".torrent", nil))
	if bytes.Contains(recOnion.Body.Bytes(), []byte("openface.fi")) || bytes.Contains(recOnion.Body.Bytes(), []byte("openface.cx")) {
		t.Fatal("SECURITY: onionMode leaked clearnet fallback WebSeeds into served .torrent")
	}

	// Dual-homed .onion request header MUST NOT inject clearnet WebSeeds and MUST emit private, no-store.
	reqDualTor := httptest.NewRequest(http.MethodGet, "/api/v1/torrents/"+pack.InfoHashV2+".torrent", nil)
	reqDualTor.Header.Set("X-Forwarded-Host", "khhesi4kbuidv7rxsrvxhzfltwpfycnfhqu6ss2tlml347o7xlu5krid.onion")
	recDualTor := httptest.NewRecorder()
	h.ServeHTTP(recDualTor, reqDualTor)
	if bytes.Contains(recDualTor.Body.Bytes(), []byte("openface.fi")) || recDualTor.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatalf("SECURITY: dual-homed .onion torrent request leaked fallback or public cache: cc=%q", recDualTor.Header().Get("Cache-Control"))
	}

	// HIGH-3: 31 existing url-list entries must NEVER overflow maxTorrentFallbackURLs (32).
	manyURLs := make([]string, 0, 31)
	manyURLs = append(manyURLs, "https://openface.co/ws/model/org/repo/rev1/")
	for i := 0; i < 30; i++ {
		manyURLs = append(manyURLs, "https://mirror"+strconv.Itoa(i)+".example.org/ws/")
	}
	manyTor, err := bencode.Marshal(map[string]any{
		"info":     map[string]any{"length": 10, "name": "a", "piece length": 262144},
		"url-list": manyURLs,
	})
	if err != nil {
		t.Fatal(err)
	}
	augMany, changedMany := augmentTorrentFallbackWebSeeds(manyTor, false)
	if !changedMany {
		t.Fatal("expected 31-entry torrent to receive 1 fallback within 32-entry cap")
	}
	rawManyUL, _, _ := bencode.ExtractRootKeyRaw(augMany, "url-list")
	valManyUL, _ := bencode.Unmarshal(rawManyUL)
	if gotLen := len(valManyUL.([]any)); gotLen != maxTorrentFallbackURLs {
		t.Fatalf("SECURITY: augmented url-list len=%d want <= %d (exact 32)", gotLen, maxTorrentFallbackURLs)
	}

	// Single-string BEP-19 url-list upgrades cleanly to list without altering info.
	singleStr, err := bencode.Marshal(map[string]any{
		"info":     map[string]any{"length": 10, "name": "a", "piece length": 262144},
		"url-list": "https://openface.co/ws/model/org/repo/rev1/",
	})
	if err != nil {
		t.Fatal(err)
	}
	augSingle, changed := augmentTorrentFallbackWebSeeds(singleStr, false)
	if !changed || !bytes.Contains(augSingle, []byte("https://openface.fi/ws/model/org/repo/rev1/")) || !bytes.Contains(augSingle, []byte("https://openface.cx/ws/model/org/repo/rev1/")) {
		t.Fatalf("expected single-string url-list to augment cleanly, changed=%v", changed)
	}

	// Spoofed/non-canonical hosts and path/query/UTF-8-expansion edge cases MUST NOT trigger fallback injection.
	for _, bad := range []string{
		"http://openface.co/ws/model/a/b/r/",
		"https://openface.co.evil.com/ws/model/a/b/r/",
		"https://openface.co:8443/ws/model/a/b/r/",
		"https://openface.co:/ws/model/a/b/r/",
		"https://user@openface.co/ws/model/a/b/r/",
		"https://openface.co/ws/model/a/b/r/?foo=bar",
		"https://openface.co/ws/model/a/b/r/?",
		"https://openface.co/ws/model/a/b/r/#frag",
		"https://openface.co/ws/../admin",
		"https://openface.co/ws/%2e%2e/admin",
		"https://openface.co/ws//evil",
		"https://openface.co/ws/a\\b",
		"https://openface.co/%77%73/model/a/b/r/",
		"https://openface.co/other/model/a/b/r/",
	} {
		if _, ok := extractOfficialWSPath(bad); ok {
			t.Fatalf("SECURITY: extractOfficialWSPath accepted unsafe URL %q", bad)
		}
	}
	// UTF-8 percent-encoding expansion >2048 bytes must not produce an invalid >2048-byte fallback URL.
	longUTF8Tor, err := bencode.Marshal(map[string]any{
		"info":     map[string]any{"length": 10, "name": "a", "piece length": 262144},
		"url-list": []string{"https://openface.co/ws/model/org/" + strings.Repeat("é", 400) + "/rev1/"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, expanded := augmentTorrentFallbackWebSeeds(longUTF8Tor, false); expanded {
		t.Fatal("SECURITY: >2048-byte percent-encoded fallback URL must be skipped")
	}
}
