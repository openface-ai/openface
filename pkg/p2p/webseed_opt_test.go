package p2p

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestWebSeedRedirectCacheReusesFinalCDNAndRefreshesOnExpiryOrError(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	var owsHits, mirrorHits, cdn1Hits, cdn2Hits atomic.Int32
	var cdn1Expired atomic.Bool
	var leakedReferer atomic.Value

	cdn1URL := fmt.Sprintf("https://cas-bridge.xethub.hf.co/blob/v1?Expires=%d", now.Add(2*time.Minute).Unix())
	cdn2URL := fmt.Sprintf("https://cas-bridge.xethub.hf.co/blob/v2?Expires=%d", now.Add(10*time.Minute).Unix())

	inner := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if ref := r.Header.Get("Referer"); ref != "" {
			leakedReferer.Store(ref)
		}
		rec := httptest.NewRecorder()
		switch r.URL.Host {
		case "huggingface.co":
			t.Fatalf("unreachable huggingface.co dialed when hfMirrors configured")
		case "openface.co":
			owsHits.Add(1)
			rec.Header().Set("Location", "https://huggingface.co/Qwen/Qwen3-32B/resolve/rev1/model.safetensors")
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "hf-mirror.com":
			mirrorHits.Add(1)
			if cdn1Expired.Load() {
				rec.Header().Set("Location", cdn2URL)
			} else {
				rec.Header().Set("Location", cdn1URL)
			}
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "cas-bridge.xethub.hf.co":
			if strings.Contains(r.URL.Path, "/v1") {
				cdn1Hits.Add(1)
				if cdn1Expired.Load() {
					// Signed URL expired -> S3/Xet returns 403 Forbidden!
					rec.WriteHeader(http.StatusForbidden)
					return rec.Result(), nil
				}
				rec.WriteHeader(http.StatusPartialContent)
				_, _ = rec.Write([]byte("from-cdn-v1"))
				return rec.Result(), nil
			}
			if strings.Contains(r.URL.Path, "/v2") {
				cdn2Hits.Add(1)
				rec.WriteHeader(http.StatusPartialContent)
				_, _ = rec.Write([]byte("from-cdn-v2"))
				return rec.Result(), nil
			}
		}
		rec.WriteHeader(http.StatusNotFound)
		return rec.Result(), nil
	})

	wsTracker := newWebSeedByteTracker()
	wsTracker.RegisterTorrent("Qwen--Qwen3-32B@rev1")
	redCache := newWebSeedRedirectCache()
	redCache.now = getNow

	rt := safeWebSeedRoundTripper{
		inner:         inner,
		tracker:       wsTracker,
		hfMirrors:     []string{"https://hf-mirror.com"},
		redirectCache: redCache,
	}
	hc := &http.Client{Transport: rt}
	origin := "https://openface.co/ws/model/Qwen/Qwen3-32B/rev1/Qwen--Qwen3-32B@rev1/model.safetensors"

	doGet := func(rng string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, origin, nil)
		req.Header.Set("Range", rng)
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("GET %s failed: %v", rng, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(b)
	}

	// 1. First request resolves openface.co -> hf-mirror.com -> cdn1 and populates cache.
	if st, body := doGet("bytes=0-10"); st != http.StatusPartialContent || body != "from-cdn-v1" {
		t.Fatalf("first GET: status=%d body=%q", st, body)
	}
	if owsHits.Load() != 1 || mirrorHits.Load() != 1 || cdn1Hits.Load() != 1 {
		t.Fatalf("after first GET: ows=%d mirror=%d cdn1=%d", owsHits.Load(), mirrorHits.Load(), cdn1Hits.Load())
	}

	// 2. Subsequent requests reuse cdn1 directly (0 hits to openface.co or hf-mirror.com!).
	for i := 0; i < 5; i++ {
		if st, body := doGet(fmt.Sprintf("bytes=%d-%d", i*100, i*100+10)); st != http.StatusPartialContent || body != "from-cdn-v1" {
			t.Fatalf("cached GET %d: status=%d body=%q", i, st, body)
		}
	}
	if owsHits.Load() != 1 || mirrorHits.Load() != 1 || cdn1Hits.Load() != 6 {
		t.Fatalf("Issue #56: expected cached CDN reuse with 0 extra redirects, got ows=%d mirror=%d cdn1=%d",
			owsHits.Load(), mirrorHits.Load(), cdn1Hits.Load())
	}

	// 3. Cached signed URL suddenly returns 403 Forbidden -> must transparently evict,
	//    re-resolve via origin -> mirror -> cdn2, and succeed with 206 (NO 403 to caller!).
	cdn1Expired.Store(true)
	if st, body := doGet("bytes=1000-1010"); st != http.StatusPartialContent || body != "from-cdn-v2" {
		t.Fatalf("refresh after 403: status=%d body=%q", st, body)
	}
	if owsHits.Load() != 2 || mirrorHits.Load() != 2 || cdn2Hits.Load() != 1 {
		t.Fatalf("expected single transparent refresh to cdn2, got ows=%d mirror=%d cdn2=%d",
			owsHits.Load(), mirrorHits.Load(), cdn2Hits.Load())
	}

	// 4. Next request hits cdn2 directly from cache.
	if st, body := doGet("bytes=2000-2010"); st != http.StatusPartialContent || body != "from-cdn-v2" {
		t.Fatalf("cached cdn2 GET: status=%d body=%q", st, body)
	}
	if owsHits.Load() != 2 || mirrorHits.Load() != 2 || cdn2Hits.Load() != 2 {
		t.Fatalf("expected cdn2 cache hit, got ows=%d mirror=%d cdn2=%d", owsHits.Load(), mirrorHits.Load(), cdn2Hits.Load())
	}

	// 5. After TTL expires (maxWebSeedRedirectTTL = 5m), next request refreshes cleanly via origin.
	advance(maxWebSeedRedirectTTL + time.Second)
	if st, body := doGet("bytes=3000-3010"); st != http.StatusPartialContent || body != "from-cdn-v2" {
		t.Fatalf("post-TTL GET: status=%d body=%q", st, body)
	}
	if owsHits.Load() != 3 || mirrorHits.Load() != 3 {
		t.Fatalf("expected TTL expiry to re-resolve via origin, got ows=%d mirror=%d", owsHits.Load(), mirrorHits.Load())
	}

	// 6. Byte attribution must credit the original torrent even on opaque CDN cache hits!
	wantBytes := int64(6*len("from-cdn-v1") + 3*len("from-cdn-v2"))
	if got := wsTracker.BytesForTorrent("Qwen--Qwen3-32B@rev1"); got != wantBytes {
		t.Fatalf("WebSeed byte attribution mismatch across CDN cache hits: got=%d want=%d", got, wantBytes)
	}
	if ref := leakedReferer.Load(); ref != nil {
		t.Fatalf("SECURITY: Referer leaked during cached/redirected WebSeed fetch: %v", ref)
	}
}

func TestWebSeedRedirectTTLParsingAndSecurityBounds(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	parse := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}

	// 1. Plain URL without expiry -> default 3m.
	if got := computeWebSeedRedirectTTL(parse("https://cdn.example/file.bin"), now); got != defaultWebSeedRedirectTTL {
		t.Fatalf("default TTL = %v, want %v", got, defaultWebSeedRedirectTTL)
	}
	// 2. AWS SigV4 with 1h expiry -> clamped to maxWebSeedRedirectTTL (5m).
	sigv4 := "https://s3.example/file?X-Amz-Date=20261225T120000Z&X-Amz-Expires=3600"
	if got := computeWebSeedRedirectTTL(parse(sigv4), now); got != maxWebSeedRedirectTTL {
		t.Fatalf("SigV4 1h TTL = %v, want %v", got, maxWebSeedRedirectTTL)
	}
	// 3. AWS SigV4 with 90s left -> margin min(60s, 30s)=30s -> 60s.
	sigv4Short := "https://s3.example/file?x-amz-date=20261225T120000Z&x-amz-expires=90"
	if got := computeWebSeedRedirectTTL(parse(sigv4Short), now); got != 60*time.Second {
		t.Fatalf("SigV4 90s TTL = %v, want 60s", got)
	}
	// 4. Nearly expired (<=15s) or already expired -> 0 (do not cache).
	nearExp := fmt.Sprintf("https://cdn.example/file?Expires=%d", now.Add(12*time.Second).Unix())
	if got := computeWebSeedRedirectTTL(parse(nearExp), now); got != 0 {
		t.Fatalf("near-expiry TTL = %v, want 0", got)
	}
	pastExp := fmt.Sprintf("https://cdn.example/file?exp=%d", now.Add(-10*time.Second).Unix())
	if got := computeWebSeedRedirectTTL(parse(pastExp), now); got != 0 {
		t.Fatalf("past-expiry TTL = %v, want 0", got)
	}
	// 5. Huge overflow X-Amz-Expires -> safely clamped to maxWebSeedRedirectTTL.
	overflow := "https://s3.example/file?X-Amz-Date=20261225T120000Z&X-Amz-Expires=999999999999"
	if got := computeWebSeedRedirectTTL(parse(overflow), now); got != maxWebSeedRedirectTTL {
		t.Fatalf("overflow SigV4 TTL = %v, want %v", got, maxWebSeedRedirectTTL)
	}

	// 6. Security: redirect to HTTP / private / metadata IP is blocked and never cached;
	//    requests with Authorization or Cookie are never cached; LRU caps at maxEntries.
	redCache := newWebSeedRedirectCache()
	redCache.maxEntries = 3
	for i := 0; i < 10; i++ {
		u := parse(fmt.Sprintf("https://cdn.example/file%d", i))
		redCache.Put(fmt.Sprintf("https://origin.example/f%d", i), u, time.Minute)
	}
	if redCache.Len() != 3 {
		t.Fatalf("LRU cap violated: len=%d want=3", redCache.Len())
	}

	// Unsafe redirect target blocked immediately.
	unsafeRT := safeWebSeedRoundTripper{
		redirectCache: newWebSeedRedirectCache(),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rec.Header().Set("Location", "http://169.254.169.254/latest/meta-data/")
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		}),
	}
	req, _ := http.NewRequest(http.MethodGet, "https://openface.co/ws/model/a/b/rev/a--b@rev/f.bin", nil)
	if _, err := unsafeRT.RoundTrip(req); err == nil {
		t.Fatal("SECURITY: unsafe redirect target 169.254.169.254 was allowed")
	}
	if unsafeRT.redirectCache.Len() != 0 {
		t.Fatal("SECURITY: unsafe redirect was cached")
	}

	// Auth / Cookie requests must not populate redirect cache.
	authCache := newWebSeedRedirectCache()
	authRT := safeWebSeedRoundTripper{
		redirectCache: authCache,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			if r.URL.Host == "openface.co" {
				rec.Header().Set("Location", "https://cdn.example/blob")
				rec.WriteHeader(http.StatusFound)
				return rec.Result(), nil
			}
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write([]byte("ok"))
			return rec.Result(), nil
		}),
	}
	authReq, _ := http.NewRequest(http.MethodGet, "https://openface.co/ws/model/a/b/rev/a--b@rev/f.bin", nil)
	authReq.Header.Set("Authorization", "Bearer secret")
	resp, err := authRT.RoundTrip(authReq)
	if err != nil {
		t.Fatalf("auth RoundTrip: %v", err)
	}
	_ = resp.Body.Close()
	if authCache.Len() != 0 {
		t.Fatalf("SECURITY: authenticated request populated redirect cache: len=%d", authCache.Len())
	}
}

func TestWebSeedRedirectCachePreservesMirrorRedirectLoopProtection(t *testing.T) {
	// Ensure all redirect_test.go mirror-back-to-origin cases still pass with redirectCache enabled.
	const (
		hf     = "https://huggingface.co/org/repo/resolve/abc/model.bin"
		mirror = "https://hf-mirror.com/org/repo/resolve/abc/model.bin"
		ows    = "https://openface.co/ws/org--repo@abc/model.bin"
		cached = "/api/resolve-cache/model.bin"
		hfC    = "https://huggingface.co" + cached
		mirC   = "https://hf-mirror.com" + cached
		cdn    = "https://cdn.hf-mirror.com/model.bin"
	)
	tests := []struct {
		name      string
		start     string
		redirects map[string]string
		want      []string
	}{
		{"mirror redirects back to origin", hf, map[string]string{mirror: hf}, []string{mirror, hf}},
		{"origin redirect after mirror stays on origin", hf, map[string]string{mirror: hf, hf: cached}, []string{mirror, hf, hfC}},
		{"relative mirror redirect stays on mirror", hf, map[string]string{mirror: cached}, []string{mirror, mirC}},
		{"mirror redirects to origin through another host", hf, map[string]string{mirror: cdn, cdn: hf}, []string{mirror, cdn, hf}},
		{"openface redirect then mirror back to origin", ows, map[string]string{ows: hf, mirror: hf}, []string{ows, mirror, hf}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			client := &http.Client{Transport: safeWebSeedRoundTripper{
				hfMirrors:     []string{"https://hf-mirror.com"},
				redirectCache: newWebSeedRedirectCache(),
				inner: stubRoundTripper(func(req *http.Request) (*http.Response, error) {
					got = append(got, req.URL.String())
					resp := &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}
					if loc, ok := tt.redirects[req.URL.String()]; ok {
						resp.StatusCode = http.StatusPermanentRedirect
						resp.Header.Set("Location", loc)
					}
					return resp, nil
				}),
			}}
			resp, err := client.Get(tt.start)
			if err != nil {
				t.Fatalf("Get: %v (hops %v)", err, got)
			}
			_ = resp.Body.Close()
			if !slices.Equal(got, tt.want) {
				t.Fatalf("hops = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWebSeedRangeCoalescingAndSingleflightAndCombinedRedirectCache(t *testing.T) {
	// Build a deterministic 2 MiB file (128 x 16 KiB blocks).
	const fileSize = 2 << 20
	const blockSize = 16 << 10
	fileData := make([]byte, fileSize)
	for i := range fileData {
		fileData[i] = byte((i*31 + i/257) & 0xff)
	}

	var owsHits, mirrorHits, cdnHits atomic.Int32
	var seenRangesMu sync.Mutex
	var seenRanges []string

	cdnURL := fmt.Sprintf("https://cas-bridge.xethub.hf.co/xet/shard?Expires=%d", time.Now().Add(10*time.Minute).Unix())

	inner := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		switch r.URL.Host {
		case "openface.co":
			owsHits.Add(1)
			rec.Header().Set("Location", "https://huggingface.co/deepseek-ai/DeepSeek-R1/resolve/rev1/shard.safetensors")
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "hf-mirror.com":
			mirrorHits.Add(1)
			rec.Header().Set("Location", cdnURL)
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "cas-bridge.xethub.hf.co":
			cdnHits.Add(1)
			rng := r.Header.Get("Range")
			seenRangesMu.Lock()
			seenRanges = append(seenRanges, rng)
			seenRangesMu.Unlock()
			s, e, ok := parseSingleByteRange(rng)
			if !ok || s >= fileSize {
				rec.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return rec.Result(), nil
			}
			if e >= fileSize {
				e = fileSize - 1
			}
			chunk := fileData[s : e+1]
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, fileSize))
			rec.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(chunk)
			return rec.Result(), nil
		}
		rec.WriteHeader(http.StatusNotFound)
		return rec.Result(), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wsTracker := newWebSeedByteTracker()
	wsTracker.RegisterTorrent("deepseek-ai--DeepSeek-R1@rev1")
	rt := safeWebSeedRoundTripper{
		inner:         inner,
		tracker:       wsTracker,
		hfMirrors:     []string{"https://hf-mirror.com"},
		redirectCache: newWebSeedRedirectCache(),
		rangeCache:    newWebSeedRangeCache(ctx),
	}
	hc := &http.Client{Transport: rt}
	origin := "https://openface.co/ws/model/deepseek-ai/DeepSeek-R1/rev1/deepseek-ai--DeepSeek-R1@rev1/shard.safetensors"

	// Fire 25 concurrent workers fetching ALL 128 x 16 KiB blocks (including out-of-order)!
	// Expected: 1 hit to openface.co, 1 hit to hf-mirror.com, 2 x 1 MiB Range hits to CDN
	// (instead of 128 x 3 = 384 HTTP requests!).
	var wg sync.WaitGroup
	errCh := make(chan error, 128)
	sem := make(chan struct{}, 25)
	for idx := 0; idx < 128; idx++ {
		// Scramble block order within each 1 MiB window to test out-of-order coalescing.
		b := (idx ^ 7) % 128
		wg.Add(1)
		sem <- struct{}{}
		go func(blockIdx int) {
			defer wg.Done()
			defer func() { <-sem }()
			s := int64(blockIdx * blockSize)
			e := s + blockSize - 1
			req, _ := http.NewRequest(http.MethodGet, origin, nil)
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", s, e))
			resp, err := hc.Do(req)
			if err != nil {
				errCh <- fmt.Errorf("block %d: %w", blockIdx, err)
				return
			}
			got, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rerr != nil || resp.StatusCode != http.StatusPartialContent {
				errCh <- fmt.Errorf("block %d: status=%d err=%v", blockIdx, resp.StatusCode, rerr)
				return
			}
			if !bytes.Equal(got, fileData[s:e+1]) {
				errCh <- fmt.Errorf("block %d: byte mismatch", blockIdx)
			}
		}(b)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if owsHits.Load() > 2 || mirrorHits.Load() > 2 {
		// Window 0 and window 1 could start simultaneously before window 0 finishes resolving,
		// so at most 2 redirect chains (one per concurrent 1 MiB window), never 128!
		t.Fatalf("Issue #56: too many redirect chains for 128 blocks: ows=%d mirror=%d", owsHits.Load(), mirrorHits.Load())
	}
	if cdnHits.Load() != 2 {
		t.Fatalf("Issue #55: expected exactly 2 x 1 MiB coalesced CDN requests for 128 x 16 KiB blocks, got %d (ranges=%v)",
			cdnHits.Load(), seenRanges)
	}
	if gotBytes := wsTracker.BytesForTorrent("deepseek-ai--DeepSeek-R1@rev1"); gotBytes != fileSize {
		t.Fatalf("WebSeed byte attribution mismatch: got=%d want=%d (no double counting)", gotBytes, fileSize)
	}
}

func TestWebSeedRangeCacheEdgeCasesAndHostileServers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Corrupt-mirror poison defense: re-requesting the EXACT same (start, end) block
	//    evicts the cached window and fetches fresh bytes from upstream!
	var poisonFetch atomic.Int32
	poisonRT := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n := poisonFetch.Add(1)
			fill := byte('B') // first fetch "bad"
			if n >= 2 {
				fill = byte('G') // retry fetch "good"
			}
			buf := bytes.Repeat([]byte{fill}, 1<<20)
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (1<<20)-1, 4<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(buf)
			return rec.Result(), nil
		}),
	}
	fetchBlock := func(rt safeWebSeedRoundTripper, u string, s, e int64) (int, []byte, error) {
		req, _ := http.NewRequest(http.MethodGet, u, nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", s, e))
		resp, err := rt.RoundTrip(req)
		if err != nil {
			return 0, nil, err
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, b, nil
	}
	uPoison := "https://cdn.example/poison.bin"
	_, b1, err := fetchBlock(poisonRT, uPoison, 0, 16383)
	if err != nil || b1[0] != 'B' || poisonFetch.Load() != 1 {
		t.Fatalf("first fetch unexpected: err=%v byte=%q fetches=%d", err, b1[0], poisonFetch.Load())
	}
	// Different block in same window hits cache (still 1 fetch).
	_, b2, err := fetchBlock(poisonRT, uPoison, 16384, 32767)
	if err != nil || b2[0] != 'B' || poisonFetch.Load() != 1 {
		t.Fatalf("second distinct block should hit cache: err=%v fetches=%d", err, poisonFetch.Load())
	}
	// Duplicate exact block (0..16383) simulates hash-mismatch retry -> MUST evict & refetch!
	_, b3, err := fetchBlock(poisonRT, uPoison, 0, 16383)
	if err != nil || b3[0] != 'G' || poisonFetch.Load() != 2 {
		t.Fatalf("SECURITY: duplicate block retry did not evict poisoned window: err=%v byte=%q fetches=%d", err, b3[0], poisonFetch.Load())
	}

	// 2. Hostile server returning 200 OK with > 1 MiB body (ignoring Range): must NOT OOM,
	//    must mark noCoalesce, and must fall back cleanly to exact request!
	var oversizedHits atomic.Int32
	oversizedRT := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			oversizedHits.Add(1)
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write(bytes.Repeat([]byte("X"), (2<<20)+100))
			return rec.Result(), nil
		}),
	}
	st, _, err := fetchBlock(oversizedRT, "https://bad.example/huge.bin", 0, 16383)
	if err != nil || st != http.StatusOK {
		t.Fatalf("oversized 200 fallback: status=%d err=%v", st, err)
	}
	if !oversizedRT.rangeCache.isNoCoalesce("https://bad.example/huge.bin") {
		t.Fatal("expected oversized 200 server to be marked noCoalesce")
	}

	// 3. Quirky server returning 416 on widened range -> falls back to exact original Range and succeeds!
	var sawExactRange atomic.Bool
	r416RT := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			if r.Header.Get("Range") == "bytes=0-16383" {
				sawExactRange.Store(true)
				rec.Header().Set("Content-Range", "bytes 0-16383/16384")
				rec.WriteHeader(http.StatusPartialContent)
				_, _ = rec.Write(bytes.Repeat([]byte("Z"), 16384))
				return rec.Result(), nil
			}
			rec.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return rec.Result(), nil
		}),
	}
	st, body, err := fetchBlock(r416RT, "https://quirky.example/small.bin", 0, 16383)
	if err != nil || st != http.StatusPartialContent || len(body) != 16384 || !sawExactRange.Load() {
		t.Fatalf("416 fallback failed: status=%d len=%d exact=%v err=%v", st, len(body), sawExactRange.Load(), err)
	}

	// 4. Small file (< 1 MiB) returning 200 OK -> cached and sliced into exact 206!
	var small200Hits atomic.Int32
	smallPayload := bytes.Repeat([]byte("S"), 40000)
	small200RT := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			small200Hits.Add(1)
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write(smallPayload)
			return rec.Result(), nil
		}),
	}
	st1, s1, err := fetchBlock(small200RT, "https://cdn.example/small200.bin", 0, 16383)
	st2, s2, err2 := fetchBlock(small200RT, "https://cdn.example/small200.bin", 16384, 32767)
	if err != nil || err2 != nil || st1 != 206 || st2 != 206 || len(s1) != 16384 || len(s2) != 16384 || small200Hits.Load() != 1 {
		t.Fatalf("small 200 caching failed: st=(%d,%d) len=(%d,%d) hits=%d errs=(%v,%v)",
			st1, st2, len(s1), len(s2), small200Hits.Load(), err, err2)
	}

	// 5. Large requests (>= 1 MiB) and /.pad/ requests bypass range cache completely.
	var bypassRanges []string
	bypassRT := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			bypassRanges = append(bypassRanges, r.URL.Path+"|"+r.Header.Get("Range"))
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write([]byte("ok"))
			return rec.Result(), nil
		}),
	}
	_, _, _ = fetchBlock(bypassRT, "https://cdn.example/large.bin", 0, (1<<20)-1)
	_, _, _ = fetchBlock(bypassRT, "https://openface.co/ws/model/a/b/rev/root/.pad/1-16384", 0, 16383)
	if bypassRT.rangeCache.cachedBytes() != 0 || len(bypassRanges) != 2 {
		t.Fatalf("expected large and /.pad/ requests to bypass cache: cached=%d ranges=%v",
			bypassRT.rangeCache.cachedBytes(), bypassRanges)
	}

	// 6. Strict memory cap: LRU evicts oldest windows so cachedBytes never exceeds maxBytes!
	capped := newWebSeedRangeCache(ctx)
	capped.windowBytes = 64 << 10
	capped.maxBytes = 128 << 10 // holds at most 2 windows
	cappedRT := safeWebSeedRoundTripper{
		rangeCache: capped,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			s, e, _ := parseSingleByteRange(r.Header.Get("Range"))
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, 1<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(make([]byte, e-s+1))
			return rec.Result(), nil
		}),
	}
	for win := int64(0); win < 6; win++ {
		_, _, err := fetchBlock(cappedRT, "https://cdn.example/big.bin", win*(64<<10), win*(64<<10)+16383)
		if err != nil {
			t.Fatalf("win %d: %v", win, err)
		}
		if capped.cachedBytes() > capped.maxBytes {
			t.Fatalf("memory cap exceeded: %d > %d", capped.cachedBytes(), capped.maxBytes)
		}
	}
}

func TestWebSeedRangeSingleflightCancellationIsolation(t *testing.T) {
	// Cancelling 1 waiter must NOT abort the shared fetch for another waiter;
	// cancelling ALL waiters MUST abort the upstream request immediately.
	parentCtx, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var upstreamCanceled atomic.Bool

	rt := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(parentCtx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			started <- struct{}{}
			select {
			case <-release:
				rec := httptest.NewRecorder()
				rec.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (1<<20)-1, 4<<20))
				rec.WriteHeader(http.StatusPartialContent)
				_, _ = rec.Write(bytes.Repeat([]byte("A"), 1<<20))
				return rec.Result(), nil
			case <-r.Context().Done():
				upstreamCanceled.Store(true)
				return nil, r.Context().Err()
			}
		}),
	}

	// Case A: 2 waiters join; waiter 1 cancels -> upstream continues -> waiter 2 succeeds!
	c1, cancel1 := context.WithCancel(context.Background())
	req1, _ := http.NewRequestWithContext(c1, http.MethodGet, "https://cdn.example/shared.bin", nil)
	req1.Header.Set("Range", "bytes=0-16383")
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://cdn.example/shared.bin", nil)
	req2.Header.Set("Range", "bytes=16384-32767")

	res1 := make(chan error, 1)
	res2 := make(chan error, 1)
	go func() {
		_, err := rt.RoundTrip(req1)
		res1 <- err
	}()
	<-started
	go func() {
		resp, err := rt.RoundTrip(req2)
		if err == nil {
			_ = resp.Body.Close()
		}
		res2 <- err
	}()
	// Give waiter 2 a brief moment to join inflight map before cancelling waiter 1.
	time.Sleep(30 * time.Millisecond)
	cancel1()
	if err := <-res1; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected waiter 1 context.Canceled, got %v", err)
	}
	close(release)
	if err := <-res2; err != nil {
		t.Fatalf("waiter 2 should succeed despite waiter 1 cancelling, got %v", err)
	}
	if upstreamCanceled.Load() {
		t.Fatal("upstream fetch was canceled even though waiter 2 was still active")
	}

	// Case B: single waiter cancels -> upstream fetch aborts immediately!
	blockCh := make(chan struct{})
	aborted := make(chan struct{})
	rt2 := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(parentCtx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			close(blockCh)
			<-r.Context().Done()
			close(aborted)
			return nil, r.Context().Err()
		}),
	}
	cSolo, cancelSolo := context.WithCancel(context.Background())
	reqSolo, _ := http.NewRequestWithContext(cSolo, http.MethodGet, "https://cdn.example/solo.bin", nil)
	reqSolo.Header.Set("Range", "bytes=0-16383")
	doneSolo := make(chan error, 1)
	go func() {
		_, err := rt2.RoundTrip(reqSolo)
		doneSolo <- err
	}()
	<-blockCh
	cancelSolo()
	if err := <-doneSolo; !errors.Is(err, context.Canceled) {
		t.Fatalf("solo cancel error = %v, want context.Canceled", err)
	}
	select {
	case <-aborted:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream fetch did not abort when all waiters cancelled")
	}
}

func TestWebSeedHostileAuditRegressions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// HIGH-1: Authorization / Proxy-Authorization / Cookie MUST NOT leak to an untrusted mirror
	// on a same-host redirect (e.g. huggingface.co -> hf-mirror.com -> 302 /api/resolve-cache/...).
	var leakedCreds string
	var mirrorHops int
	rtCreds := safeWebSeedRoundTripper{
		hfMirrors:     []string{"https://hf-mirror.com"},
		redirectCache: newWebSeedRedirectCache(),
		rangeCache:    newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "hf-mirror.com" {
				t.Fatalf("unexpected host %s", r.URL.Host)
			}
			mirrorHops++
			if a := r.Header.Get("Authorization"); a != "" {
				leakedCreds += "Auth=" + a + " "
			}
			if p := r.Header.Get("Proxy-Authorization"); p != "" {
				leakedCreds += "ProxyAuth=" + p + " "
			}
			if c := r.Header.Get("Cookie"); c != "" {
				leakedCreds += "Cookie=" + c + " "
			}
			rec := httptest.NewRecorder()
			if r.URL.Path == "/org/repo/resolve/rev1/weights.bin" {
				rec.Header().Set("Location", "/api/resolve-cache/weights.bin")
				rec.WriteHeader(http.StatusFound)
				return rec.Result(), nil
			}
			rec.WriteHeader(http.StatusOK)
			_, _ = rec.Write([]byte("ok"))
			return rec.Result(), nil
		}),
	}
	credReq, _ := http.NewRequest(http.MethodGet, "https://huggingface.co/org/repo/resolve/rev1/weights.bin", nil)
	credReq.Header.Set("Authorization", "Bearer hf_TOP_SECRET")
	credReq.Header.Set("Proxy-Authorization", "Basic SECRET")
	credReq.Header.Set("Cookie", "sid=SECRET")
	resp, err := rtCreds.RoundTrip(credReq)
	if err != nil {
		t.Fatalf("cred mirror redirect failed: %v", err)
	}
	_ = resp.Body.Close()
	if mirrorHops != 2 {
		t.Fatalf("expected 2 mirror hops, got %d", mirrorHops)
	}
	if leakedCreds != "" {
		t.Fatalf("SECURITY HIGH-1: credentials leaked on same-host mirror redirect: %q", leakedCreds)
	}

	// HIGH-2: Upstream capping 206 responses below 1 MiB (e.g. 64 KiB cap) MUST mark noCoalesce
	// instead of repeatedly re-fetching [0..65535] for every offset past 64 KiB.
	var cappedHits atomic.Int32
	rcCap := newWebSeedRangeCache(ctx)
	rtCap := safeWebSeedRoundTripper{
		rangeCache: rcCap,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			cappedHits.Add(1)
			s, e, _ := parseSingleByteRange(r.Header.Get("Range"))
			if e-s+1 > 64<<10 {
				e = s + (64 << 10) - 1
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, 4<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(make([]byte, e-s+1))
			return rec.Result(), nil
		}),
	}
	for _, off := range []int64{0, 64 << 10, 80 << 10, 96 << 10} {
		req, _ := http.NewRequest(http.MethodGet, "https://capped.example/shard.bin", nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+16383))
		r, err := rtCap.RoundTrip(req)
		if err != nil {
			t.Fatalf("capped off=%d: %v", off, err)
		}
		_, _ = io.ReadAll(r.Body)
		_ = r.Body.Close()
	}
	if !rcCap.isNoCoalesce("https://capped.example/shard.bin") {
		t.Fatal("HIGH-2: server capping 206 below fetchEnd was not marked noCoalesce")
	}
	// 1 widened hit (off=0) + 3 exact direct hits = 4 total (not 1 + 2*3 = 7!).
	if cappedHits.Load() != 4 {
		t.Fatalf("HIGH-2: expected 4 total upstream hits after capping detection, got %d", cappedHits.Load())
	}

	// HIGH-3a: Slow link exceeding fetchTimeout falls back to exact 16 KiB range without convicting WebSeed.
	rcSlow := newWebSeedRangeCache(ctx)
	rcSlow.fetchTimeout = 40 * time.Millisecond
	rtSlow := safeWebSeedRoundTripper{
		rangeCache: rcSlow,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			s, e, _ := parseSingleByteRange(r.Header.Get("Range"))
			if e-s+1 > 16384 {
				// Simulate slow 1 MiB fetch timing out.
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, 4<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(bytes.Repeat([]byte("S"), int(e-s+1)))
			return rec.Result(), nil
		}),
	}
	slowReq, _ := http.NewRequest(http.MethodGet, "https://slow.example/shard.bin", nil)
	slowReq.Header.Set("Range", "bytes=0-16383")
	slowResp, err := rtSlow.RoundTrip(slowReq)
	if err != nil || slowResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("HIGH-3a: slow-link widened timeout should fall back to exact 16 KiB range, got resp=%v err=%v", slowResp, err)
	}
	_ = slowResp.Body.Close()
	if !rcSlow.isNoCoalesce("https://slow.example/shard.bin") {
		t.Fatal("HIGH-3a: slow-link timeout did not mark noCoalesce")
	}

	// HIGH-3b: Low explicit download rate cap (< 2 MiB/s) bypasses 1 MiB read-ahead.
	rcLim := newWebSeedRangeCache(ctx)
	rcLim.downLimitBps = func() int64 { return 512 << 10 }
	var limRange string
	rtLim := safeWebSeedRoundTripper{
		rangeCache: rcLim,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			limRange = r.Header.Get("Range")
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(make([]byte, 16384))
			return rec.Result(), nil
		}),
	}
	limReq, _ := http.NewRequest(http.MethodGet, "https://lim.example/shard.bin", nil)
	limReq.Header.Set("Range", "bytes=0-16383")
	limResp, err := rtLim.RoundTrip(limReq)
	if err != nil {
		t.Fatalf("HIGH-3b: %v", err)
	}
	_ = limResp.Body.Close()
	if limRange != "bytes=0-16383" {
		t.Fatalf("HIGH-3b: expected low download cap to bypass 1 MiB widening, got Range=%q", limRange)
	}

	// MEDIUM-2: Overlapping retry of DIFFERENT length (0..16383 then 0..65535) evicts poisoned window
	// AND purges poisoned knownSizes.
	var overlapFetches atomic.Int32
	rcOverlap := newWebSeedRangeCache(ctx)
	rtOverlap := safeWebSeedRoundTripper{
		rangeCache: rcOverlap,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n := overlapFetches.Add(1)
			fill := byte('B')
			total := int64(2 << 20)
			if n >= 2 {
				fill = byte('G')
				total = int64(8 << 20)
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (1<<20)-1, total))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(bytes.Repeat([]byte{fill}, 1<<20))
			return rec.Result(), nil
		}),
	}
	uOv := "https://cdn.example/overlap.bin"
	reqA, _ := http.NewRequest(http.MethodGet, uOv, nil)
	reqA.Header.Set("Range", "bytes=0-16383")
	rA, _ := rtOverlap.RoundTrip(reqA)
	bA, _ := io.ReadAll(rA.Body)
	_ = rA.Body.Close()
	reqB, _ := http.NewRequest(http.MethodGet, uOv, nil)
	reqB.Header.Set("Range", "bytes=0-65535")
	rB, _ := rtOverlap.RoundTrip(reqB)
	bB, _ := io.ReadAll(rB.Body)
	_ = rB.Body.Close()
	if bA[0] != 'B' || bB[0] != 'G' || overlapFetches.Load() != 2 {
		t.Fatalf("MEDIUM-2: overlapping retry of different length did not evict poisoned cache: bA=%q bB=%q fetches=%d",
			bA[0], bB[0], overlapFetches.Load())
	}

	// MEDIUM-3: Routine caller context.Canceled on cached CDN target MUST NOT evict healthy entry.
	redC := newWebSeedRedirectCache()
	cdnTarget, _ := url.Parse("https://cdn.example/signed?Expires=" + strconv.FormatInt(time.Now().Add(10*time.Minute).Unix(), 10))
	originURL := "https://openface.co/ws/model/a/b/rev/a--b@rev/f.bin"
	redC.Put(originURL, cdnTarget, 3*time.Minute)
	rtCancel := safeWebSeedRoundTripper{
		redirectCache: redC,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, r.Context().Err()
		}),
	}
	canceledCtx, doCancel := context.WithCancel(context.Background())
	doCancel()
	cReq, _ := http.NewRequestWithContext(canceledCtx, http.MethodGet, originURL, nil)
	if _, err := rtCancel.RoundTrip(cReq); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, stillCached := redC.Get(originURL); !stillCached {
		t.Fatal("MEDIUM-3: routine caller context.Canceled evicted healthy cached CDN target")
	}

	// MEDIUM-4: Truncated 200 OK (len < Content-Length) must NOT be cached, and resp.Uncompressed
	// must fall back cleanly.
	var truncHits atomic.Int32
	rtTrunc := safeWebSeedRoundTripper{
		rangeCache: newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			truncHits.Add(1)
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: 50000,
				Header:        make(http.Header),
				Body:          io.NopCloser(bytes.NewReader(make([]byte, 20000))), // truncated!
				Request:       r,
			}, nil
		}),
	}
	tReq, _ := http.NewRequest(http.MethodGet, "https://trunc.example/small.bin", nil)
	tReq.Header.Set("Range", "bytes=0-16383")
	tResp, err := rtTrunc.RoundTrip(tReq)
	if err != nil {
		t.Fatalf("MEDIUM-4 trunc: %v", err)
	}
	_ = tResp.Body.Close()
	if rtTrunc.rangeCache.cachedBytes() != 0 {
		t.Fatalf("MEDIUM-4: truncated 200 OK body was cached (%d bytes)", rtTrunc.rangeCache.cachedBytes())
	}
}

type blockingReadCloser struct {
	ctx context.Context
}

func (b *blockingReadCloser) Read(_ []byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockingReadCloser) Close() error { return nil }

func TestWebSeedRound2HostileAuditRegressions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// R2 HIGH-1: Slow body read timing out inside io.ReadFull MUST mark noCoalesce and fall back!
	rcBodySlow := newWebSeedRangeCache(ctx)
	rcBodySlow.fetchTimeout = 40 * time.Millisecond
	rtBodySlow := safeWebSeedRoundTripper{
		rangeCache: rcBodySlow,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			s, e, _ := parseSingleByteRange(r.Header.Get("Range"))
			if e-s+1 > 16384 {
				// Headers arrive immediately, then body stalls until fetchTimeout.
				return &http.Response{
					StatusCode:    http.StatusPartialContent,
					Header:        http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", s, e, 4<<20)}},
					ContentLength: e - s + 1,
					Body:          &blockingReadCloser{ctx: r.Context()},
					Request:       r,
				}, nil
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, 4<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(bytes.Repeat([]byte("K"), int(e-s+1)))
			return rec.Result(), nil
		}),
	}
	reqSlowBody, _ := http.NewRequest(http.MethodGet, "https://slowbody.example/shard.bin", nil)
	reqSlowBody.Header.Set("Range", "bytes=0-16383")
	respSlowBody, err := rtBodySlow.RoundTrip(reqSlowBody)
	if err != nil || respSlowBody.StatusCode != http.StatusPartialContent {
		t.Fatalf("R2 HIGH-1: body timeout should fall back to exact 16 KiB range, got resp=%v err=%v", respSlowBody, err)
	}
	_ = respSlowBody.Body.Close()
	if !rcBodySlow.isNoCoalesce("https://slowbody.example/shard.bin") {
		t.Fatal("R2 HIGH-1: body read DeadlineExceeded did not mark noCoalesce")
	}

	// R2 MEDIUM-4: Coalesced sorted servedSpans merges contiguous blocks into 1 interval (O(1))
	// and evicts cleanly when fragmented micro-spans exceed maxWebSeedServedSpans.
	ent := &rangeWindowEntry{servedSpans: make([]byteSpan, 0, 8)}
	for i := int64(0); i < 64; i++ {
		ov, of := ent.recordOrDetectOverlap(i*16384, (i+1)*16384-1)
		if ov || of {
			t.Fatalf("contiguous block %d unexpected ov=%v of=%v", i, ov, of)
		}
	}
	if len(ent.servedSpans) != 1 || ent.servedSpans[0].start != 0 || ent.servedSpans[0].end != 64*16384-1 {
		t.Fatalf("expected 64 contiguous blocks to coalesce into 1 span, got %+v", ent.servedSpans)
	}
	if ov, _ := ent.recordOrDetectOverlap(100, 200); !ov {
		t.Fatal("expected overlap inside coalesced span to be detected")
	}
	frag := &rangeWindowEntry{}
	overflowHit := false
	for i := int64(0); i < maxWebSeedServedSpans+5; i++ {
		_, of := frag.recordOrDetectOverlap(i*4, i*4) // non-adjacent 1-byte spans
		if of {
			overflowHit = true
			break
		}
	}
	if !overflowHit || len(frag.servedSpans) > maxWebSeedServedSpans {
		t.Fatalf("R2 MEDIUM-4: fragmented spans not capped: overflow=%v len=%d", overflowHit, len(frag.servedSpans))
	}

	// R2 MEDIUM-6a: Cached CDN DeadlineExceeded DOES evict dead CDN entry; 429/503 does NOT evict.
	red6 := newWebSeedRedirectCache()
	orig6 := "https://openface.co/ws/model/a/b/rev/a--b@rev/f.bin"
	cdn6, _ := url.Parse("https://cdn6.example/blob?Expires=" + strconv.FormatInt(time.Now().Add(10*time.Minute).Unix(), 10))
	red6.Put(orig6, cdn6, 3*time.Minute)

	var mode6 atomic.Int32 // 0=429, 1=DeadlineExceeded, 2=oversized 200 on Range
	var orig6Hits atomic.Int32
	rt6 := safeWebSeedRoundTripper{
		redirectCache: red6,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "openface.co" {
				orig6Hits.Add(1)
				rec := httptest.NewRecorder()
				rec.Header().Set("Location", "https://cdn6-fresh.example/blob")
				rec.WriteHeader(http.StatusFound)
				return rec.Result(), nil
			}
			if r.URL.Host == "cdn6-fresh.example" {
				rec := httptest.NewRecorder()
				rec.WriteHeader(http.StatusPartialContent)
				_, _ = rec.Write([]byte("fresh"))
				return rec.Result(), nil
			}
			switch mode6.Load() {
			case 0:
				rec := httptest.NewRecorder()
				rec.WriteHeader(http.StatusTooManyRequests)
				return rec.Result(), nil
			case 1:
				return nil, context.DeadlineExceeded
			default:
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: 5 << 20, // > 48 KiB MaxDiscardBytes on Range request!
					Header:        make(http.Header),
					Body:          io.NopCloser(bytes.NewReader(nil)),
					Request:       r,
				}, nil
			}
		}),
	}
	req429, _ := http.NewRequest(http.MethodGet, orig6, nil)
	req429.Header.Set("Range", "bytes=0-10")
	r429, err := rt6.RoundTrip(req429)
	if err != nil || r429.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("R2 MEDIUM-6: 429 should return directly without origin retry: resp=%v err=%v", r429, err)
	}
	_ = r429.Body.Close()
	if _, ok := red6.Get(orig6); !ok || orig6Hits.Load() != 0 {
		t.Fatalf("R2 MEDIUM-6: 429 should keep cached CDN entry and not hit origin: ok=%v origHits=%d", ok, orig6Hits.Load())
	}

	// Oversized 200 OK on Range request MUST evict stale CDN and re-resolve via origin -> fresh CDN!
	mode6.Store(2)
	reqBig200, _ := http.NewRequest(http.MethodGet, orig6, nil)
	reqBig200.Header.Set("Range", "bytes=100000-116383")
	rBig200, err := rt6.RoundTrip(reqBig200)
	if err != nil || rBig200.StatusCode != http.StatusPartialContent {
		t.Fatalf("R2 MEDIUM-6: oversized 200 on Range should evict & refresh via origin, got resp=%v err=%v", rBig200, err)
	}
	_ = rBig200.Body.Close()
	if orig6Hits.Load() != 1 {
		t.Fatalf("expected 1 origin refresh after oversized 200, got %d", orig6Hits.Load())
	}

	// DeadlineExceeded on cached CDN MUST evict dead CDN entry!
	red6.Put(orig6, cdn6, 3*time.Minute)
	mode6.Store(1)
	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dlCancel()
	reqDL, _ := http.NewRequestWithContext(dlCtx, http.MethodGet, orig6, nil)
	if _, err := rt6.RoundTrip(reqDL); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if _, ok := red6.Get(orig6); ok {
		t.Fatal("R2 MEDIUM-6: DeadlineExceeded on hung cached CDN failed to evict entry")
	}

	// R2 MEDIUM-7: Clear() bumps generation so in-flight runRangeFlight never repopulates cache.
	rcGen := newWebSeedRangeCache(ctx)
	startedGen := make(chan struct{})
	releaseGen := make(chan struct{})
	rtGen := safeWebSeedRoundTripper{
		rangeCache: rcGen,
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			select {
			case <-startedGen:
			default:
				close(startedGen)
			}
			<-releaseGen
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (1<<20)-1, 4<<20))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(make([]byte, 1<<20))
			return rec.Result(), nil
		}),
	}
	doneGen := make(chan struct{})
	go func() {
		defer close(doneGen)
		req, _ := http.NewRequest(http.MethodGet, "https://gen.example/shard.bin", nil)
		req.Header.Set("Range", "bytes=0-16383")
		r, err := rtGen.RoundTrip(req)
		if err == nil && r != nil {
			_ = r.Body.Close()
		}
	}()
	<-startedGen
	rcGen.Clear()
	close(releaseGen)
	<-doneGen
	if rcGen.cachedBytes() != 0 {
		t.Fatalf("R2 MEDIUM-7: in-flight fetch repopulated cache after Clear(): cachedBytes=%d", rcGen.cachedBytes())
	}

	// R3 MEDIUM-1: Redirected Range-ignoring 200 OK (> 48 KiB) MUST NOT be inserted into
	// redirectCache (prevents insert-then-evict thrashing on subsequent Range requests).
	redR3 := newWebSeedRedirectCache()
	var cdnR3Hits atomic.Int32
	rtR3 := safeWebSeedRoundTripper{
		redirectCache: redR3,
		rangeCache:    newWebSeedRangeCache(ctx),
		inner: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "openface.co" {
				rec := httptest.NewRecorder()
				rec.Header().Set("Location", "https://cdn-r3.example/huge.bin")
				rec.WriteHeader(http.StatusFound)
				return rec.Result(), nil
			}
			cdnR3Hits.Add(1)
			return &http.Response{
				StatusCode:    http.StatusOK,
				ContentLength: 2 << 20,
				Header:        make(http.Header),
				Body:          io.NopCloser(bytes.NewReader(nil)),
				Request:       r,
			}, nil
		}),
	}
	reqR3, _ := http.NewRequest(http.MethodGet, "https://openface.co/ws/model/r3/r3/rev/r3--r3@rev/huge.bin", nil)
	reqR3.Header.Set("Range", "bytes=0-16383")
	respR3, err := rtR3.RoundTrip(reqR3)
	if err != nil {
		t.Fatalf("R3 MEDIUM-1: %v", err)
	}
	_ = respR3.Body.Close()
	if redR3.Len() != 0 {
		t.Fatalf("R3 MEDIUM-1: Range-ignoring oversized 200 OK target was cached in redirectCache (len=%d)", redR3.Len())
	}
	// Expect 1 widened attempt (rejected up front) + 1 exact fallback = 2 CDN hits (NOT 3!).
	if cdnR3Hits.Load() != 2 {
		t.Fatalf("R3 MEDIUM-1: expected 2 CDN hits without redirect-cache thrash, got %d", cdnR3Hits.Load())
	}

	// Verify recordOrDetectOverlap mergeRight and bridge (mergeLeft && mergeRight) paths.
	bridge := &rangeWindowEntry{}
	if ov, of := bridge.recordOrDetectOverlap(32, 47); ov || of {
		t.Fatalf("bridge init: ov=%v of=%v", ov, of)
	}
	if ov, of := bridge.recordOrDetectOverlap(0, 15); ov || of {
		t.Fatalf("bridge left: ov=%v of=%v", ov, of)
	}
	if ov, of := bridge.recordOrDetectOverlap(16, 31); ov || of {
		t.Fatalf("bridge middle: ov=%v of=%v", ov, of)
	}
	if len(bridge.servedSpans) != 1 || bridge.servedSpans[0].start != 0 || bridge.servedSpans[0].end != 47 {
		t.Fatalf("expected bridge merge to coalesce into [0,47], got %+v", bridge.servedSpans)
	}
}

func TestAnacrolixTorrentEndToEndWebSeedRedirectAndRangeCache(t *testing.T) {
	// Real anacrolix/torrent Client downloading a 2.5 MiB BEP-52 hybrid torrent end-to-end
	// through safeWebSeedRoundTripper (openface.co/ws/ -> 302 -> hf-mirror.com -> 302 -> CDN).
	const payloadSize = (2 << 20) + (512 << 10)
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte((i*17 + i/131) & 0xff)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    payloadSize,
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(payload)), nil
			},
		},
	}, torrentpack.PackOptions{
		Name:        "org--e2e-webseed@rev1",
		PieceLength: 256 << 10,
		WebSeeds:    []string{"https://openface.co/ws/model/org/e2e-webseed/rev1/"},
	})
	if err != nil {
		t.Fatalf("PackStream: %v", err)
	}

	var owsHits, mirrorHits, cdnHits atomic.Int32
	var leakedRef atomic.Value
	cdnURL := fmt.Sprintf("https://cas-bridge.xethub.hf.co/e2e/blob?Expires=%d", time.Now().Add(10*time.Minute).Unix())

	inner := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if ref := r.Header.Get("Referer"); ref != "" {
			leakedRef.Store(ref)
		}
		rec := httptest.NewRecorder()
		switch r.URL.Host {
		case "openface.co":
			owsHits.Add(1)
			rec.Header().Set("Location", "https://huggingface.co/org/e2e-webseed/resolve/rev1/model.safetensors")
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "hf-mirror.com":
			mirrorHits.Add(1)
			rec.Header().Set("Location", cdnURL)
			rec.WriteHeader(http.StatusFound)
			return rec.Result(), nil
		case "cas-bridge.xethub.hf.co":
			cdnHits.Add(1)
			rng := r.Header.Get("Range")
			if rng == "" {
				rec.Header().Set("Content-Length", strconv.Itoa(payloadSize))
				rec.WriteHeader(http.StatusOK)
				_, _ = rec.Write(payload)
				return rec.Result(), nil
			}
			s, e, ok := parseSingleByteRange(rng)
			if !ok || s >= payloadSize {
				rec.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return rec.Result(), nil
			}
			if e >= payloadSize {
				e = payloadSize - 1
			}
			chunk := payload[s : e+1]
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, payloadSize))
			rec.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(chunk)
			return rec.Result(), nil
		}
		rec.WriteHeader(http.StatusNotFound)
		return rec.Result(), nil
	})

	dataDir := t.TempDir()
	wsCtx, wsCancel := context.WithCancel(context.Background())
	defer wsCancel()
	wsTracker := newWebSeedByteTracker()
	wsTracker.RegisterTorrent(pack.Name)

	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = dataDir
	tc.NoDHT = true
	tc.DisableTCP = true
	tc.DisableUTP = true
	tc.NoDefaultPortForwarding = true
	tc.DisableWebtorrent = true
	tc.DisableTrackers = true
	tc.WebTransport = safeWebSeedRoundTripper{
		inner:         inner,
		tracker:       wsTracker,
		hfMirrors:     []string{"https://hf-mirror.com"},
		redirectCache: newWebSeedRedirectCache(),
		rangeCache:    newWebSeedRangeCache(wsCtx),
	}

	cl, err := torrent.NewClient(tc)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()

	mi, err := metainfo.Load(bytes.NewReader(pack.TorrentBytes))
	if err != nil {
		t.Fatalf("metainfo.Load: %v", err)
	}
	tor, err := cl.AddTorrent(mi)
	if err != nil {
		t.Fatalf("AddTorrent: %v", err)
	}
	tor.DownloadAll()

	select {
	case <-tor.Complete().On():
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out downloading via WebSeed: completed=%d/%d", tor.BytesCompleted(), tor.Length())
	}

	gotBytes, err := os.ReadFile(filepath.Join(dataDir, pack.Name, "model.safetensors"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatal("downloaded payload bytes mismatch")
	}
	if ref := leakedRef.Load(); ref != nil {
		t.Fatalf("SECURITY: Referer leaked during real anacrolix/torrent WebSeed download: %v", ref)
	}
	if wsTracker.BytesForTorrent(pack.Name) < payloadSize {
		t.Fatalf("expected WebSeed byte attribution >= %d, got %d", payloadSize, wsTracker.BytesForTorrent(pack.Name))
	}
	if owsHits.Load() < 1 || mirrorHits.Load() < 1 || cdnHits.Load() < 1 {
		t.Fatalf("unexpected hit counts: ows=%d mirror=%d cdn=%d", owsHits.Load(), mirrorHits.Load(), cdnHits.Load())
	}
}
