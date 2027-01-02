package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
	"github.com/openface-ai/openface/pkg/fastfetch"
)

const (
	// Hugging Face stores regular Git blobs up to 10 MiB; anything larger is always LFS/Xet.
	maxWSRawProbeFileBytes int64 = 10 << 20
	maxWSFilePathLen             = 2048
	maxWSProbeURLLen             = 4096
	wsRawProbeMaxEntries         = 8192
	wsRawProbeHitTTL             = 30 * time.Minute
	wsRawProbeErrTTL             = 2 * time.Minute
	wsRawProbeTimeout            = 4 * time.Second
	maxTorrentFallbackURLs       = 32
	maxAugmentTorrentBytes       = 32 << 20
	maxFallbackWebSeedURLLen     = 2048
)

// officialFallbackWebSeedHosts lists direct non-Cloudflare official OpenFace mirrors appended
// alongside openface.co/ws/... in served .torrent url-list metadata so users behind ISP/CDN
// filtering can complete torrents via WebSeed failover without changing infohash_v1/v2.
var officialFallbackWebSeedHosts = []string{
	"openface.fi",
	"openface.cx",
}

type wsRawProbeEntry struct {
	useRaw    bool
	decisive  bool
	expiresAt time.Time
	lastUsed  time.Time
}

type wsRawProbeCall struct {
	done     chan struct{}
	useRaw   bool
	decisive bool
}

// wsRawProbeCache probes Hugging Face /resolve/ URLs with a singleflight, bounded, rate-limited
// HEAD request for small verified files (<= 10 MiB) to detect non-LFS Git blobs that Hugging Face
// serves via relative `307 Location: /api/resolve-cache/...` redirects (which trip libtorrent /
// qBittorrent BEP-19 WebSeed clients and stall torrents at 99.9%).
//
// When HF confirms `/api/resolve-cache/`, `/ws/` redirects clients directly to HF's `/raw/`
// endpoint (which serves direct HTTP 200 / 206 Partial Content with Accept-Ranges: bytes and
// zero redirects). LFS/Xet files redirect to external CDN hosts (never `/api/resolve-cache/`)
// and always stay on `/resolve/` so LFS pointer text is never served.
type wsRawProbeCache struct {
	client *http.Client
	nowFn  func() time.Time

	mu       sync.Mutex
	entries  map[string]wsRawProbeEntry
	inflight map[string]*wsRawProbeCall
	// Simple token bucket (global upstream HEAD probe budget: 10/s, burst 30)
	tokens     float64
	lastRefill time.Time
}

func newDefaultWSProbeClient() *http.Client {
	return &http.Client{
		Transport: fastfetch.NewSafeTransport(false, 8),
		Timeout:   wsRawProbeTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func newWSRawProbeCache(client *http.Client) *wsRawProbeCache {
	if client == nil {
		return nil
	}
	// Clone the client shallowly so CheckRedirect is always fail-closed (never follow redirects
	// during the probe) even if a caller passes a custom http.Client in tests.
	cloned := *client
	if cloned.Timeout <= 0 || cloned.Timeout > wsRawProbeTimeout {
		cloned.Timeout = wsRawProbeTimeout
	}
	cloned.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	now := time.Now()
	return &wsRawProbeCache{
		client:     &cloned,
		nowFn:      time.Now,
		entries:    make(map[string]wsRawProbeEntry),
		inflight:   make(map[string]*wsRawProbeCall),
		tokens:     30,
		lastRefill: now,
	}
}

func (c *wsRawProbeCache) allowProbeLocked(now time.Time) bool {
	const (
		refillPerSec = 10.0
		maxBurst     = 30.0
	)
	if c.lastRefill.IsZero() {
		c.lastRefill = now
	} else if now.After(c.lastRefill) {
		c.tokens += now.Sub(c.lastRefill).Seconds() * refillPerSec
		if c.tokens > maxBurst {
			c.tokens = maxBurst
		}
		c.lastRefill = now
	}
	if c.tokens < 1.0 {
		return false
	}
	c.tokens -= 1.0
	return true
}

func (c *wsRawProbeCache) evictIfFullLocked(now time.Time) {
	if len(c.entries) < wsRawProbeMaxEntries {
		return
	}
	for k, e := range c.entries {
		if !now.Before(e.expiresAt) {
			delete(c.entries, k)
		}
	}
	if len(c.entries) < wsRawProbeMaxEntries {
		return
	}
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, e := range c.entries {
		if first || e.lastUsed.Before(oldestTime) {
			oldestKey = k
			oldestTime = e.lastUsed
			first = false
		}
	}
	if !first {
		delete(c.entries, oldestKey)
	}
}

// shouldUseRaw reports (useRaw, decisive) for a canonical upstream /resolve/ URL.
// When decisive is false (transient error, timeout, token-bucket exhaustion, or caller cancel),
// callers must avoid long-lived public CDN caching of the fallback redirect.
func (c *wsRawProbeCache) shouldUseRaw(ctx context.Context, resolveURL, upstreamBase string) (useRaw bool, decisive bool) {
	if c == nil || resolveURL == "" || upstreamBase == "" || len(resolveURL) > maxWSProbeURLLen {
		return false, false
	}

	c.mu.Lock()
	now := c.nowFn()
	if ent, ok := c.entries[resolveURL]; ok && now.Before(ent.expiresAt) {
		ent.lastUsed = now
		c.entries[resolveURL] = ent
		c.mu.Unlock()
		return ent.useRaw, ent.decisive
	}
	if call, waiting := c.inflight[resolveURL]; waiting {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.useRaw, call.decisive
		case <-ctx.Done():
			return false, false
		}
	}
	if !c.allowProbeLocked(now) {
		c.mu.Unlock()
		return false, false
	}
	call := &wsRawProbeCall{done: make(chan struct{})}
	c.inflight[resolveURL] = call
	c.mu.Unlock()

	go func() {
		var gotUseRaw, gotDecisive bool
		defer func() {
			doneNow := c.nowFn()
			ttl := wsRawProbeErrTTL
			if gotDecisive {
				ttl = wsRawProbeHitTTL
			}
			c.mu.Lock()
			c.evictIfFullLocked(doneNow)
			c.entries[resolveURL] = wsRawProbeEntry{
				useRaw:    gotUseRaw,
				decisive:  gotDecisive,
				expiresAt: doneNow.Add(ttl),
				lastUsed:  doneNow,
			}
			call.useRaw = gotUseRaw
			call.decisive = gotDecisive
			delete(c.inflight, resolveURL)
			close(call.done)
			c.mu.Unlock()
		}()
		gotUseRaw, gotDecisive = c.probeResolveTarget(resolveURL, upstreamBase)
	}()

	select {
	case <-call.done:
		return call.useRaw, call.decisive
	case <-ctx.Done():
		return false, false
	}
}

func (c *wsRawProbeCache) probeResolveTarget(resolveURL, upstreamBase string) (useRaw bool, decisive bool) {
	probeCtx, cancel := context.WithTimeout(context.Background(), wsRawProbeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodHead, resolveURL, nil)
	if err != nil {
		return false, false
	}
	req.Header.Set("User-Agent", "openface-api/"+version)

	resp, err := c.client.Do(req)
	if err != nil {
		return false, false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout {
		return false, false
	}
	if isHFResolveCacheRedirect(resp.StatusCode, resp.Header.Get("Location"), upstreamBase) {
		return true, true
	}
	// Deterministic non-transient responses: direct 200, non-resolve-cache redirect (LFS/Xet CDN),
	// or permanent client statuses (401/403/404/410/451 on gated/deleted repos).
	if resp.StatusCode == http.StatusOK || (resp.StatusCode >= 300 && resp.StatusCode < 500) {
		return false, true
	}
	return false, false
}

// isHFResolveCacheRedirect reports whether an HTTP response is a same-host redirect to Hugging Face's
// `/api/resolve-cache/` endpoint, which HF uses exclusively for non-LFS Git tree blobs.
func isHFResolveCacheRedirect(statusCode int, location, upstreamBase string) bool {
	switch statusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
	default:
		return false
	}
	loc := strings.TrimSpace(location)
	if loc == "" || len(loc) > maxWSProbeURLLen || strings.ContainsAny(loc, "\r\n\x00") {
		return false
	}
	baseU, err := url.Parse(strings.TrimSpace(upstreamBase))
	if err != nil || baseU.Scheme == "" || baseU.Host == "" {
		return false
	}
	resolved, err := baseU.Parse(loc)
	if err != nil {
		return false
	}
	if !strings.EqualFold(resolved.Scheme, baseU.Scheme) || !strings.EqualFold(resolved.Host, baseU.Host) {
		return false
	}
	return strings.HasPrefix(resolved.Path, "/api/resolve-cache/")
}

// extractOfficialWSPath returns the validated escaped "/ws/..." path when rawURL is a canonical
// HTTPS openface.co WebSeed URL (exact host, no port, no userinfo, no query/fragment, no parent
// traversal, no double slashes, no backslashes, and no control characters).
func extractOfficialWSPath(rawURL string) (string, bool) {
	if rawURL == "" || len(rawURL) > maxFallbackWebSeedURLLen || strings.ContainsAny(rawURL, " \t\r\n\x00?#\\") {
		return "", false
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", false
	}
	if !strings.EqualFold(u.Scheme, "https") || !strings.EqualFold(u.Host, "openface.co") || u.User != nil {
		return "", false
	}
	if u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", false
	}
	if !strings.HasPrefix(u.Path, "/ws/") || strings.Contains(u.Path, "..") || strings.Contains(u.Path, "//") || strings.ContainsAny(u.Path, "\\") {
		return "", false
	}
	escaped := u.EscapedPath()
	if !strings.HasPrefix(escaped, "/ws/") || strings.Contains(escaped, "..") || strings.Contains(escaped, "//") {
		return "", false
	}
	return escaped, true
}

func normalizeWebSeedDedupKey(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	return u.String()
}

// augmentTorrentFallbackWebSeeds adds direct non-Cloudflare official OpenFace WebSeed fallbacks
// (openface.fi and openface.cx) into the outer "url-list" of a served .torrent blob whenever an
// openface.co/ws/... WebSeed is already present, leaving raw "info" bytes (and infohash_v1 /
// infohash_v2) byte-for-byte unchanged. Strictly preserves all existing entries and enforces
// len(updated) <= maxTorrentFallbackURLs (32) and len(url) <= 2048. Tor .onion gateways never
// inject clearnet WebSeeds.
func augmentTorrentFallbackWebSeeds(torrentData []byte, onionMode bool) ([]byte, bool) {
	if onionMode || len(torrentData) == 0 || len(torrentData) > maxAugmentTorrentBytes {
		return torrentData, false
	}
	rawUL, ok, err := bencode.ExtractRootKeyRaw(torrentData, "url-list")
	if err != nil || !ok {
		return torrentData, false
	}
	val, err := bencode.Unmarshal(rawUL)
	if err != nil {
		return torrentData, false
	}

	var existing []string
	switch v := val.(type) {
	case []byte:
		if s := string(v); s != "" {
			existing = []string{s}
		}
	case []any:
		existing = make([]string, 0, len(v))
		for _, item := range v {
			b, ok := item.([]byte)
			if !ok {
				return torrentData, false
			}
			if s := string(b); s != "" {
				existing = append(existing, s)
			}
		}
	default:
		return torrentData, false
	}
	if len(existing) == 0 || len(existing) >= maxTorrentFallbackURLs {
		return torrentData, false
	}

	seen := make(map[string]bool, len(existing)+len(officialFallbackWebSeedHosts))
	for _, u := range existing {
		seen[normalizeWebSeedDedupKey(u)] = true
	}

	budget := maxTorrentFallbackURLs - len(existing)
	updated := make([]string, 0, maxTorrentFallbackURLs)
	changed := false
	for _, u := range existing {
		updated = append(updated, u)
		if budget <= 0 {
			continue
		}
		wsPath, isPrimaryWS := extractOfficialWSPath(u)
		if !isPrimaryWS {
			continue
		}
		for _, host := range officialFallbackWebSeedHosts {
			if budget <= 0 {
				break
			}
			alt := "https://" + host + wsPath
			if len(alt) > maxFallbackWebSeedURLLen {
				continue
			}
			dk := normalizeWebSeedDedupKey(alt)
			if seen[dk] {
				continue
			}
			seen[dk] = true
			updated = append(updated, alt)
			budget--
			changed = true
		}
	}
	if !changed {
		return torrentData, false
	}
	rewritten, err := bencode.ReplaceRootKey(torrentData, "url-list", updated)
	if err != nil {
		return torrentData, false
	}
	return rewritten, true
}

func serveTorrentBytes(w http.ResponseWriter, r *http.Request, hash string, data []byte, cacheControl string, cfg apiConfig) {
	onionReq := isOnionRequest(r)
	effectiveOnion := cfg.onionMode || isOnionURLOrHost(cfg.publicURL) || isOnionURLOrHost(cfg.apDomain) || onionReq
	served, augmented := augmentTorrentFallbackWebSeeds(data, effectiveOnion)
	etag := fmt.Sprintf(`"%s"`, hash)
	if augmented {
		sum := sha256.Sum256(served)
		etag = fmt.Sprintf(`"%s-ws%x"`, hash, sum[:6])
	}
	if !cfg.onionMode && onionReq {
		cacheControl = "private, no-store"
	}
	w.Header().Set("Content-Type", "application/x-bittorrent")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.torrent"`, hash))
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("ETag", etag)
	if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm != "" && etagMatches(inm, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(served)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(served)
	}
}
