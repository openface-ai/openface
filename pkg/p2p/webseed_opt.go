package p2p

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// Issue #56: in-memory WebSeed redirect target cache bounds.
	maxWebSeedRedirects         = 10
	defaultWebSeedRedirectMax   = 512
	maxWebSeedRedirectURLLen    = 8192
	defaultWebSeedRedirectTTL   = 3 * time.Minute
	minWebSeedRedirectTTL       = 10 * time.Second
	maxWebSeedRedirectTTL       = 5 * time.Minute
	webSeedRedirectExpiryMargin = 60 * time.Second
	maxSignedURLExpiresSeconds  = 365 * 24 * 60 * 60
	// Matches anacrolix/torrent webseed.MaxDiscardBytes (48 KiB): a cached CDN returning
	// 200 OK larger than this for a Range request indicates a stale/soft-error response.
	maxWebSeedRangeOK200Bytes int64 = 48 << 10

	// Issue #55: bounded 1 MiB WebSeed Range read-ahead / coalescing buffer.
	// 32 MiB cap fits all 25 concurrent anacrolix/torrent WebSeed workers (25 x 1 MiB)
	// with headroom so workers spread across 25 slices never thrash each other out of LRU.
	defaultWebSeedRangeWindowBytes   int64 = 1 << 20  // 1 MiB coalesced fetch window
	defaultWebSeedRangeCacheMaxBytes int64 = 32 << 20 // 32 MiB total RAM cap across all windows
	defaultWebSeedRangeCacheMaxEnts        = 256      // cap map/struct overhead for tiny files
	maxWebSeedServedSpans                  = 64       // cap sorted merged spans per cached window
	defaultWebSeedRangeEntryTTL            = 30 * time.Second
	defaultWebSeedRangeFetchTimeout        = 30 * time.Second
	defaultWebSeedKnownSizesMax            = 1024
	defaultWebSeedNoCoalesceMax            = 1024
	defaultWebSeedNoCoalesceTTL            = 5 * time.Minute
)

// closeWebSeedResponseBody closes resp.Body, draining up to 4 KiB only when safe and bounded
// (known Content-Length <= 4 KiB, or small redirect/error response) so rejected oversized or
// stalled streams never tarpit keep-alive teardown or defer paths.
func closeWebSeedResponseBody(resp *http.Response, drainSmall bool) {
	if resp == nil || resp.Body == nil {
		return
	}
	if drainSmall && resp.ContentLength >= 0 && resp.ContentLength <= 4096 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	} else if drainSmall && resp.ContentLength < 0 && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	}
	_ = resp.Body.Close()
}

// webSeedRedirectEntry stores a resolved final CDN target for a WebSeed file URL.
// Kept strictly in memory and never persisted to disk or resume data (Issue #56).
type webSeedRedirectEntry struct {
	originKey string
	target    *url.URL
	targetStr string
	expiresAt time.Time
}

type webSeedRedirectCache struct {
	mu         sync.Mutex
	maxEntries int
	now        func() time.Time
	lru        list.List
	items      map[string]*list.Element
}

func newWebSeedRedirectCache() *webSeedRedirectCache {
	return &webSeedRedirectCache{
		maxEntries: defaultWebSeedRedirectMax,
		now:        time.Now,
		items:      make(map[string]*list.Element),
	}
}

func cloneURLCopy(u *url.URL) *url.URL {
	if u == nil {
		return nil
	}
	cp := *u
	if u.User != nil {
		user := *u.User
		cp.User = &user
	}
	return &cp
}

func (c *webSeedRedirectCache) Get(originKey string) (*url.URL, bool) {
	if c == nil || originKey == "" {
		return nil, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[originKey]
	if !ok {
		return nil, false
	}
	ent := elem.Value.(*webSeedRedirectEntry)
	if !now.Before(ent.expiresAt) {
		c.lru.Remove(elem)
		delete(c.items, originKey)
		return nil, false
	}
	c.lru.MoveToFront(elem)
	return cloneURLCopy(ent.target), true
}

func (c *webSeedRedirectCache) Put(originKey string, target *url.URL, ttl time.Duration) {
	if c == nil || originKey == "" || target == nil || ttl <= 0 {
		return
	}
	cp := cloneURLCopy(target)
	targetStr := cp.String()
	if len(originKey) > maxWebSeedRedirectURLLen || len(targetStr) > maxWebSeedRedirectURLLen {
		return
	}
	exp := c.now().Add(ttl)

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[originKey]; ok {
		ent := elem.Value.(*webSeedRedirectEntry)
		ent.target = cp
		ent.targetStr = targetStr
		ent.expiresAt = exp
		c.lru.MoveToFront(elem)
		return
	}
	if c.maxEntries > 0 && len(c.items) >= c.maxEntries {
		if oldest := c.lru.Back(); oldest != nil {
			oldEnt := oldest.Value.(*webSeedRedirectEntry)
			c.lru.Remove(oldest)
			delete(c.items, oldEnt.originKey)
		}
	}
	ent := &webSeedRedirectEntry{
		originKey: originKey,
		target:    cp,
		targetStr: targetStr,
		expiresAt: exp,
	}
	c.items[originKey] = c.lru.PushFront(ent)
}

// DeleteIfMatches evicts originKey only if it still maps to targetStr (CAS delete),
// avoiding clobbering a fresher target populated concurrently by another worker.
func (c *webSeedRedirectCache) DeleteIfMatches(originKey, targetStr string) {
	if c == nil || originKey == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[originKey]
	if !ok {
		return
	}
	ent := elem.Value.(*webSeedRedirectEntry)
	if targetStr == "" || ent.targetStr == targetStr {
		c.lru.Remove(elem)
		delete(c.items, originKey)
	}
}

func (c *webSeedRedirectCache) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru.Init()
	clear(c.items)
}

func (c *webSeedRedirectCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// computeWebSeedRedirectTTL derives a conservative in-memory TTL from common signed CDN
// query parameters (AWS SigV4 X-Amz-Date + X-Amz-Expires, CloudFront/GCS/Xet Expires, exp)
// with a safety margin and hard [minWebSeedRedirectTTL, maxWebSeedRedirectTTL] bounds.
func computeWebSeedRedirectTTL(u *url.URL, now time.Time) time.Duration {
	if u == nil {
		return 0
	}
	q := u.Query()
	var amzDate, amzExpires, expiresUnix, expUnix string
	for k, vals := range q {
		if len(vals) == 0 {
			continue
		}
		v := strings.TrimSpace(vals[0])
		if v == "" {
			continue
		}
		switch strings.ToLower(k) {
		case "x-amz-date":
			amzDate = v
		case "x-amz-expires":
			amzExpires = v
		case "expires":
			expiresUnix = v
		case "exp":
			expUnix = v
		}
	}

	var expiry time.Time
	hasExpiry := false

	if amzDate != "" && amzExpires != "" {
		if ts, err := time.Parse("20060102T150405Z", amzDate); err == nil {
			if secs, err := strconv.ParseInt(amzExpires, 10, 64); err == nil && secs > 0 {
				if secs > maxSignedURLExpiresSeconds {
					secs = maxSignedURLExpiresSeconds
				}
				expiry = ts.Add(time.Duration(secs) * time.Second)
				hasExpiry = true
			}
		}
	}
	if !hasExpiry && expiresUnix != "" {
		if secs, err := strconv.ParseInt(expiresUnix, 10, 64); err == nil && secs > 0 {
			expiry = time.Unix(secs, 0)
			hasExpiry = true
		}
	}
	if !hasExpiry && expUnix != "" {
		if secs, err := strconv.ParseInt(expUnix, 10, 64); err == nil && secs > 0 {
			expiry = time.Unix(secs, 0)
			hasExpiry = true
		}
	}

	if !hasExpiry {
		return defaultWebSeedRedirectTTL
	}
	remaining := expiry.Sub(now)
	if remaining <= 15*time.Second {
		return 0
	}
	margin := webSeedRedirectExpiryMargin
	if third := remaining / 3; third < margin {
		margin = third
	}
	ttl := remaining - margin
	if ttl < minWebSeedRedirectTTL {
		return 0
	}
	if ttl > maxWebSeedRedirectTTL {
		ttl = maxWebSeedRedirectTTL
	}
	return ttl
}

func isWebSeedRedirectStatus(code int) bool {
	switch code {
	case http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

// --- Issue #55: Bounded WebSeed Range Read-Ahead / Coalescing Buffer ---

type rangeWindowKey struct {
	originKey string
	winStart  int64
}

type byteSpan struct {
	start int64
	end   int64 // inclusive, relative to window start
}

type rangeWindowEntry struct {
	key         rangeWindowKey
	start       int64
	data        []byte
	total       int64 // -1 if unknown
	expiresAt   time.Time
	evicted     bool
	servedSpans []byteSpan // sorted, disjoint, coalesced intervals
}

// recordOrDetectOverlap checks whether [relStart, relEnd] overlaps any already-served span
// in this window. If non-overlapping, it inserts and coalesces adjacent spans in sorted order
// (keeping len(servedSpans) tiny, typically 1-4). Returns (overlapped, overflowed).
func (e *rangeWindowEntry) recordOrDetectOverlap(relStart, relEnd int64) (overlapped, overflowed bool) {
	spans := e.servedSpans
	// First index with spans[i].end >= relStart.
	idx := sort.Search(len(spans), func(i int) bool {
		return spans[i].end >= relStart
	})
	if idx < len(spans) && spans[idx].start <= relEnd {
		return true, false
	}
	// Merge with left neighbor (idx-1) if adjacent (spans[idx-1].end+1 == relStart).
	mergeLeft := idx > 0 && spans[idx-1].end+1 == relStart
	// Merge with right neighbor (idx) if adjacent (relEnd+1 == spans[idx].start).
	mergeRight := idx < len(spans) && relEnd+1 == spans[idx].start

	switch {
	case mergeLeft && mergeRight:
		spans[idx-1].end = spans[idx].end
		e.servedSpans = append(spans[:idx], spans[idx+1:]...)
	case mergeLeft:
		spans[idx-1].end = relEnd
	case mergeRight:
		spans[idx].start = relStart
	default:
		if len(spans) >= maxWebSeedServedSpans {
			return false, true
		}
		spans = append(spans, byteSpan{})
		copy(spans[idx+1:], spans[idx:])
		spans[idx] = byteSpan{start: relStart, end: relEnd}
		e.servedSpans = spans
	}
	return false, false
}

type rangeFlight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int

	entry         *rangeWindowEntry
	fallback      bool // widened range rejected/unsupported/timed out; retry exact Range upstream
	errStatusCode int  // non-0: propagate clean synthesized HTTP error status to all waiters
	errStatus     string
	err           error
}

type webSeedRangeCache struct {
	parentCtx    context.Context
	windowBytes  int64
	maxBytes     int64
	maxEntries   int
	ttl          time.Duration
	fetchTimeout time.Duration
	now          func() time.Time
	downLimitBps func() int64 // optional live download limit reader; bypasses read-ahead when capped

	mu         sync.Mutex
	gen        uint64
	curBytes   int64
	lru        list.List
	items      map[rangeWindowKey]*list.Element
	inflight   map[rangeWindowKey]*rangeFlight
	knownSizes map[string]int64
	noCoalesce map[string]time.Time
}

func newWebSeedRangeCache(parentCtx context.Context) *webSeedRangeCache {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	return &webSeedRangeCache{
		parentCtx:    parentCtx,
		windowBytes:  defaultWebSeedRangeWindowBytes,
		maxBytes:     defaultWebSeedRangeCacheMaxBytes,
		maxEntries:   defaultWebSeedRangeCacheMaxEnts,
		ttl:          defaultWebSeedRangeEntryTTL,
		fetchTimeout: defaultWebSeedRangeFetchTimeout,
		now:          time.Now,
		items:        make(map[rangeWindowKey]*list.Element),
		inflight:     make(map[rangeWindowKey]*rangeFlight),
		knownSizes:   make(map[string]int64),
		noCoalesce:   make(map[string]time.Time),
	}
}

func (rc *webSeedRangeCache) Clear() {
	if rc == nil {
		return
	}
	rc.mu.Lock()
	rc.gen++
	for elem := rc.lru.Front(); elem != nil; elem = elem.Next() {
		elem.Value.(*rangeWindowEntry).evicted = true
	}
	rc.lru.Init()
	clear(rc.items)
	rc.curBytes = 0
	var cancels []context.CancelFunc
	for k, fl := range rc.inflight {
		cancels = append(cancels, fl.cancel)
		delete(rc.inflight, k)
	}
	clear(rc.knownSizes)
	clear(rc.noCoalesce)
	rc.mu.Unlock()
	for _, c := range cancels {
		c()
	}
}

func (rc *webSeedRangeCache) isNoCoalesceLocked(originKey string, now time.Time) bool {
	if originKey == "" {
		return true
	}
	exp, ok := rc.noCoalesce[originKey]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(rc.noCoalesce, originKey)
		return false
	}
	return true
}

func (rc *webSeedRangeCache) isNoCoalesce(originKey string) bool {
	if rc == nil || originKey == "" {
		return true
	}
	now := rc.now()
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.isNoCoalesceLocked(originKey, now)
}

func (rc *webSeedRangeCache) markNoCoalesceLocked(originKey string, now time.Time) {
	if originKey == "" {
		return
	}
	if len(rc.noCoalesce) >= defaultWebSeedNoCoalesceMax {
		for k, exp := range rc.noCoalesce {
			if !now.Before(exp) {
				delete(rc.noCoalesce, k)
			}
		}
		if len(rc.noCoalesce) >= defaultWebSeedNoCoalesceMax {
			clear(rc.noCoalesce)
		}
	}
	rc.noCoalesce[originKey] = now.Add(defaultWebSeedNoCoalesceTTL)
}

func (rc *webSeedRangeCache) recordKnownSizeLocked(originKey string, total int64) {
	if originKey == "" || total <= 0 {
		return
	}
	if _, exists := rc.knownSizes[originKey]; !exists && len(rc.knownSizes) >= defaultWebSeedKnownSizesMax {
		clear(rc.knownSizes)
	}
	rc.knownSizes[originKey] = total
}

// lookupSliceLocked returns an exact cached slice for [start, end] if present and fresh.
// Any overlapping re-request on the same cached window (for example a BitTorrent piece hash
// mismatch retry with either identical or merged block length) evicts the window and clears
// knownSizes for that origin so the retry fetches fresh bytes from upstream/failover.
func (rc *webSeedRangeCache) lookupSliceLocked(key rangeWindowKey, start, end int64, now time.Time) ([]byte, int64, bool) {
	elem, ok := rc.items[key]
	if !ok {
		return nil, -1, false
	}
	ent := elem.Value.(*rangeWindowEntry)
	if !now.Before(ent.expiresAt) {
		rc.removeElemLocked(elem)
		return nil, -1, false
	}
	if start < ent.start || end-ent.start >= int64(len(ent.data)) {
		return nil, -1, false
	}
	relStart := start - ent.start
	relEnd := end - ent.start
	overlapped, overflowed := ent.recordOrDetectOverlap(relStart, relEnd)
	if overlapped {
		rc.removeElemLocked(elem)
		delete(rc.knownSizes, key.originKey)
		return nil, -1, false
	}
	if overflowed {
		// Too many fragmented micro-spans; serve this valid slice once and evict the entry.
		sliceBytes := ent.data[relStart : relEnd+1]
		total := ent.total
		rc.removeElemLocked(elem)
		return sliceBytes, total, true
	}
	rc.lru.MoveToFront(elem)
	return ent.data[relStart : relEnd+1], ent.total, true
}

func (rc *webSeedRangeCache) removeElemLocked(elem *list.Element) {
	ent := elem.Value.(*rangeWindowEntry)
	ent.evicted = true
	rc.lru.Remove(elem)
	delete(rc.items, ent.key)
	rc.curBytes -= int64(len(ent.data))
	if rc.curBytes < 0 {
		rc.curBytes = 0
	}
}

func (rc *webSeedRangeCache) insertLocked(ent *rangeWindowEntry) {
	if ent == nil || int64(len(ent.data)) > rc.maxBytes {
		return
	}
	if old, ok := rc.items[ent.key]; ok {
		rc.removeElemLocked(old)
	}
	for rc.curBytes+int64(len(ent.data)) > rc.maxBytes || (rc.maxEntries > 0 && len(rc.items) >= rc.maxEntries) {
		oldest := rc.lru.Back()
		if oldest == nil {
			break
		}
		rc.removeElemLocked(oldest)
	}
	rc.items[ent.key] = rc.lru.PushFront(ent)
	rc.curBytes += int64(len(ent.data))
}

func (rc *webSeedRangeCache) cachedBytes() int64 {
	if rc == nil {
		return 0
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.curBytes
}

// parseSingleByteRange parses a single closed HTTP Range header ("bytes=start-end").
// Multi-ranges, open-ended ranges ("bytes=N-"), and suffix ranges ("bytes=-N") return false.
func parseSingleByteRange(hdr string) (start, end int64, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if len(hdr) < 9 || !strings.EqualFold(hdr[:6], "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(hdr[6:])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	sPart, ePart, found := strings.Cut(spec, "-")
	if !found || sPart == "" || ePart == "" {
		return 0, 0, false
	}
	s, err1 := strconv.ParseInt(strings.TrimSpace(sPart), 10, 64)
	e, err2 := strconv.ParseInt(strings.TrimSpace(ePart), 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s {
		return 0, 0, false
	}
	return s, e, true
}

// parseContentRange parses RFC 9110 Content-Range ("bytes first-last/total" or "bytes first-last/*").
func parseContentRange(hdr string) (first, last, total int64, hasTotal, ok bool) {
	hdr = strings.TrimSpace(hdr)
	if len(hdr) < 10 || !strings.EqualFold(hdr[:6], "bytes ") {
		return 0, 0, -1, false, false
	}
	rest := strings.TrimSpace(hdr[6:])
	rangePart, totalPart, found := strings.Cut(rest, "/")
	if !found || rangePart == "" || totalPart == "" {
		return 0, 0, -1, false, false
	}
	fPart, lPart, foundDash := strings.Cut(rangePart, "-")
	if !foundDash || fPart == "" || lPart == "" {
		return 0, 0, -1, false, false
	}
	f, err1 := strconv.ParseInt(strings.TrimSpace(fPart), 10, 64)
	l, err2 := strconv.ParseInt(strings.TrimSpace(lPart), 10, 64)
	if err1 != nil || err2 != nil || f < 0 || l < f {
		return 0, 0, -1, false, false
	}
	totalPart = strings.TrimSpace(totalPart)
	if totalPart == "*" {
		return f, l, -1, false, true
	}
	t, err3 := strconv.ParseInt(totalPart, 10, 64)
	if err3 != nil || t <= l {
		return 0, 0, -1, false, false
	}
	return f, l, t, true, true
}

func isPadURLPath(p string) bool {
	return strings.Contains(p, "/.pad/")
}

func hasConditionalRangeHeaders(h http.Header) bool {
	return h.Get("If-Range") != "" ||
		h.Get("If-Match") != "" ||
		h.Get("If-None-Match") != "" ||
		h.Get("If-Modified-Since") != "" ||
		h.Get("If-Unmodified-Since") != ""
}

func hasRequestBody(req *http.Request) bool {
	return req.Body != nil && req.Body != http.NoBody
}

func buildPartialSliceResponse(req *http.Request, sliceBytes []byte, start, end, total int64) *http.Response {
	hdr := make(http.Header)
	if total > 0 {
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
	} else {
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/*", start, end))
	}
	hdr.Set("Content-Length", strconv.FormatInt(int64(len(sliceBytes)), 10))
	hdr.Set("Content-Type", "application/octet-stream")
	return &http.Response{
		StatusCode:    http.StatusPartialContent,
		Status:        "206 Partial Content",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		ContentLength: int64(len(sliceBytes)),
		Body:          io.NopCloser(bytes.NewReader(sliceBytes)),
		Request:       req,
	}
}

func buildStatusOnlyResponse(req *http.Request, statusCode int, status string) *http.Response {
	if status == "" {
		status = fmt.Sprintf("%d %s", statusCode, http.StatusText(statusCode))
	}
	return &http.Response{
		StatusCode:    statusCode,
		Status:        status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        make(http.Header),
		ContentLength: 0,
		Body:          io.NopCloser(bytes.NewReader(nil)),
		Request:       req,
	}
}

// roundTripCoalescedRange serves small HTTP byte-range requests (< windowBytes, e.g. 16 KiB
// chunks from anacrolix/torrent) out of a bounded in-memory 1 MiB aligned read-ahead cache
// with singleflight deduplication (Issue #55). Returns (resp, true, err) when handled, or
// (nil, false, nil) when the caller should fall through to an unbuffered direct fetch.
func (rt safeWebSeedRoundTripper) roundTripCoalescedRange(req *http.Request) (*http.Response, bool, error) {
	rc := rt.rangeCache
	if rc == nil || req.Method != http.MethodGet || req.Response != nil || hasRequestBody(req) {
		return nil, false, nil
	}
	if req.Header.Get("Authorization") != "" || req.Header.Get("Proxy-Authorization") != "" || req.Header.Get("Cookie") != "" {
		return nil, false, nil
	}
	if hasConditionalRangeHeaders(req.Header) || isPadURLPath(req.URL.Path) {
		return nil, false, nil
	}
	// Bypass 1 MiB read-ahead whenever an explicit download rate cap (--max-download-rate /
	// Quiet Hours) is active so unthrottled background fetches never burst past the user's cap.
	if rc.downLimitBps != nil && rc.downLimitBps() > 0 {
		return nil, false, nil
	}
	rangeVals := req.Header.Values("Range")
	if len(rangeVals) != 1 {
		return nil, false, nil
	}
	start, end, ok := parseSingleByteRange(rangeVals[0])
	if !ok {
		return nil, false, nil
	}
	w := rc.windowBytes
	reqLen := end - start + 1
	if w <= 0 || reqLen <= 0 || reqLen >= w {
		return nil, false, nil
	}
	winStart := (start / w) * w
	if winStart > math.MaxInt64-(w-1) {
		return nil, false, nil
	}
	winEnd := winStart + w - 1
	if end > winEnd {
		// Rare small range straddling a window boundary: bypass buffering cleanly.
		return nil, false, nil
	}
	originKey := req.URL.String()
	key := rangeWindowKey{originKey: originKey, winStart: winStart}

	// Atomically check noCoalesce, LRU cache, and singleflight inflight map under one lock
	// so no TOCTOU gap can trigger duplicate 1 MiB fetches for a just-completed window.
	now := rc.now()
	rc.mu.Lock()
	if rc.isNoCoalesceLocked(originKey, now) {
		rc.mu.Unlock()
		return nil, false, nil
	}
	if sliceBytes, total, hit := rc.lookupSliceLocked(key, start, end, now); hit {
		rc.mu.Unlock()
		resp := buildPartialSliceResponse(req, sliceBytes, start, end, total)
		return rt.wrapCountingBody(resp, req.URL), true, nil
	}

	flight := rc.inflight[key]
	if flight == nil {
		fetchCtx, fetchCancel := context.WithTimeout(rc.parentCtx, rc.fetchTimeout)
		flight = &rangeFlight{
			done:    make(chan struct{}),
			cancel:  fetchCancel,
			waiters: 1,
		}
		flightGen := rc.gen
		rc.inflight[key] = flight
		fetchEnd := winEnd
		if known, hasKnown := rc.knownSizes[originKey]; hasKnown && known > 0 && fetchEnd >= known {
			fetchEnd = known - 1
		}
		if fetchEnd < end {
			fetchEnd = end
		}
		reqTemplate := req.Clone(fetchCtx)
		reqTemplate.Cancel = nil // detach Waiter 1's http.Client.Timeout cancel channel from shared flight
		reqTemplate.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", winStart, fetchEnd))
		rc.mu.Unlock()

		go rt.runRangeFlight(key, flightGen, winStart, fetchEnd, w, reqTemplate, flight)
	} else {
		flight.waiters++
		rc.mu.Unlock()
	}

	// Wait for the shared fetch or caller context cancellation.
	select {
	case <-flight.done:
		rc.mu.Lock()
		flight.waiters--
		rc.mu.Unlock()
	case <-req.Context().Done():
		rc.mu.Lock()
		flight.waiters--
		if flight.waiters == 0 {
			if rc.inflight[key] == flight {
				delete(rc.inflight, key)
			}
			flight.cancel()
		}
		rc.mu.Unlock()
		return nil, true, req.Context().Err()
	}

	// If caller's context was already cancelled when flight.done raced in select, abort cleanly
	// without recording servedSpans (which would trigger a false-positive retry eviction later).
	if err := req.Context().Err(); err != nil {
		return nil, true, err
	}
	if flight.fallback {
		return nil, false, nil
	}
	if flight.err != nil {
		return nil, true, flight.err
	}
	if flight.errStatusCode != 0 {
		resp := buildStatusOnlyResponse(req, flight.errStatusCode, flight.errStatus)
		return rt.wrapCountingBody(resp, req.URL), true, nil
	}
	ent := flight.entry
	if ent == nil || start < ent.start || end-ent.start >= int64(len(ent.data)) {
		return nil, false, nil
	}
	relStart := start - ent.start
	relEnd := end - ent.start
	// Verify ent has not already been evicted (e.g. poisoned by another waiter's retry or Clear)
	// and check for overlapping span re-requests under rc.mu before slicing ent.data.
	rc.mu.Lock()
	if ent.evicted {
		rc.mu.Unlock()
		return nil, false, nil
	}
	overlapped, overflowed := ent.recordOrDetectOverlap(relStart, relEnd)
	if overlapped {
		if elem, ok := rc.items[key]; ok && elem.Value.(*rangeWindowEntry) == ent {
			rc.removeElemLocked(elem)
		}
		delete(rc.knownSizes, key.originKey)
		rc.mu.Unlock()
		return nil, false, nil
	}
	if overflowed {
		if elem, ok := rc.items[key]; ok && elem.Value.(*rangeWindowEntry) == ent {
			rc.removeElemLocked(elem)
		}
	}
	rc.mu.Unlock()
	resp := buildPartialSliceResponse(req, ent.data[relStart:relEnd+1], start, end, ent.total)
	return rt.wrapCountingBody(resp, req.URL), true, nil
}

func (rt safeWebSeedRoundTripper) runRangeFlight(
	key rangeWindowKey,
	flightGen uint64,
	winStart, fetchEnd, windowBytes int64,
	widenedReq *http.Request,
	flight *rangeFlight,
) {
	rc := rt.rangeCache
	var entToInsert *rangeWindowEntry
	var knownTotalToRecord int64
	var markNoCoalesceOnFinish bool

	defer func() {
		// Publish cache entry and remove inflight atomically under one mutex so concurrent
		// callers never see a gap between inflight deletion and cache visibility, and never
		// repopulate caches after Clear() or Engine.Close().
		now := rc.now()
		rc.mu.Lock()
		if flightGen == rc.gen && rc.parentCtx.Err() == nil {
			if knownTotalToRecord > 0 {
				rc.recordKnownSizeLocked(key.originKey, knownTotalToRecord)
			}
			if markNoCoalesceOnFinish {
				rc.markNoCoalesceLocked(key.originKey, now)
			}
			if entToInsert != nil {
				rc.insertLocked(entToInsert)
			}
		} else if entToInsert != nil {
			entToInsert.evicted = true
		}
		if rc.inflight[key] == flight {
			delete(rc.inflight, key)
		}
		rc.mu.Unlock()
		flight.cancel()
		close(flight.done)
	}()

	resp, _, err := rt.roundTripResolvedRaw(widenedReq)
	if err != nil {
		// On slow links (e.g. Tor < ~35 KB/s) where a widened 1 MiB fetch hits fetchTimeout
		// while the engine is still alive, fall back to the caller's exact range instead of
		// propagating a timeout that convicts the WebSeed in a 60s penalty loop.
		if errors.Is(err, context.DeadlineExceeded) && rc.parentCtx.Err() == nil {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		flight.err = err
		return
	}
	if resp == nil {
		flight.fallback = true
		return
	}
	// Never drain rejected oversized/stalled bodies in defer (would tarpit close(flight.done)).
	drainSmall := false
	defer func() {
		closeWebSeedResponseBody(resp, drainSmall)
	}()

	if resp.Uncompressed {
		markNoCoalesceOnFinish = true
		flight.fallback = true
		return
	}
	if ce := strings.TrimSpace(resp.Header.Get("Content-Encoding")); ce != "" && !strings.EqualFold(ce, "identity") {
		markNoCoalesceOnFinish = true
		flight.fallback = true
		return
	}

	switch resp.StatusCode {
	case http.StatusPartialContent:
		first, last, total, hasTotal, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok || first != winStart {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		expectedLen := last - first + 1
		if expectedLen <= 0 || expectedLen > windowBytes {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		// Exact-size allocation avoids io.ReadAll's 2x growth overhead; read 1 extra byte
		// to verify upstream did not send trailing bytes past Content-Range.
		data := make([]byte, expectedLen)
		if _, rerr := io.ReadFull(resp.Body, data); rerr != nil {
			if rc.parentCtx.Err() != nil {
				flight.err = rerr
				return
			}
			if errors.Is(rerr, context.DeadlineExceeded) {
				markNoCoalesceOnFinish = true
			}
			flight.fallback = true
			return
		}
		var extra [1]byte
		if n, _ := resp.Body.Read(extra[:]); n > 0 {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		// If upstream capped the 206 below fetchEnd before EOF, stop widening future requests
		// on this URL so offsets past `last` don't re-fetch [winStart, last] repeatedly.
		if last < fetchEnd && (!hasTotal || last+1 < total) {
			markNoCoalesceOnFinish = true
		}
		ent := &rangeWindowEntry{
			key:         key,
			start:       first,
			data:        data,
			total:       -1,
			expiresAt:   rc.now().Add(rc.ttl),
			servedSpans: make([]byteSpan, 0, 8),
		}
		if hasTotal {
			ent.total = total
			knownTotalToRecord = total
		}
		entToInsert = ent
		flight.entry = ent

	case http.StatusOK:
		// Small file served in full on bytes=0-...; reject oversized Content-Length up front
		// before draining the body, and verify non-truncated read against Content-Length.
		if winStart != 0 || resp.ContentLength > windowBytes {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, windowBytes+1))
		if rerr != nil {
			if rc.parentCtx.Err() != nil {
				flight.err = rerr
				return
			}
			if errors.Is(rerr, context.DeadlineExceeded) {
				markNoCoalesceOnFinish = true
			}
			flight.fallback = true
			return
		}
		if int64(len(data)) == 0 || int64(len(data)) > windowBytes {
			markNoCoalesceOnFinish = true
			flight.fallback = true
			return
		}
		if resp.ContentLength >= 0 && int64(len(data)) != resp.ContentLength {
			flight.fallback = true
			return
		}
		total := int64(len(data))
		ent := &rangeWindowEntry{
			key:         key,
			start:       0,
			data:        data,
			total:       total,
			expiresAt:   rc.now().Add(rc.ttl),
			servedSpans: make([]byteSpan, 0, 8),
		}
		knownTotalToRecord = total
		entToInsert = ent
		flight.entry = ent

	case http.StatusBadRequest, http.StatusForbidden, http.StatusRequestedRangeNotSatisfiable:
		// A strict server/WAF rejecting widened ranges with 400/403/416 falls back cleanly
		// to the caller's exact original Range without disabling the WebSeed prematurely.
		drainSmall = true
		markNoCoalesceOnFinish = true
		flight.fallback = true

	default:
		drainSmall = true
		flight.errStatusCode = resp.StatusCode
		flight.errStatus = resp.Status
	}
}
