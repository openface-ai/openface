package hfclient

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	prefetchChunkSize = 8 * 1024 * 1024 // 8 MiB per parallel range slot (halves HTTP request count)
	prefetchWorkers   = 8               // 8 * 8 MiB = 64 MiB bounded RAM
	prefetchThreshold = 8 * 1024 * 1024 // Use parallel prefetch for files >= 8 MiB
)

type chunkSlot struct {
	data []byte
	err  error
	done chan struct{}
}

// parallelRangeReader streams a remote HTTP file sequentially while prefetching
// upcoming byte ranges across N concurrent HTTP Range requests in bounded RAM (zero disk).
// It resolves HTTP 302 CDN redirects (e.g. Hugging Face -> Xet/LFS presigned CDN) once per file
// so multi-GB shards never hammer the origin resolve endpoint or trip 429 rate limits.
type parallelRangeReader struct {
	ctx        context.Context
	cancel     context.CancelFunc
	client     *http.Client
	origURL    string
	origHost   string
	token      string
	totalSize  int64
	chunkSize  int64
	numChunks  int
	nextChunk  int
	curBuf     []byte
	curOffset  int
	bytesRead  int64
	startedAt  time.Time
	lastReport time.Time
	onProgress func(done, total int64, bytesPerSec float64)

	resolveMu   sync.Mutex
	resolvedURL string
	resolvedAt  time.Time

	mu        sync.Mutex
	slots     map[int]*chunkSlot
	dispatchQ chan int
	wg        sync.WaitGroup
}

func newParallelRangeReader(
	ctx context.Context,
	client *http.Client,
	fileURL string,
	token string,
	totalSize int64,
	workers int,
	chunkSize int64,
	onProgress func(done, total int64, bytesPerSec float64),
) *parallelRangeReader {
	if workers <= 0 {
		workers = prefetchWorkers
	}
	if chunkSize <= 0 {
		chunkSize = prefetchChunkSize
	}
	numChunks := int((totalSize + chunkSize - 1) / chunkSize)
	if workers > numChunks {
		workers = numChunks
	}

	origHost := ""
	if u, err := url.Parse(fileURL); err == nil {
		origHost = strings.ToLower(u.Host)
	}

	cctx, cancel := context.WithCancel(ctx)
	r := &parallelRangeReader{
		ctx:        cctx,
		cancel:     cancel,
		client:     client,
		origURL:    fileURL,
		origHost:   origHost,
		token:      token,
		totalSize:  totalSize,
		chunkSize:  chunkSize,
		numChunks:  numChunks,
		startedAt:  time.Now(),
		lastReport: time.Now(),
		onProgress: onProgress,
		slots:      make(map[int]*chunkSlot),
		dispatchQ:  make(chan int, workers*2),
	}

	// Resolve presigned CDN URL once upfront (best effort; falls back to origURL).
	if resolved, err := r.resolveDirectURL(cctx); err == nil && resolved != "" {
		r.resolvedURL = resolved
		r.resolvedAt = time.Now()
	} else {
		r.resolvedURL = fileURL
		r.resolvedAt = time.Now()
	}

	for w := 0; w < workers; w++ {
		r.wg.Add(1)
		go r.workerLoop()
	}

	// Prime the bounded prefetch window [0 .. workers-1]
	r.scheduleAhead(0, workers)
	return r
}

func isLocalOrPrivateHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()
	}
	return false
}

func canAttachOrigToken(u *url.URL, origHost string) bool {
	if u == nil || strings.ToLower(u.Host) != origHost {
		return false
	}
	if strings.EqualFold(u.Scheme, "https") {
		return true
	}
	// Never transmit tokens over cleartext HTTP to non-loopback hosts.
	if ip := net.ParseIP(u.Hostname()); ip != nil && ip.IsLoopback() {
		return true
	}
	return strings.EqualFold(u.Hostname(), "localhost")
}

// resolveDirectURL follows up to 5 HTTP redirects using a 1-byte GET Range probe so
// presigned GET CDN URLs (e.g. Xet/LFS S3/CloudFront) are discovered once per file.
func (r *parallelRangeReader) resolveDirectURL(ctx context.Context) (string, error) {
	noRedirectClient := &http.Client{
		Transport: r.client.Transport,
		Timeout:   30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	origParsed, _ := url.Parse(r.origURL)
	origHTTPS := origParsed != nil && strings.EqualFold(origParsed.Scheme, "https")
	origLocal := origParsed != nil && isLocalOrPrivateHost(origParsed.Hostname())

	cur := r.origURL
	for hop := 0; hop < 5; hop++ {
		var resp *http.Response
		var err error
		for attempt := 0; attempt < 5; attempt++ {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, cur, nil)
			if reqErr != nil {
				return "", reqErr
			}
			req.Header.Set("Range", "bytes=0-0")
			req.Header.Set("User-Agent", "openface-indexer/1.0 (+https://openface.co)")
			if r.token != "" && canAttachOrigToken(req.URL, r.origHost) {
				req.Header.Set("Authorization", "Bearer "+r.token)
			}
			resp, err = noRedirectClient.Do(req)
			if err != nil {
				if err := sleepWithContext(ctx, backoffDelay(attempt, "")); err != nil {
					return "", err
				}
				continue
			}
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				ra := resp.Header.Get("Retry-After")
				resp.Body.Close()
				if err := sleepWithContext(ctx, backoffDelay(attempt, ra)); err != nil {
					return "", err
				}
				resp = nil
				continue
			}
			break
		}
		if err != nil || resp == nil {
			return "", fmt.Errorf("resolve direct URL failed: %v", err)
		}

		loc := resp.Header.Get("Location")
		status := resp.StatusCode
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		if status == http.StatusMovedPermanently || status == http.StatusFound ||
			status == http.StatusSeeOther || status == http.StatusTemporaryRedirect ||
			status == http.StatusPermanentRedirect {
			if loc == "" {
				return cur, nil
			}
			base, err := url.Parse(cur)
			if err != nil {
				return cur, nil
			}
			nextURL, err := base.Parse(loc)
			if err != nil {
				return cur, nil
			}
			if !strings.EqualFold(nextURL.Scheme, "https") && !strings.EqualFold(nextURL.Scheme, "http") {
				return "", fmt.Errorf("disallowed redirect scheme %q", nextURL.Scheme)
			}
			if origHTTPS && !strings.EqualFold(nextURL.Scheme, "https") {
				return "", fmt.Errorf("blocked HTTPS-to-HTTP redirect downgrade to %s", nextURL.Host)
			}
			if !origLocal && isLocalOrPrivateHost(nextURL.Hostname()) {
				return "", fmt.Errorf("blocked redirect to local/private host %q", nextURL.Hostname())
			}
			cur = nextURL.String()
			continue
		}
		if status == http.StatusPartialContent || status == http.StatusOK {
			return cur, nil
		}
		return "", fmt.Errorf("probe HTTP %d for %s", status, cur)
	}
	return cur, nil
}

func (r *parallelRangeReader) currentURL() (string, time.Time) {
	r.resolveMu.Lock()
	defer r.resolveMu.Unlock()
	return r.resolvedURL, r.resolvedAt
}

func (r *parallelRangeReader) refreshURL(failedAt time.Time) string {
	r.resolveMu.Lock()
	defer r.resolveMu.Unlock()
	// If another goroutine already refreshed after failedAt, reuse the fresh URL.
	if r.resolvedAt.After(failedAt) {
		return r.resolvedURL
	}
	if fresh, err := r.resolveDirectURL(r.ctx); err == nil && fresh != "" {
		r.resolvedURL = fresh
		r.resolvedAt = time.Now()
		return r.resolvedURL
	}
	r.resolvedURL = r.origURL
	r.resolvedAt = time.Now()
	return r.resolvedURL
}

func (r *parallelRangeReader) scheduleAhead(fromIdx, count int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := fromIdx; i < fromIdx+count && i < r.numChunks; i++ {
		if _, exists := r.slots[i]; !exists {
			r.slots[i] = &chunkSlot{done: make(chan struct{})}
			select {
			case r.dispatchQ <- i:
			case <-r.ctx.Done():
				return
			}
		}
	}
}

func (r *parallelRangeReader) workerLoop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case idx, ok := <-r.dispatchQ:
			if !ok {
				return
			}
			start := int64(idx) * r.chunkSize
			end := start + r.chunkSize - 1
			if end >= r.totalSize {
				end = r.totalSize - 1
			}
			data, err := r.fetchRange(start, end)
			r.mu.Lock()
			slot := r.slots[idx]
			r.mu.Unlock()
			if slot != nil {
				slot.data = data
				slot.err = err
				close(slot.done)
			}
		}
	}
}

func (r *parallelRangeReader) fetchRange(start, end int64) ([]byte, error) {
	want := int(end - start + 1)
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		if r.ctx.Err() != nil {
			return nil, r.ctx.Err()
		}
		targetURL, resolvedAt := r.currentURL()
		req, err := http.NewRequestWithContext(r.ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		req.Header.Set("User-Agent", "openface-indexer/1.0 (+https://openface.co)")
		if r.token != "" && canAttachOrigToken(req.URL, r.origHost) {
			req.Header.Set("Authorization", "Bearer "+r.token)
		}
		resp, err := r.client.Do(req)
		if err != nil {
			lastErr = err
			if sErr := sleepWithContext(r.ctx, backoffDelay(attempt, "")); sErr != nil {
				return nil, sErr
			}
			continue
		}
		// Presigned CDN URL expired mid-stream -> re-resolve once and retry immediately!
		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && targetURL != r.origURL {
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d for range %d-%d", resp.StatusCode, start, end)
			r.refreshURL(resolvedAt)
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			ra := resp.Header.Get("Retry-After")
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d for range %d-%d", resp.StatusCode, start, end)
			if sErr := sleepWithContext(r.ctx, backoffDelay(attempt, ra)); sErr != nil {
				return nil, sErr
			}
			continue
		}
		if resp.StatusCode != http.StatusPartialContent && !(start == 0 && resp.StatusCode == http.StatusOK) {
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d for range %d-%d", resp.StatusCode, start, end)
			if sErr := sleepWithContext(r.ctx, backoffDelay(attempt, "")); sErr != nil {
				return nil, sErr
			}
			continue
		}
		buf := make([]byte, want)
		_, readErr := io.ReadFull(resp.Body, buf)
		resp.Body.Close()
		if readErr == nil {
			return buf, nil
		}
		lastErr = readErr
		if sErr := sleepWithContext(r.ctx, backoffDelay(attempt, "")); sErr != nil {
			return nil, sErr
		}
	}
	return nil, lastErr
}

func (r *parallelRangeReader) Read(p []byte) (int, error) {
	for r.curOffset >= len(r.curBuf) {
		if r.nextChunk >= r.numChunks {
			return 0, io.EOF
		}
		idx := r.nextChunk
		r.mu.Lock()
		slot := r.slots[idx]
		r.mu.Unlock()
		if slot == nil {
			r.scheduleAhead(idx, prefetchWorkers)
			r.mu.Lock()
			slot = r.slots[idx]
			r.mu.Unlock()
		}
		select {
		case <-slot.done:
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		}
		// Free slot from map immediately to keep RAM strictly bounded!
		r.mu.Lock()
		delete(r.slots, idx)
		r.mu.Unlock()
		if slot.err != nil {
			return 0, slot.err
		}
		r.curBuf = slot.data
		r.curOffset = 0
		r.nextChunk++
		// Enqueue next chunk at the far edge of the sliding window.
		r.scheduleAhead(r.nextChunk, prefetchWorkers)
	}

	n := copy(p, r.curBuf[r.curOffset:])
	r.curOffset += n
	r.bytesRead += int64(n)
	if r.onProgress != nil && (time.Since(r.lastReport) >= time.Second || r.bytesRead >= r.totalSize) {
		r.lastReport = time.Now()
		elapsed := time.Since(r.startedAt).Seconds()
		bps := float64(r.bytesRead)
		if elapsed > 0 {
			bps = float64(r.bytesRead) / elapsed
		}
		r.onProgress(r.bytesRead, r.totalSize, bps)
	}
	return n, nil
}

func (r *parallelRangeReader) Close() error {
	r.cancel()
	close(r.dispatchQ)
	r.wg.Wait()
	return nil
}

func backoffDelay(attempt int, retryAfter string) time.Duration {
	if s := strings.TrimSpace(retryAfter); s != "" {
		if secs, err := strconv.Atoi(s); err == nil && secs > 0 {
			if secs > 60 {
				secs = 60
			}
			return time.Duration(secs) * time.Second
		}
	}
	d := time.Second << uint(attempt+1) // 2s, 4s, 8s, 16s, 32s
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return d
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
