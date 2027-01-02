package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWorkerPublishArchiveRetries5xAndFailsFastOn4xx(t *testing.T) {
	res := &hfclient.IndexResult{
		Manifest: &manifest.Manifest{
			RepoID:     "org/demo",
			RepoType:   "model",
			Revision:   "rev1",
			InfoHashV2: strings.Repeat("a", 64),
		},
		Pack: &torrentpack.PackResult{
			InfoHashV2:   strings.Repeat("a", 64),
			TorrentBytes: []byte("dummy"),
		},
	}

	// 1. 2 network errors + 3 HTTP 503s -> succeeds on 6th attempt (5th retry)!
	var attempts atomic.Int32
	w := New(Config{
		CatalogAPI:   "https://api.openface.test",
		WorkerID:     "worker-retry",
		PublishToken: "tok",
	})
	w.publishBackoffs = []time.Duration{
		time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond,
	}
	w.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n := attempts.Add(1)
			if n <= 2 {
				return nil, errors.New("connection refused (API restarting)")
			}
			if n <= 5 {
				rec := httptest.NewRecorder()
				rec.WriteHeader(http.StatusServiceUnavailable)
				_, _ = rec.WriteString("restarting")
				return rec.Result(), nil
			}
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusCreated)
			_, _ = rec.WriteString(`{"status":"ok"}`)
			return rec.Result(), nil
		}),
	}
	if err := w.publishArchive(context.Background(), res); err != nil {
		t.Fatalf("expected publishArchive to succeed after 5 retries, got err=%v", err)
	}
	if got := attempts.Load(); got != 6 {
		t.Fatalf("expected exactly 6 attempts (1 initial + 5 retries), got %d", got)
	}

	// 2. Permanent 403 error fails fast on attempt 1 without retrying.
	attempts.Store(0)
	w.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts.Add(1)
			rec := httptest.NewRecorder()
			rec.WriteHeader(http.StatusForbidden)
			_, _ = rec.WriteString("invalid token")
			return rec.Result(), nil
		}),
	}
	if err := w.publishArchive(context.Background(), res); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 error, got %v", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected fail-fast 1 attempt on 403, got %d", got)
	}
}

func TestWorkerRunOnceReportsStatusWithDetachedContextOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	var mu sync.Mutex
	var completedStatus string
	var completedErr string
	var completedCtxAlive bool

	w := New(Config{
		CatalogAPI: "https://api.openface.test",
		WorkerID:   "worker-shutdown",
	})
	w.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			switch r.URL.Path {
			case "/api/v1/archive/jobs/claim":
				_ = json.NewEncoder(rec).Encode(catalog.ArchiveJob{
					ID:       "job-1234",
					RepoID:   "org/shutdown-test",
					RepoType: "model",
					Revision: "main",
					Status:   "indexing",
				})
			case "/api/v1/archive/jobs/job-1234/complete":
				var body struct {
					Status string `json:"status"`
					Error  string `json:"error"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				completedStatus = body.Status
				completedErr = body.Error
				completedCtxAlive = r.Context().Err() == nil
				mu.Unlock()
				rec.WriteHeader(http.StatusOK)
				_, _ = rec.WriteString(`{"status":"failed"}`)
			default:
				rec.WriteHeader(http.StatusNotFound)
			}
			return rec.Result(), nil
		}),
	}
	// Trigger SIGTERM-like context cancellation during HF metadata fetch.
	w.hf = &hfclient.Client{
		BaseURL: "https://hf.test",
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				cancel()
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("")),
				}, context.Canceled
			}),
		},
	}

	processed, err := w.RunOnce(ctx)
	if !processed || err == nil {
		t.Fatalf("expected processed=true and error on canceled indexing, got processed=%v err=%v", processed, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if completedStatus != "failed" || !completedCtxAlive {
		t.Fatalf("expected detached reportJobStatus with status=failed and live ctx, got status=%q err=%q ctxAlive=%v",
			completedStatus, completedErr, completedCtxAlive)
	}
}

func TestWorkerDefaultsToPackingV1_1AndForwardsOverride(t *testing.T) {
	wDefault := New(Config{CatalogAPI: "https://api.openface.test"})
	if wDefault.cfg.PackingVersion != torrentpack.PackProfileV1_1 {
		t.Fatalf("expected worker default PackingVersion=%q, got %q", torrentpack.PackProfileV1_1, wDefault.cfg.PackingVersion)
	}
	wLegacy := New(Config{CatalogAPI: "https://api.openface.test", PackingVersion: "v1.0"})
	if wLegacy.cfg.PackingVersion != torrentpack.PackProfileV1 {
		t.Fatalf("expected worker normalized legacy PackingVersion=%q, got %q", torrentpack.PackProfileV1, wLegacy.cfg.PackingVersion)
	}
	wV12 := New(Config{CatalogAPI: "https://api.openface.test", PackingVersion: "v1.2"})
	if wV12.cfg.PackingVersion != torrentpack.PackProfileV1_2 {
		t.Fatalf("expected worker normalized opt-in PackingVersion=%q, got %q", torrentpack.PackProfileV1_2, wV12.cfg.PackingVersion)
	}
}

func TestWorkerBlocksRedirectsNoTokenLeakAndValidatesPackingVersionAndJobID(t *testing.T) {
	// 1. Redirects (307 cross-origin and 308 HTTPS->HTTP downgrade) MUST be blocked before
	//    forwarding Authorization: Bearer <PublishToken>, and publishArchive fails fast in 1 attempt!
	for _, tc := range []struct {
		name     string
		status   int
		location string
	}{
		{"cross_origin_307", http.StatusTemporaryRedirect, "https://evil.example/steal"},
		{"downgrade_308", http.StatusPermanentRedirect, "http://api.openface.test/steal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var leaked atomic.Bool
			var originHits atomic.Int32
			w := New(Config{
				CatalogAPI:   "https://api.openface.test",
				WorkerID:     "worker-sec",
				PublishToken: "super-secret-publish-token",
			})
			w.publishBackoffs = []time.Duration{time.Millisecond, time.Millisecond}
			w.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "evil.example" || r.URL.Scheme == "http" {
					if r.Header.Get("Authorization") != "" {
						leaked.Store(true)
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("stolen")), Request: r}, nil
				}
				originHits.Add(1)
				hdr := make(http.Header)
				hdr.Set("Location", tc.location)
				return &http.Response{
					StatusCode: tc.status,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    r,
				}, nil
			})

			if _, err := w.claimJob(context.Background()); !errors.Is(err, errWorkerRedirectBlocked) {
				t.Fatalf("SECURITY: claimJob(%s) expected errWorkerRedirectBlocked, got %v", tc.name, err)
			}
			originHits.Store(0)
			res := &hfclient.IndexResult{
				Manifest: &manifest.Manifest{RepoID: "org/demo", RepoType: "model", Revision: "rev1", InfoHashV2: strings.Repeat("a", 64)},
				Pack:     &torrentpack.PackResult{InfoHashV2: strings.Repeat("a", 64), TorrentBytes: []byte("dummy")},
			}
			if err := w.publishArchive(context.Background(), res); !errors.Is(err, errWorkerRedirectBlocked) {
				t.Fatalf("SECURITY: publishArchive(%s) expected errWorkerRedirectBlocked, got %v", tc.name, err)
			}
			if got := originHits.Load(); got != 1 {
				t.Fatalf("expected publishArchive(%s) to fail fast in 1 attempt, got %d", tc.name, got)
			}
			if err := w.reportJobStatus(context.Background(), "job-1", "completed", ""); !errors.Is(err, errWorkerRedirectBlocked) {
				t.Fatalf("SECURITY: reportJobStatus(%s) expected errWorkerRedirectBlocked, got %v", tc.name, err)
			}
			if leaked.Load() {
				t.Fatalf("SECURITY: PublishToken leaked across %s redirect!", tc.name)
			}
		})
	}

	// 2. Invalid PackingVersion MUST fail fast in RunOnce BEFORE claiming any queue job!
	var claimHits atomic.Int32
	wBadPack := New(Config{
		CatalogAPI:     "https://api.openface.test",
		PackingVersion: "9.9",
	})
	wBadPack.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		claimHits.Add(1)
		return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	})
	processed, err := wBadPack.RunOnce(context.Background())
	if processed || err == nil {
		t.Fatalf("expected invalid PackingVersion to fail fast in RunOnce, got processed=%v err=%v", processed, err)
	}
	if claimHits.Load() != 0 {
		t.Fatalf("SECURITY: RunOnce claimed %d job(s) despite invalid PackingVersion", claimHits.Load())
	}

	// 3. reportJobStatus rejects path-traversal/invalid jobIDs and escapes valid jobIDs safely.
	var lastEscapedPath string
	wID := New(Config{CatalogAPI: "https://api.openface.test", WorkerID: "worker-id"})
	wID.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		lastEscapedPath = r.URL.EscapedPath()
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok")), Request: r}, nil
	})
	for _, badID := range []string{"", "   ", ".", " . ", "../admin", "a/b", `a\b`, "job?x=1", "job#frag", "job\nline", "job-1\n"} {
		if err := wID.reportJobStatus(context.Background(), badID, "failed", "err"); err == nil {
			t.Errorf("SECURITY: reportJobStatus accepted invalid jobID %q", badID)
		}
	}
	if err := wID.reportJobStatus(context.Background(), "job 123%45", "completed", ""); err != nil {
		t.Fatalf("reportJobStatus failed for valid escapable jobID: %v", err)
	}
	if lastEscapedPath != "/api/v1/archive/jobs/job%20123%2545/complete" {
		t.Fatalf("expected path-escaped jobID, got %q", lastEscapedPath)
	}
}

func TestWorkerClaimJobRejectsInvalidJobIDBeforeIndexing(t *testing.T) {
	for _, badID := range []string{"", ".", " . ", "..", "../escape", "a/b", "job\nFAKE LOG", "job-ok\r\n"} {
		t.Run("bad_id_"+strings.ReplaceAll(badID, "\n", "_"), func(t *testing.T) {
			var hfHits atomic.Int32
			var completeHits atomic.Int32
			w := New(Config{
				CatalogAPI: "https://api.openface.test",
				WorkerID:   "worker-claim-sec",
			})
			w.httpClient.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				switch r.URL.Path {
				case "/api/v1/archive/jobs/claim":
					_ = json.NewEncoder(rec).Encode(catalog.ArchiveJob{
						ID:       badID,
						RepoID:   "org/demo",
						RepoType: "model",
						Revision: "main",
						Status:   "indexing",
					})
				default:
					completeHits.Add(1)
					rec.WriteHeader(http.StatusOK)
				}
				return rec.Result(), nil
			})
			w.hf = &hfclient.Client{
				BaseURL: "https://hf.test",
				HTTPClient: &http.Client{
					Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						hfHits.Add(1)
						return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
					}),
				},
			}

			if _, err := w.claimJob(context.Background()); err == nil {
				t.Fatalf("SECURITY: claimJob accepted invalid job.ID %q", badID)
			}
			processed, err := w.RunOnce(context.Background())
			if processed || err == nil {
				t.Fatalf("SECURITY: RunOnce accepted invalid claimed job.ID %q (processed=%v err=%v)", badID, processed, err)
			}
			if hfHits.Load() != 0 {
				t.Fatalf("SECURITY: invalid claimed job.ID %q triggered %d HF API request(s)", badID, hfHits.Load())
			}
			if completeHits.Load() != 0 {
				t.Fatalf("SECURITY: invalid claimed job.ID %q triggered %d completion request(s)", badID, completeHits.Load())
			}
		})
	}
}
