package hfclient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestParallelRangeReaderResolvesCDNOnceAndHandlesExpiry(t *testing.T) {
	payload := make([]byte, 512*1024) // 512 KiB
	for i := range payload {
		payload[i] = byte((i*31 + 7) % 251)
	}

	var originHits atomic.Int32
	var cdnHits atomic.Int32
	var expiredOnce atomic.Bool

	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case "huggingface.co":
			n := originHits.Add(1)
			// Auth header MUST be sent to origin host.
			if req.Header.Get("Authorization") != "Bearer secret-token" {
				t.Errorf("expected Authorization header on origin host, got %q", req.Header.Get("Authorization"))
			}
			resp := &http.Response{
				StatusCode: http.StatusFound,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}
			resp.Header.Set("Location", fmt.Sprintf("https://cas-bridge.xethub.hf.co/object/abc?sig=v%d", n))
			return resp, nil

		case "cas-bridge.xethub.hf.co":
			// Auth header MUST NOT be leaked to presigned CDN host!
			if req.Header.Get("Authorization") != "" {
				t.Errorf("unexpected Authorization header leaked to CDN host: %q", req.Header.Get("Authorization"))
			}
			hits := cdnHits.Add(1)
			// Simulate one presigned URL expiration mid-stream on v1!
			if req.URL.Query().Get("sig") == "v1" && hits == 4 && expiredOnce.CompareAndSwap(false, true) {
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("expired")),
					Request:    req,
				}, nil
			}
			rng := strings.TrimPrefix(req.Header.Get("Range"), "bytes=")
			parts := strings.SplitN(rng, "-", 2)
			start, _ := strconv.Atoi(parts[0])
			end, _ := strconv.Atoi(parts[1])
			slice := payload[start : end+1]
			return &http.Response{
				StatusCode: http.StatusPartialContent,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader(slice)),
				Request:    req,
			}, nil
		default:
			t.Fatalf("unexpected host %s", req.URL.Host)
			return nil, nil
		}
	})

	client := &http.Client{Transport: transport}
	r := newParallelRangeReader(
		context.Background(),
		client,
		"https://huggingface.co/org/repo/resolve/main/model.safetensors",
		"secret-token",
		int64(len(payload)),
		4,
		32*1024, // 16 chunks of 32 KiB
		nil,
	)
	defer r.Close()

	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("streamed bytes mismatch: got %d bytes want %d", len(got), len(payload))
	}
	// Expect exactly 2 origin hits: 1 initial resolve + 1 re-resolve after simulated 403 expiry
	// (NOT 16 hits for 16 chunks!).
	if oh := originHits.Load(); oh != 2 {
		t.Fatalf("expected 2 origin redirect hits (initial + 1 refresh), got %d", oh)
	}
	if ch := cdnHits.Load(); ch < 16 {
		t.Fatalf("expected >=16 CDN range fetches, got %d", ch)
	}
}
