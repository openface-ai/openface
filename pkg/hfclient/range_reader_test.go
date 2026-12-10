package hfclient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestParallelRangeReaderExactOrderAndZeroRaces(t *testing.T) {
	payload := make([]byte, 3*1024*1024+12345)
	for i := range payload {
		payload[i] = byte((i*41 + 7) & 0xff)
	}

	client := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
			parts := strings.Split(rng, "-")
			start, _ := strconv.Atoi(parts[0])
			end, _ := strconv.Atoi(parts[1])
			slice := payload[start : end+1]
			rec.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			rec.WriteHeader(http.StatusPartialContent)
			_, _ = rec.Write(slice)
			return rec.Result(), nil
		}),
	}

	rr := newParallelRangeReader(context.Background(), client, "https://hf.example/model.safetensors", "", int64(len(payload)), 8, 256*1024, nil)
	got, err := io.ReadAll(rr)
	closeErr := rr.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read/close error: read=%v close=%v", err, closeErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("parallel range reader output mismatch (len got=%d want=%d)", len(got), len(payload))
	}
}
