package mirror

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func makeResp(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}
}

func TestBuildCandidateListDefaultVsCustom(t *testing.T) {
	t.Setenv("OPENFACE_MIRRORS", "")

	// Default primary automatically appends all built-in clearnet HTTPS failover mirrors (excluding Tor .onion).
	def := BuildCandidateList("https://openface.co/", nil)
	wantClearnet := 0
	hasTorMirror := false
	for _, m := range DefaultMirrors {
		if m.Network == "tor" {
			hasTorMirror = true
		} else {
			wantClearnet++
		}
	}
	if !hasTorMirror {
		t.Fatalf("expected a built-in Tor .onion mirror in DefaultMirrors")
	}
	if len(def) != wantClearnet {
		t.Fatalf("expected %d default clearnet candidates, got %d (%v)", wantClearnet, len(def), def)
	}
	if def[0] != "https://openface.co" {
		t.Fatalf("expected primary first, got %q", def[0])
	}
	if all := ListMirrors(""); len(all) != len(DefaultMirrors) {
		t.Fatalf("expected ListMirrors to expose all %d mirrors including Tor, got %d", len(DefaultMirrors), len(all))
	}

	// Custom localhost/private mirror must NOT silently append public openface.co mirrors.
	custom := BuildCandidateList("http://127.0.0.1:8080", nil)
	if len(custom) != 1 || custom[0] != "http://127.0.0.1:8080" {
		t.Fatalf("expected strictly custom primary, got %v", custom)
	}

	// Explicit extra mirrors are appended & deduplicated.
	withExtra := BuildCandidateList("http://127.0.0.1:8080", []string{"https://mirror-a.example,http://127.0.0.1:8080/"})
	if len(withExtra) != 2 || withExtra[1] != "https://mirror-a.example" {
		t.Fatalf("unexpected extra list: %v", withExtra)
	}
}

func TestGetWithFailover(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Host {
			case "down.example":
				return nil, errors.New("connection refused")
			case "bad.example":
				return makeResp(http.StatusBadGateway, "upstream down"), nil
			case "good.example":
				return makeResp(http.StatusOK, "mirror-ok"), nil
			default:
				return makeResp(http.StatusNotFound, "missing"), nil
			}
		}),
	}

	resp, winner, err := GetWithFailover(context.Background(), client,
		[]string{"https://down.example", "https://bad.example", "https://good.example"},
		"/api/v1/stats")
	if err != nil {
		t.Fatalf("GetWithFailover failed: %v", err)
	}
	defer resp.Body.Close()
	if winner != "https://good.example" {
		t.Fatalf("expected winner https://good.example, got %s", winner)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "mirror-ok" {
		t.Fatalf("unexpected body %q", string(body))
	}
}

func TestGetWithFailoverDoesNotMask404(t *testing.T) {
	fallbackCalled := false
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "backup.example" {
				fallbackCalled = true
				return makeResp(http.StatusOK, "should-not-hit"), nil
			}
			return makeResp(http.StatusNotFound, "not found"), nil
		}),
	}

	resp, winner, err := GetWithFailover(context.Background(), client,
		[]string{"https://primary.example", "https://backup.example"},
		"/api/v1/repos/model/missing/repo")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || winner != "https://primary.example" || fallbackCalled {
		t.Fatalf("expected direct 404 from primary without hitting fallback (status=%d winner=%s fallbackCalled=%v)", resp.StatusCode, winner, fallbackCalled)
	}
}

func TestPostJSONWithFailover(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "primary.example" {
				return makeResp(http.StatusServiceUnavailable, "busy"), nil
			}
			body, _ := io.ReadAll(r.Body)
			if string(body) != `{"ok":true}` {
				t.Fatalf("expected preserved JSON body on failover, got %q", string(body))
			}
			return makeResp(http.StatusOK, "accepted"), nil
		}),
	}

	resp, winner, err := PostJSONWithFailover(context.Background(), client,
		[]string{"https://primary.example", "https://mirror.example"},
		"/api/v1/swarm/heartbeat",
		[]byte(`{"ok":true}`))
	if err != nil {
		t.Fatalf("PostJSONWithFailover failed: %v", err)
	}
	defer resp.Body.Close()
	if winner != "https://mirror.example" || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected mirror winner 200, got %s %d", winner, resp.StatusCode)
	}
}
