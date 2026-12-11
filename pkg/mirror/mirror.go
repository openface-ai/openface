// Package mirror provides OpenFace's decentralized HTTPS mirror registry
// and automatic client failover so pulls, seeders, and mirror syncs continue
// working seamlessly even if openface.co is temporarily unavailable or blocked.
package mirror

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

// PrimaryURL is the canonical primary OpenFace gateway.
const PrimaryURL = "https://openface.co"

// Mirror describes a public OpenFace catalog gateway / read-only mirror.
type Mirror struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Region  string `json:"region"`
	Network string `json:"network,omitempty"` // "https" (default) or "tor" (.onion v3)
	URL     string `json:"url"`
	Primary bool   `json:"primary,omitempty"`
}

// DefaultTorOnionURL is the built-in zero-DNS EU Tor v3 hidden service mirror.
const DefaultTorOnionURL = "http://khhesi4kbuidv7rxsrvxhzfltwpfycnfhqu6ss2tlml347o7xlu5krid.onion"

// DefaultMirrors is the built-in multi-continent HTTPS + Tor mirror roster.
var DefaultMirrors = []Mirror{
	{
		ID:      "primary-eu-fi",
		Name:    "OpenFace Primary (Helsinki)",
		Region:  "eu-north-fi",
		Network: "https",
		URL:     PrimaryURL,
		Primary: true,
	},
	{
		ID:      "mirror-us-il",
		Name:    "OpenFace Mirror (US Chicago)",
		Region:  "us-central-il",
		Network: "https",
		URL:     "https://us.mirror.openface.co",
	},
	{
		ID:      "mirror-eu-nl",
		Name:    "OpenFace Mirror (NL Amsterdam)",
		Region:  "eu-west-nl",
		Network: "https",
		URL:     "https://nl.mirror.openface.co",
	},
	{
		ID:      "mirror-eu-se",
		Name:    "OpenFace Mirror (SE Stockholm)",
		Region:  "eu-north-se",
		Network: "https",
		URL:     "https://se.mirror.openface.co",
	},
	{
		ID:      "mirror-eu-nl-tor",
		Name:    "OpenFace Tor Mirror (NL Amsterdam · .onion v3)",
		Region:  "eu-west-nl",
		Network: "tor",
		URL:     DefaultTorOnionURL,
	},
}

// ListMirrors returns the built-in mirror roster plus any extra mirrors
// configured via comma-separated URLs in extraCSV (e.g. OPENFACE_EXTRA_MIRRORS).
func ListMirrors(extraCSV string) []Mirror {
	out := make([]Mirror, 0, len(DefaultMirrors)+4)
	seen := make(map[string]bool, len(DefaultMirrors)+4)
	for _, m := range DefaultMirrors {
		u := normalizeBaseURL(m.URL)
		if u == "" || seen[u] {
			continue
		}
		seen[u] = true
		m.URL = u
		out = append(out, m)
	}
	idx := 1
	for _, raw := range strings.Split(extraCSV, ",") {
		u := normalizeBaseURL(raw)
		if u == "" || seen[u] {
			continue
		}
		seen[u] = true
		out = append(out, Mirror{
			ID:     fmt.Sprintf("community-%d", idx),
			Name:   "Community Mirror",
			Region: "global",
			URL:    u,
		})
		idx++
	}
	return out
}

// BuildCandidateList builds an ordered, deduplicated list of candidate API base URLs.
// Always tries primary first, followed by any explicit extraMirrors (or OPENFACE_MIRRORS).
// When primary is empty or equals PrimaryURL ("https://openface.co"), the built-in global
// HTTPS mirrors are automatically appended as failover endpoints. Custom non-default
// primaries (such as localhost or private mirrors) are respected without leaking traffic
// to public gateways unless extraMirrors are explicitly supplied.
func BuildCandidateList(primary string, extraMirrors []string) []string {
	p := normalizeBaseURL(primary)
	if p == "" {
		p = PrimaryURL
	}
	out := make([]string, 0, 1+len(extraMirrors)+len(DefaultMirrors))
	seen := make(map[string]bool, 8)
	add := func(raw string) {
		u := normalizeBaseURL(raw)
		if u == "" || seen[u] {
			return
		}
		seen[u] = true
		out = append(out, u)
	}

	add(p)
	for _, m := range extraMirrors {
		for _, part := range strings.Split(m, ",") {
			add(part)
		}
	}
	if envMirrors := strings.TrimSpace(os.Getenv("OPENFACE_MIRRORS")); envMirrors != "" {
		for _, part := range strings.Split(envMirrors, ",") {
			add(part)
		}
	}
	if strings.EqualFold(p, PrimaryURL) {
		for _, m := range DefaultMirrors {
			if m.Network == "tor" || strings.Contains(strings.ToLower(m.URL), ".onion") {
				continue
			}
			add(m.URL)
		}
	}
	return out
}

// GetWithFailover sends a GET request for path (e.g. "/api/v1/stats") across bases in order.
// It fails over on transport errors, 5xx responses, and 429 rate-limit responses.
// Non-retryable client responses (e.g. 404) are returned immediately from the first responsive host.
func GetWithFailover(ctx context.Context, client *http.Client, bases []string, path string) (*http.Response, string, error) {
	if client == nil {
		client = http.DefaultClient
	}
	if len(bases) == 0 {
		bases = BuildCandidateList(PrimaryURL, nil)
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	var lastErr error
	var lastResp *http.Response
	var lastBase string
	for i, base := range bases {
		base = normalizeBaseURL(base)
		if base == "" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
		if err != nil {
			lastErr = err
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
		// Return 2xx or non-retryable 4xx (except 429) immediately.
		if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			if lastResp != nil {
				_ = lastResp.Body.Close()
			}
			return resp, base, nil
		}
		// Retryable status (5xx / 429): keep last response if this is the final candidate.
		if lastResp != nil {
			_ = lastResp.Body.Close()
		}
		if i == len(bases)-1 {
			return resp, base, nil
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		lastErr = fmt.Errorf("GET %s%s returned HTTP %d", base, path, resp.StatusCode)
		lastBase = base
	}
	if lastResp != nil {
		return lastResp, lastBase, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no valid OpenFace mirror URLs configured")
	}
	return nil, "", lastErr
}

// PostJSONWithFailover posts a JSON payload across bases in order, failing over on
// transport errors, 5xx responses, or 429 rate-limit responses.
func PostJSONWithFailover(ctx context.Context, client *http.Client, bases []string, path string, body []byte) (*http.Response, string, error) {
	if client == nil {
		client = http.DefaultClient
	}
	if len(bases) == 0 {
		bases = BuildCandidateList(PrimaryURL, nil)
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	var lastErr error
	for i, base := range bases {
		base = normalizeBaseURL(base)
		if base == "" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			return resp, base, nil
		}
		if i == len(bases)-1 {
			return resp, base, nil
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		lastErr = fmt.Errorf("POST %s%s returned HTTP %d", base, path, resp.StatusCode)
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no valid OpenFace mirror URLs configured")
	}
	return nil, "", lastErr
}

func normalizeBaseURL(raw string) string {
	u := strings.TrimRight(strings.TrimSpace(raw), "/")
	if u == "" {
		return ""
	}
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		return ""
	}
	return u
}
