// Package hfclient provides zero-disk streaming indexing of Hugging Face repositories
// into canonical OpenFace BitTorrent v2/hybrid archives and manifests.
package hfclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// ErrAuthDenied signals an HTTP 401/403 from Hugging Face (gated or private repository).
var ErrAuthDenied = errors.New("hfclient: authentication or repository access denied")

func formatAuthDeniedError(statusCode int, target, detail string) error {
	safeTarget := fastfetch.RedactURLForLog(target)
	msg := fmt.Sprintf("HTTP %d for %s — gated or private Hugging Face repository; set HF_TOKEN with approved access", statusCode, safeTarget)
	if d := strings.TrimSpace(detail); d != "" {
		msg += ": " + d
	}
	return fmt.Errorf("%w (%s)", ErrAuthDenied, msg)
}

const (
	DefaultHFBaseURL          = "https://huggingface.co"
	maxAggregateRangeRequests = 24
	maxRepoMetaBytes          = 8 << 20         // 8 MiB cap on /api/<type>/<repo> metadata JSON
	maxTreePageBytes          = 64 << 20        // 64 MiB cap per /tree/<rev> JSON page
	maxSaneFileBytes          = int64(10) << 40 // 10 TiB single-file safety bound
)

func validateRepoType(repoType string) (string, error) {
	switch repoType {
	case "", "model":
		return "model", nil
	case "dataset":
		return "dataset", nil
	default:
		return "", fmt.Errorf("hfclient: invalid repo_type %q (expected \"model\" or \"dataset\")", repoType)
	}
}

func isValidRepoSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, "..") {
		return false
	}
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validateRepoID(repoID string) (string, error) {
	if strings.ContainsAny(repoID, "\r\n\x00") {
		return "", fmt.Errorf("hfclient: invalid repo_id %q", repoID)
	}
	raw := strings.TrimSpace(repoID)
	if raw == "" || strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") {
		return "", fmt.Errorf("hfclient: invalid repo_id %q", repoID)
	}
	parts := strings.Split(raw, "/")
	if len(parts) != 1 && len(parts) != 2 {
		return "", fmt.Errorf("hfclient: invalid repo_id %q (expected repo or org/name)", repoID)
	}
	for _, seg := range parts {
		if !isValidRepoSegment(seg) {
			return "", fmt.Errorf("hfclient: invalid repo_id %q", repoID)
		}
	}
	return raw, nil
}

func validateRevision(revision string) (string, error) {
	rev := strings.TrimSpace(revision)
	if rev == "" || rev == "." || strings.Contains(rev, "..") || strings.ContainsAny(rev, "/\\\r\n?#\x00 ") {
		return "", fmt.Errorf("hfclient: invalid revision %q", revision)
	}
	for _, r := range rev {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", fmt.Errorf("hfclient: invalid revision %q", revision)
		}
	}
	return rev, nil
}

func validateRelPath(relPath string) (string, error) {
	if relPath == "" || strings.TrimSpace(relPath) != relPath {
		return "", fmt.Errorf("hfclient: invalid relative file path %q", relPath)
	}
	if strings.HasPrefix(relPath, "/") || strings.HasSuffix(relPath, "/") {
		return "", fmt.Errorf("hfclient: invalid relative file path %q", relPath)
	}
	for i := 0; i < len(relPath); i++ {
		c := relPath[i]
		if c < 0x20 || c == 0x7f {
			return "", fmt.Errorf("hfclient: invalid control character in relative file path %q", relPath)
		}
	}
	if strings.ContainsAny(relPath, "\\?#\x00") {
		return "", fmt.Errorf("hfclient: invalid relative file path %q", relPath)
	}
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("hfclient: unsafe path segment in %q", relPath)
		}
	}
	return relPath, nil
}

// Client talks to the Hugging Face Hub REST API and CDN streams.
type Client struct {
	BaseURL         string
	Token           string
	HTTPClient      *http.Client
	ReadIdleTimeout time.Duration // Optional per-read body stall timeout (0 defaults to fastfetch.DefaultReadIdleTimeout; <0 disables)

	defaultHTTPOnce   sync.Once
	defaultHTTPClient *http.Client
}

func (c *Client) readIdleTimeout() time.Duration {
	if c.ReadIdleTimeout < 0 {
		return 0
	}
	if c.ReadIdleTimeout == 0 {
		return fastfetch.DefaultReadIdleTimeout
	}
	return c.ReadIdleTimeout
}

func isLoopbackBaseURL(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", false
	}
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(u.Hostname())), ".")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return host, true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return host, true
	}
	return "", false
}

func hfCheckRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("hfclient: stopped after 10 redirects")
	}
	scheme := strings.ToLower(req.URL.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("hfclient: blocked redirect to unsupported scheme %q", req.URL.Scheme)
	}
	if len(via) > 0 && strings.EqualFold(via[0].URL.Scheme, "https") && scheme != "https" {
		return fmt.Errorf("hfclient: blocked HTTPS-to-HTTP redirect downgrade to %s", req.URL.Host)
	}
	rawHost := req.URL.Hostname()
	if ip := fastfetch.ParseHostIP(rawHost); ip != nil && fastfetch.IsBlockedIP(ip, true) {
		return fmt.Errorf("hfclient: blocked redirect to reserved/metadata IP %s", ip)
	}
	if fastfetch.IsNonCanonicalIPv4Literal(rawHost) {
		return fmt.Errorf("hfclient: blocked redirect to non-canonical IPv4 literal %q", rawHost)
	}
	origLocal := len(via) > 0 && !fastfetch.IsNonCanonicalIPv4Literal(via[0].URL.Hostname()) && isLocalOrPrivateHost(via[0].URL.Hostname())
	if !origLocal && isLocalOrPrivateHost(rawHost) {
		return fmt.Errorf("hfclient: blocked redirect to local/private host %q", rawHost)
	}
	// Strip Authorization on cross-host redirects or cleartext HTTP.
	if len(via) > 0 && (!strings.EqualFold(req.URL.Host, via[0].URL.Host) || scheme != "https") {
		req.Header.Del("Authorization")
	}
	return nil
}

func newSafeHTTPClient(baseURL string) *http.Client {
	var tr *http.Transport
	if loopbackHost, ok := isLoopbackBaseURL(baseURL); ok {
		// Allow explicit loopback hosts for local test servers while keeping RFC1918,
		// CGNAT, and cloud metadata IPs strictly blocked by SafeDialContext.
		tr = fastfetch.NewSafeTransport(false, maxAggregateRangeRequests, loopbackHost, "127.0.0.1", "::1", "localhost")
	} else {
		tr = fastfetch.NewSafeTransport(false, maxAggregateRangeRequests)
	}
	tr.TLSHandshakeTimeout = 15 * time.Second
	return &http.Client{
		Transport:     tr,
		Timeout:       0, // Streaming multi-GB model files must not hit a short global client timeout.
		CheckRedirect: hfCheckRedirect,
	}
}

// NewClient creates a Hugging Face API client. token is optional (for public repos leave empty).
func NewClient(token string) *Client {
	return NewClientWithBaseURL(DefaultHFBaseURL, token)
}

// NewClientWithBaseURL creates a Hugging Face API client targeting baseURL with
// fastfetch.NewSafeTransport (enforcing post-DNS SSRF blocking while allowing explicit
// loopback targets when baseURL itself is loopback, such as local unit tests).
func NewClientWithBaseURL(baseURL, token string) *Client {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = DefaultHFBaseURL
	}
	return &Client{
		BaseURL:    baseURL,
		Token:      token,
		HTTPClient: newSafeHTTPClient(baseURL),
	}
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	c.defaultHTTPOnce.Do(func() {
		c.defaultHTTPClient = newSafeHTTPClient(c.BaseURL)
	})
	return c.defaultHTTPClient
}

// perFilePrefetchWorkers computes per-file parallel range workers when hashing multiple files
// concurrently: max(2, min(8, 24/hashingThreads)), avoiding starvation while keeping aggregate
// concurrent HF range requests bounded <= 24.
func perFilePrefetchWorkers(hashingThreads int) int {
	if hashingThreads <= 1 {
		return prefetchWorkers
	}
	w := maxAggregateRangeRequests / hashingThreads
	if w > prefetchWorkers {
		w = prefetchWorkers
	}
	if w < 2 {
		w = 2
	}
	return w
}

// RepoMeta holds upstream metadata returned by Hugging Face's Hub API.
type RepoMeta struct {
	ID       string   `json:"id"`
	SHA      string   `json:"sha"`
	Tags     []string `json:"tags"`
	CardData struct {
		License any `json:"license"`
	} `json:"cardData"`
}

// TreeEntry represents one file in a Hugging Face repository commit tree.
type TreeEntry struct {
	Type string `json:"type"` // "file" or "directory"
	OID  string `json:"oid"`
	Size int64  `json:"size"`
	Path string `json:"path"`
	LFS  *struct {
		OID         string `json:"oid"` // Full SHA-256 hex for LFS/Xet pointers
		Size        int64  `json:"size"`
		PointerSize int64  `json:"pointerSize"`
	} `json:"lfs,omitempty"`
}

// FetchRepoMeta retrieves metadata (commit SHA, tags, license) for a HF model or dataset.
func (c *Client) FetchRepoMeta(ctx context.Context, repoType, repoID string) (*RepoMeta, error) {
	cleanType, err := validateRepoType(repoType)
	if err != nil {
		return nil, err
	}
	cleanRepo, err := validateRepoID(repoID)
	if err != nil {
		return nil, err
	}
	prefix := "models"
	if cleanType == "dataset" {
		prefix = "datasets"
	}
	u := fmt.Sprintf("%s/api/%s/%s", strings.TrimRight(c.BaseURL, "/"), prefix, cleanRepo)
	resp, err := c.doWithRetry(ctx, u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		safeU := fastfetch.RedactURLForLog(u)
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return nil, formatAuthDeniedError(resp.StatusCode, safeU, string(body))
		}
		return nil, fmt.Errorf("hf api %s returned %d: %s", safeU, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRepoMetaBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxRepoMetaBytes {
		return nil, fmt.Errorf("hfclient: repo metadata response for %s exceeds %d byte cap", cleanRepo, maxRepoMetaBytes)
	}
	var meta RepoMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// FetchRepoTree lists all files recursively in a HF repository at a specific revision (with pagination).
func (c *Client) FetchRepoTree(ctx context.Context, repoType, repoID, revision string) ([]TreeEntry, error) {
	return c.FetchRepoTreePrefix(ctx, repoType, repoID, revision, "")
}

// FetchRepoTreePrefix lists all files recursively under pathPrefix (or the whole repo when empty),
// automatically following RFC 5988 Link rel="next" pagination so multi-TB datasets with tens of
// thousands of shards are never truncated.
func (c *Client) FetchRepoTreePrefix(ctx context.Context, repoType, repoID, revision, pathPrefix string) ([]TreeEntry, error) {
	cleanType, err := validateRepoType(repoType)
	if err != nil {
		return nil, err
	}
	cleanRepo, err := validateRepoID(repoID)
	if err != nil {
		return nil, err
	}
	prefix := "models"
	if cleanType == "dataset" {
		prefix = "datasets"
	}
	if strings.TrimSpace(revision) == "" {
		revision = "main"
	}
	rev, err := validateRevision(revision)
	if err != nil {
		return nil, err
	}
	trimmedPrefix := strings.TrimSpace(pathPrefix)
	if strings.HasPrefix(trimmedPrefix, "/") {
		return nil, fmt.Errorf("hfclient: invalid path prefix %q", pathPrefix)
	}
	cleanSub := strings.TrimSuffix(trimmedPrefix, "/")
	if cleanSub != "" {
		var perr error
		cleanSub, perr = validateRelPath(cleanSub)
		if perr != nil {
			return nil, perr
		}
	}
	u := fmt.Sprintf("%s/api/%s/%s/tree/%s?recursive=true",
		strings.TrimRight(c.BaseURL, "/"), prefix, cleanRepo, url.PathEscape(rev))
	if cleanSub != "" {
		u = fmt.Sprintf("%s/api/%s/%s/tree/%s/%s?recursive=true",
			strings.TrimRight(c.BaseURL, "/"), prefix, cleanRepo, url.PathEscape(rev), escapePathSegments(cleanSub))
	}

	var files []TreeEntry
	seen := make(map[string]bool)
	for page := 0; u != "" && page < 1000; page++ {
		resp, err := c.doWithRetry(ctx, u)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			resp.Body.Close()
			safeU := fastfetch.RedactURLForLog(u)
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				return nil, formatAuthDeniedError(resp.StatusCode, safeU, string(body))
			}
			return nil, fmt.Errorf("hf tree %s returned %d: %s", safeU, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		rawPage, readErr := io.ReadAll(io.LimitReader(resp.Body, maxTreePageBytes+1))
		nextURL := nextLinkURL(resp.Header.Get("Link"), c.BaseURL)
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if int64(len(rawPage)) > maxTreePageBytes {
			return nil, fmt.Errorf("hfclient: tree page %d for %s exceeds %d byte cap", page+1, cleanRepo, maxTreePageBytes)
		}
		var pageEntries []TreeEntry
		if err := json.Unmarshal(rawPage, &pageEntries); err != nil {
			return nil, err
		}
		for _, entry := range pageEntries {
			if entry.Type != "file" {
				continue
			}
			cleanPath, perr := validateRelPath(entry.Path)
			if perr != nil {
				return nil, fmt.Errorf("hfclient: invalid tree entry path from upstream: %w", perr)
			}
			entry.Path = cleanPath
			if !seen[entry.Path] {
				seen[entry.Path] = true
				files = append(files, entry)
			}
		}
		u = nextURL
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}

// nextLinkURL parses an RFC 5988 Link header and returns the URL marked rel="next" ONLY if it
// stays on the exact same scheme and host as baseURL (preventing SSRF or HF_TOKEN exfiltration).
func nextLinkURL(linkHeader, baseURL string) string {
	if linkHeader == "" {
		return ""
	}
	base, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || base.Host == "" {
		return ""
	}
	for _, part := range strings.Split(linkHeader, ",") {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, `rel="next"`) && !strings.Contains(part, "rel=next") {
			continue
		}
		lt := strings.IndexByte(part, '<')
		gt := strings.IndexByte(part, '>')
		if lt >= 0 && gt > lt+1 {
			cand := strings.TrimSpace(part[lt+1 : gt])
			parsed, err := base.Parse(cand)
			if err != nil {
				continue
			}
			if strings.EqualFold(parsed.Scheme, base.Scheme) && strings.EqualFold(parsed.Host, base.Host) {
				return parsed.String()
			}
		}
	}
	return ""
}

// ResolveFileURL builds the direct Hugging Face resolve URL for a pinned revision and file path.
func (c *Client) ResolveFileURL(repoType, repoID, revision, filePath string) string {
	base := strings.TrimRight(c.BaseURL, "/")
	escapedPath := escapePathSegments(filePath)
	if repoType == "dataset" {
		return fmt.Sprintf("%s/datasets/%s/resolve/%s/%s", base, repoID, url.PathEscape(revision), escapedPath)
	}
	return fmt.Sprintf("%s/%s/resolve/%s/%s", base, repoID, url.PathEscape(revision), escapedPath)
}

// ResolveBaseURL returns the base WebSeed prefix for a pinned repository commit.
func (c *Client) ResolveBaseURL(repoType, repoID, revision string) string {
	base := strings.TrimRight(c.BaseURL, "/")
	if repoType == "dataset" {
		return fmt.Sprintf("%s/datasets/%s/resolve/%s/", base, repoID, url.PathEscape(revision))
	}
	return fmt.Sprintf("%s/%s/resolve/%s/", base, repoID, url.PathEscape(revision))
}

// IndexOptions configures zero-disk streaming indexing from Hugging Face.
type IndexOptions struct {
	RepoType            string   // "model" or "dataset"
	RepoID              string
	Revision            string   // optional; defaults to latest commit SHA
	Tier                int
	IncludePrefixes     []string // optional v0.2 path prefixes (e.g. ["data/eng_Latn/"])
	Subset              string   // optional v0.2 logical subset name (e.g. "eng_Latn")
	MaxArchiveSize      int64    // optional v0.2 max bytes per generated sub-archive (e.g. 250GB); 0 = single archive
	PartNumber          int      // optional v0.2 1-based partition index to index alone (for parallel workers)
	MaxTotalSize        int64    // optional safety cap in bytes (0 = unlimited)
	MaxFiles            int      // optional safety cap on file count (0 = unlimited)
	WebSeedGateway      string   // e.g. "https://openface.co" for BEP-19 multi-file 302 WebSeed redirect
	ExtraSeeds          []string
	PackingVersion      string   // Packing standard profile ("1.1" default when empty; "1.2" opt-in; "1.0" for legacy v1 swarms)
	HashingThreads      int      // optional concurrent multi-file streaming/hashing workers (<=1 sequential, capped at 16)
	CheckpointDir       string   // optional directory for resumable per-file hash checkpoints across disconnects
	OnPartitionStart    func(partIdx, partTotal int, subsetName string, fileCount int, totalBytes int64)
	OnPartitionComplete func(res *IndexResult) error
	OnFileStart         func(path string, size int64, index, total int)
	OnFileProgress      func(path string, done, total int64, bytesPerSec float64)
}

// IndexResult bundles the generated canonical torrent and OpenFace manifest.
type IndexResult struct {
	Pack     *torrentpack.PackResult
	Manifest *manifest.Manifest
}

// OpenFileStream opens a read-only zero-disk HTTP stream for a single Hugging Face file at revision,
// using parallel ordered range prefetching automatically for files >= 8 MiB.
func (c *Client) OpenFileStream(ctx context.Context, repoType, repoID, revision, relPath string, size int64, onProgress func(done, total int64, bps float64)) (io.ReadCloser, error) {
	httpCl := c.httpClient()
	cleanType, err := validateRepoType(repoType)
	if err != nil {
		return nil, err
	}
	cleanRepo, err := validateRepoID(repoID)
	if err != nil {
		return nil, err
	}
	rev, err := validateRevision(revision)
	if err != nil {
		return nil, err
	}
	cleanPath, err := validateRelPath(relPath)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("hfclient: invalid negative file size %d for %q", size, cleanPath)
	}
	if size > maxSaneFileBytes {
		return nil, fmt.Errorf("hfclient: file size %d for %q exceeds max single-file safety bound %d", size, cleanPath, maxSaneFileBytes)
	}
	fileURL := c.ResolveFileURL(cleanType, cleanRepo, rev, cleanPath)
	if size >= prefetchThreshold {
		return newParallelRangeReaderWithTimeout(ctx, httpCl, fileURL, c.Token, size, prefetchWorkers, prefetchChunkSize, nil, c.readIdleTimeout(), onProgress), nil
	}
	resp, err := c.doWithRetry(ctx, fileURL)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		safeURL := fastfetch.RedactURLForLog(fileURL)
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return nil, formatAuthDeniedError(resp.StatusCode, safeURL, string(body))
		}
		return nil, fmt.Errorf("GET %s returned HTTP %d", safeURL, resp.StatusCode)
	}
	return resp.Body, nil
}

// EntrySize returns the authoritative byte size for a Hugging Face tree entry (preferring LFS size).
func EntrySize(e TreeEntry) int64 {
	if e.LFS != nil && e.LFS.Size > 0 {
		return e.LFS.Size
	}
	return e.Size
}

// NormalizePrefixes trims whitespace and leading slashes from include prefixes.
func NormalizePrefixes(prefixes []string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, raw := range prefixes {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimPrefix(strings.TrimSpace(part), "/")
			if p != "" && !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	sort.Strings(out)
	return out
}

// FilterEntriesByPrefixes keeps only tree entries matching at least one prefix, sorted lexicographically.
func FilterEntriesByPrefixes(entries []TreeEntry, prefixes []string) []TreeEntry {
	norm := NormalizePrefixes(prefixes)
	if len(norm) == 0 {
		cp := append([]TreeEntry(nil), entries...)
		sort.Slice(cp, func(i, j int) bool { return cp[i].Path < cp[j].Path })
		return cp
	}
	var out []TreeEntry
	for _, e := range entries {
		p := strings.TrimPrefix(e.Path, "/")
		for _, pref := range norm {
			if strings.HasSuffix(pref, "/") {
				if strings.HasPrefix(p, pref) {
					out = append(out, e)
					break
				}
			} else if p == pref || strings.HasPrefix(p, pref+"/") || strings.HasPrefix(p, pref) {
				out = append(out, e)
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

// PartitionTreeEntries deterministically splits sorted tree entries into contiguous sub-archives
// each bounded by maxArchiveSize bytes (a single file larger than maxArchiveSize forms its own 1-file bucket).
func PartitionTreeEntries(entries []TreeEntry, maxArchiveSize int64) [][]TreeEntry {
	if len(entries) == 0 {
		return nil
	}
	sorted := append([]TreeEntry(nil), entries...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
	if maxArchiveSize <= 0 {
		return [][]TreeEntry{sorted}
	}

	var parts [][]TreeEntry
	var cur []TreeEntry
	var curBytes int64
	for _, e := range sorted {
		sz := EntrySize(e)
		if sz < 0 {
			sz = 0
		}
		if len(cur) > 0 && (sz > maxArchiveSize || curBytes > maxArchiveSize-sz) {
			parts = append(parts, cur)
			cur = nil
			curBytes = 0
		}
		cur = append(cur, e)
		if sz <= math.MaxInt64-curBytes {
			curBytes += sz
		} else {
			curBytes = math.MaxInt64
		}
	}
	if len(cur) > 0 {
		parts = append(parts, cur)
	}
	return parts
}

// DeriveSubsetName builds a deterministic subset label for a sub-archive or chunked partition.
// Returns "" when neither explicit subset, prefixes, nor multi-part splitting are active (100% v0.1 compatible).
func DeriveSubsetName(explicitSubset string, prefixes []string, partIdx, partTotal int) string {
	base := torrentpack.SanitizeSubsetLabel(explicitSubset)
	if base == "" && len(prefixes) > 0 {
		if len(prefixes) == 1 {
			p := strings.Trim(prefixes[0], "/")
			p = strings.TrimPrefix(p, "data/")
			base = torrentpack.SanitizeSubsetLabel(p)
		} else {
			base = torrentpack.SanitizeSubsetLabel(strings.Join(prefixes, "+"))
			if len(base) > 48 {
				base = base[:48]
			}
		}
	}
	if partTotal > 1 {
		width := 3
		if partTotal >= 1000 {
			width = 4
		}
		suffix := fmt.Sprintf("p%0*d-of-%0*d", width, partIdx, width, partTotal)
		if base == "" {
			return "part-" + suffix[1:] // part-001-of-004
		}
		return base + "-" + suffix
	}
	return base
}

// StreamIndexRepo fetches repo metadata & file tree, streams every file in RAM (zero disk writes),
// verifies every LFS/Xet SHA-256 checksum against HF's tree metadata, and produces a canonical
// Hybrid BitTorrent v1+v2 .torrent + signed-ready Manifest v1.
func (c *Client) StreamIndexRepo(ctx context.Context, opts IndexOptions) (*IndexResult, error) {
	results, err := c.StreamIndexPartitions(ctx, opts)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("hfclient: no archives produced for %s", opts.RepoID)
	}
	return results[0], nil
}

// StreamIndexPartitions streams a Hugging Face repository—or a filtered/chunked subset of a multi-TB
// dataset—directly through RAM into one or more canonical Hybrid BitTorrent v1+v2 archives.
func (c *Client) StreamIndexPartitions(ctx context.Context, opts IndexOptions) ([]*IndexResult, error) {
	cleanRepo, err := validateRepoID(opts.RepoID)
	if err != nil {
		return nil, err
	}
	opts.RepoID = cleanRepo

	packingProfile := torrentpack.DefaultPackProfile
	if strings.TrimSpace(opts.PackingVersion) != "" {
		var pErr error
		packingProfile, pErr = torrentpack.NormalizePackProfile(opts.PackingVersion)
		if pErr != nil {
			return nil, pErr
		}
	}

	if strings.TrimSpace(opts.Revision) != "" {
		normRev, rErr := validateRevision(opts.Revision)
		if rErr != nil {
			return nil, rErr
		}
		opts.Revision = normRev
	}

	repoType, err := validateRepoType(opts.RepoType)
	if err != nil {
		return nil, err
	}
	meta, err := c.FetchRepoMeta(ctx, repoType, opts.RepoID)
	if err != nil {
		return nil, err
	}
	rev := opts.Revision
	if rev == "" || rev == "main" {
		if meta.SHA != "" {
			rev = meta.SHA
		} else {
			rev = "main"
		}
	}
	rev, err = validateRevision(rev)
	if err != nil {
		return nil, err
	}

	prefixes := NormalizePrefixes(opts.IncludePrefixes)
	entries, err := c.fetchFilteredTree(ctx, repoType, opts.RepoID, rev, prefixes)
	if err != nil {
		return nil, err
	}
	filtered := make([]TreeEntry, 0, len(entries))
	for _, e := range entries {
		cleanPath, perr := validateRelPath(e.Path)
		if perr != nil {
			return nil, perr
		}
		e.Path = cleanPath
		if torrentpack.ShouldExcludePathForProfile(packingProfile, cleanPath) {
			continue
		}
		filtered = append(filtered, e)
	}
	entries = filtered
	if len(entries) == 0 {
		if len(prefixes) > 0 {
			return nil, fmt.Errorf("hfclient: repository %s@%s has no files matching prefixes %v", opts.RepoID, rev, prefixes)
		}
		return nil, fmt.Errorf("hfclient: repository %s@%s has no files", opts.RepoID, rev)
	}

	if opts.MaxFiles > 0 && len(entries) > opts.MaxFiles {
		return nil, fmt.Errorf("hfclient: repo file count %d exceeds max limit %d", len(entries), opts.MaxFiles)
	}
	var totalSize int64
	for _, e := range entries {
		sz := EntrySize(e)
		if (e.LFS != nil && e.LFS.Size < 0) || sz < 0 {
			return nil, fmt.Errorf("hfclient: tree entry %q has negative size %d", e.Path, sz)
		}
		if sz > math.MaxInt64-totalSize {
			return nil, fmt.Errorf("hfclient: repo total size overflows int64 at %q", e.Path)
		}
		totalSize += sz
	}
	for _, e := range entries {
		if sz := EntrySize(e); sz > maxSaneFileBytes {
			return nil, fmt.Errorf("hfclient: tree entry %q size %d exceeds max single-file safety bound %d", e.Path, sz, maxSaneFileBytes)
		}
	}
	if opts.MaxTotalSize > 0 && totalSize > opts.MaxTotalSize {
		return nil, fmt.Errorf("hfclient: repo size %d exceeds max limit %d bytes", totalSize, opts.MaxTotalSize)
	}

	partitions := PartitionTreeEntries(entries, opts.MaxArchiveSize)
	partTotal := len(partitions)
	if opts.PartNumber < 0 || opts.PartNumber > partTotal {
		return nil, fmt.Errorf("hfclient: --part %d out of range (1..%d)", opts.PartNumber, partTotal)
	}

	var results []*IndexResult
	for i, partEntries := range partitions {
		partIdx := i + 1
		if opts.PartNumber > 0 && partIdx != opts.PartNumber {
			continue
		}
		subsetName := DeriveSubsetName(opts.Subset, prefixes, partIdx, partTotal)
		var partBytes int64
		for _, e := range partEntries {
			partBytes += EntrySize(e)
		}
		if opts.OnPartitionStart != nil {
			opts.OnPartitionStart(partIdx, partTotal, subsetName, len(partEntries), partBytes)
		}

		res, err := c.streamIndexEntries(ctx, meta, repoType, rev, partEntries, prefixes, subsetName, partIdx, partTotal, packingProfile, opts)
		if err != nil {
			return results, err
		}
		if opts.OnPartitionComplete != nil {
			if err := opts.OnPartitionComplete(res); err != nil {
				return results, err
			}
		}
		results = append(results, res)
	}
	return results, nil
}

func (c *Client) fetchFilteredTree(ctx context.Context, repoType, repoID, rev string, prefixes []string) ([]TreeEntry, error) {
	if len(prefixes) == 0 {
		return c.FetchRepoTree(ctx, repoType, repoID, rev)
	}
	var collected []TreeEntry
	seen := make(map[string]bool)
	needFullFallback := false

	for _, pref := range prefixes {
		dirPath := strings.TrimSuffix(pref, "/")
		subEntries, err := c.FetchRepoTreePrefix(ctx, repoType, repoID, rev, dirPath)
		if err != nil {
			if errors.Is(err, ErrAuthDenied) {
				return nil, err
			}
			// Prefix may be a partial filename prefix rather than a directory path; fall back to parent dir or full tree.
			if idx := strings.LastIndex(dirPath, "/"); idx > 0 {
				parentDir := dirPath[:idx]
				parentEntries, pErr := c.FetchRepoTreePrefix(ctx, repoType, repoID, rev, parentDir)
				if pErr == nil {
					subEntries = FilterEntriesByPrefixes(parentEntries, []string{pref})
				} else if errors.Is(pErr, ErrAuthDenied) {
					return nil, pErr
				} else {
					needFullFallback = true
					break
				}
			} else {
				needFullFallback = true
				break
			}
		}
		for _, e := range subEntries {
			if !seen[e.Path] {
				seen[e.Path] = true
				collected = append(collected, e)
			}
		}
	}
	if needFullFallback {
		all, err := c.FetchRepoTree(ctx, repoType, repoID, rev)
		if err != nil {
			return nil, err
		}
		return FilterEntriesByPrefixes(all, prefixes), nil
	}
	return FilterEntriesByPrefixes(collected, prefixes), nil
}

func (c *Client) streamIndexEntries(
	ctx context.Context,
	meta *RepoMeta,
	repoType, rev string,
	entries []TreeEntry,
	prefixes []string,
	subsetName string,
	partIdx, partTotal int,
	packingProfile string,
	opts IndexOptions,
) (*IndexResult, error) {
	expectedLFS := make(map[string]string, len(entries))
	expectedSize := make(map[string]int64, len(entries))
	for _, e := range entries {
		if e.LFS != nil && e.LFS.OID != "" {
			expectedLFS[e.Path] = strings.ToLower(e.LFS.OID)
		}
		if sz := EntrySize(e); sz >= 0 {
			expectedSize[e.Path] = sz
		}
	}

	var checkpointCache torrentpack.HashCache
	if strings.TrimSpace(opts.CheckpointDir) != "" {
		dc, err := torrentpack.NewDirHashCache(strings.TrimSpace(opts.CheckpointDir))
		if err != nil {
			return nil, fmt.Errorf("hfclient: open checkpoint dir %q: %w", opts.CheckpointDir, err)
		}
		checkpointCache = dc
	}

	hashingThreads := opts.HashingThreads
	if hashingThreads > 16 {
		hashingThreads = 16
	}
	// Scale per-file RAM range prefetch slots without starving concurrency:
	// max(2, min(8, 24/hashingThreads)) per thread, capped at <= 24 aggregate HF range requests.
	perFilePrefetch := perFilePrefetchWorkers(hashingThreads)
	var rangeSem chan struct{}
	if hashingThreads >= 2 {
		rangeSem = make(chan struct{}, maxAggregateRangeRequests)
	}
	httpCl := c.httpClient()

	packCtx, packCancel := context.WithCancel(ctx)
	defer packCancel()

	var cbMu sync.Mutex
	specs := make([]torrentpack.FileSpec, 0, len(entries))
	for i, e := range entries {
		entry := e
		idx := i + 1
		sz := EntrySize(entry)
		fileURL := c.ResolveFileURL(repoType, opts.RepoID, rev, entry.Path)
		lfsOID := ""
		if entry.LFS != nil {
			lfsOID = strings.ToLower(strings.TrimSpace(entry.LFS.OID))
		}
		var cacheID string
		if checkpointCache != nil {
			cacheID = fmt.Sprintf("hf-stream-v2\x00%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%s\x00%s",
				packingProfile, c.BaseURL, repoType, opts.RepoID, rev, entry.Path, sz, entry.OID, lfsOID)
		}
		specs = append(specs, torrentpack.FileSpec{
			RelPath:        entry.Path,
			Size:           sz,
			CacheID:        cacheID,
			ExpectedSHA256: lfsOID,
			Open: func() (io.ReadCloser, error) {
				if opts.OnFileStart != nil {
					cbMu.Lock()
					opts.OnFileStart(entry.Path, sz, idx, len(entries))
					cbMu.Unlock()
				}
				if sz > maxSaneFileBytes {
					return nil, fmt.Errorf("hfclient: file %q size %d exceeds max single-file safety bound %d", entry.Path, sz, maxSaneFileBytes)
				}
				// For large shards (>= 8 MiB), use parallel ordered RAM range prefetching
				// against the resolved CDN URL (zero disk, 1 origin redirect per file).
				if sz >= prefetchThreshold {
					return newParallelRangeReaderWithTimeout(packCtx, httpCl, fileURL, c.Token, sz, perFilePrefetch, prefetchChunkSize, rangeSem, c.readIdleTimeout(), func(done, total int64, bps float64) {
						if opts.OnFileProgress != nil {
							cbMu.Lock()
							opts.OnFileProgress(entry.Path, done, total, bps)
							cbMu.Unlock()
						}
					}), nil
				}
				resp, err := c.doWithRetry(packCtx, fileURL)
				if err != nil {
					return nil, err
				}
				if resp.StatusCode != http.StatusOK {
					body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
					resp.Body.Close()
					safeURL := fastfetch.RedactURLForLog(fileURL)
					if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
						return nil, formatAuthDeniedError(resp.StatusCode, safeURL, string(body))
					}
					return nil, fmt.Errorf("GET %s returned HTTP %d", safeURL, resp.StatusCode)
				}
				return resp.Body, nil
			},
		})
	}

	var webSeeds []string
	if opts.WebSeedGateway != "" {
		gw := strings.TrimRight(opts.WebSeedGateway, "/")
		// BEP-19 multi-file clients append "<info.name>/<filePath>" to url-list;
		// openface-api /ws/... ignores <info.name> and issues a 302 straight to upstream HF CDN!
		webSeeds = append(webSeeds, fmt.Sprintf("%s/ws/%s/%s/%s/", gw, repoType, opts.RepoID, url.PathEscape(rev)))
	}
	webSeedBase := c.ResolveBaseURL(repoType, opts.RepoID, rev)
	webSeeds = append(webSeeds, webSeedBase)
	webSeeds = append(webSeeds, opts.ExtraSeeds...)

	comment := fmt.Sprintf("OpenFace canonical archive of %s@%s (https://openface.co)", opts.RepoID, rev)
	if subsetName != "" {
		comment = fmt.Sprintf("OpenFace canonical subset archive of %s [%s]@%s (https://openface.co)", opts.RepoID, subsetName, rev)
	}

	packRes, err := torrentpack.PackStream(specs, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalSubsetName(opts.RepoID, subsetName, rev),
		Profile:     packingProfile,
		WebSeeds:    webSeeds,
		Comment:     comment,
		HashCache:   checkpointCache,
		Concurrency: hashingThreads,
		OnAbort:     packCancel,
	})
	if err != nil {
		return nil, err
	}

	// Verify both exact file size (every file) and LFS/Xet SHA-256 digests reported by Hugging Face.
	manifestFiles := make([]manifest.FileEntry, 0, len(packRes.Files))
	for _, f := range packRes.Files {
		if wantSz, ok := expectedSize[f.Path]; ok && wantSz >= 0 && f.SizeBytes != wantSz {
			return nil, fmt.Errorf("hfclient: size mismatch for %s: streamed=%d upstream=%d (aborted to prevent corrupted archive)", f.Path, f.SizeBytes, wantSz)
		}
		if wantSHA, ok := expectedLFS[f.Path]; ok && wantSHA != "" && f.SHA256Hex != wantSHA {
			return nil, fmt.Errorf("hfclient: SHA-256 mismatch for %s: streamed=%s upstream_lfs=%s", f.Path, f.SHA256Hex, wantSHA)
		}
		manifestFiles = append(manifestFiles, manifest.FileEntry{
			Path:       f.Path,
			SizeBytes:  f.SizeBytes,
			SHA256:     f.SHA256Hex,
			PiecesRoot: f.PiecesRootHex,
			Format:     manifest.DetectFormat(f.Path),
		})
	}

	lic := extractLicense(meta.CardData.License, meta.Tags)
	upstreamURL := fmt.Sprintf("%s/%s", strings.TrimRight(c.BaseURL, "/"), opts.RepoID)
	if repoType == "dataset" {
		upstreamURL = fmt.Sprintf("%s/datasets/%s", strings.TrimRight(c.BaseURL, "/"), opts.RepoID)
	}

	manifestPackingVer := ""
	if packingProfile != torrentpack.PackProfileV1 {
		manifestPackingVer = packingProfile
	}

	m := &manifest.Manifest{
		SchemaVersion:   manifest.SchemaVersion,
		PackingVersion:  manifestPackingVer,
		RepoID:          opts.RepoID,
		RepoType:        repoType,
		Revision:        rev,
		Subset:          subsetName,
		IncludePrefixes: prefixes,
		UpstreamURL:     upstreamURL,
		License:         lic,
		Tier:            opts.Tier,
		Tags:            meta.Tags,
		TotalSizeBytes:  packRes.TotalBytes,
		PieceLength:     packRes.PieceLength,
		InfoHashV1:      packRes.InfoHashV1,
		InfoHashV2:      packRes.InfoHashV2,
		MagnetURI:       packRes.MagnetURI,
		WebSeeds:        webSeeds,
		Trackers:        torrentpack.DefaultTrackers,
		Files:           manifestFiles,
		Security:        manifest.AuditSecurity(manifestFiles),
		CreatedAt:       time.Now().UTC().Truncate(time.Second),
	}
	if partTotal > 1 {
		m.PartIndex = partIdx
		m.PartTotal = partTotal
	}

	return &IndexResult{Pack: packRes, Manifest: m}, nil
}

func (c *Client) attachHeaders(req *http.Request) {
	req.Header.Set("User-Agent", "openface-indexer/1.0 (+https://openface.co)")
	if c.Token != "" && req.URL != nil {
		if strings.EqualFold(req.URL.Scheme, "https") {
			req.Header.Set("Authorization", "Bearer "+c.Token)
		} else if ip := net.ParseIP(req.URL.Hostname()); (ip != nil && ip.IsLoopback()) || strings.EqualFold(req.URL.Hostname(), "localhost") {
			req.Header.Set("Authorization", "Bearer "+c.Token)
		}
	}
}

// doWithRetry performs an HTTP GET with automatic Retry-After / exponential backoff on 429 and 5xx responses,
// wrapping the returned response body with a keep-alive-safe idle-read stall watchdog.
func (c *Client) doWithRetry(ctx context.Context, rawURL string) (*http.Response, error) {
	httpCl := c.httpClient()
	idleTimeout := c.readIdleTimeout()
	safeURL := fastfetch.RedactURLForLog(rawURL)
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		reqCtx, reqCancel := context.WithCancel(ctx)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
		if err != nil {
			reqCancel()
			return nil, fastfetch.RedactURLError(err)
		}
		c.attachHeaders(req)
		resp, err := httpCl.Do(req)
		if err != nil {
			reqCancel()
			lastErr = fastfetch.RedactURLError(err)
			if sErr := sleepWithContext(ctx, rangeRetryBackoff(attempt, "")); sErr != nil {
				return nil, sErr
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			ra := resp.Header.Get("Retry-After")
			status := resp.StatusCode
			resp.Body.Close()
			reqCancel()
			lastErr = fmt.Errorf("GET %s returned HTTP %d", safeURL, status)
			if sErr := sleepWithContext(ctx, rangeRetryBackoff(attempt, ra)); sErr != nil {
				return nil, sErr
			}
			continue
		}
		resp.Body = fastfetch.NewIdleWatchdogReadCloser(resp.Body, reqCancel, idleTimeout)
		return resp, nil
	}
	return nil, lastErr
}

func extractLicense(cardLicense any, tags []string) string {
	switch v := cardLicense.(type) {
	case string:
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	case []any:
		var parts []string
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				parts = append(parts, s)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, ", ")
		}
	}
	for _, t := range tags {
		if strings.HasPrefix(t, "license:") {
			return strings.TrimPrefix(t, "license:")
		}
	}
	return "unknown"
}

func escapePathSegments(p string) string {
	segs := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}
