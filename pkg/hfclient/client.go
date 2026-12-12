// Package hfclient provides zero-disk streaming indexing of Hugging Face repositories
// into canonical OpenFace BitTorrent v2/hybrid archives and manifests.
package hfclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

const DefaultHFBaseURL = "https://huggingface.co"

// Client talks to the Hugging Face Hub REST API and CDN streams.
type Client struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// NewClient creates a Hugging Face API client. token is optional (for public repos leave empty).
func NewClient(token string) *Client {
	return &Client{
		BaseURL: DefaultHFBaseURL,
		Token:   token,
		HTTPClient: &http.Client{
			Transport: &http.Transport{
				DialContext: (&net.Dialer{
					Timeout:   15 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				TLSHandshakeTimeout:   15 * time.Second,
				ResponseHeaderTimeout: 30 * time.Second,
				MaxIdleConns:          32,
				MaxIdleConnsPerHost:   24,
				IdleConnTimeout:       60 * time.Second,
			},
			Timeout: 0, // Streaming multi-GB model files must not hit a short global client timeout.
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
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
				origLocal := len(via) > 0 && isLocalOrPrivateHost(via[0].URL.Hostname())
				if !origLocal && isLocalOrPrivateHost(req.URL.Hostname()) {
					return fmt.Errorf("hfclient: blocked redirect to local/private host %q", req.URL.Hostname())
				}
				// Strip Authorization on cross-host redirects or cleartext HTTP.
				if len(via) > 0 && (!strings.EqualFold(req.URL.Host, via[0].URL.Host) || scheme != "https") {
					req.Header.Del("Authorization")
				}
				return nil
			},
		},
	}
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
	prefix := "models"
	if repoType == "dataset" {
		prefix = "datasets"
	}
	u := fmt.Sprintf("%s/api/%s/%s", strings.TrimRight(c.BaseURL, "/"), prefix, repoID)
	resp, err := c.doWithRetry(ctx, u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("hf api %s returned %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var meta RepoMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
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
	prefix := "models"
	if repoType == "dataset" {
		prefix = "datasets"
	}
	if revision == "" {
		revision = "main"
	}
	cleanSub := strings.Trim(strings.TrimSpace(pathPrefix), "/")
	u := fmt.Sprintf("%s/api/%s/%s/tree/%s?recursive=true",
		strings.TrimRight(c.BaseURL, "/"), prefix, repoID, url.PathEscape(revision))
	if cleanSub != "" {
		u = fmt.Sprintf("%s/api/%s/%s/tree/%s/%s?recursive=true",
			strings.TrimRight(c.BaseURL, "/"), prefix, repoID, url.PathEscape(revision), escapePathSegments(cleanSub))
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
			return nil, fmt.Errorf("hf tree %s returned %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var pageEntries []TreeEntry
		decErr := json.NewDecoder(resp.Body).Decode(&pageEntries)
		nextURL := nextLinkURL(resp.Header.Get("Link"), c.BaseURL)
		resp.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		for _, entry := range pageEntries {
			if entry.Type == "file" && !seen[entry.Path] {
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
		if len(cur) > 0 && curBytes+sz > maxArchiveSize {
			parts = append(parts, cur)
			cur = nil
			curBytes = 0
		}
		cur = append(cur, e)
		curBytes += sz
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
	repoType := opts.RepoType
	if repoType == "" {
		repoType = "model"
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

	prefixes := NormalizePrefixes(opts.IncludePrefixes)
	entries, err := c.fetchFilteredTree(ctx, repoType, opts.RepoID, rev, prefixes)
	if err != nil {
		return nil, err
	}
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
		totalSize += EntrySize(e)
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

		res, err := c.streamIndexEntries(ctx, meta, repoType, rev, partEntries, prefixes, subsetName, partIdx, partTotal, opts)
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
			// Prefix may be a partial filename prefix rather than a directory path; fall back to parent dir or full tree.
			if idx := strings.LastIndex(dirPath, "/"); idx > 0 {
				parentDir := dirPath[:idx]
				parentEntries, pErr := c.FetchRepoTreePrefix(ctx, repoType, repoID, rev, parentDir)
				if pErr == nil {
					subEntries = FilterEntriesByPrefixes(parentEntries, []string{pref})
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

	specs := make([]torrentpack.FileSpec, 0, len(entries))
	for i, e := range entries {
		entry := e
		idx := i + 1
		sz := EntrySize(entry)
		fileURL := c.ResolveFileURL(repoType, opts.RepoID, rev, entry.Path)
		specs = append(specs, torrentpack.FileSpec{
			RelPath: entry.Path,
			Size:    sz,
			Open: func() (io.ReadCloser, error) {
				if opts.OnFileStart != nil {
					opts.OnFileStart(entry.Path, sz, idx, len(entries))
				}
				// For large shards (>= 8 MiB), use parallel ordered RAM range prefetching
				// against the resolved CDN URL (zero disk, 1 origin redirect per file).
				if sz >= prefetchThreshold {
					return newParallelRangeReader(ctx, c.HTTPClient, fileURL, c.Token, sz, prefetchWorkers, prefetchChunkSize, func(done, total int64, bps float64) {
						if opts.OnFileProgress != nil {
							opts.OnFileProgress(entry.Path, done, total, bps)
						}
					}), nil
				}
				resp, err := c.doWithRetry(ctx, fileURL)
				if err != nil {
					return nil, err
				}
				if resp.StatusCode != http.StatusOK {
					resp.Body.Close()
					return nil, fmt.Errorf("GET %s returned HTTP %d", fileURL, resp.StatusCode)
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
		Name:     torrentpack.CanonicalSubsetName(opts.RepoID, subsetName, rev),
		WebSeeds: webSeeds,
		Comment:  comment,
	})
	if err != nil {
		return nil, err
	}

	// Verify both exact file size (every file) and LFS/Xet SHA-256 digests reported by Hugging Face.
	manifestFiles := make([]manifest.FileEntry, 0, len(packRes.Files))
	for _, f := range packRes.Files {
		if wantSz, ok := expectedSize[f.Path]; ok && wantSz > 0 && f.SizeBytes != wantSz {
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

	m := &manifest.Manifest{
		SchemaVersion:   manifest.SchemaVersion,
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

// doWithRetry performs an HTTP GET with automatic Retry-After / exponential backoff on 429 and 5xx responses.
func (c *Client) doWithRetry(ctx context.Context, rawURL string) (*http.Response, error) {
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return nil, err
		}
		c.attachHeaders(req)
		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			lastErr = err
			if sErr := sleepWithContext(ctx, backoffDelay(attempt, "")); sErr != nil {
				return nil, sErr
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			ra := resp.Header.Get("Retry-After")
			status := resp.StatusCode
			resp.Body.Close()
			lastErr = fmt.Errorf("GET %s returned HTTP %d", rawURL, status)
			if sErr := sleepWithContext(ctx, backoffDelay(attempt, ra)); sErr != nil {
				return nil, sErr
			}
			continue
		}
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
