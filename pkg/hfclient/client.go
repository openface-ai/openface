// Package hfclient provides zero-disk streaming indexing of Hugging Face repositories
// into canonical OpenFace BitTorrent v2/hybrid archives and manifests.
package hfclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 24,
				IdleConnTimeout:     60 * time.Second,
			},
			Timeout: 0, // Streaming multi-GB model files must not hit a short global client timeout.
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

// FetchRepoTree lists all files recursively in a HF repository at a specific revision.
func (c *Client) FetchRepoTree(ctx context.Context, repoType, repoID, revision string) ([]TreeEntry, error) {
	prefix := "models"
	if repoType == "dataset" {
		prefix = "datasets"
	}
	if revision == "" {
		revision = "main"
	}
	u := fmt.Sprintf("%s/api/%s/%s/tree/%s?recursive=true",
		strings.TrimRight(c.BaseURL, "/"), prefix, repoID, url.PathEscape(revision))
	resp, err := c.doWithRetry(ctx, u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("hf tree %s returned %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var all []TreeEntry
	if err := json.NewDecoder(resp.Body).Decode(&all); err != nil {
		return nil, err
	}
	var files []TreeEntry
	for _, entry := range all {
		if entry.Type == "file" {
			files = append(files, entry)
		}
	}
	return files, nil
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
	RepoType       string // "model" or "dataset"
	RepoID         string
	Revision       string // optional; defaults to latest commit SHA
	Tier           int
	MaxTotalSize   int64  // optional safety cap in bytes (0 = unlimited)
	WebSeedGateway string // e.g. "https://openface.co" for BEP-19 multi-file 302 WebSeed redirect
	ExtraSeeds     []string
	OnFileStart    func(path string, size int64, index, total int)
	OnFileProgress func(path string, done, total int64, bytesPerSec float64)
}

// IndexResult bundles the generated canonical torrent and OpenFace manifest.
type IndexResult struct {
	Pack     *torrentpack.PackResult
	Manifest *manifest.Manifest
}

// StreamIndexRepo fetches repo metadata & file tree, streams every file in RAM (zero disk writes),
// verifies every LFS/Xet SHA-256 checksum against HF's tree metadata, and produces a canonical
// Hybrid BitTorrent v1+v2 .torrent + signed-ready Manifest v1.
func (c *Client) StreamIndexRepo(ctx context.Context, opts IndexOptions) (*IndexResult, error) {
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

	entries, err := c.FetchRepoTree(ctx, repoType, opts.RepoID, rev)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("hfclient: repository %s@%s has no files", opts.RepoID, rev)
	}

	var totalSize int64
	expectedLFS := make(map[string]string)
	for _, e := range entries {
		sz := e.Size
		if e.LFS != nil && e.LFS.Size > 0 {
			sz = e.LFS.Size
			expectedLFS[e.Path] = strings.ToLower(e.LFS.OID)
		}
		totalSize += sz
	}
	if opts.MaxTotalSize > 0 && totalSize > opts.MaxTotalSize {
		return nil, fmt.Errorf("hfclient: repo size %d exceeds max limit %d bytes", totalSize, opts.MaxTotalSize)
	}

	specs := make([]torrentpack.FileSpec, 0, len(entries))
	for i, e := range entries {
		entry := e
		idx := i + 1
		sz := entry.Size
		if entry.LFS != nil && entry.LFS.Size > 0 {
			sz = entry.LFS.Size
		}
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
		// openface-api /ws/... issues a zero-bandwidth HTTP 302 straight to Hugging Face/mirrors!
		webSeeds = append(webSeeds, fmt.Sprintf("%s/ws/%s/%s/%s/", gw, repoType, opts.RepoID, url.PathEscape(rev)))
	}
	webSeedBase := c.ResolveBaseURL(repoType, opts.RepoID, rev)
	webSeeds = append(webSeeds, webSeedBase)
	webSeeds = append(webSeeds, opts.ExtraSeeds...)

	packRes, err := torrentpack.PackStream(specs, torrentpack.PackOptions{
		Name:     torrentpack.CanonicalRepoName(opts.RepoID, rev),
		WebSeeds: webSeeds,
		Comment:  fmt.Sprintf("OpenFace canonical archive of %s@%s (https://openface.co)", opts.RepoID, rev),
	})
	if err != nil {
		return nil, err
	}

	// Verify LFS/Xet SHA-256 digests reported by Hugging Face against streamed bytes.
	manifestFiles := make([]manifest.FileEntry, 0, len(packRes.Files))
	for _, f := range packRes.Files {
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
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         opts.RepoID,
		RepoType:       repoType,
		Revision:       rev,
		UpstreamURL:    upstreamURL,
		License:        lic,
		Tier:           opts.Tier,
		Tags:           meta.Tags,
		TotalSizeBytes: packRes.TotalBytes,
		PieceLength:    packRes.PieceLength,
		InfoHashV1:     packRes.InfoHashV1,
		InfoHashV2:     packRes.InfoHashV2,
		MagnetURI:      packRes.MagnetURI,
		WebSeeds:       webSeeds,
		Trackers:       torrentpack.DefaultTrackers,
		Files:          manifestFiles,
		Security:       manifest.AuditSecurity(manifestFiles),
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}

	return &IndexResult{Pack: packRes, Manifest: m}, nil
}

func (c *Client) attachHeaders(req *http.Request) {
	req.Header.Set("User-Agent", "openface-indexer/1.0 (+https://openface.co)")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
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
