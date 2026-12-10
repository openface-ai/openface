// Package hfproxy implements a drop-in Hugging Face Hub HTTP API proxy (`HF_ENDPOINT`)
// so tools like transformers, huggingface_hub, vllm, and diffusers pull SHA-256 verified files
// via OpenFace's hybrid P2P BitTorrent + 16x parallel multi-range WebSeed engine.
package hfproxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// P2PFileFetcher allows an optional native BitTorrent/DHT engine to supply verified
// individual files on demand (with exact BEP-52 piece alignment) before falling back to WebSeeds.
type P2PFileFetcher interface {
	FetchFile(ctx context.Context, entry *catalog.Entry, relPath, destPath string) error
}

// Server serves Hugging Face Hub compatible endpoints backed by local verified cache,
// native BitTorrent P2P swarm, and 16x parallel multi-range WebSeed acceleration.
type Server struct {
	CatalogAPI  string // e.g. "http://127.0.0.1:8080" or "https://openface.co"
	CacheDir    string
	UpstreamHF  string
	Concurrency int
	HTTPClient  *http.Client
	LocalStore  *catalog.Store
	P2P         P2PFileFetcher // Optional embedded BitTorrent P2P engine
}

// NewServer constructs a high-speed drop-in HF_ENDPOINT compatibility proxy.
func NewServer(catalogAPI, cacheDir string, store *catalog.Store) (*Server, error) {
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, err
	}
	return &Server{
		CatalogAPI:  strings.TrimRight(catalogAPI, "/"),
		CacheDir:    cacheDir,
		UpstreamHF:  "https://huggingface.co",
		Concurrency: fastfetch.DefaultConcurrency,
		HTTPClient:  &http.Client{Timeout: 0},
		LocalStore:  store,
	}, nil
}

// Handler returns the http.Handler implementing HF_ENDPOINT compatibility.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"openface-hf-proxy","parallel_webseed":true}`))
	})
	mux.HandleFunc("/api/models/", s.handleRepoMeta("model"))
	mux.HandleFunc("/api/datasets/", s.handleRepoMeta("dataset"))
	mux.HandleFunc("/", s.handleResolve)
	return mux
}

func (s *Server) handleRepoMeta(repoType string) http.HandlerFunc {
	prefix := "/api/models/"
	if repoType == "dataset" {
		prefix = "/api/datasets/"
	}
	return func(w http.ResponseWriter, r *http.Request) {
		repoID := strings.Trim(strings.TrimPrefix(r.URL.Path, prefix), "/")
		if idx := strings.Index(repoID, "/revision/"); idx >= 0 {
			repoID = repoID[:idx]
		}
		if repoID == "" || strings.Contains(repoID, "..") || strings.ContainsAny(repoID, "\\\r\n ") {
			http.NotFound(w, r)
			return
		}

		entry, ok := s.lookupEntry(repoType, repoID)
		if ok && len(entry.Manifest.Files) > 0 {
			siblings := make([]map[string]any, 0, len(entry.Manifest.Files))
			for _, f := range entry.Manifest.Files {
				siblings = append(siblings, map[string]any{
					"rfilename": f.Path,
					"size":      f.SizeBytes,
					"lfs": map[string]any{
						"sha256": f.SHA256,
						"size":   f.SizeBytes,
					},
				})
			}
			resp := map[string]any{
				"id":       entry.Manifest.RepoID,
				"modelId":  entry.Manifest.RepoID,
				"sha":      entry.Manifest.Revision,
				"tags":     entry.Manifest.Tags,
				"siblings": siblings,
				"openface": map[string]any{
					"infohash_v2": entry.Manifest.InfoHashV2,
					"magnet_uri":  entry.Manifest.MagnetURI,
					"health":      entry.Health,
					"seeders":     entry.SeederCount,
				},
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-OpenFace-Source", "catalog")
			_ = json.NewEncoder(w).Encode(resp)
			return
		}

		s.proxyUpstreamGET(w, r, s.UpstreamHF+r.URL.RequestURI())
	}
}

func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	repoType := "model"
	if strings.HasPrefix(p, "datasets/") {
		repoType = "dataset"
		p = strings.TrimPrefix(p, "datasets/")
	}

	parts := strings.SplitN(p, "/resolve/", 2)
	if len(parts) != 2 {
		http.NotFound(w, r)
		return
	}
	repoID := parts[0]
	rest := strings.SplitN(parts[1], "/", 2)
	if len(rest) != 2 {
		http.NotFound(w, r)
		return
	}
	rev, filePath := rest[0], rest[1]

	// 1. Strict cache path containment (prevents directory traversal via rev or filePath).
	cachePath, err := s.localFilePath(repoType, repoID, rev, filePath)
	if err != nil {
		http.Error(w, "invalid repository path", http.StatusBadRequest)
		return
	}
	if fi, err := os.Stat(cachePath); err == nil && fi.Mode().IsRegular() {
		w.Header().Set("X-OpenFace-Cache", "HIT")
		http.ServeFile(w, r, cachePath)
		return
	}

	var expectedSHA string
	var candidates []string
	entry, hasEntry := s.lookupEntry(repoType, repoID)
	if hasEntry {
		for _, f := range entry.Manifest.Files {
			if f.Path == filePath {
				expectedSHA = f.SHA256
				break
			}
		}
		canonRoot := torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision)
		for _, ws := range entry.Manifest.WebSeeds {
			if strings.HasPrefix(ws, "https://") || strings.HasPrefix(ws, "http://") {
				base := strings.TrimRight(ws, "/")
				if strings.Contains(base, "/ws/") {
					candidates = append(candidates, base+"/"+canonRoot+"/"+filePath)
				} else {
					candidates = append(candidates, base+"/"+filePath)
				}
			}
		}
	}

	hfURL := fmt.Sprintf("%s/%s/resolve/%s/%s", s.UpstreamHF, repoID, rev, filePath)
	if repoType == "dataset" {
		hfURL = fmt.Sprintf("%s/datasets/%s/resolve/%s/%s", s.UpstreamHF, repoID, rev, filePath)
	}
	candidates = append(candidates, hfURL)

	if r.Method == http.MethodHead {
		s.proxyUpstreamHEAD(w, r, candidates[0])
		return
	}

	// 2. If native P2P engine is enabled and the swarm is healthy, attempt selective P2P file fetch first.
	if s.P2P != nil && hasEntry && entry.SeederCount >= 3 {
		if err := s.P2P.FetchFile(r.Context(), entry, filePath, cachePath); err == nil {
			w.Header().Set("X-OpenFace-Cache", "MISS-P2P-VERIFIED")
			http.ServeFile(w, r, cachePath)
			return
		} else {
			log.Printf("[hfproxy] P2P fetch fallback to parallel WebSeed for %s/%s: %v", repoID, filePath, err)
		}
	}

	// 3. 16x Parallel Multi-Range HTTP/WebSeed accelerated fetch with mandatory SHA-256 verification.
	res, err := fastfetch.Download(r.Context(), fastfetch.Options{
		URLs:           candidates,
		DestPath:       cachePath,
		ExpectedSHA256: expectedSHA,
		Concurrency:    s.Concurrency,
		HTTPClient:     s.HTTPClient,
	})
	if err != nil {
		log.Printf("[hfproxy] fetch failed for %s@%s/%s: %v", repoID, rev, filePath, err)
		http.Error(w, fmt.Sprintf("openface proxy fetch failed: %v", err), http.StatusBadGateway)
		return
	}

	w.Header().Set("X-OpenFace-Cache", "MISS-VERIFIED")
	w.Header().Set("X-OpenFace-Chunks", fmt.Sprintf("%d", res.ParallelChunks))
	http.ServeFile(w, r, cachePath)
}

func (s *Server) lookupEntry(repoType, repoID string) (*catalog.Entry, bool) {
	if s.LocalStore != nil {
		if e, ok := s.LocalStore.Get(repoType, repoID); ok {
			return e, true
		}
	}
	if s.CatalogAPI == "" {
		return nil, false
	}
	u := fmt.Sprintf("%s/api/v1/repos/%s/%s", s.CatalogAPI, repoType, repoID)
	resp, err := s.HTTPClient.Get(u)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		return nil, false
	}
	defer resp.Body.Close()
	var e catalog.Entry
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		return nil, false
	}
	return &e, true
}

func (s *Server) proxyUpstreamGET(w http.ResponseWriter, r *http.Request, target string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header.Set("User-Agent", "openface-proxy/1.0 (+https://openface.co)")
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("X-OpenFace-Source", "upstream-fallback")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) proxyUpstreamHEAD(w http.ResponseWriter, r *http.Request, target string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodHead, target, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for _, h := range []string{"Content-Length", "Content-Type", "ETag", "X-Linked-Size", "X-Linked-ETag"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
}

func (s *Server) localFilePath(repoType, repoID, rev, filePath string) (string, error) {
	if repoType != "model" && repoType != "dataset" {
		return "", fmt.Errorf("invalid repo type")
	}
	if rev == "" || strings.Contains(rev, "..") || strings.ContainsAny(rev, `/\`) {
		return "", fmt.Errorf("invalid revision")
	}
	if strings.Contains(repoID, "..") || repoID == "" {
		return "", fmt.Errorf("invalid repo id")
	}
	cleanRepo := strings.ReplaceAll(strings.Trim(repoID, "/"), "/", "--")
	if strings.ContainsAny(cleanRepo, `/\`) || cleanRepo == "" || cleanRepo == "." {
		return "", fmt.Errorf("invalid normalized repo id")
	}
	cleanRel := filepath.Clean(filepath.FromSlash("/" + filePath))
	cleanRel = strings.TrimPrefix(cleanRel, string(filepath.Separator))
	if cleanRel == "" || cleanRel == "." || strings.HasPrefix(cleanRel, "..") {
		return "", fmt.Errorf("invalid file path")
	}
	absRoot, err := filepath.Abs(s.CacheDir)
	if err != nil {
		return "", err
	}
	target := filepath.Join(absRoot, repoType, cleanRepo, rev, cleanRel)
	if !strings.HasPrefix(target, absRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes cache root")
	}
	return target, nil
}
