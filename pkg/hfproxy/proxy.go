// Package hfproxy implements a drop-in Hugging Face Hub HTTP API proxy (`HF_ENDPOINT`)
// so tools like transformers, huggingface_hub, vllm, and diffusers pull SHA-256 verified files
// via OpenFace's hybrid P2P BitTorrent + 16x parallel multi-range WebSeed engine.
package hfproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// P2PFileFetcher allows an optional native BitTorrent/DHT engine to supply verified
// individual files on demand (with exact BEP-52 piece alignment) before or after WebSeeds.
type P2PFileFetcher interface {
	FetchFile(ctx context.Context, entry *catalog.Entry, relPath, destPath string) error
}

// P2PTorrentFetcher is an optional extension implemented by p2p.Engine so raw cached
// .torrent bytes can be passed directly for zero-latency metadata resolution.
type P2PTorrentFetcher interface {
	FetchFileWithTorrent(ctx context.Context, entry *catalog.Entry, torrentBytes []byte, relPath, destPath string) error
}

// Server serves Hugging Face Hub compatible endpoints backed by local verified cache,
// native BitTorrent P2P swarm, and parallel multi-range WebSeed acceleration.
type Server struct {
	CatalogAPI       string // e.g. "http://127.0.0.1:8080" or "https://openface.co"
	CacheDir         string
	UpstreamHF       string
	AuthToken        string // Optional HF_TOKEN (sent strictly to huggingface.co only)
	Concurrency      int
	HTTPClient       *http.Client
	LocalStore       *catalog.Store
	P2P              P2PFileFetcher  // Optional embedded BitTorrent P2P engine
	TrustedWitnesses map[string]bool // Optional explicit Ed25519 witness key set (hex)
	AllowUnverified  bool            // Set true to bypass Ed25519 witness verification on remote catalogs
}

// NewServer constructs a high-speed drop-in HF_ENDPOINT compatibility proxy.
func NewServer(catalogAPI, cacheDir string, store *catalog.Store) (*Server, error) {
	cleanCache := filepath.Clean(cacheDir)
	if fi, err := os.Lstat(cleanCache); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("hfproxy: refusing symlink cache directory %q", cleanCache)
		}
		if !fi.IsDir() {
			return nil, fmt.Errorf("hfproxy: cache path %q is not a directory", cleanCache)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.MkdirAll(cleanCache, 0o700); err != nil {
		return nil, err
	}
	fi, err := os.Lstat(cleanCache)
	if err != nil {
		return nil, err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return nil, fmt.Errorf("hfproxy: cache directory %q is not a real directory", cleanCache)
	}
	return &Server{
		CatalogAPI:  strings.TrimRight(catalogAPI, "/"),
		CacheDir:    cleanCache,
		UpstreamHF:  "https://huggingface.co",
		Concurrency: fastfetch.DefaultConcurrency,
		HTTPClient:  &http.Client{Timeout: 0, CheckRedirect: fastfetch.SafeCheckRedirect},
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
		rawPath := strings.Trim(strings.TrimPrefix(r.URL.Path, prefix), "/")
		isTree := false
		treePrefix := ""
		repoID := rawPath

		if idx := strings.Index(rawPath, "/tree/"); idx >= 0 {
			isTree = true
			repoID = rawPath[:idx]
			afterTree := rawPath[idx+len("/tree/"):]
			if slash := strings.Index(afterTree, "/"); slash >= 0 {
				treePrefix = strings.Trim(afterTree[slash+1:], "/")
			}
		} else if idx := strings.Index(rawPath, "/revision/"); idx >= 0 {
			repoID = rawPath[:idx]
		}
		if repoID == "" || strings.Contains(repoID, "..") || strings.ContainsAny(repoID, "\\\r\n ") {
			http.NotFound(w, r)
			return
		}

		entry, ok := s.lookupEntry(r.Context(), repoType, repoID)
		if ok && len(entry.Manifest.Files) > 0 {
			if isTree {
				items := make([]map[string]any, 0, len(entry.Manifest.Files))
				for _, f := range entry.Manifest.Files {
					if treePrefix != "" && !strings.HasPrefix(f.Path, treePrefix+"/") && f.Path != treePrefix {
						continue
					}
					item := map[string]any{
						"type": "file",
						"oid":  f.SHA256,
						"size": f.SizeBytes,
						"path": f.Path,
					}
					if f.SHA256 != "" {
						item["lfs"] = map[string]any{
							"oid":  f.SHA256,
							"size": f.SizeBytes,
						}
					}
					items = append(items, item)
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-OpenFace-Source", "catalog")
				_ = json.NewEncoder(w).Encode(items)
				return
			}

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

	// 1. Strict cache path containment (prevents directory traversal and symlink escapes via rev or filePath).
	cachePath, err := s.localFilePath(repoType, repoID, rev, filePath)
	if err != nil {
		http.Error(w, "invalid repository path", http.StatusBadRequest)
		return
	}

	var expectedSHA string
	var matchedFile *manifest.FileEntry
	var candidates []string
	entry, hasEntry := s.lookupEntry(r.Context(), repoType, repoID)
	if hasEntry {
		for i := range entry.Manifest.Files {
			if entry.Manifest.Files[i].Path == filePath {
				matchedFile = &entry.Manifest.Files[i]
				expectedSHA = matchedFile.SHA256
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

	// Serve from local verified cache only when it is a real regular file (never a symlink)
	// and matches any known manifest size + SHA-256 sidecar/digest.
	if r.Method != http.MethodHead && verifyCachedHit(cachePath, matchedFile, expectedSHA) {
		w.Header().Set("X-OpenFace-Cache", "HIT")
		http.ServeFile(w, r, cachePath)
		return
	}

	hfURL := fmt.Sprintf("%s/%s/resolve/%s/%s", s.UpstreamHF, repoID, rev, filePath)
	if repoType == "dataset" {
		hfURL = fmt.Sprintf("%s/datasets/%s/resolve/%s/%s", s.UpstreamHF, repoID, rev, filePath)
	}
	candidates = append(candidates, hfURL)

	if r.Method == http.MethodHead {
		if matchedFile != nil {
			w.Header().Set("Content-Length", strconv.FormatInt(matchedFile.SizeBytes, 10))
			w.Header().Set("X-Linked-Size", strconv.FormatInt(matchedFile.SizeBytes, 10))
			if matchedFile.SHA256 != "" {
				w.Header().Set("ETag", `"`+matchedFile.SHA256+`"`)
				w.Header().Set("X-Linked-ETag", `"`+matchedFile.SHA256+`"`)
			}
			if entry.Manifest.Revision != "" {
				w.Header().Set("X-Repo-Commit", entry.Manifest.Revision)
			}
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("X-OpenFace-Source", "catalog")
			w.WriteHeader(http.StatusOK)
			return
		}
		s.proxyUpstreamHEAD(w, r, candidates[0])
		return
	}

	// 2. If native P2P engine is enabled and the swarm is healthy (>=3 seeders), prefer P2P first.
	p2pTried := false
	if s.P2P != nil && hasEntry && entry.HasTorrentBlob && entry.SeederCount >= 3 {
		p2pTried = true
		if err := s.fetchViaP2PVerified(r.Context(), entry, filePath, cachePath, expectedSHA); err == nil {
			w.Header().Set("X-OpenFace-Cache", "MISS-P2P-VERIFIED")
			http.ServeFile(w, r, cachePath)
			return
		} else {
			log.Printf("[hfproxy] P2P fetch fallback to parallel WebSeed for %s/%s: %v", repoID, filePath, err)
		}
	}

	// 3. Parallel multi-range HTTP/WebSeed accelerated fetch with mandatory SHA-256 verification.
	res, err := fastfetch.Download(r.Context(), fastfetch.Options{
		URLs:           candidates,
		DestPath:       cachePath,
		ExpectedSHA256: expectedSHA,
		Concurrency:    s.Concurrency,
		AuthToken:      s.AuthToken,
		HTTPClient:     s.HTTPClient,
	})
	if err != nil {
		// 4. Anti-shutdown failover: if upstream WebSeeds fail (origin offline/blocked),
		// always attempt P2P swarm recovery even with 1-2 seeders or DHT-only discovery.
		if !p2pTried && s.P2P != nil && hasEntry && entry.HasTorrentBlob {
			log.Printf("[hfproxy] WebSeeds unavailable for %s/%s (%v); attempting P2P swarm recovery...", repoID, filePath, err)
			if p2pErr := s.fetchViaP2PVerified(r.Context(), entry, filePath, cachePath, expectedSHA); p2pErr == nil {
				w.Header().Set("X-OpenFace-Cache", "MISS-P2P-FAILOVER")
				http.ServeFile(w, r, cachePath)
				return
			} else {
				log.Printf("[hfproxy] P2P failover also failed for %s/%s: %v", repoID, filePath, p2pErr)
			}
		}
		log.Printf("[hfproxy] fetch failed for %s@%s/%s: %v", repoID, rev, filePath, err)
		http.Error(w, fmt.Sprintf("openface proxy fetch failed: %v", err), http.StatusBadGateway)
		return
	}

	if res.SHA256Hex != "" {
		writeCacheSHASidecar(cachePath, res.SHA256Hex)
	}
	w.Header().Set("X-OpenFace-Cache", "MISS-VERIFIED")
	w.Header().Set("X-OpenFace-Chunks", fmt.Sprintf("%d", res.ParallelChunks))
	http.ServeFile(w, r, cachePath)
}

func (s *Server) fetchViaP2PVerified(ctx context.Context, entry *catalog.Entry, filePath, cachePath, expectedSHA string) error {
	if err := s.fetchViaP2P(ctx, entry, filePath, cachePath); err != nil {
		return err
	}
	if expectedSHA != "" {
		got, err := sha256File(cachePath)
		if err != nil {
			_ = os.Remove(cachePath)
			return err
		}
		if !strings.EqualFold(got, expectedSHA) {
			_ = os.Remove(cachePath)
			return fmt.Errorf("P2P SHA-256 mismatch for %s (got=%s want=%s)", filePath, got, expectedSHA)
		}
		writeCacheSHASidecar(cachePath, got)
	}
	return nil
}

func verifyCachedHit(cachePath string, matchedFile *manifest.FileEntry, expectedSHA string) bool {
	fi, err := os.Lstat(cachePath)
	if err != nil || !fi.Mode().IsRegular() {
		return false
	}
	if matchedFile != nil && matchedFile.SizeBytes >= 0 && fi.Size() != matchedFile.SizeBytes {
		_ = os.Remove(cachePath)
		_ = os.Remove(cachePath + ".sha256")
		return false
	}
	if expectedSHA != "" {
		if raw, err := os.ReadFile(cachePath + ".sha256"); err == nil {
			if strings.EqualFold(strings.TrimSpace(string(raw)), expectedSHA) {
				return true
			}
		}
		// Sidecar missing or stale (e.g. mutable "main" branch advanced): verify file hash once.
		got, err := sha256File(cachePath)
		if err != nil || !strings.EqualFold(got, expectedSHA) {
			_ = os.Remove(cachePath)
			_ = os.Remove(cachePath + ".sha256")
			return false
		}
		writeCacheSHASidecar(cachePath, got)
	}
	return true
}

func writeCacheSHASidecar(cachePath, shaHex string) {
	if shaHex == "" {
		return
	}
	_ = os.WriteFile(cachePath+".sha256", []byte(strings.ToLower(strings.TrimSpace(shaHex))+"\n"), 0o600)
}

func sha256File(path string) (string, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("not a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Server) fetchViaP2P(ctx context.Context, entry *catalog.Entry, filePath, cachePath string) error {
	if tf, ok := s.P2P.(P2PTorrentFetcher); ok && entry.HasTorrentBlob {
		if tb := s.lookupTorrentBytes(ctx, entry.Manifest.InfoHashV2); len(tb) > 0 {
			return tf.FetchFileWithTorrent(ctx, entry, tb, filePath, cachePath)
		}
	}
	return s.P2P.FetchFile(ctx, entry, filePath, cachePath)
}

func (s *Server) lookupTorrentBytes(ctx context.Context, infoHashV2 string) []byte {
	ih := strings.ToLower(strings.TrimSpace(infoHashV2))
	if len(ih) != 64 {
		return nil
	}
	if s.LocalStore != nil {
		if b, err := s.LocalStore.ReadTorrentBytes(ih); err == nil && len(b) > 0 {
			return b
		}
	}
	tCache := filepath.Join(s.CacheDir, "_torrents", ih+".torrent")
	if fi, err := os.Lstat(tCache); err == nil && fi.Mode().IsRegular() {
		if b, err := os.ReadFile(tCache); err == nil && len(b) > 0 {
			if _, gotV2, verr := torrentpack.VerifyTorrentInfoHashes(b); verr == nil && strings.EqualFold(gotV2, ih) {
				return b
			}
			_ = os.Remove(tCache)
		}
	}
	if s.CatalogAPI == "" {
		return nil
	}
	tCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(tCtx, http.MethodGet, fmt.Sprintf("%s/api/v1/torrents/%s.torrent", s.CatalogAPI, ih), nil)
	if err != nil {
		return nil
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		return nil
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil || len(raw) == 0 {
		return nil
	}
	if _, gotV2, err := torrentpack.VerifyTorrentInfoHashes(raw); err != nil || !strings.EqualFold(gotV2, ih) {
		return nil
	}
	_ = os.MkdirAll(filepath.Dir(tCache), 0o700)
	_ = os.WriteFile(tCache, raw, 0o600)
	return raw
}

func (s *Server) lookupEntry(ctx context.Context, repoType, repoID string) (*catalog.Entry, bool) {
	if s.LocalStore != nil {
		if e, ok := s.LocalStore.Get(repoType, repoID); ok {
			return e, true
		}
	}
	if s.CatalogAPI == "" {
		return nil, false
	}
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/api/v1/repos/%s/%s", s.CatalogAPI, repoType, repoID)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	if err != nil {
		return nil, false
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		return nil, false
	}
	defer resp.Body.Close()
	var e catalog.Entry
	if err := json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&e); err != nil {
		return nil, false
	}
	// Cryptographically bind returned manifest identity to the exact requested repo (defeats mirror substitution attacks).
	gotType := strings.ToLower(strings.TrimSpace(e.Manifest.RepoType))
	if gotType == "" {
		gotType = "model"
	}
	if !strings.EqualFold(strings.Trim(e.Manifest.RepoID, "/"), strings.Trim(repoID, "/")) || gotType != strings.ToLower(repoType) {
		log.Printf("[hfproxy] SECURITY: rejected substituted manifest for %s:%s (gateway returned %s:%s)", repoType, repoID, gotType, e.Manifest.RepoID)
		return nil, false
	}
	if !s.AllowUnverified {
		if e.Manifest.HasInvalidAttestation() {
			log.Printf("[hfproxy] SECURITY: rejected tampered manifest signature for %s", repoID)
			return nil, false
		}
		var trusted map[string]bool
		var enforce bool
		if len(s.TrustedWitnesses) > 0 {
			trusted = s.TrustedWitnesses
			enforce = true
		} else {
			trusted, enforce = manifest.ResolveTrustedWitnessKeys(s.CatalogAPI, "")
		}
		if enforce && (e.HasTorrentBlob || len(e.Manifest.Files) > 0) {
			if _, ok := e.Manifest.VerifyTrustedWitness(trusted); !ok {
				log.Printf("[hfproxy] SECURITY: rejected unverified manifest for %s from %s (no trusted Ed25519 witness signature)", repoID, s.CatalogAPI)
				return nil, false
			}
		}
	}
	return &e, true
}

func isHFTargetHost(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	h := strings.ToLower(u.Hostname())
	return h == "huggingface.co" || strings.HasSuffix(h, ".huggingface.co")
}

func (s *Server) proxyUpstreamGET(w http.ResponseWriter, r *http.Request, target string) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header.Set("User-Agent", "openface-proxy/1.0 (+https://openface.co)")
	if s.AuthToken != "" && isHFTargetHost(target) {
		req.Header.Set("Authorization", "Bearer "+s.AuthToken)
	}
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
	if s.AuthToken != "" && isHFTargetHost(target) {
		req.Header.Set("Authorization", "Bearer "+s.AuthToken)
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for _, h := range []string{"Content-Length", "Content-Type", "ETag", "X-Linked-Size", "X-Linked-ETag", "X-Repo-Commit"} {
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
	if rev == "" || rev == "." || rev == ".." || strings.Contains(rev, "..") || strings.ContainsAny(rev, "/\\\x00:") {
		return "", fmt.Errorf("invalid revision")
	}
	trimmedRepo := strings.Trim(repoID, "/")
	if trimmedRepo == "" || strings.ContainsAny(trimmedRepo, "\\\x00:") {
		return "", fmt.Errorf("invalid repo id")
	}
	for _, seg := range strings.Split(trimmedRepo, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, "..") {
			return "", fmt.Errorf("invalid repo id")
		}
	}
	cleanRepo := strings.ReplaceAll(trimmedRepo, "/", "--")
	if cleanRepo == "" || cleanRepo == "." || cleanRepo == ".." {
		return "", fmt.Errorf("invalid normalized repo id")
	}
	// Validate every path segment BEFORE cleaning so traversal payloads like "../../etc/passwd"
	// are rejected outright instead of being silently collapsed.
	if filePath == "" || strings.HasPrefix(filePath, "/") || strings.ContainsAny(filePath, "\\\x00:") {
		return "", fmt.Errorf("invalid file path")
	}
	segs := strings.Split(filePath, "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid file path segment")
		}
	}
	absRoot, err := filepath.Abs(s.CacheDir)
	if err != nil {
		return "", err
	}
	relParts := append([]string{absRoot, repoType, cleanRepo, rev}, segs...)
	target := filepath.Join(relParts...)
	if !strings.HasPrefix(target, absRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes cache root")
	}
	// Reject symlinks anywhere along existing directories or the target file itself.
	cur := absRoot
	for _, part := range relParts[1:] {
		cur = filepath.Join(cur, part)
		if fi, err := os.Lstat(cur); err == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return "", fmt.Errorf("symlink not allowed in cache path")
			}
		} else {
			break
		}
	}
	return target, nil
}
