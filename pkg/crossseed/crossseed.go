// Package crossseed scans arbitrary local directories (PirateFace, ModelScope,
// LM Studio, Ollama/llama.cpp, ComfyUI, NAS archives, etc.), pre-filters by exact
// byte size against an Ed25519-verified OpenFace catalog snapshot, verifies SHA-256
// digests with a persistent (path, size, mtime) disk cache, and stages zero-copy
// symlink trees for immediate read-only P2P seeding.
package crossseed

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	sha256simd "github.com/minio/sha256-simd"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/snapshotcache"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// DefaultMinAnchorBytes is the minimum byte size for a matched file to anchor a
// repository match on its own. Smaller files (e.g. LICENSE, config.json) only
// attach when co-located with an already-anchored weight/data file of the same repo.
const DefaultMinAnchorBytes int64 = 1 << 20 // 1 MiB

// ScanOptions configures directory scanning and safety guards.
type ScanOptions struct {
	Dirs           []string
	HashCachePath  string
	FollowSymlinks bool  // Default false: skips symlinks to prevent traversal loops/escapes
	MinAnchorBytes int64 // Default DefaultMinAnchorBytes (1 MiB)
	OnProgress     func(hashedFiles int, hashedBytes int64, currentPath string)
}

// MatchedFile pairs a verified manifest relative path with its local absolute path.
type MatchedFile struct {
	ManifestPath string `json:"manifest_path"`
	LocalPath    string `json:"local_path"`
	SizeBytes    int64  `json:"size_bytes"`
	SHA256       string `json:"sha256"`
}

// RepoMatch describes one verified catalog repository matched on local disk.
type RepoMatch struct {
	Entry           catalog.Entry `json:"-"`
	RepoID          string        `json:"repo_id"`
	RepoType        string        `json:"repo_type"`
	Subset          string        `json:"subset,omitempty"`
	Revision        string        `json:"revision"`
	InfoHashV1      string        `json:"infohash_v1,omitempty"`
	InfoHashV2      string        `json:"infohash_v2"`
	MatchedFiles    []MatchedFile `json:"matched_files"`
	MatchedBytes    int64         `json:"matched_bytes"`
	TotalFiles      int           `json:"total_files"`
	TotalBytes      int64         `json:"total_bytes"`
	FullMatch       bool          `json:"full_match"`
	CoveredSliceIDs []string      `json:"covered_slice_ids,omitempty"`
}

// ScanStats summarizes a cross-seed directory scan.
type ScanStats struct {
	FilesVisited   int   `json:"files_visited"`
	SizeCandidates int   `json:"size_candidates"`
	FilesHashed    int   `json:"files_hashed"`
	CacheHits      int   `json:"cache_hits"`
	BytesHashed    int64 `json:"bytes_hashed"`
	MatchedRepos   int   `json:"matched_repos"`
	FullRepos      int   `json:"full_repos"`
	MatchedBytes   int64 `json:"matched_bytes"`
}

// ScanResult combines all verified matches and scan telemetry.
type ScanResult struct {
	Matches []RepoMatch `json:"matches"`
	Stats   ScanStats   `json:"stats"`
}

type cachedFileHash struct {
	Size    int64  `json:"size"`
	ModUnix int64  `json:"mod_unix"`
	SHA256  string `json:"sha256"`
}

type localFileRecord struct {
	absPath string
	size    int64
	sha256  string
}

// Scan walks opts.Dirs, pre-filters regular files by exact byte size against idx,
// verifies SHA-256 digests, enforces the anchor guard to prevent tiny-file collisions,
// and returns verified full and partial repository matches.
func Scan(idx *snapshotcache.FileIndex, opts ScanOptions) (*ScanResult, error) {
	return ScanContext(context.Background(), idx, opts)
}

// ScanContext is the context-aware version of Scan, allowing callers (such as CLI Ctrl+C
// or `openface ui`) to cancel multi-TB directory scans and per-file SHA-256 hashing cleanly.
func ScanContext(ctx context.Context, idx *snapshotcache.FileIndex, opts ScanOptions) (*ScanResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if idx == nil {
		return nil, fmt.Errorf("crossseed: file index is required")
	}
	if len(opts.Dirs) == 0 {
		return nil, fmt.Errorf("crossseed: at least one directory is required")
	}
	minAnchor := opts.MinAnchorBytes
	if minAnchor <= 0 {
		minAnchor = DefaultMinAnchorBytes
	}

	hashCache := loadHashCache(opts.HashCachePath)
	cacheDirty := false
	flushCache := func() {
		if cacheDirty && strings.TrimSpace(opts.HashCachePath) != "" {
			_ = saveHashCache(opts.HashCachePath, hashCache)
			cacheDirty = false
		}
	}

	res := &ScanResult{}
	seenPaths := make(map[string]bool)
	visitedDirs := make(map[string]bool)

	type hashCandidate struct {
		absPath string
		size    int64
		modUnix int64
		sha256  string
	}
	var candidates []hashCandidate
	var toHash []int

	var walkRoot func(root string) error
	walkRoot = func(root string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		absRoot, err := filepath.Abs(expandHome(root))
		if err != nil {
			return err
		}
		fi, err := os.Stat(absRoot)
		if err != nil {
			return fmt.Errorf("stat %s: %w", root, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("%s is not a directory", root)
		}
		realRoot, err := filepath.EvalSymlinks(absRoot)
		if err != nil {
			realRoot = absRoot
		}
		if visitedDirs[realRoot] {
			return nil
		}
		visitedDirs[realRoot] = true

		return filepath.WalkDir(absRoot, func(path string, d os.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil {
				// Skip unreadable files/dirs gracefully instead of aborting a multi-TB NAS scan.
				return nil
			}
			if path == absRoot {
				return nil
			}
			// Skip internal OpenFace staging directories and BEP-47 .pad directories
			// so scans never self-match staging trees or waste I/O hashing sparse pad files.
			baseName := d.Name()
			if d.IsDir() && (baseName == ".openface" || baseName == "seed-links" || baseName == ".git" || baseName == ".pad") {
				return filepath.SkipDir
			}

			isSymlink := d.Type()&os.ModeSymlink != 0
			if isSymlink && !opts.FollowSymlinks {
				return nil
			}

			var info os.FileInfo
			if isSymlink {
				st, err := os.Stat(path)
				if err != nil {
					return nil
				}
				if st.IsDir() {
					return walkRoot(path)
				}
				info = st
			} else {
				if d.IsDir() {
					return nil
				}
				if !d.Type().IsRegular() {
					return nil
				}
				st, err := d.Info()
				if err != nil {
					return nil
				}
				info = st
			}

			if !info.Mode().IsRegular() || info.Size() <= 0 {
				return nil
			}
			res.Stats.FilesVisited++

			// Exact byte-size pre-filter: skip hashing unless a verified catalog entry has this exact size.
			if len(idx.BySize[info.Size()]) == 0 {
				return nil
			}
			res.Stats.SizeCandidates++

			absPath, err := filepath.Abs(path)
			if err != nil {
				absPath = path
			}
			dedupPath := absPath
			if isSymlink {
				if real, rerr := filepath.EvalSymlinks(absPath); rerr == nil {
					dedupPath = real
				}
			}
			if seenPaths[dedupPath] {
				return nil
			}
			seenPaths[dedupPath] = true

			modUnix := info.ModTime().UnixNano()
			candIdx := len(candidates)
			cand := hashCandidate{
				absPath: absPath,
				size:    info.Size(),
				modUnix: modUnix,
			}
			if cached, ok := hashCache[absPath]; ok && cached.Size == info.Size() && cached.ModUnix == modUnix && len(cached.SHA256) == 64 {
				cand.sha256 = cached.SHA256
				res.Stats.CacheHits++
			} else {
				toHash = append(toHash, candIdx)
			}
			candidates = append(candidates, cand)
			return nil
		})
	}

	for _, dir := range opts.Dirs {
		if err := ctx.Err(); err != nil {
			flushCache()
			return nil, err
		}
		if strings.TrimSpace(dir) == "" {
			continue
		}
		if err := walkRoot(dir); err != nil {
			flushCache()
			return nil, err
		}
	}

	// Hash uncached size-matched candidates in parallel across min(4, runtime.NumCPU()) workers
	// using sha256-simd and reusable 512 KiB read buffers, while preserving deterministic order.
	if len(toHash) > 0 {
		workers := runtime.NumCPU()
		if workers > 4 {
			workers = 4
		}
		if workers < 1 {
			workers = 1
		}
		if workers > len(toHash) {
			workers = len(toHash)
		}

		hashCtx, hashCancel := context.WithCancel(ctx)
		defer hashCancel()

		var next atomic.Int64
		var progMu sync.Mutex
		var startedFiles int
		var completedBytes int64
		var cancelErr error
		var cancelOnce sync.Once
		recordCancel := func(err error) {
			cancelOnce.Do(func() {
				cancelErr = err
				hashCancel()
			})
		}

		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				h := sha256simd.New()
				buf := make([]byte, 512<<10) // 512 KiB sequential read buffer
				for {
					if err := hashCtx.Err(); err != nil {
						recordCancel(err)
						return
					}
					pos := int(next.Add(1) - 1)
					if pos >= len(toHash) {
						return
					}
					ci := toHash[pos]
					cand := &candidates[ci]

					if opts.OnProgress != nil {
						progMu.Lock()
						if err := hashCtx.Err(); err != nil {
							progMu.Unlock()
							recordCancel(err)
							return
						}
						startedFiles++
						opts.OnProgress(startedFiles, completedBytes, cand.absPath)
						progMu.Unlock()
						if err := hashCtx.Err(); err != nil {
							recordCancel(err)
							return
						}
					}

					sumHex, herr := hashRegularFileWithBuf(hashCtx, cand.absPath, h, buf)
					if herr != nil {
						if errors.Is(herr, context.Canceled) || errors.Is(herr, context.DeadlineExceeded) {
							recordCancel(herr)
							return
						}
						// Skip unreadable/vanished candidate gracefully.
						continue
					}
					cand.sha256 = sumHex
					progMu.Lock()
					completedBytes += cand.size
					progMu.Unlock()
				}
			}()
		}
		wg.Wait()

		// Persist any newly hashed candidates in deterministic order even on cancellation.
		for _, ci := range toHash {
			cand := candidates[ci]
			if cand.sha256 == "" {
				continue
			}
			res.Stats.FilesHashed++
			res.Stats.BytesHashed += cand.size
			hashCache[cand.absPath] = cachedFileHash{
				Size:    cand.size,
				ModUnix: cand.modUnix,
				SHA256:  cand.sha256,
			}
			cacheDirty = true
		}

		if cancelErr != nil {
			flushCache()
			return nil, cancelErr
		}
		if err := ctx.Err(); err != nil {
			flushCache()
			return nil, err
		}
	}

	flushCache()

	// Collect matched local files strictly in deterministic walk order.
	matchedLocal := make([]localFileRecord, 0, len(candidates))
	for _, cand := range candidates {
		if cand.sha256 != "" && len(idx.BySHA256[cand.sha256]) > 0 {
			matchedLocal = append(matchedLocal, localFileRecord{
				absPath: cand.absPath,
				size:    cand.size,
				sha256:  cand.sha256,
			})
		}
	}

	// Pass 1: Anchor repositories using files >= minAnchor (or repos whose total size < minAnchor
	// where the largest file in that repo matches), recording inferred repo root directories.
	type repoAcc struct {
		entry      *catalog.Entry
		anchorDirs map[string]bool
		byRelPath  map[string]MatchedFile
	}
	byRepo := make(map[string]*repoAcc)

	ensureAcc := func(e *catalog.Entry) *repoAcc {
		ih := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
		acc, ok := byRepo[ih]
		if !ok {
			acc = &repoAcc{
				entry:      e,
				anchorDirs: make(map[string]bool),
				byRelPath:  make(map[string]MatchedFile),
			}
			byRepo[ih] = acc
		}
		return acc
	}

	// Track which repos have small total size (e.g. unit-test fixtures or tiny adapter repos < minAnchor)
	// so their largest file can still act as an anchor if it uniquely identifies the repo.
	for _, lf := range matchedLocal {
		refs := idx.BySHA256[lf.sha256]
		for _, ref := range refs {
			if ref.File.SizeBytes != lf.size {
				continue
			}
			isAnchor := (lf.size >= minAnchor && !isSharedTokenizerOrMetadata(ref.File.Path, lf.size)) ||
				(ref.Entry.Manifest.TotalSizeBytes < minAnchor && len(refs) == 1)
			if !isAnchor {
				continue
			}
			acc := ensureAcc(ref.Entry)
			rel := normalizeRel(ref.File.Path)
			if _, exists := acc.byRelPath[rel]; !exists {
				acc.byRelPath[rel] = MatchedFile{
					ManifestPath: rel,
					LocalPath:    lf.absPath,
					SizeBytes:    lf.size,
					SHA256:       lf.sha256,
				}
			}
			if rootDir := inferLocalRepoRoot(lf.absPath, rel); rootDir != "" {
				acc.anchorDirs[rootDir] = true
			}
		}
	}

	// Pass 2: Attach co-located small files (< minAnchor, such as config.json / tokenizer.json / README.md)
	// strictly when they reside inside an already-anchored repository root directory.
	for _, lf := range matchedLocal {
		refs := idx.BySHA256[lf.sha256]
		for _, ref := range refs {
			if ref.File.SizeBytes != lf.size {
				continue
			}
			ih := strings.ToLower(strings.TrimSpace(ref.Entry.Manifest.InfoHashV2))
			acc, anchored := byRepo[ih]
			if !anchored {
				continue
			}
			rel := normalizeRel(ref.File.Path)
			if _, exists := acc.byRelPath[rel]; exists {
				continue
			}
			localRoot := inferLocalRepoRoot(lf.absPath, rel)
			if localRoot == "" || !acc.anchorDirs[localRoot] {
				continue
			}
			acc.byRelPath[rel] = MatchedFile{
				ManifestPath: rel,
				LocalPath:    lf.absPath,
				SizeBytes:    lf.size,
				SHA256:       lf.sha256,
			}
		}
	}

	// Finalize verified RepoMatch objects with honest full-match and covered-slice computation.
	matches := make([]RepoMatch, 0, len(byRepo))
	for _, acc := range byRepo {
		if len(acc.byRelPath) == 0 {
			continue
		}
		files := make([]MatchedFile, 0, len(acc.byRelPath))
		matchedPaths := make(map[string]bool, len(acc.byRelPath))
		var matchedBytes int64
		for _, mf := range acc.byRelPath {
			files = append(files, mf)
			matchedPaths[mf.ManifestPath] = true
			matchedBytes += mf.SizeBytes
		}
		sort.Slice(files, func(i, j int) bool {
			return files[i].ManifestPath < files[j].ManifestPath
		})

		m := acc.entry.Manifest
		nonEmptyTotal := 0
		var emptyPaths []string
		for _, mf := range m.Files {
			if mf.SizeBytes > 0 {
				nonEmptyTotal++
			} else if p := normalizeRel(mf.Path); p != "" {
				emptyPaths = append(emptyPaths, p)
			}
		}
		fullMatch := nonEmptyTotal > 0 && len(files) >= nonEmptyTotal
		if fullMatch && len(emptyPaths) > 0 {
			// Include 0-byte manifest files (e.g. empty __init__.py / .gitkeep) as synthetic
			// empty placeholders so StageMatch + SeedExistingLocal verify 100% of manifest files.
			for _, ep := range emptyPaths {
				if !matchedPaths[ep] {
					files = append(files, MatchedFile{
						ManifestPath: ep,
						LocalPath:    "",
						SizeBytes:    0,
					})
					matchedPaths[ep] = true
				}
			}
			sort.Slice(files, func(i, j int) bool {
				return files[i].ManifestPath < files[j].ManifestPath
			})
		}
		var coveredSlices []string
		if !fullMatch && len(m.Files) > 0 {
			slices, _ := catalog.ComputeSlices(m.Files)
			for _, sl := range slices {
				allCovered := true
				for idx := sl.FileStart; idx < sl.FileEnd && idx < len(m.Files); idx++ {
					if m.Files[idx].SizeBytes <= 0 {
						continue
					}
					p := normalizeRel(m.Files[idx].Path)
					if !matchedPaths[p] {
						allCovered = false
						break
					}
				}
				if allCovered {
					coveredSlices = append(coveredSlices, sl.SliceID)
				}
			}
		}

		rm := RepoMatch{
			Entry:           *acc.entry,
			RepoID:          m.RepoID,
			RepoType:        m.RepoType,
			Subset:          m.Subset,
			Revision:        m.Revision,
			InfoHashV1:      strings.ToLower(strings.TrimSpace(m.InfoHashV1)),
			InfoHashV2:      strings.ToLower(strings.TrimSpace(m.InfoHashV2)),
			MatchedFiles:    files,
			MatchedBytes:    matchedBytes,
			TotalFiles:      len(m.Files),
			TotalBytes:      m.TotalSizeBytes,
			FullMatch:       fullMatch,
			CoveredSliceIDs: coveredSlices,
		}
		matches = append(matches, rm)
		res.Stats.MatchedBytes += matchedBytes
		if fullMatch {
			res.Stats.FullRepos++
		}
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].FullMatch != matches[j].FullMatch {
			return matches[i].FullMatch
		}
		if matches[i].MatchedBytes != matches[j].MatchedBytes {
			return matches[i].MatchedBytes > matches[j].MatchedBytes
		}
		return matches[i].RepoID < matches[j].RepoID
	})
	res.Matches = matches
	res.Stats.MatchedRepos = len(matches)
	return res, nil
}

// StageOptions controls how StageMatchWithOptions links local files into the staging tree.
type StageOptions struct {
	// PreferHardlinks attempts zero-copy hardlinks first (ideal for containerized BitTorrent
	// clients using --remote-save-dir where host-absolute symlinks break inside containers).
	PreferHardlinks bool
	// PreferRelativeSymlinks uses relative symlinks instead of absolute paths whenever a
	// same-volume relative path exists.
	PreferRelativeSymlinks bool
}

// StageStats summarizes how files were staged into the zero-copy tree.
type StageStats struct {
	Hardlinked       int
	RelativeSymlinks int
	AbsoluteSymlinks int
	CopiedDuplicates int
	CrossDevice      bool
}

// StageMatch builds a zero-copy symlink tree under <stageBaseDir>/<torrentName>/ for every
// matched file (falling back to hardlinks on platforms restricting symlinks).
// It enforces strict path containment so untrusted manifest paths can never escape stageBaseDir.
func StageMatch(stageBaseDir, torrentName string, files []MatchedFile) (string, error) {
	linkRoot, _, err := StageMatchWithOptions(stageBaseDir, torrentName, files, StageOptions{})
	return linkRoot, err
}

// StageMatchWithOptions builds a zero-copy staging tree under <stageBaseDir>/<torrentName>/
// with configurable hardlink / relative-symlink preference (for Docker / --remote-save-dir).
func StageMatchWithOptions(stageBaseDir, torrentName string, files []MatchedFile, opts StageOptions) (string, StageStats, error) {
	var stats StageStats
	if torrentName == "" || strings.Contains(torrentName, "..") || strings.ContainsAny(torrentName, `/\`) {
		return "", stats, fmt.Errorf("crossseed: unsafe torrent name %q", torrentName)
	}
	absBase, err := filepath.Abs(stageBaseDir)
	if err != nil {
		return "", stats, err
	}
	if err := os.MkdirAll(absBase, 0o755); err != nil {
		return "", stats, err
	}
	if realBase, rerr := filepath.EvalSymlinks(absBase); rerr == nil && realBase != "" {
		absBase = realBase
	}
	linkRoot := filepath.Join(absBase, torrentName)
	if linfo, lerr := os.Lstat(linkRoot); lerr == nil && linfo.Mode()&os.ModeSymlink != 0 {
		return "", stats, fmt.Errorf("crossseed: refusing symlinked staging root %s", linkRoot)
	}
	if err := os.MkdirAll(linkRoot, 0o755); err != nil {
		return "", stats, err
	}
	if realRoot, rerr := filepath.EvalSymlinks(linkRoot); rerr == nil && realRoot != "" {
		linkRoot = realRoot
	}

	seenSources := make(map[string]bool, len(files))
	for _, mf := range files {
		dst, err := safeJoinUnder(linkRoot, mf.ManifestPath)
		if err != nil {
			return "", stats, fmt.Errorf("crossseed: unsafe manifest path %q: %w", mf.ManifestPath, err)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return "", stats, err
		}
		if mf.SizeBytes == 0 && strings.TrimSpace(mf.LocalPath) == "" {
			if fi, lErr := os.Lstat(dst); lErr == nil && fi.Mode().IsRegular() && fi.Size() == 0 {
				continue
			}
			if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", stats, fmt.Errorf("crossseed: remove existing destination %s: %w", dst, err)
			}
			ef, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
			if err != nil {
				if errors.Is(err, os.ErrExist) {
					if fi, lErr := os.Lstat(dst); lErr == nil && fi.Mode().IsRegular() && fi.Size() == 0 {
						continue
					}
				}
				return "", stats, fmt.Errorf("crossseed: create empty file %s: %w", dst, err)
			}
			if err := ef.Close(); err != nil {
				return "", stats, fmt.Errorf("crossseed: create empty file %s: %w", dst, err)
			}
			continue
		}
		src, err := filepath.Abs(mf.LocalPath)
		if err != nil {
			return "", stats, err
		}
		realSrc, err := filepath.EvalSymlinks(src)
		if err != nil {
			realSrc = src
		}
		srcInfo, err := os.Stat(realSrc)
		if err != nil || !srcInfo.Mode().IsRegular() {
			return "", stats, fmt.Errorf("crossseed: missing regular file %s", src)
		}
		// Idempotent staging: if dst is already linked to the exact same source file (and
		// this source hasn't already been linked to another manifest path), keep it in place
		// so concurrent seeder reads never hit a transient ENOENT or Windows sharing violation.
		if !seenSources[realSrc] {
			if dstLstat, lErr := os.Lstat(dst); lErr == nil {
				if dstLstat.Mode()&os.ModeSymlink != 0 && !opts.PreferHardlinks {
					if realDst, rErr := filepath.EvalSymlinks(dst); rErr == nil && filepath.Clean(realDst) == filepath.Clean(realSrc) {
						seenSources[realSrc] = true
						if rawTarget, rlErr := os.Readlink(dst); rlErr == nil && !filepath.IsAbs(rawTarget) {
							stats.RelativeSymlinks++
						} else {
							stats.AbsoluteSymlinks++
						}
						continue
					}
				} else if dstLstat.Mode().IsRegular() && os.SameFile(dstLstat, srcInfo) {
					seenSources[realSrc] = true
					stats.Hardlinked++
					continue
				}
			}
		}
		if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", stats, fmt.Errorf("crossseed: remove existing destination %s: %w", dst, err)
		}
		if seenSources[realSrc] {
			if err := copyIndependentFile(realSrc, dst); err != nil {
				return "", stats, fmt.Errorf("crossseed: copy duplicate blob %s -> %s: %w", realSrc, dst, err)
			}
			stats.CopiedDuplicates++
			continue
		}
		seenSources[realSrc] = true

		if opts.PreferHardlinks {
			linkErr := os.Link(realSrc, dst)
			if linkErr == nil {
				stats.Hardlinked++
				continue
			}
			isExdev := errors.Is(linkErr, syscall.EXDEV)
			if isExdev {
				stats.CrossDevice = true
			}
			if !isExdev && opts.PreferRelativeSymlinks {
				if relTarget, rerr := filepath.Rel(filepath.Dir(dst), realSrc); rerr == nil && relTarget != "" {
					if symErr := os.Symlink(relTarget, dst); symErr == nil {
						stats.RelativeSymlinks++
						continue
					}
				}
			}
			if symErr := os.Symlink(realSrc, dst); symErr == nil {
				stats.AbsoluteSymlinks++
				continue
			} else {
				return "", stats, fmt.Errorf("crossseed: stage %s -> %s: hardlink failed (%v) and symlink failed (%v); for containerized BT clients place --stage-dir on the same volume as your weights or bind-mount matching paths", dst, realSrc, linkErr, symErr)
			}
		}

		if opts.PreferRelativeSymlinks {
			if relTarget, rerr := filepath.Rel(filepath.Dir(dst), realSrc); rerr == nil && relTarget != "" {
				if symErr := os.Symlink(relTarget, dst); symErr == nil {
					stats.RelativeSymlinks++
					continue
				}
			}
		}
		if err := os.Symlink(realSrc, dst); err != nil {
			if linkErr := os.Link(realSrc, dst); linkErr != nil {
				return "", stats, fmt.Errorf("crossseed: stage %s -> %s: symlink failed (%v) and hardlink failed (%v); on Windows enable Developer Mode or keep staging and model folders on the same drive", dst, realSrc, err, linkErr)
			}
			stats.Hardlinked++
		} else {
			stats.AbsoluteSymlinks++
		}
	}
	return linkRoot, stats, nil
}

func copyIndependentFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}

const (
	maxStagedPadFiles    = 250_000
	maxPadFileIndex      = 1_000_000
	maxNonSparsePadBytes = int64(256 << 20) // 256 MiB cumulative cap when filesystem lacks sparse-file support (e.g. FAT32/exFAT)
)

var markPadFileSparseFn = markPadFileSparse

func parsePositiveCanonicalPadInt(s string, maxVal int64) (int64, bool) {
	if len(s) == 0 || len(s) > 10 || s[0] == '0' {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > maxVal {
		return 0, false
	}
	return n, true
}

// parseCanonicalPadFileName strictly parses a BEP-47 (v1.0 "<len>") or Packing Standard v1.1
// ("<n>-<len>") pad filename, rejecting leading zeros, non-canonical syntax, index > 1_000_000,
// and lengths outside [1, maxLen].
func parseCanonicalPadFileName(name string, maxLen int64) (int64, bool) {
	if name == "" || len(name) > 21 || maxLen <= 0 {
		return 0, false
	}
	if idxStr, lenStr, hasDash := strings.Cut(name, "-"); hasDash {
		if _, ok := parsePositiveCanonicalPadInt(idxStr, maxPadFileIndex); !ok {
			return 0, false
		}
		return parsePositiveCanonicalPadInt(lenStr, maxLen)
	}
	return parsePositiveCanonicalPadInt(name, maxLen)
}

func ensureSafePadDir(linkRoot, padDir string) error {
	fi, err := os.Lstat(padDir)
	if err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("crossseed: SECURITY refusing symlinked .pad directory %s", padDir)
		}
		if !fi.IsDir() {
			return fmt.Errorf("crossseed: SECURITY refusing non-directory .pad path %s", padDir)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	if lfi, lerr := os.Lstat(linkRoot); lerr == nil && lfi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("crossseed: SECURITY refusing symlinked staging root %s", linkRoot)
	}
	if err := os.MkdirAll(padDir, 0o755); err != nil {
		return err
	}
	fi, err = os.Lstat(padDir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return fmt.Errorf("crossseed: SECURITY refusing unsafe .pad directory %s", padDir)
	}
	return nil
}

type padStageState struct {
	nonSparseUsed   int64
	countedExisting bool
	probedDir       bool
	dirSparseOK     bool
	dirSparseErr    error
	createdPaths    []string
}

func (s *padStageState) rollback() {
	if s == nil {
		return
	}
	for i := len(s.createdPaths) - 1; i >= 0; i-- {
		_ = os.Remove(s.createdPaths[i])
	}
	s.createdPaths = nil
}

const padZeroCheckChunkSize = 256 << 10

var padZeroCheckRefBuf [padZeroCheckChunkSize]byte

// isAllZeroPadFile verifies via O_NOFOLLOW streaming reads that path is a regular file of exact
// size expectedSize whose contents are strictly all 0x00 bytes.
func isAllZeroPadFile(path string, expectedSize int64) bool {
	if expectedSize <= 0 {
		return false
	}
	f, err := openRegularPadFileNoFollow(path)
	if err != nil {
		return false
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != expectedSize {
		return false
	}
	buf := make([]byte, padZeroCheckChunkSize)
	var total int64
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > expectedSize {
				return false
			}
			if !bytes.Equal(buf[:n], padZeroCheckRefBuf[:n]) {
				return false
			}
		}
		if errors.Is(rerr, io.EOF) {
			return total == expectedSize
		}
		if rerr != nil {
			return false
		}
	}
}

// existingPadDirBytes sums the byte lengths of existing regular files in padDir (excluding
// excludeName and temporary sparse probe files) so retries on non-sparse filesystems cannot
// bypass maxNonSparsePadBytes across runs.
func existingPadDirBytes(padDir, excludeName string) (int64, error) {
	entries, err := os.ReadDir(padDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	var total int64
	for _, entry := range entries {
		name := entry.Name()
		if name == excludeName || strings.HasPrefix(name, ".openface-sparse-probe-") {
			continue
		}
		fi, lerr := os.Lstat(filepath.Join(padDir, name))
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				continue
			}
			return 0, lerr
		}
		if !fi.Mode().IsRegular() || fi.Size() <= 0 {
			continue
		}
		sz := fi.Size()
		if total > math.MaxInt64-sz {
			total = math.MaxInt64
		} else {
			total += sz
		}
	}
	return total, nil
}

func writeSparsePadFile(linkRoot, padDir, padName string, padLen int64, state *padStageState) error {
	if err := ensureSafePadDir(linkRoot, padDir); err != nil {
		return err
	}
	padPath := filepath.Join(padDir, padName)
	if fi, err := os.Lstat(padPath); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("crossseed: SECURITY refusing symlinked pad file %s", padPath)
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("crossseed: SECURITY refusing non-regular pad file %s", padPath)
		}
		if fi.Size() == padLen && isAllZeroPadFile(padPath, padLen) {
			return nil
		}
		removedSize := fi.Size()
		if err := os.Remove(padPath); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		} else if state != nil && state.countedExisting && removedSize > 0 {
			if state.nonSparseUsed > removedSize {
				state.nonSparseUsed -= removedSize
			} else {
				state.nonSparseUsed = 0
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	pf, err := os.OpenFile(padPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			if fi, lErr := os.Lstat(padPath); lErr == nil && fi.Mode().IsRegular() && fi.Size() == padLen && isAllZeroPadFile(padPath, padLen) {
				return nil
			}
		}
		return err
	}
	var markedSparse bool
	var sparseErr error
	if perFileSparseIoctl || state == nil {
		markedSparse, sparseErr = markPadFileSparseFn(pf)
	} else if !state.probedDir {
		markedSparse, sparseErr = markPadFileSparseFn(pf)
		state.probedDir = true
		state.dirSparseOK = markedSparse
		state.dirSparseErr = sparseErr
	} else {
		markedSparse = state.dirSparseOK
		sparseErr = state.dirSparseErr
	}
	if !markedSparse {
		if state != nil && !state.countedExisting {
			existingBytes, bErr := existingPadDirBytes(padDir, padName)
			if bErr != nil {
				_ = pf.Close()
				_ = os.Remove(padPath)
				return fmt.Errorf("crossseed: inspect existing .pad directory %s: %w", padDir, bErr)
			}
			state.nonSparseUsed = existingBytes
			state.countedExisting = true
		}
		if padLen > maxNonSparsePadBytes || (state != nil && state.nonSparseUsed > maxNonSparsePadBytes-padLen) {
			_ = pf.Close()
			_ = os.Remove(padPath)
			return fmt.Errorf("crossseed: refusing non-sparse .pad/%s (%d bytes): cumulative non-sparse padding would exceed %d MiB safety cap on filesystem without sparse-file support (%v); use NTFS/ReFS/APFS/ext4",
				padName, padLen, maxNonSparsePadBytes>>20, sparseErr)
		}
		if state != nil {
			state.nonSparseUsed += padLen
		}
	}
	if err := pf.Truncate(padLen); err != nil {
		_ = pf.Close()
		_ = os.Remove(padPath)
		return err
	}
	if err := pf.Close(); err != nil {
		_ = os.Remove(padPath)
		return err
	}
	if state != nil {
		state.createdPaths = append(state.createdPaths, padPath)
	}
	return nil
}

// StagePadFiles creates zero-block sparse BEP-47 .pad/<len> (v1.0) or .pad/<n>-<len> (v1.1, v1.2)
// files under linkRoot for any matched file whose trailing boundary piece overlaps padding,
// ensuring v1 piece verification succeeds cleanly for partial cross-seeded torrents without consuming disk blocks.
func StagePadFiles(linkRoot string, m manifest.Manifest, matched []MatchedFile) error {
	if m.PieceLength < 0 || m.PieceLength > torrentpack.MaxPieceLength || (m.PieceLength > 0 && m.PieceLength < torrentpack.BlockSize) {
		return fmt.Errorf("crossseed: invalid manifest piece length %d (must be in [%d, %d])", m.PieceLength, torrentpack.BlockSize, torrentpack.MaxPieceLength)
	}
	profile, err := torrentpack.NormalizePackProfile(m.PackingVersion)
	if err != nil {
		return err
	}
	if m.PieceLength == 0 || len(m.Files) == 0 {
		return nil
	}
	isV11 := torrentpack.IsPackingStandardProfile(profile)
	matchedSet := make(map[string]bool, len(matched))
	for _, mf := range matched {
		matchedSet[normalizeRel(mf.ManifestPath)] = true
	}
	sorted := make([]manifest.FileEntry, len(m.Files))
	copy(sorted, m.Files)
	sort.Slice(sorted, func(i, j int) bool {
		return torrentpack.CompareCanonicalPaths(normalizeRel(sorted[i].Path), normalizeRel(sorted[j].Path)) < 0
	})
	if isV11 && len(sorted) <= 1 {
		return nil
	}
	lastNonEmpty := -1
	for i, f := range sorted {
		if f.SizeBytes > 0 {
			lastNonEmpty = i
		}
	}
	padDir := filepath.Join(linkRoot, ".pad")
	staged := 0
	padCount := 0
	var padState padStageState
	succeeded := false
	defer func() {
		if !succeeded {
			padState.rollback()
		}
	}()
	for i, f := range sorted {
		if f.SizeBytes <= 0 {
			continue
		}
		if !isV11 && i >= lastNonEmpty {
			continue
		}
		rem := f.SizeBytes % m.PieceLength
		if rem == 0 {
			continue
		}
		// Count every pad the torrent has, staged or not: v1.2 numbers pads by this count.
		padCount++
		if !matchedSet[normalizeRel(f.Path)] {
			continue
		}
		padLen := m.PieceLength - rem
		padName := torrentpack.PadFileName(profile, i+1, padCount, padLen)
		staged++
		if staged > maxStagedPadFiles {
			return fmt.Errorf("crossseed: manifest exceeds maximum %d staged .pad files", maxStagedPadFiles)
		}
		if err := writeSparsePadFile(linkRoot, padDir, padName, padLen, &padState); err != nil {
			return err
		}
	}
	succeeded = true
	return nil
}

// StagePadFilesFromTorrent materializes zero-block sparse BEP-47 .pad/<len> or .pad/<n>-<len>
// files referenced in a canonical .torrent blob (for daemon restarts when only the .torrent is cached).
func StagePadFilesFromTorrent(linkRoot string, torrentBytes []byte) error {
	mi, err := metainfo.Load(bytes.NewReader(torrentBytes))
	if err != nil {
		return err
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return err
	}
	if info.PieceLength < torrentpack.BlockSize || info.PieceLength > torrentpack.MaxPieceLength {
		return fmt.Errorf("crossseed: invalid torrent piece length %d (must be in [%d, %d])", info.PieceLength, torrentpack.BlockSize, torrentpack.MaxPieceLength)
	}
	padDir := filepath.Join(linkRoot, ".pad")
	staged := 0
	var padState padStageState
	succeeded := false
	defer func() {
		if !succeeded {
			padState.rollback()
		}
	}()
	// Iterate info.Files (the BEP-3 v1 file list) rather than info.UpvertedFiles():
	// on hybrid BEP-52 v1+v2 torrents, UpvertedFiles() walks only the v2 file tree,
	// which omits BEP-47 .pad/* entries!
	for _, f := range info.Files {
		if len(f.Path) == 0 || f.Path[0] != ".pad" {
			continue
		}
		if len(f.Path) != 2 {
			return fmt.Errorf("crossseed: invalid .pad entry path %v", f.Path)
		}
		if f.Length <= 0 || f.Length >= info.PieceLength {
			return fmt.Errorf("crossseed: invalid .pad file length %d for piece length %d", f.Length, info.PieceLength)
		}
		padName := f.Path[1]
		encodedLen, ok := parseCanonicalPadFileName(padName, info.PieceLength-1)
		if !ok || encodedLen != f.Length {
			return fmt.Errorf("crossseed: invalid or mismatched .pad filename %q for length %d", padName, f.Length)
		}
		staged++
		if staged > maxStagedPadFiles {
			return fmt.Errorf("crossseed: torrent exceeds maximum %d staged .pad files", maxStagedPadFiles)
		}
		if err := writeSparsePadFile(linkRoot, padDir, padName, f.Length, &padState); err != nil {
			return err
		}
	}
	succeeded = true
	return nil
}

func inferLocalRepoRoot(localAbsPath, manifestRelPath string) string {
	dir := filepath.Dir(localAbsPath)
	relDir := filepath.Dir(filepath.FromSlash(normalizeRel(manifestRelPath)))
	if relDir == "." || relDir == "" {
		return dir
	}
	// Walk upward matching trailing directory segments of manifestRelPath (e.g. "data/train/000.parquet").
	parts := strings.Split(filepath.ToSlash(relDir), "/")
	cur := dir
	for i := len(parts) - 1; i >= 0; i-- {
		if filepath.Base(cur) != parts[i] {
			// Still fall back to the immediate parent dir for flat folders (e.g. LM Studio/Ollama blobs).
			return dir
		}
		cur = filepath.Dir(cur)
	}
	return cur
}

func normalizeRel(p string) string {
	return strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")
}

// isSharedTokenizerOrMetadata returns true for files that are commonly byte-identical
// across dozens or hundreds of models in the same architecture family (e.g., Qwen3's
// 11.4 MB tokenizer.json, 2.8 MB vocab.json, 1.7 MB merges.txt, sentencepiece .model,
// configs, and docs). These files are still attached in Pass 2 when co-located with a
// real weight/dataset anchor, so complete repos match 100%, without spuriously matching
// unrelated family siblings.
func isSharedTokenizerOrMetadata(relPath string, sizeBytes int64) bool {
	base := strings.ToLower(path.Base(normalizeRel(relPath)))
	switch base {
	case "tokenizer.json", "vocab.json", "merges.txt", "tokenizer.model",
		"spiece.model", "sentencepiece.bpe.model", "tiktoken.model",
		"vocab.txt", "added_tokens.json", "special_tokens_map.json",
		"tokenizer_config.json", "config.json", "generation_config.json",
		"preprocessor_config.json", "chat_template.jinja",
		"readme.md", "license", "license.txt", "license.md", ".gitattributes":
		return true
	}
	if sizeBytes < 50<<20 {
		switch strings.ToLower(path.Ext(base)) {
		case ".json", ".txt", ".md", ".yaml", ".yml", ".cfg", ".ini", ".toml", ".jinja", ".py", ".tiktoken", ".bpe":
			return true
		}
	}
	return false
}

func safeJoinUnder(baseDir, relPath string) (string, error) {
	if strings.ContainsRune(relPath, 0) {
		return "", fmt.Errorf("nul byte in path")
	}
	if strings.ContainsRune(relPath, ':') {
		return "", fmt.Errorf("colon not allowed in relative path")
	}
	raw := strings.ReplaceAll(relPath, "\\", "/")
	if raw == "" || strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("absolute path not allowed")
	}
	segs := strings.Split(raw, "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid relative path segment %q", seg)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		realBase = absBase
	}
	parts := append([]string{absBase}, segs...)
	joined := filepath.Clean(filepath.Join(parts...))
	prefix := absBase
	sep := string(filepath.Separator)
	if !strings.HasSuffix(prefix, sep) {
		prefix += sep
	}
	if joined == absBase || !strings.HasPrefix(joined, prefix) {
		return "", fmt.Errorf("path escapes base directory")
	}
	realPrefix := realBase
	if !strings.HasSuffix(realPrefix, sep) {
		realPrefix += sep
	}
	// Verify no existing intermediate directory is a symlink escaping realBase.
	cur := absBase
	for _, seg := range segs[:len(segs)-1] {
		cur = filepath.Join(cur, seg)
		if fi, statErr := os.Lstat(cur); statErr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				resolved, rErr := filepath.EvalSymlinks(cur)
				if rErr != nil || (resolved != realBase && !strings.HasPrefix(resolved, realPrefix)) {
					return "", fmt.Errorf("symlink escapes base directory")
				}
			}
		} else {
			break
		}
	}
	return joined, nil
}

func hashRegularFile(path string) (string, error) {
	return hashRegularFileContext(context.Background(), path)
}

func hashRegularFileContext(ctx context.Context, path string) (string, error) {
	return hashRegularFileWithBuf(ctx, path, sha256simd.New(), make([]byte, 512<<10))
}

func hashRegularFileWithBuf(ctx context.Context, path string, h hash.Hash, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h.Reset()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, rerr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", rerr
		}
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:]), nil
}

func loadHashCache(path string) map[string]cachedFileHash {
	out := make(map[string]cachedFileHash)
	if strings.TrimSpace(path) == "" {
		return out
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

func saveHashCache(path string, m map[string]cachedFileHash) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".hashcache-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func expandHome(p string) string {
	p = strings.TrimSpace(p)
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// DefaultHashCachePath returns ~/.openface/cross-seed-cache.json (honoring OPENFACE_HOME).
func DefaultHashCachePath() string {
	if env := strings.TrimSpace(os.Getenv("OPENFACE_HOME")); env != "" {
		return filepath.Join(env, "cross-seed-cache.json")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".openface", "cross-seed-cache.json")
	}
	return filepath.Join(os.TempDir(), "openface-cross-seed-cache.json")
}

// DiscoveredSource describes an existing local AI weight directory found by --auto.
type DiscoveredSource struct {
	Label string `json:"label"`
	Path  string `json:"path"`
}

// DiscoverDefaultModelDirs returns existing, deduplicated local AI model cache directories
// across standard ML ecosystems (Hugging Face, ModelScope, LM Studio, Ollama, llama.cpp, ComfyUI).
// It intentionally NEVER scans personal folders like ~/Documents or ~/Downloads unless explicitly passed.
func DiscoverDefaultModelDirs() []DiscoveredSource {
	home, _ := os.UserHomeDir()
	type cand struct {
		label string
		path  string
	}
	var candidates []cand
	add := func(label, p string) {
		if strings.TrimSpace(p) != "" {
			candidates = append(candidates, cand{label: label, path: p})
		}
	}

	if env := strings.TrimSpace(os.Getenv("HF_HUB_CACHE")); env != "" {
		add("Hugging Face Hub", env)
	} else if env := strings.TrimSpace(os.Getenv("HF_HOME")); env != "" {
		add("Hugging Face Hub", filepath.Join(env, "hub"))
	} else if home != "" {
		add("Hugging Face Hub", filepath.Join(home, ".cache", "huggingface", "hub"))
	}

	if env := strings.TrimSpace(os.Getenv("MODELSCOPE_CACHE")); env != "" {
		add("ModelScope Hub", env)
	} else if home != "" {
		add("ModelScope Hub", filepath.Join(home, ".cache", "modelscope", "hub"))
	}

	if home != "" {
		add("LM Studio", filepath.Join(home, ".cache", "lm-studio", "models"))
		add("LM Studio", filepath.Join(home, ".lmstudio", "models"))
	}

	if env := strings.TrimSpace(os.Getenv("OLLAMA_MODELS")); env != "" {
		add("Ollama Blobs", filepath.Join(env, "blobs"))
	} else if home != "" {
		add("Ollama Blobs", filepath.Join(home, ".ollama", "models", "blobs"))
	}

	if env := strings.TrimSpace(os.Getenv("STRATA_HOME")); env != "" {
		add("Strata Models", env)
	} else if home != "" {
		add("Strata Models", filepath.Join(home, ".strata"))
	}

	if env := strings.TrimSpace(os.Getenv("PIRATEFACE_SEEDS")); env != "" {
		add("PirateFace Seeds", env)
	} else if home != "" {
		add("PirateFace Seeds", filepath.Join(home, "pirateface-seeds"))
	}

	if home != "" {
		add("llama.cpp Cache", filepath.Join(home, "Library", "Caches", "llama.cpp"))
		add("llama.cpp Cache", filepath.Join(home, ".cache", "llama.cpp"))
		add("ComfyUI Models", filepath.Join(home, "ComfyUI", "models"))
		add("ComfyUI Models", filepath.Join(home, "comfyui", "models"))
	}
	if runtime.GOOS == "linux" {
		if xdg := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); xdg != "" {
			add("Strata Models", filepath.Join(xdg, "strata"))
		} else if home != "" {
			add("Strata Models", filepath.Join(home, ".local", "share", "strata"))
		}
	}

	// Windows ecosystem model cache locations (%LOCALAPPDATA% / %USERPROFILE%) — gated strictly
	// to Windows so macOS never triggers a TCC prompt for ~/Documents.
	if runtime.GOOS == "windows" {
		if localAppData := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); localAppData != "" {
			add("Hugging Face Hub", filepath.Join(localAppData, "HuggingFace", "hub"))
			add("llama.cpp Cache", filepath.Join(localAppData, "llama.cpp"))
			add("Ollama Blobs", filepath.Join(localAppData, "Ollama", "models", "blobs"))
			add("LM Studio", filepath.Join(localAppData, "LM Studio", "models"))
			add("ComfyUI Models", filepath.Join(localAppData, "ComfyUI", "models"))
			add("Strata Models", filepath.Join(localAppData, "Strata"))
		}
		if home != "" {
			add("ComfyUI Models", filepath.Join(home, "Documents", "ComfyUI", "models"))
			add("Strata Models", filepath.Join(home, "Documents", "Strata", "Models"))
		}
	}

	seen := make(map[string]bool)
	var out []DiscoveredSource
	for _, c := range candidates {
		abs, err := filepath.Abs(c.path)
		if err != nil {
			continue
		}
		fi, err := os.Stat(abs)
		if err != nil || !fi.IsDir() {
			continue
		}
		real, err := filepath.EvalSymlinks(abs)
		if err != nil {
			real = abs
		}
		if seen[real] {
			continue
		}
		seen[real] = true
		out = append(out, DiscoveredSource{Label: c.label, Path: abs})
	}
	return out
}

// FormatMatchSummary returns a concise human-readable line summarizing match completeness.
func FormatMatchSummary(rm RepoMatch) string {
	pct := 0.0
	if rm.TotalBytes > 0 {
		pct = float64(rm.MatchedBytes) * 100 / float64(rm.TotalBytes)
	}
	if rm.FullMatch {
		return fmt.Sprintf("FULL MATCH (100%%, %d/%d files)", len(rm.MatchedFiles), rm.TotalFiles)
	}
	if len(rm.CoveredSliceIDs) > 0 {
		return fmt.Sprintf("PARTIAL SLICE MATCH (%.1f%%, %d/%d files, %d complete slice(s))",
			pct, len(rm.MatchedFiles), rm.TotalFiles, len(rm.CoveredSliceIDs))
	}
	return fmt.Sprintf("PARTIAL FILE MATCH (%.1f%%, %d/%d files — seeds verified pieces to BitTorrent peers)",
		pct, len(rm.MatchedFiles), rm.TotalFiles)
}

// WaitUntilReady polls SeedExistingLocal verification up to timeout (useful for tests/CLI).
var _ = time.Second
