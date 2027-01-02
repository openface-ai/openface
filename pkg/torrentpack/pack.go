// Package torrentpack implements OpenFace Spec v1 canonical Hybrid BitTorrent v1+v2
// (.torrent) packing, deterministic infohash computation, BEP-19 WebSeed binding,
// and Magnet URI synthesis.
package torrentpack

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
)

// DefaultTrackers provides resilient, public open trackers paired with Mainline DHT/PEX.
// Includes pure-HTTPS tracker fallbacks (no HTTP redirect downgrade) so restricted networks
// and TCP/HTTP/SOCKS5 proxies where UDP is blocked can still discover peers out of the box.
var DefaultTrackers = []string{
	"udp://tracker.openface.co:6969/announce",
	"udp://tracker.opentrackr.org:1337/announce",
	"https://tracker.aburaya.live:443/announce",
	"https://tracker.pmman.tech:443/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://open.demonii.com:1337/announce",
}

const (
	// PackProfileV1 is the legacy OpenFace Spec v1.0 packing profile (preserved bit-for-bit).
	PackProfileV1 = "1.0"
	// PackProfileV1_1 is the cross-ecosystem Packing Standard v1.1 profile (Issue #12).
	// Its pads are named .pad/<n>-<len> with n = the 1-based index of the real file; it is
	// kept bit-for-bit for existing v1.1 swarms and witness attestations.
	PackProfileV1_1 = "1.1"
	// PackProfileV1_2 is Packing Standard v1.2: the same as v1.1 except that n in
	// .pad/<n>-<len> counts emitted pad files (1, 2, 3, ... with no gaps), so 0-byte and
	// piece-aligned files do not advance it (pirateface_cli docs/PACKING_SPEC.md section 5).
	PackProfileV1_2 = "1.2"
	// DefaultPackProfile is the default packing profile used by CLI and indexer commands.
	// Inside PackOptions, zero-value Profile == "" continues to default to PackProfileV1 so
	// existing library callers and v1 swarms remain 100% unchanged.
	// It stays PackProfileV1_1 while mirrors and witnesses upgrade to a release that reads
	// "1.2" (older releases drop "1.2" manifests as non-canonical); v1.2 is opt-in with
	// --packing-version 1.2 until the default moves in a later release.
	DefaultPackProfile = PackProfileV1_1
)

// IsCanonicalManifestPackingVersion reports whether raw is an exact canonical manifest
// packing_version value ("", "1.0", "1.1", or "1.2"), rejecting whitespace and CLI aliases ("v1.1", "1").
func IsCanonicalManifestPackingVersion(raw string) bool {
	return raw == "" || raw == PackProfileV1 || raw == PackProfileV1_1 || raw == PackProfileV1_2
}

// IsPackingStandardProfile reports whether a profile follows Packing Standard v1.1 or later
// (v1.1 piece-length curve, file exclusions and padding of every file). The profile is
// normalized first, so "v1.2" and " 1.2" count; an unsupported profile does not.
// The only difference between v1.1 and v1.2 is the pad counter (see PadFileName).
func IsPackingStandardProfile(profile string) bool {
	p, err := NormalizePackProfile(profile)
	return err == nil && (p == PackProfileV1_1 || p == PackProfileV1_2)
}

// PadFileName returns the name of the BEP-47 pad entry under .pad/ for a profile:
// "<padLen>" for v1.0, "<realFileNum>-<padLen>" for v1.1 (1-based index of the real file in
// canonical order), and "<padNum>-<padLen>" for v1.2 (1-based count of pad entries emitted
// so far, including this one). The profile is normalized first, so "v1.2" and " 1.2" name
// pads as v1.2 does; an unsupported profile gets v1.0 names.
func PadFileName(profile string, realFileNum, padNum int, padLen int64) string {
	p, _ := NormalizePackProfile(profile)
	switch p {
	case PackProfileV1_1:
		return fmt.Sprintf("%d-%d", realFileNum, padLen)
	case PackProfileV1_2:
		return fmt.Sprintf("%d-%d", padNum, padLen)
	default:
		return fmt.Sprintf("%d", padLen)
	}
}

// IsValidPieceLength reports whether n is a power of two within [BlockSize, MaxPieceLength].
func IsValidPieceLength(n int64) bool {
	return n >= BlockSize && n <= MaxPieceLength && (n&(n-1)) == 0
}

// NormalizePackProfile normalizes a user- or manifest-supplied packing profile string.
// Empty, "1", "1.0", "v1", and "v1.0" map to PackProfileV1; "1.1" and "v1.1" map to PackProfileV1_1;
// "1.2" and "v1.2" map to PackProfileV1_2.
func NormalizePackProfile(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "1", "1.0", "v1", "v1.0":
		return PackProfileV1, nil
	case "1.1", "v1.1":
		return PackProfileV1_1, nil
	case "1.2", "v1.2":
		return PackProfileV1_2, nil
	default:
		return "", fmt.Errorf("torrentpack: unsupported packing profile %q (expected %q, %q or %q)", raw, PackProfileV1, PackProfileV1_1, PackProfileV1_2)
	}
}

// CanonicalPieceLengthV1_1 computes the deterministic piece length per Packing Standard v1.1 Section 4:
//   - MIN_EXP = 18 (256 KiB), MAX_EXP = 26 (64 MiB) targeting <= 2,000 pieces
//   - Hard ceiling exp = 28 (256 MiB) targeting <= 57,000 pieces for multi-terabyte archives.
func CanonicalPieceLengthV1_1(totalBytes int64) int64 {
	const (
		minExp       = 18 // 256 KiB
		maxExp       = 26 // 64 MiB
		hardMaxExp   = 28 // 256 MiB
		targetPieces = 2000
		maxPieces    = 57000
	)
	exp := minExp
	for exp < maxExp && totalBytes > int64(targetPieces)*(int64(1)<<exp) {
		exp++
	}
	for exp < hardMaxExp && totalBytes > int64(maxPieces)*(int64(1)<<exp) {
		exp++
	}
	return int64(1) << exp
}

// CanonicalPieceLengthForProfile returns the canonical piece length for the given packing profile.
func CanonicalPieceLengthForProfile(profile string, totalBytes int64) int64 {
	if p, err := NormalizePackProfile(profile); err == nil && IsPackingStandardProfile(p) {
		return CanonicalPieceLengthV1_1(totalBytes)
	}
	return CanonicalPieceLength(totalBytes)
}

// FileSpec describes a single file to include in a canonical OpenFace torrent.
type FileSpec struct {
	RelPath string // Forward-slash normalized relative path (e.g. "model-00001-of-00004.safetensors")
	Size    int64
	Open    func() (io.ReadCloser, error)
	// CacheID optionally identifies the file's exact on-disk state (CollectDirectoryFiles sets
	// it from the resolved path, inode, size, mtime and ctime). When it is set and
	// PackOptions.HashCache is non-nil, the file's hashes are reused while it is unchanged.
	CacheID string
	// ExpectedSHA256, when non-empty (64-char hex), verifies streamed and cached file hashes
	// before persisting to HashCache so transient stream corruption can never poison a cache.
	ExpectedSHA256 string
}

// PackedFile holds verified cryptographic metadata for each packed file.
type PackedFile struct {
	Path          string
	SizeBytes     int64
	SHA256Hex     string
	PiecesRootHex string
}

// PackOptions configures canonical packing. Note that Trackers, WebSeeds, and Comment
// sit outside the `info` dictionary and therefore never alter InfoHashV1 or InfoHashV2.
type PackOptions struct {
	Name        string
	Profile     string // "" or "1.0" = OpenFace v1 legacy; "1.1" / "1.2" = Packing Standard v1.1 / v1.2
	PieceLength int64  // 0 = auto-select via CanonicalPieceLengthForProfile(Profile, totalBytes)
	Trackers    []string
	WebSeeds    []string
	Comment     string
	CreatedAt   time.Time
	// HashCache, when set, reuses per-file hashes from earlier runs for files whose
	// FileSpec.CacheID is unchanged, so re-packing an unchanged directory reads no file data.
	// Cached results produce byte-identical torrents.
	HashCache HashCache
	// Concurrency controls how many files are streamed and hashed concurrently (<=1 = sequential).
	// Higher values (capped at 16) speed up multi-shard remote or NVMe packing while producing
	// bit-for-bit identical torrents and infohashes in canonical path order.
	Concurrency int
	// OnAbort, when set, is called immediately on the first worker error during parallel
	// packing so callers can cancel in-flight sibling FileSpec.Open streams.
	OnAbort func()
}

// PackResult contains the complete .torrent file bytes, deterministic infohashes,
// magnet URI, and per-file cryptographic digests.
type PackResult struct {
	Name         string
	PieceLength  int64
	TotalBytes   int64
	InfoHashV1   string
	InfoHashV2   string
	MagnetURI    string
	TorrentBytes []byte
	Files        []PackedFile
	// ReusedFiles and ReusedBytes count the files whose hashes came from PackOptions.HashCache.
	ReusedFiles int
	ReusedBytes int64
}

// PackDirectory walks dir, dereferences symlinks (supporting ~/.cache/huggingface/hub snapshots),
// excludes non-canonical metadata files, sorts paths strictly, and packs a canonical Hybrid v1+v2 torrent.
func PackDirectory(dir string, opts PackOptions) (*PackResult, error) {
	specs, err := CollectDirectoryFilesWithProfile(dir, opts.Profile)
	if err != nil {
		return nil, err
	}
	if opts.Name == "" {
		base := filepath.Base(filepath.Clean(dir))
		if base == "" || base == "." || base == ".." || base == "/" || base == "\\" || base == string(filepath.Separator) {
			base = "openface-archive"
		}
		opts.Name = base
	}
	return PackStream(specs, opts)
}

// CollectDirectoryFiles gathers all canonical files inside dir under the legacy v1.0 profile,
// dereferencing symlinks safely with cycle detection so symlink loops can never cause unbounded recursion.
func CollectDirectoryFiles(dir string) ([]FileSpec, error) {
	return CollectDirectoryFilesWithProfile(dir, PackProfileV1)
}

// CollectDirectoryFilesWithProfile gathers all canonical files inside dir using the exclusion rules
// of the specified packing profile (""/"1.0", "1.1" or "1.2"), dereferencing symlinks safely with cycle detection.
func CollectDirectoryFilesWithProfile(dir, profile string) ([]FileSpec, error) {
	normProfile, err := NormalizePackProfile(profile)
	if err != nil {
		return nil, err
	}
	budget := &dirWalkBudget{
		maxSymlinks: maxSymlinkExpansions,
		maxFiles:    maxCollectedFiles,
	}
	specs, err := collectDirectoryFilesVisited(dir, normProfile, make(map[string]bool), 0, budget)
	if err != nil {
		return nil, err
	}
	sort.Slice(specs, func(i, j int) bool {
		return CompareCanonicalPaths(specs[i].RelPath, specs[j].RelPath) < 0
	})
	return specs, nil
}

// CompareCanonicalPaths compares two forward-slash-separated relative paths
// component-by-component in raw UTF-8 byte order. This matches the depth-first
// traversal order of a BEP-52 bencoded v2 "file tree" so hybrid v1 "files" and
// v2 "file tree" entries always appear in identical order even when one
// directory name is a prefix of another (e.g. "20231101.be/..." vs
// "20231101.be-x-old/...").
func CompareCanonicalPaths(a, b string) int {
	for {
		ia := strings.IndexByte(a, '/')
		ib := strings.IndexByte(b, '/')

		var segA, restA string
		if ia >= 0 {
			segA, restA = a[:ia], a[ia+1:]
		} else {
			segA = a
		}

		var segB, restB string
		if ib >= 0 {
			segB, restB = b[:ib], b[ib+1:]
		} else {
			segB = b
		}

		if segA != segB {
			if segA < segB {
				return -1
			}
			return 1
		}
		if ia < 0 && ib < 0 {
			return 0
		}
		if ia < 0 {
			return -1
		}
		if ib < 0 {
			return 1
		}
		a, b = restA, restB
	}
}

const (
	maxSymlinkDirDepth   = 64
	maxSymlinkExpansions = 4096
	maxCollectedFiles    = 200000
)

type dirWalkBudget struct {
	symlinkExpansions int
	collectedFiles    int
	maxSymlinks       int
	maxFiles          int
}

func collectDirectoryFilesVisited(dir, profile string, visited map[string]bool, depth int, budget *dirWalkBudget) ([]FileSpec, error) {
	if depth > maxSymlinkDirDepth {
		return nil, fmt.Errorf("torrentpack: symlink directory recursion exceeds max depth %d at %s", maxSymlinkDirDepth, dir)
	}
	absRoot, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	realRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		realRoot = absRoot
	}
	if visited[realRoot] {
		return nil, nil
	}
	visited[realRoot] = true
	defer delete(visited, realRoot)

	var specs []FileSpec
	err = filepath.WalkDir(realRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == realRoot {
			return nil
		}
		rel, err := filepath.Rel(realRoot, path)
		if err != nil {
			return err
		}
		norm := filepath.ToSlash(rel)
		if ShouldExcludePathForProfile(profile, norm) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		// Dereference symlinks (essential for Hugging Face hub snapshot caches).
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if d.Type()&os.ModeSymlink == 0 {
				if visited[path] {
					return filepath.SkipDir
				}
				return nil
			}
			targetReal, evalErr := filepath.EvalSymlinks(path)
			if evalErr != nil {
				return evalErr
			}
			// Mark intermediate regular subdirectories along the chain from realRoot to this
			// symlink's parent directory as active ancestors so 2-hop mutual symlink cycles
			// through regular subdirectories are caught immediately without duplicating files.
			var pushedAncestors []string
			sep := string(filepath.Separator)
			cur := filepath.Dir(path)
			for cur != realRoot && strings.HasPrefix(cur, realRoot+sep) {
				if !visited[cur] {
					visited[cur] = true
					pushedAncestors = append(pushedAncestors, cur)
				}
				parent := filepath.Dir(cur)
				if parent == cur {
					break
				}
				cur = parent
			}
			popAncestors := func() {
				for _, anc := range pushedAncestors {
					delete(visited, anc)
				}
			}
			if visited[targetReal] {
				popAncestors()
				return nil
			}
			parentDir := filepath.Dir(path)
			if (targetReal == realRoot || strings.HasPrefix(targetReal, realRoot+sep)) &&
				(parentDir == targetReal || strings.HasPrefix(parentDir, targetReal+sep)) {
				popAncestors()
				return nil
			}
			budget.symlinkExpansions++
			if budget.symlinkExpansions > budget.maxSymlinks {
				popAncestors()
				return fmt.Errorf("torrentpack: symlink directory expansions exceed max limit %d at %s", budget.maxSymlinks, path)
			}
			// Walk symlinked subdirectory with active-ancestor cycle guard + depth & expansion budgets.
			subSpecs, err := collectDirectoryFilesVisited(path, profile, visited, depth+1, budget)
			popAncestors()
			if err != nil {
				return err
			}
			for _, s := range subSpecs {
				s.RelPath = norm + "/" + s.RelPath
				specs = append(specs, s)
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
		}

		budget.collectedFiles++
		if budget.collectedFiles > budget.maxFiles {
			return fmt.Errorf("torrentpack: collected file count exceeds max limit %d at %s", budget.maxFiles, path)
		}

		filePath := path
		cacheID := ""
		if realPath, err := filepath.EvalSymlinks(path); err == nil {
			cacheID = fileCacheID(realPath, info)
		}
		specs = append(specs, FileSpec{
			RelPath: norm,
			Size:    info.Size(),
			Open: func() (io.ReadCloser, error) {
				return os.Open(filePath)
			},
			CacheID: cacheID,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return specs, nil
}

func normalizeAndValidateRelPath(raw string) (string, error) {
	rel := strings.ReplaceAll(raw, "\\", "/")
	if rel == "" {
		return "", fmt.Errorf("torrentpack: empty file relative path")
	}
	if strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") {
		return "", fmt.Errorf("torrentpack: relative path %q must not start or end with '/'", raw)
	}
	if strings.IndexByte(rel, 0) >= 0 {
		return "", fmt.Errorf("torrentpack: relative path %q contains NUL byte", raw)
	}
	segs := strings.Split(rel, "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("torrentpack: invalid relative path segment %q in %q", seg, raw)
		}
	}
	if segs[0] == ".pad" {
		return "", fmt.Errorf("torrentpack: reserved BEP-47 padding path %q is not allowed for real files", raw)
	}
	return rel, nil
}

func validateTorrentName(name string) error {
	if name == "" || strings.TrimSpace(name) == "" || name == "." || name == ".." {
		return fmt.Errorf("torrentpack: invalid torrent name %q", name)
	}
	if strings.ContainsAny(name, "/\\\x00") {
		return fmt.Errorf("torrentpack: invalid torrent name %q", name)
	}
	for i := 0; i < len(name); i++ {
		if name[i] < 0x20 || name[i] == 0x7f {
			return fmt.Errorf("torrentpack: invalid control character in torrent name %q", name)
		}
	}
	return nil
}

// PackStream packs an arbitrary sequence of FileSpecs (local files or remote HTTP streams)
// into a deterministic Hybrid BitTorrent v1+v2 .torrent in a single pass with fixed RAM.
func PackStream(specs []FileSpec, opts PackOptions) (*PackResult, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("torrentpack: cannot pack empty repository")
	}
	profile, err := NormalizePackProfile(opts.Profile)
	if err != nil {
		return nil, err
	}
	name := opts.Name
	if name == "" {
		name = "openface-archive"
	}
	if err := validateTorrentName(name); err != nil {
		return nil, err
	}

	sorted := make([]FileSpec, len(specs))
	copy(sorted, specs)
	for i := range sorted {
		rel, err := normalizeAndValidateRelPath(sorted[i].RelPath)
		if err != nil {
			return nil, err
		}
		sorted[i].RelPath = rel
		if sorted[i].Open == nil {
			return nil, fmt.Errorf("torrentpack: file %q has nil Open reader factory", rel)
		}
		if sorted[i].Size < 0 {
			return nil, fmt.Errorf("torrentpack: file %q has negative size %d", rel, sorted[i].Size)
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		return CompareCanonicalPaths(sorted[i].RelPath, sorted[j].RelPath) < 0
	})

	for i := 1; i < len(sorted); i++ {
		prev := sorted[i-1].RelPath
		cur := sorted[i].RelPath
		if cur == prev {
			return nil, fmt.Errorf("torrentpack: duplicate file path %q", cur)
		}
		if strings.HasPrefix(cur, prev+"/") {
			return nil, fmt.Errorf("torrentpack: file/directory path collision between %q and %q", prev, cur)
		}
	}

	var totalBytes int64
	lastNonEmptyIdx := -1
	for i, s := range sorted {
		if s.Size > math.MaxInt64-totalBytes {
			return nil, fmt.Errorf("torrentpack: total repository size overflows int64")
		}
		totalBytes += s.Size
		if s.Size > 0 {
			lastNonEmptyIdx = i
		}
	}

	pieceLen := opts.PieceLength
	if pieceLen <= 0 {
		pieceLen = CanonicalPieceLengthForProfile(profile, totalBytes)
	}
	if pieceLen < BlockSize || pieceLen > MaxPieceLength || (pieceLen&(pieceLen-1)) != 0 {
		return nil, fmt.Errorf("torrentpack: piece length %d must be a power of 2 in [%d, %d]", pieceLen, BlockSize, MaxPieceLength)
	}

	shouldPadFile := func(idx int) bool {
		if IsPackingStandardProfile(profile) {
			return len(sorted) > 1
		}
		return idx < lastNonEmptyIdx
	}

	type hashedSlot struct {
		res    FileHashResult
		reused bool
		err    error
	}
	slots := make([]hashedSlot, len(sorted))
	workers := opts.Concurrency
	if workers > 16 {
		workers = 16
	}
	if workers > len(sorted) {
		workers = len(sorted)
	}
	if workers <= 1 {
		for i, s := range sorted {
			padFinal := shouldPadFile(i)
			res, reused, err := hashFileSpec(s, pieceLen, padFinal, opts.HashCache)
			if err != nil {
				return nil, err
			}
			slots[i] = hashedSlot{res: res, reused: reused}
		}
	} else {
		var cache HashCache = opts.HashCache
		if cache != nil {
			cache = &lockedHashCache{inner: cache}
		}
		var failed atomic.Bool
		var abortOnce sync.Once
		jobs := make(chan int, len(sorted))
		for i := range sorted {
			jobs <- i
		}
		close(jobs)

		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for i := range jobs {
					if failed.Load() {
						return
					}
					padFinal := shouldPadFile(i)
					res, reused, err := hashFileSpec(sorted[i], pieceLen, padFinal, cache)
					if err != nil {
						slots[i] = hashedSlot{err: err}
						failed.Store(true)
						if opts.OnAbort != nil {
							abortOnce.Do(opts.OnAbort)
						}
						return
					}
					slots[i] = hashedSlot{res: res, reused: reused}
				}
			}()
		}
		wg.Wait()
		for _, sl := range slots {
			if sl.err != nil {
				return nil, sl.err
			}
		}
	}

	fileTree := make(map[string]any)
	pieceLayers := make(map[string]any)
	v1Files := make([]any, 0, len(sorted)*2)
	var v1PiecesBuf []byte
	packedFiles := make([]PackedFile, 0, len(sorted))
	var actualTotal int64
	var reusedFiles int
	var reusedBytes int64
	padCount := 0

	for i, s := range sorted {
		padFinal := shouldPadFile(i)
		res := slots[i].res
		if slots[i].reused {
			reusedFiles++
			reusedBytes += res.SizeBytes
		}

		actualTotal += res.SizeBytes
		parts := strings.Split(s.RelPath, "/")
		if err := insertFileTree(fileTree, parts, res.SizeBytes, res.PiecesRoot); err != nil {
			return nil, err
		}
		if len(res.PieceLayer) > 0 && len(res.PiecesRoot) == 32 {
			pieceLayers[string(res.PiecesRoot)] = res.PieceLayer
		}

		v1Files = append(v1Files, map[string]any{
			"length": res.SizeBytes,
			"path":   parts,
		})
		v1PiecesBuf = append(v1PiecesBuf, res.V1PieceSHA1...)

		// Hybrid BEP-52 / BEP-47 padding file so real files align on piece boundaries.
		// - v1.0: emit .pad/<padLen> for every non-empty file followed by another non-empty file.
		// - v1.1: when len(sorted) > 1, emit .pad/<1-based-index>-<padLen> for EVERY non-empty file
		//   (including the final file); single-file torrents emit no pad entries.
		// - v1.2: as v1.1, but the number is the 1-based count of pad entries emitted so far.
		if res.SizeBytes > 0 && padFinal {
			if rem := res.SizeBytes % pieceLen; rem != 0 {
				padLen := pieceLen - rem
				padCount++
				padName := PadFileName(profile, i+1, padCount, padLen)
				v1Files = append(v1Files, map[string]any{
					"attr":   "p",
					"length": padLen,
					"path":   []string{".pad", padName},
				})
			}
		}

		rootHex := ""
		if len(res.PiecesRoot) > 0 {
			rootHex = hex.EncodeToString(res.PiecesRoot)
		}
		packedFiles = append(packedFiles, PackedFile{
			Path:          s.RelPath,
			SizeBytes:     res.SizeBytes,
			SHA256Hex:     res.SHA256Hex,
			PiecesRootHex: rootHex,
		})
	}

	infoDict := map[string]any{
		"file tree":    fileTree,
		"files":        v1Files,
		"meta version": 2,
		"name":         name,
		"piece length": pieceLen,
		"pieces":       v1PiecesBuf,
	}

	infoBytes, err := bencode.Marshal(infoDict)
	if err != nil {
		return nil, fmt.Errorf("torrentpack: marshal info dict: %w", err)
	}

	v1Sum := sha1.Sum(infoBytes)
	v2Sum := sha256.Sum256(infoBytes)
	infoHashV1 := hex.EncodeToString(v1Sum[:])
	infoHashV2 := hex.EncodeToString(v2Sum[:])

	trackers := opts.Trackers
	if len(trackers) == 0 {
		trackers = DefaultTrackers
	}
	announceList := make([]any, 0, len(trackers))
	for _, tr := range trackers {
		announceList = append(announceList, []string{tr})
	}

	createdAt := opts.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	rootDict := map[string]any{
		"announce":      trackers[0],
		"announce-list": announceList,
		"created by":    "openface/1.0 (https://openface.co)",
		"creation date": createdAt.Unix(),
		"info":          infoDict,
		"piece layers":  pieceLayers,
	}
	if opts.Comment != "" {
		rootDict["comment"] = opts.Comment
	}
	if len(opts.WebSeeds) > 0 {
		rootDict["url-list"] = opts.WebSeeds
	}

	torrentBytes, err := bencode.Marshal(rootDict)
	if err != nil {
		return nil, fmt.Errorf("torrentpack: marshal root torrent: %w", err)
	}

	magnet := BuildMagnetURI(infoHashV1, infoHashV2, name, trackers, opts.WebSeeds)

	return &PackResult{
		Name:         name,
		PieceLength:  pieceLen,
		TotalBytes:   actualTotal,
		InfoHashV1:   infoHashV1,
		InfoHashV2:   infoHashV2,
		MagnetURI:    magnet,
		TorrentBytes: torrentBytes,
		Files:        packedFiles,
		ReusedFiles:  reusedFiles,
		ReusedBytes:  reusedBytes,
	}, nil
}

// BuildMagnetURI constructs a hybrid BEP-52 + BEP-9 + BEP-19 Magnet URI.
func BuildMagnetURI(infoHashV1, infoHashV2, displayName string, trackers, webSeeds []string) string {
	var parts []string
	if infoHashV2 != "" {
		parts = append(parts, "xt=urn:btmh:1220"+infoHashV2)
	}
	if infoHashV1 != "" {
		parts = append(parts, "xt=urn:btih:"+infoHashV1)
	}
	if displayName != "" {
		parts = append(parts, "dn="+url.QueryEscape(displayName))
	}
	for _, tr := range trackers {
		parts = append(parts, "tr="+url.QueryEscape(tr))
	}
	for _, ws := range webSeeds {
		parts = append(parts, "ws="+url.QueryEscape(ws))
	}
	return "magnet:?" + strings.Join(parts, "&")
}

// CanonicalRepoName creates a deterministic filesystem-safe torrent root name for a repo commit.
func CanonicalRepoName(repoID, revision string) string {
	return CanonicalSubsetName(repoID, "", revision)
}

func hasASCIIAlphaNum(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			return true
		}
	}
	return false
}

func stripUnsafeNameControlChars(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f || c == ':' {
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// CanonicalSubsetName creates a deterministic filesystem-safe torrent root name for a repo commit
// and optional v0.2 logical subset/partition label per Packing Standard v1.1 Section 2.
func CanonicalSubsetName(repoID, subset, revision string) string {
	safeRepo := strings.TrimSpace(repoID)
	safeRepo = strings.ReplaceAll(safeRepo, "\\", "/")
	safeRepo = strings.Trim(safeRepo, "/")
	safeRepo = strings.ReplaceAll(safeRepo, "/", "--")
	safeRepo = stripUnsafeNameControlChars(safeRepo)
	safeRepo = strings.Trim(safeRepo, " .")
	if safeRepo == "" || !hasASCIIAlphaNum(safeRepo) {
		safeRepo = "openface-archive"
	}
	cleanSub := SanitizeSubsetLabel(subset)
	if cleanSub != "" {
		safeRepo = safeRepo + "--" + cleanSub
	}
	rev := strings.ToLower(strings.TrimSpace(revision))
	rev = strings.Trim(rev, " ./\\")
	for strings.Contains(rev, "..") {
		rev = strings.ReplaceAll(rev, "..", "/")
	}
	rev = SanitizeSubsetLabel(rev)
	if len(rev) > 12 {
		rev = strings.TrimRight(rev[:12], "-.")
	}
	if rev == "" {
		return safeRepo
	}
	return safeRepo + "@" + rev
}

// SanitizeSubsetLabel normalizes a subset label into a deterministic, filesystem-safe token.
func SanitizeSubsetLabel(subset string) string {
	s := strings.Trim(strings.TrimSpace(subset), "/")
	if s == "" {
		return ""
	}
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
			prevDash = false
		} else if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.Trim(b.String(), "-.")
}

// VerifyTorrentInfoHashes parses a .torrent blob and computes its exact v1 and v2 infohashes.
func VerifyTorrentInfoHashes(torrentBytes []byte) (infoHashV1, infoHashV2 string, err error) {
	infoRaw, err := bencode.ExtractInfoRaw(torrentBytes)
	if err != nil {
		return "", "", err
	}
	v1 := sha1.Sum(infoRaw)
	v2 := sha256.Sum256(infoRaw)
	return hex.EncodeToString(v1[:]), hex.EncodeToString(v2[:]), nil
}

// IsPureV1Torrent reports whether raw is a valid BitTorrent v1-only .torrent blob
// (non-empty SHA-1 info["pieces"] whose length is a multiple of 20, info["meta version"]
// is not 2, and BEP-52 info["file tree"] is absent).
func IsPureV1Torrent(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	val, err := bencode.Unmarshal(raw)
	if err != nil {
		return false
	}
	root, ok := val.(map[string]any)
	if !ok {
		return false
	}
	info, ok := root["info"].(map[string]any)
	if !ok {
		return false
	}
	if mv, hasMV := info["meta version"]; hasMV {
		if n, ok := mv.(int64); ok && n == 2 {
			return false
		}
	}
	if _, hasFileTree := info["file tree"]; hasFileTree {
		return false
	}
	var piecesLen int
	switch p := info["pieces"].(type) {
	case []byte:
		piecesLen = len(p)
	case string:
		piecesLen = len(p)
	default:
		return false
	}
	return piecesLen > 0 && piecesLen%20 == 0
}

func insertFileTree(root map[string]any, pathParts []string, length int64, piecesRoot []byte) error {
	if len(pathParts) == 0 {
		return fmt.Errorf("torrentpack: empty file tree path")
	}
	cur := root
	for i := 0; i < len(pathParts)-1; i++ {
		seg := pathParts[i]
		if existing, exists := cur[seg]; exists {
			next, ok := existing.(map[string]any)
			if !ok {
				return fmt.Errorf("torrentpack: invalid file tree node at %q", strings.Join(pathParts[:i+1], "/"))
			}
			if _, isLeaf := next[""]; isLeaf {
				return fmt.Errorf("torrentpack: file/directory collision at %q", strings.Join(pathParts[:i+1], "/"))
			}
			cur = next
		} else {
			next := make(map[string]any)
			cur[seg] = next
			cur = next
		}
	}
	leafName := pathParts[len(pathParts)-1]
	if _, exists := cur[leafName]; exists {
		return fmt.Errorf("torrentpack: duplicate or colliding file tree entry %q", strings.Join(pathParts, "/"))
	}
	leafMeta := map[string]any{
		"length": length,
	}
	if len(piecesRoot) == 32 {
		leafMeta["pieces root"] = piecesRoot
	}
	cur[leafName] = map[string]any{
		"": leafMeta,
	}
	return nil
}

// ShouldExcludePath reports whether a repo-relative slash path is excluded by OpenFace's
// legacy v1.0 canonical packing rules (VCS/cache metadata, OS junk, and transient temp/lock files).
func ShouldExcludePath(normPath string) bool {
	return shouldExcludePath(normPath)
}

// ShouldExcludePathV1_1 reports whether a repo-relative slash path is excluded under
// Packing Standard v1.1 Section 3:
//   - Any path component starting with '.' (all dotfiles and dot-directories)
//   - Any component equal to "__pycache__"
//   - Any path component starting with "id_rsa"
//   - Filenames ending with ".pem", ".key", ".incomplete", ".lock", ".part"
//   - OpenFace local junk ("Thumbs.db", "*.tmp", "*.metadata", "*.openface.torrent", "openface.manifest.v1.json").
func ShouldExcludePathV1_1(normPath string) bool {
	p := strings.Trim(strings.ReplaceAll(normPath, "\\", "/"), "/")
	if p == "" {
		return false
	}
	parts := strings.Split(p, "/")
	for _, seg := range parts {
		if strings.HasPrefix(seg, ".") || seg == "__pycache__" || strings.HasPrefix(seg, "id_rsa") {
			return true
		}
	}
	base := parts[len(parts)-1]
	switch base {
	case "Thumbs.db", "openface.manifest.v1.json":
		return true
	}
	if strings.HasSuffix(base, ".pem") || strings.HasSuffix(base, ".key") ||
		strings.HasSuffix(base, ".incomplete") || strings.HasSuffix(base, ".lock") ||
		strings.HasSuffix(base, ".part") || strings.HasSuffix(base, ".tmp") ||
		strings.HasSuffix(base, ".metadata") || strings.HasSuffix(base, ".openface.torrent") {
		return true
	}
	return false
}

// ShouldExcludePathForProfile evaluates path exclusions for the specified packing profile.
func ShouldExcludePathForProfile(profile, normPath string) bool {
	if p, err := NormalizePackProfile(profile); err == nil && IsPackingStandardProfile(p) {
		return ShouldExcludePathV1_1(normPath)
	}
	return shouldExcludePath(normPath)
}

func shouldExcludePath(normPath string) bool {
	p := strings.Trim(strings.ReplaceAll(normPath, "\\", "/"), "/")
	if p == "" {
		return false
	}
	if p == ".git" || strings.HasPrefix(p, ".git/") ||
		p == ".huggingface" || strings.HasPrefix(p, ".huggingface/") ||
		p == ".no_exist" || strings.HasPrefix(p, ".no_exist/") ||
		p == ".pad" || strings.HasPrefix(p, ".pad/") {
		return true
	}
	base := p
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		base = p[idx+1:]
	}
	switch base {
	case ".DS_Store", "Thumbs.db", "openface.manifest.v1.json":
		return true
	}
	if strings.HasSuffix(base, ".tmp") || strings.HasSuffix(base, ".part") ||
		strings.HasSuffix(base, ".incomplete") || strings.HasSuffix(base, ".lock") ||
		strings.HasSuffix(base, ".metadata") || strings.HasSuffix(base, ".openface.torrent") {
		return true
	}
	return false
}

// v1PieceHasher computes aligned 20-byte SHA-1 piece hashes for hybrid v1 compatibility.
type v1PieceHasher struct {
	pieceLen int64
	curHash  hash.Hash
	curCount int64
	pieces   []byte
}

func newV1PieceHasher(pieceLen int64) *v1PieceHasher {
	return &v1PieceHasher{
		pieceLen: pieceLen,
		curHash:  sha1.New(),
	}
}

func (v *v1PieceHasher) Write(p []byte) {
	for len(p) > 0 {
		rem := v.pieceLen - v.curCount
		n := int64(len(p))
		if n > rem {
			n = rem
		}
		_, _ = v.curHash.Write(p[:n])
		v.curCount += n
		p = p[n:]
		if v.curCount == v.pieceLen {
			v.pieces = v.curHash.Sum(v.pieces)
			v.curHash.Reset()
			v.curCount = 0
		}
	}
}

func (v *v1PieceHasher) Finalize(padToPieceBoundary bool) []byte {
	if v.curCount > 0 {
		if padToPieceBoundary {
			pad := v.pieceLen - v.curCount
			zeros := make([]byte, 32*1024)
			for pad > 0 {
				n := pad
				if n > int64(len(zeros)) {
					n = int64(len(zeros))
				}
				_, _ = v.curHash.Write(zeros[:n])
				pad -= n
			}
		}
		v.pieces = v.curHash.Sum(v.pieces)
		v.curHash.Reset()
		v.curCount = 0
	}
	return v.pieces
}
