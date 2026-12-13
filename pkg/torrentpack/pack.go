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
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
)

// DefaultTrackers provides resilient, public open trackers paired with Mainline DHT/PEX.
var DefaultTrackers = []string{
	"udp://tracker.openface.co:6969/announce",
	"udp://tracker.opentrackr.org:1337/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://exodus.desync.com:6969/announce",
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
	PieceLength int64 // 0 = auto-select via CanonicalPieceLength(totalBytes)
	Trackers    []string
	WebSeeds    []string
	Comment     string
	CreatedAt   time.Time
	// HashCache, when set, reuses per-file hashes from earlier runs for files whose
	// FileSpec.CacheID is unchanged, so re-packing an unchanged directory reads no file data.
	// Cached results produce byte-identical torrents.
	HashCache HashCache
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
	specs, err := CollectDirectoryFiles(dir)
	if err != nil {
		return nil, err
	}
	if opts.Name == "" {
		opts.Name = filepath.Base(filepath.Clean(dir))
	}
	return PackStream(specs, opts)
}

// CollectDirectoryFiles gathers all canonical files inside dir, dereferencing symlinks
// safely with cycle detection so symlink loops can never cause unbounded recursion.
func CollectDirectoryFiles(dir string) ([]FileSpec, error) {
	specs, err := collectDirectoryFilesVisited(dir, make(map[string]bool))
	if err != nil {
		return nil, err
	}
	sort.Slice(specs, func(i, j int) bool {
		return compareRelPath(specs[i].RelPath, specs[j].RelPath) < 0
	})
	return specs, nil
}

// compareRelPath orders slash-separated relative paths component by component,
// matching a depth-first traversal of the BEP-52 v2 file tree (whose keys are
// sorted per directory level). Comparing the joined strings instead would
// order e.g. "20231101.be-x-old/f" before "20231101.be/f" ('-' < '/'), while
// the file tree puts "20231101.be" before "20231101.be-x-old" — and BEP-52
// requires the v1 "files" list to follow the file tree order.
func compareRelPath(a, b string) int {
	aParts := strings.Split(a, "/")
	bParts := strings.Split(b, "/")
	for i := 0; i < len(aParts) && i < len(bParts); i++ {
		if c := strings.Compare(aParts[i], bParts[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(aParts) < len(bParts):
		return -1
	case len(aParts) > len(bParts):
		return 1
	default:
		return 0
	}
}

func collectDirectoryFilesVisited(dir string, visited map[string]bool) ([]FileSpec, error) {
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

	var specs []FileSpec
	err = filepath.WalkDir(absRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == absRoot {
			return nil
		}
		rel, err := filepath.Rel(absRoot, path)
		if err != nil {
			return err
		}
		norm := filepath.ToSlash(rel)
		if shouldExcludePath(norm) {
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
			if d.Type()&os.ModeSymlink != 0 {
				// Walk symlinked subdirectory with shared cycle guard.
				subSpecs, err := collectDirectoryFilesVisited(path, visited)
				if err != nil {
					return err
				}
				for _, s := range subSpecs {
					s.RelPath = norm + "/" + s.RelPath
					specs = append(specs, s)
				}
			}
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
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

// PackStream packs an arbitrary sequence of FileSpecs (local files or remote HTTP streams)
// into a deterministic Hybrid BitTorrent v1+v2 .torrent in a single pass with fixed RAM.
func PackStream(specs []FileSpec, opts PackOptions) (*PackResult, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("torrentpack: cannot pack empty repository")
	}

	sorted := make([]FileSpec, len(specs))
	copy(sorted, specs)
	for i := range sorted {
		sorted[i].RelPath = strings.TrimPrefix(filepath.ToSlash(sorted[i].RelPath), "/")
	}
	// Component-wise order, not joined-string order, so the v1 "files" list
	// below matches the v2 file tree traversal as BEP-52 requires. Padding
	// files are inserted during the same iteration, right after the file they
	// align, so piece alignment is unaffected by the ordering change.
	sort.Slice(sorted, func(i, j int) bool {
		return compareRelPath(sorted[i].RelPath, sorted[j].RelPath) < 0
	})

	var totalBytes int64
	lastNonEmptyIdx := -1
	for i, s := range sorted {
		totalBytes += s.Size
		if s.Size > 0 {
			lastNonEmptyIdx = i
		}
	}

	pieceLen := opts.PieceLength
	if pieceLen <= 0 {
		pieceLen = CanonicalPieceLength(totalBytes)
	}
	if pieceLen < BlockSize || (pieceLen&(pieceLen-1)) != 0 {
		return nil, fmt.Errorf("torrentpack: piece length %d must be a power of 2 >= %d", pieceLen, BlockSize)
	}

	fileTree := make(map[string]any)
	pieceLayers := make(map[string]any)
	v1Files := make([]any, 0, len(sorted)*2)
	var v1PiecesBuf []byte
	packedFiles := make([]PackedFile, 0, len(sorted))
	var actualTotal int64
	var reusedFiles int
	var reusedBytes int64

	for i, s := range sorted {
		hasLaterNonEmpty := i < lastNonEmptyIdx
		res, reused, err := hashFileSpec(s, pieceLen, hasLaterNonEmpty, opts.HashCache)
		if err != nil {
			return nil, err
		}
		if reused {
			reusedFiles++
			reusedBytes += res.SizeBytes
		}

		actualTotal += res.SizeBytes
		parts := strings.Split(s.RelPath, "/")
		insertFileTree(fileTree, parts, res.SizeBytes, res.PiecesRoot)
		if len(res.PieceLayer) > 0 && len(res.PiecesRoot) == 32 {
			pieceLayers[string(res.PiecesRoot)] = res.PieceLayer
		}

		v1Files = append(v1Files, map[string]any{
			"length": res.SizeBytes,
			"path":   parts,
		})
		v1PiecesBuf = append(v1PiecesBuf, res.V1PieceSHA1...)

		// Hybrid BEP-52 / BEP-47 padding file between non-empty files so next file aligns on a piece boundary.
		if res.SizeBytes > 0 && hasLaterNonEmpty {
			if rem := res.SizeBytes % pieceLen; rem != 0 {
				padLen := pieceLen - rem
				v1Files = append(v1Files, map[string]any{
					"attr":   "p",
					"length": padLen,
					"path":   []string{".pad", fmt.Sprintf("%d", padLen)},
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

	name := opts.Name
	if name == "" {
		name = "openface-archive"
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

// CanonicalSubsetName creates a deterministic filesystem-safe torrent root name for a repo commit
// and optional v0.2 logical subset/partition label. When subset is empty it is bit-identical to v0.1.
func CanonicalSubsetName(repoID, subset, revision string) string {
	safeRepo := strings.ReplaceAll(strings.Trim(repoID, "/"), "/", "--")
	cleanSub := SanitizeSubsetLabel(subset)
	if cleanSub != "" {
		safeRepo = safeRepo + "--" + cleanSub
	}
	rev := strings.TrimSpace(revision)
	if len(rev) > 12 {
		rev = rev[:12]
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

func insertFileTree(root map[string]any, pathParts []string, length int64, piecesRoot []byte) {
	cur := root
	for i := 0; i < len(pathParts)-1; i++ {
		seg := pathParts[i]
		next, ok := cur[seg].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[seg] = next
		}
		cur = next
	}
	leafMeta := map[string]any{
		"length": length,
	}
	if len(piecesRoot) == 32 {
		leafMeta["pieces root"] = piecesRoot
	}
	cur[pathParts[len(pathParts)-1]] = map[string]any{
		"": leafMeta,
	}
}

func shouldExcludePath(normPath string) bool {
	if normPath == ".git" || strings.HasPrefix(normPath, ".git/") ||
		normPath == ".huggingface" || strings.HasPrefix(normPath, ".huggingface/") ||
		normPath == ".no_exist" || strings.HasPrefix(normPath, ".no_exist/") {
		return true
	}
	base := normPath
	if idx := strings.LastIndex(normPath, "/"); idx >= 0 {
		base = normPath[idx+1:]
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
