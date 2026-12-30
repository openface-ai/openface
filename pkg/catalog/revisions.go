package catalog

import (
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

const (
	// MaxArchivedRevisions caps the number of superseded historical revisions retained
	// per catalog entry (in addition to the active default revision). When exceeded,
	// Genesis (index 0) and the newest MaxArchivedRevisions-1 revisions are preserved.
	MaxArchivedRevisions = 32

	// MaxArchivedRevisionTotalFiles caps the total number of Manifest.Files entries across
	// all archived historical revisions retained on a single catalog entry so high-file-count
	// repositories never exceed maxSnapshotJSONLLineBytes and break mirror synchronization.
	MaxArchivedRevisionTotalFiles = 20_000

	// maxArchivedRevisionsBytes caps the conservative serialized JSON byte budget for all
	// archived revisions on a single entry, leaving >=8 MiB headroom inside maxSnapshotJSONLLineBytes.
	maxArchivedRevisionsBytes = 24 << 20

	// Semantic upstream drift classifications produced without downloading weight files.
	DriftDocsOnly            = "docs_only"
	DriftConfigFix           = "config_fix"
	DriftWeightsAdded        = "weights_added"
	DriftWeightsModified     = "weights_modified"
	DriftDestructiveOrUnsafe = "destructive_or_unsafe"

	// SoftDeleteDropFraction marks >25% total or weight-byte drops as suspected soft-deletes.
	SoftDeleteDropFraction = 0.25
)

// Sentinel errors for historical revision lookup and rollback promotion.
var (
	ErrRevisionNotFound  = errors.New("catalog: revision not found")
	ErrRevisionAmbiguous = errors.New("catalog: revision prefix is ambiguous")
)

// UpstreamTreeFile describes a single file observed from an upstream repository tree API
// without downloading the file contents.
type UpstreamTreeFile struct {
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256,omitempty"`   // Optional LFS sha256 hex or git oid
	Modified  bool   `json:"modified,omitempty"` // Optional flag set when caller parsed commit diff (catches same-length edits)
}

// RevisionDiff summarizes the deterministic file-level delta between two archived manifests.
type RevisionDiff struct {
	AddedFiles    int      `json:"added_files,omitempty"`
	ModifiedFiles int      `json:"modified_files,omitempty"`
	RemovedFiles  int      `json:"removed_files,omitempty"`
	AddedBytes    int64    `json:"added_bytes,omitempty"`
	RemovedBytes  int64    `json:"removed_bytes,omitempty"`
	SampleChanged []string `json:"sample_changed,omitempty"`
	Summary       string   `json:"summary,omitempty"`
}

// DriftSummary records a zero-download semantic classification of how upstream diverged
// from the currently archived snapshot.
type DriftSummary struct {
	Class               string    `json:"class"`
	UpstreamCommitSHA   string    `json:"upstream_commit_sha,omitempty"`
	CommitTitle         string    `json:"commit_title,omitempty"`
	CommitDate          string    `json:"commit_date,omitempty"`
	CheckedAt           time.Time `json:"checked_at,omitzero"`
	AddedFiles          int       `json:"added_files,omitempty"`
	ModifiedFiles       int       `json:"modified_files,omitempty"`
	RemovedFiles        int       `json:"removed_files,omitempty"`
	AddedWeights        int       `json:"added_weights,omitempty"`
	ModifiedWeights     int       `json:"modified_weights,omitempty"`
	RemovedWeights      int       `json:"removed_weights,omitempty"`
	NewUnsafeFiles      []string  `json:"new_unsafe_files,omitempty"`
	SampleChanged       []string  `json:"sample_changed,omitempty"`
	SizeDeltaBytes      int64     `json:"size_delta_bytes,omitempty"`
	Summary             string    `json:"summary,omitempty"`
	SafeAutoRefresh     bool      `json:"safe_auto_refresh"`
	SoftDeleteSuspected bool      `json:"soft_delete_suspected,omitempty"`
}

// ArchivedRevision stores an immutable historical snapshot displaced by a newer revision.
type ArchivedRevision struct {
	Manifest        manifest.Manifest `json:"manifest"`
	HasTorrentBlob  bool              `json:"has_torrent_blob"`
	VerifiedWitness int               `json:"verified_witnesses"`
	SeederCount     int               `json:"seeder_count,omitempty"`
	ArchivedAt      time.Time         `json:"archived_at,omitzero"`
	SupersededAt    time.Time         `json:"superseded_at,omitzero"`
	DriftClass      string            `json:"drift_class,omitempty"`
	Diff            *RevisionDiff     `json:"diff,omitempty"`

	hbAppliedSeq uint64 `json:"-"` // highest hbSeq applied to this revision's seeder count (protected by s.mu)
}

// RevisionSummary provides slim revision timeline metadata (omitting Manifest.Files)
// for API and UI revision switchers.
type RevisionSummary struct {
	Revision        string        `json:"revision"`
	InfoHashV1      string        `json:"infohash_v1,omitempty"`
	InfoHashV2      string        `json:"infohash_v2"`
	MagnetURI       string        `json:"magnet_uri,omitempty"`
	TotalSizeBytes  int64         `json:"total_size_bytes"`
	FileCount       int           `json:"file_count"`
	CreatedAt       time.Time     `json:"created_at,omitzero"`
	ArchivedAt      time.Time     `json:"archived_at,omitzero"`
	SupersededAt    time.Time     `json:"superseded_at,omitzero"`
	VerifiedWitness int           `json:"verified_witnesses"`
	SeederCount     int           `json:"seeder_count"`
	SecurityStatus  string        `json:"security_status,omitempty"`
	DriftClass      string        `json:"drift_class,omitempty"`
	Diff            *RevisionDiff `json:"diff,omitempty"`
	Current         bool          `json:"current"`
}

var weightFileExtensions = map[string]bool{
	".safetensors": true,
	".gguf":        true,
	".bin":         true,
	".pt":          true,
	".pth":         true,
	".ckpt":        true,
	".onnx":        true,
	".msgpack":     true,
	".h5":          true,
	".hdf5":        true,
	".parquet":     true,
	".arrow":       true,
	".feather":     true,
	".lance":       true,
	".npy":         true,
	".npz":         true,
	".strata":      true,
	".mlmodel":     true,
	".ot":          true,
	".tflite":      true,
	".pb":          true,
}

var docsOnlyExtensions = map[string]bool{
	".md":       true,
	".markdown": true,
	".txt":      true,
	".rst":      true,
	".png":      true,
	".jpg":      true,
	".jpeg":     true,
	".webp":     true,
	".svg":      true,
	".gif":      true,
	".pdf":      true,
	".avif":     true,
}

var docsNamedFileAllowedExts = map[string]bool{
	"":          true,
	".md":       true,
	".markdown": true,
	".txt":      true,
	".rst":      true,
	".pdf":      true,
	".bib":      true,
	".cff":      true,
	".html":     true,
	".htm":      true,
	".adoc":     true,
	".org":      true,
	".rtf":      true,
	".docx":     true,
}

var docsNamedPrefixes = []string{
	"readme",
	"license",
	"licence",
	"notice",
	"authors",
	"citation",
	"model_card",
	"model-card",
	"use_policy",
	"use-policy",
	"acceptable_use",
	"acceptable-use",
}

var extraUnsafeExtensions = map[string]bool{
	".sh":       true,
	".bash":     true,
	".zsh":      true,
	".fish":     true,
	".ksh":      true,
	".bat":      true,
	".cmd":      true,
	".ps1":      true,
	".psm1":     true,
	".vbs":      true,
	".exe":      true,
	".msi":      true,
	".com":      true,
	".scr":      true,
	".whl":      true,
	".egg":      true,
	".appimage": true,
	".ipynb":    true,
	".js":       true,
	".mjs":      true,
	".cjs":      true,
	".jar":      true,
	".7z":       true,
	".rar":      true,
	".dmg":      true,
	".pkg":      true,
	".deb":      true,
	".rpm":      true,
}

var safeConfigOrTokenizerExts = map[string]bool{
	".json":     true,
	".yaml":     true,
	".yml":      true,
	".toml":     true,
	".jinja":    true,
	".jinja2":   true,
	".model":    true,
	".spm":      true,
	".tiktoken": true,
	".bpe":      true,
}

var driftCompressedWrapperExts = map[string]bool{
	".gz":   true,
	".bz2":  true,
	".xz":   true,
	".lzma": true,
	".zst":  true,
	".z":    true,
	".tar":  true,
	".tgz":  true,
	".tbz2": true,
	".txz":  true,
	".zip":  true,
}

func isInvalidOrTraversalDriftPath(raw string) bool {
	if strings.IndexByte(raw, 0) >= 0 || strings.ContainsAny(raw, "\r\n") {
		return true
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	if strings.Contains(trimmed, "\\") || strings.HasPrefix(trimmed, "/") || strings.Contains(trimmed, "..") {
		return true
	}
	return normalizeDriftPath(trimmed) == ""
}

func normalizeDriftPath(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	s = strings.TrimLeft(s, "/")
	for strings.HasPrefix(s, "./") {
		s = strings.TrimPrefix(s, "./")
	}
	s = strings.TrimRight(s, "/")
	if s == "" || s == "." {
		return ""
	}
	if strings.IndexByte(s, 0) >= 0 {
		return s
	}
	cleaned := path.Clean(s)
	if cleaned == "." || cleaned == "/" || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}

func normalizeUnsafeCheckPath(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	s = strings.TrimRightFunc(s, func(r rune) bool {
		return r == '/' || r == '\\' || r == '.' || unicode.IsSpace(r)
	})
	baseStart := strings.LastIndexByte(s, '/') + 1
	if colon := strings.IndexByte(s[baseStart:], ':'); colon >= 0 {
		s = s[:baseStart+colon]
	}
	return strings.TrimRightFunc(s, func(r rune) bool {
		return r == '/' || r == '\\' || r == '.' || unicode.IsSpace(r)
	})
}

func hasExtraUnsafeExt(cand string) bool {
	check := func(s string) bool {
		rawExt := strings.ToLower(path.Ext(strings.ReplaceAll(s, "\\", "/")))
		if extraUnsafeExtensions[rawExt] {
			return true
		}
		norm := normalizeUnsafeCheckPath(s)
		normExt := strings.ToLower(path.Ext(norm))
		if extraUnsafeExtensions[normExt] {
			return true
		}
		if driftCompressedWrapperExts[normExt] {
			cur := norm
			curExt := normExt
			depth := 0
			for driftCompressedWrapperExts[curExt] && len(cur) > len(curExt) {
				depth++
				if depth > 5 {
					// Reject >5 nested compression wrappers as unsafe to prevent wrapper-depth evasion.
					return true
				}
				cur = normalizeUnsafeCheckPath(cur[:len(cur)-len(curExt)])
				curExt = strings.ToLower(path.Ext(cur))
				if extraUnsafeExtensions[curExt] {
					return true
				}
			}
		}
		return false
	}
	if check(cand) {
		return true
	}
	if strings.IndexByte(cand, 0) >= 0 {
		for _, seg := range strings.Split(cand, "\x00") {
			if seg != "" && check(seg) {
				return true
			}
		}
	}
	return false
}

func isSafeConfigOrTokenizerPath(p string) bool {
	if IsUnsafeCodeOrPicklePath(p) || IsWeightFilePath(p) {
		return false
	}
	norm := normalizeDriftPath(p)
	if norm == "" {
		return false
	}
	base := strings.ToLower(path.Base(norm))
	if base == "" || base == "." {
		return false
	}
	ext := path.Ext(base)
	if ext != "" && base != ext && safeConfigOrTokenizerExts[ext] {
		return true
	}
	if ext == ".txt" {
		switch base {
		case "vocab.txt", "merges.txt":
			return true
		}
		if strings.HasPrefix(base, "tokenizer") ||
			strings.HasPrefix(base, "special_tokens") ||
			strings.HasPrefix(base, "added_tokens") {
			return true
		}
	}
	return false
}

// IsWeightFilePath reports whether p is a model weight or dataset tensor/shard artifact.
func IsWeightFilePath(p string) bool {
	norm := normalizeDriftPath(p)
	if norm == "" {
		return false
	}
	base := strings.ToLower(path.Base(norm))
	if base == "" || base == "." || base == ".gitattributes" || base == ".gitignore" {
		return false
	}
	// Exclude known non-weight Hugging Face Trainer metadata binaries.
	if base == "training_args.bin" {
		return false
	}
	ext := path.Ext(base)
	if ext == "" || base == ext {
		return false
	}
	return weightFileExtensions[ext]
}

// IsUnsafeCodeOrPicklePath reports whether p is an executable code, native library, script,
// wheel, or pickle-based executable serialization path aligned with manifest.AuditSecurity.
func IsUnsafeCodeOrPicklePath(p string) bool {
	if strings.TrimSpace(p) == "" {
		return false
	}
	sec := manifest.AuditSecurity([]manifest.FileEntry{{Path: p}})
	if sec.HasPickleFiles || sec.HasPythonCode {
		return true
	}
	return hasExtraUnsafeExt(p)
}

func isConfigOrTokenizerTxt(baseLower string) bool {
	if !strings.HasSuffix(baseLower, ".txt") {
		return false
	}
	switch baseLower {
	case "vocab.txt", "merges.txt", "requirements.txt", "constraints.txt", "labels.txt", "classes.txt", "synsets.txt":
		return true
	}
	if strings.HasPrefix(baseLower, "vocab") ||
		strings.HasSuffix(baseLower, "_vocab.txt") ||
		strings.HasSuffix(baseLower, "-vocab.txt") ||
		strings.HasPrefix(baseLower, "merges") ||
		strings.HasSuffix(baseLower, "_merges.txt") ||
		strings.HasSuffix(baseLower, "-merges.txt") ||
		strings.HasPrefix(baseLower, "tokenizer") ||
		strings.HasPrefix(baseLower, "requirements-") ||
		strings.HasPrefix(baseLower, "requirements_") ||
		strings.HasPrefix(baseLower, "special_tokens") ||
		strings.HasPrefix(baseLower, "added_tokens") {
		return true
	}
	return false
}

// IsDocsOnlyFilePath reports whether p is documentation, licensing, image/media, or git
// attribute metadata that does not affect model execution, tokenization, or weights.
func IsDocsOnlyFilePath(p string) bool {
	if IsUnsafeCodeOrPicklePath(p) || IsWeightFilePath(p) {
		return false
	}
	norm := normalizeDriftPath(p)
	if norm == "" {
		return false
	}
	base := strings.ToLower(path.Base(norm))
	if base == "" || base == "." {
		return false
	}
	if base == ".gitattributes" || base == ".gitignore" {
		return true
	}
	ext := path.Ext(base)
	if ext == ".txt" && isConfigOrTokenizerTxt(base) {
		return false
	}
	for _, pref := range docsNamedPrefixes {
		if strings.HasPrefix(base, pref) {
			if docsNamedFileAllowedExts[ext] {
				return true
			}
			// Handle extensionless hyphenated names like LICENSE-MIT or LICENSE-2.0
			if len(base) == len(pref) || base[len(pref)] == '-' || base[len(pref)] == '_' {
				if !strings.HasSuffix(base, ".json") && !strings.HasSuffix(base, ".yaml") &&
					!strings.HasSuffix(base, ".yml") && !strings.HasSuffix(base, ".toml") &&
					!strings.HasSuffix(base, ".jinja") && !strings.HasSuffix(base, ".jinja2") {
					return true
				}
			}
		}
	}
	return docsOnlyExtensions[ext]
}

func sanitizeDriftString(raw string, maxRunes int) string {
	if raw == "" || maxRunes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	prevSpace := true
	for _, r := range raw {
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsControl(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	s := strings.TrimSpace(b.String())
	if s == "" {
		return ""
	}
	runes := []rune(s)
	if len(runes) > maxRunes {
		return strings.TrimSpace(string(runes[:maxRunes]))
	}
	return s
}

func sanitizeDriftClass(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case DriftDocsOnly:
		return DriftDocsOnly
	case DriftConfigFix:
		return DriftConfigFix
	case DriftWeightsAdded:
		return DriftWeightsAdded
	case DriftWeightsModified:
		return DriftWeightsModified
	case DriftDestructiveOrUnsafe:
		return DriftDestructiveOrUnsafe
	default:
		return ""
	}
}

func sanitizeDriftStringSlice(in []string, maxItems, maxRunes int) []string {
	if len(in) == 0 || maxItems <= 0 {
		return nil
	}
	limit := len(in)
	if limit > maxItems {
		limit = maxItems
	}
	out := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		if clean := sanitizeDriftString(in[i], maxRunes); clean != "" {
			out = append(out, clean)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func appendUniqueCapped(dst []string, limit int, groups ...[]string) []string {
	if limit <= 0 {
		return nil
	}
	seen := make(map[string]bool, limit)
	for _, s := range dst {
		seen[s] = true
	}
	for _, grp := range groups {
		if len(grp) == 0 {
			continue
		}
		sorted := append([]string(nil), grp...)
		sort.Strings(sorted)
		for _, p := range sorted {
			clean := sanitizeDriftString(p, 256)
			if clean == "" || seen[clean] {
				continue
			}
			seen[clean] = true
			dst = append(dst, clean)
			if len(dst) >= limit {
				return dst
			}
		}
	}
	return dst
}

// ClassifyUpstreamDiff performs pure, deterministic, zero-download semantic drift classification
// by comparing an archived manifest's file table against an upstream repository tree snapshot.
func ClassifyUpstreamDiff(
	archived manifest.Manifest,
	upstreamFiles []UpstreamTreeFile,
	upstreamSHA, commitTitle, commitDate string,
	now time.Time,
) DriftSummary {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC().Truncate(time.Second)

	sha := strings.TrimSpace(upstreamSHA)
	if len(sha) > 64 {
		sha = sha[:64]
	}
	if isHex40Lower(strings.ToLower(sha)) {
		sha = strings.ToLower(sha)
	}

	ds := DriftSummary{
		UpstreamCommitSHA: sha,
		CommitTitle:       sanitizeDriftString(commitTitle, 140),
		CommitDate:        sanitizeDriftString(commitDate, 40),
		CheckedAt:         now,
	}

	type archivedFile struct {
		path      string
		sizeBytes int64
		sha256    string
	}
	archivedMap := make(map[string]archivedFile, len(archived.Files))
	archivedLower := make(map[string]string, len(archived.Files))
	var archivedFileBytes int64
	var archivedWeightBytes int64
	archivedWeightCount := 0

	for _, f := range archived.Files {
		norm := normalizeDriftPath(f.Path)
		if norm == "" || torrentpack.ShouldExcludePath(norm) {
			continue
		}
		sz := f.SizeBytes
		if sz < 0 {
			sz = 0
		}
		if prev, dup := archivedMap[norm]; dup {
			archivedFileBytes -= prev.sizeBytes
			if IsWeightFilePath(norm) {
				archivedWeightCount--
				archivedWeightBytes -= prev.sizeBytes
			}
		}
		archivedMap[norm] = archivedFile{
			path:      norm,
			sizeBytes: sz,
			sha256:    strings.ToLower(strings.TrimSpace(f.SHA256)),
		}
		lower := strings.ToLower(norm)
		if _, exists := archivedLower[lower]; !exists {
			archivedLower[lower] = norm
		}
		archivedFileBytes += sz
		if IsWeightFilePath(norm) {
			archivedWeightCount++
			archivedWeightBytes += sz
		}
	}

	type upstreamFile struct {
		rawPath   string
		path      string
		sizeBytes int64
		sha256    string
		modified  bool
	}
	upstreamMap := make(map[string]upstreamFile, len(upstreamFiles))
	upstreamLower := make(map[string]string, len(upstreamFiles))
	var upstreamTotalBytes int64
	var invalidOrTraversalPaths []string
	var caseOrDupConflictPaths []string
	caseOrDupConflict := false
	isV11 := torrentpack.IsPackingStandardProfile(archived.PackingVersion)

	for _, u := range upstreamFiles {
		rawTrimmed := strings.TrimSpace(u.Path)
		hasNUL := strings.IndexByte(u.Path, 0) >= 0
		norm := normalizeDriftPath(u.Path)
		if (rawTrimmed != "" || hasNUL) && (norm == "" || isInvalidOrTraversalDriftPath(u.Path)) {
			sanitized := sanitizeDriftString(u.Path, 256)
			if sanitized == "" {
				sanitized = "<invalid-path>"
			}
			invalidOrTraversalPaths = append(invalidOrTraversalPaths, sanitized)
			continue
		}
		if norm == "" {
			continue
		}
		unsafeRaw := IsUnsafeCodeOrPicklePath(u.Path) || IsUnsafeCodeOrPicklePath(norm)
		lower := strings.ToLower(norm)
		if !unsafeRaw {
			if torrentpack.ShouldExcludePath(norm) {
				continue
			}
			// Packing Standard v1.1 excludes dotfiles like .gitattributes at archive time;
			// skip benign v1.1-excluded paths not present in archived.Files (and not case-colliding) to avoid false diffs.
			if isV11 && torrentpack.ShouldExcludePathV1_1(norm) {
				_, inArchived := archivedMap[norm]
				_, inArchivedLower := archivedLower[lower]
				if !inArchived && !inArchivedLower {
					continue
				}
			}
		}
		sz := u.SizeBytes
		if sz < 0 {
			sz = 0
		}
		uSHA := strings.ToLower(strings.TrimSpace(u.SHA256))
		if prevNorm, exists := upstreamLower[lower]; exists && prevNorm != norm {
			caseOrDupConflict = true
			caseOrDupConflictPaths = append(caseOrDupConflictPaths, norm)
		} else if !exists {
			upstreamLower[lower] = norm
		}
		if archNorm, exists := archivedLower[lower]; exists && archNorm != norm {
			caseOrDupConflict = true
			caseOrDupConflictPaths = append(caseOrDupConflictPaths, norm)
		}
		mergedModified := u.Modified
		if prev, dup := upstreamMap[norm]; dup {
			if prev.sizeBytes != sz || prev.sha256 != uSHA {
				caseOrDupConflict = true
				caseOrDupConflictPaths = append(caseOrDupConflictPaths, norm)
			}
			mergedModified = prev.modified || u.Modified
			upstreamTotalBytes -= prev.sizeBytes
		}
		upstreamMap[norm] = upstreamFile{
			rawPath:   u.Path,
			path:      norm,
			sizeBytes: sz,
			sha256:    uSHA,
			modified:  mergedModified,
		}
		upstreamTotalBytes += sz
	}

	// Deterministic sorted key lists.
	upKeys := make([]string, 0, len(upstreamMap))
	for k := range upstreamMap {
		upKeys = append(upKeys, k)
	}
	sort.Strings(upKeys)

	archKeys := make([]string, 0, len(archivedMap))
	for k := range archivedMap {
		archKeys = append(archKeys, k)
	}
	sort.Strings(archKeys)

	var (
		newUnsafeAll               []string
		removedWeightPaths         []string
		modifiedWeightPaths        []string
		addedWeightPaths           []string
		otherNonDocsPaths          []string
		docsPaths                  []string
		removedOrShrunkWeight      int64
		nonDocsChanged             bool
		nonDocsRemoved             int
		unallowlistedNonDocs       bool
		modifiedUnsafeCode         bool
		unverifiableSensitiveFiles bool
	)
	if len(invalidOrTraversalPaths) > 0 {
		newUnsafeAll = append(newUnsafeAll, invalidOrTraversalPaths...)
	}

	for _, p := range upKeys {
		u := upstreamMap[p]
		a, existed := archivedMap[p]
		isWeight := IsWeightFilePath(p)
		isUnsafe := IsUnsafeCodeOrPicklePath(u.rawPath) || IsUnsafeCodeOrPicklePath(p)
		isDocs := IsDocsOnlyFilePath(p)

		if !existed {
			ds.AddedFiles++
			if isWeight {
				ds.AddedWeights++
				addedWeightPaths = append(addedWeightPaths, p)
			}
			if isUnsafe {
				newUnsafeAll = append(newUnsafeAll, p)
			}
			if !isDocs {
				nonDocsChanged = true
				if !isWeight && !isUnsafe {
					otherNonDocsPaths = append(otherNonDocsPaths, p)
					if !isSafeConfigOrTokenizerPath(p) {
						unallowlistedNonDocs = true
					}
				}
			} else {
				docsPaths = append(docsPaths, p)
			}
			continue
		}

		// File existed in archived snapshot: verify byte-equality provability on sensitive files
		// so a same-size backdoor to a non-LFS .py/unsafe or weight file can never auto-refresh.
		if (isUnsafe || isWeight) && (!isHex64Lower(u.sha256) || !isHex64Lower(a.sha256)) {
			unverifiableSensitiveFiles = true
		}

		// Determine if modified.
		modified := u.modified
		if !modified {
			if isHex64Lower(a.sha256) && isHex64Lower(u.sha256) {
				modified = a.sha256 != u.sha256 || a.sizeBytes != u.sizeBytes
			} else {
				modified = a.sizeBytes != u.sizeBytes
			}
		}
		if !modified {
			continue
		}

		ds.ModifiedFiles++
		if isWeight {
			ds.ModifiedWeights++
			modifiedWeightPaths = append(modifiedWeightPaths, p)
			if u.sizeBytes < a.sizeBytes {
				removedOrShrunkWeight += a.sizeBytes - u.sizeBytes
			}
		} else if isUnsafe {
			// Modifying an existing executable code/pickle file (e.g. modeling_*.py)
			// must never be auto-refreshed as a harmless config fix.
			modifiedUnsafeCode = true
			otherNonDocsPaths = append(otherNonDocsPaths, p)
		}
		if !isDocs {
			nonDocsChanged = true
			if !isWeight && !isUnsafe {
				otherNonDocsPaths = append(otherNonDocsPaths, p)
				if !isSafeConfigOrTokenizerPath(p) {
					unallowlistedNonDocs = true
				}
			}
		} else {
			docsPaths = append(docsPaths, p)
		}
	}

	for _, p := range archKeys {
		if _, stillPresent := upstreamMap[p]; stillPresent {
			continue
		}
		a := archivedMap[p]
		ds.RemovedFiles++
		if IsWeightFilePath(p) {
			ds.RemovedWeights++
			removedOrShrunkWeight += a.sizeBytes
			removedWeightPaths = append(removedWeightPaths, p)
		} else if !IsDocsOnlyFilePath(p) {
			nonDocsRemoved++
			nonDocsChanged = true
			otherNonDocsPaths = append(otherNonDocsPaths, p)
		} else {
			docsPaths = append(docsPaths, p)
		}
	}

	archivedRefBytes := archived.TotalSizeBytes
	if archivedRefBytes <= 0 {
		archivedRefBytes = archivedFileBytes
	}
	if len(archivedMap) > 0 {
		ds.SizeDeltaBytes = upstreamTotalBytes - archivedFileBytes
	} else if archived.TotalSizeBytes > 0 {
		ds.SizeDeltaBytes = upstreamTotalBytes - archived.TotalSizeBytes
	} else {
		ds.SizeDeltaBytes = upstreamTotalBytes
	}

	if len(newUnsafeAll) > 0 {
		ds.NewUnsafeFiles = appendUniqueCapped(nil, 10, newUnsafeAll)
	}
	ds.SampleChanged = appendUniqueCapped(
		nil,
		10,
		newUnsafeAll,
		caseOrDupConflictPaths,
		removedWeightPaths,
		modifiedWeightPaths,
		addedWeightPaths,
		otherNonDocsPaths,
		docsPaths,
	)

	emptyTreeDestructive := len(upstreamMap) == 0 && len(archivedMap) > 0
	weightDropSuspected := archivedWeightBytes > 0 &&
		float64(removedOrShrunkWeight) > float64(archivedWeightBytes)*SoftDeleteDropFraction
	totalDropSuspected := archivedRefBytes > 0 &&
		(archivedWeightCount > 0 || (archivedRefBytes >= 1<<20 && nonDocsChanged)) &&
		float64(archivedRefBytes-upstreamTotalBytes) > float64(archivedRefBytes)*SoftDeleteDropFraction
	softDelete := emptyTreeDestructive || ds.RemovedWeights > 0 || weightDropSuspected || totalDropSuspected

	// Strict Classification Priority (highest risk wins).
	switch {
	case len(ds.NewUnsafeFiles) > 0 || softDelete || modifiedUnsafeCode || caseOrDupConflict:
		ds.Class = DriftDestructiveOrUnsafe
		ds.SafeAutoRefresh = false
		ds.SoftDeleteSuspected = softDelete
	case ds.ModifiedWeights > 0:
		ds.Class = DriftWeightsModified
		ds.SafeAutoRefresh = false
	case ds.AddedWeights > 0:
		ds.Class = DriftWeightsAdded
		ds.SafeAutoRefresh = nonDocsRemoved == 0 && !unallowlistedNonDocs
	case nonDocsChanged:
		ds.Class = DriftConfigFix
		ds.SafeAutoRefresh = nonDocsRemoved == 0 && !unallowlistedNonDocs
	default:
		ds.Class = DriftDocsOnly
		ds.SafeAutoRefresh = false
	}

	// Safety gate: never auto-refresh without an archived file baseline or when existing
	// executable/weight files lack verifiable 64-hex SHA-256 digests in upstream tree metadata.
	if len(archivedMap) == 0 || unverifiableSensitiveFiles {
		ds.SafeAutoRefresh = false
	}

	ds.Summary = buildDriftSummaryText(ds, emptyTreeDestructive, modifiedUnsafeCode, caseOrDupConflict)
	return ds
}

func buildDriftSummaryText(ds DriftSummary, emptyTree, modifiedUnsafeCode, caseOrDupConflict bool) string {
	sample := func(paths []string) string {
		if len(paths) == 0 {
			return ""
		}
		if len(paths) <= 2 {
			return " (" + strings.Join(paths, ", ") + ")"
		}
		return fmt.Sprintf(" (%s, %s, +%d more)", paths[0], paths[1], len(paths)-2)
	}
	switch ds.Class {
	case DriftDestructiveOrUnsafe:
		if emptyTree {
			return fmt.Sprintf("Upstream tree is empty (soft-delete suspected; %d archived files missing)", ds.RemovedFiles)
		}
		var parts []string
		if len(ds.NewUnsafeFiles) > 0 {
			parts = append(parts, fmt.Sprintf("%d new unsafe file(s)%s", len(ds.NewUnsafeFiles), sample(ds.NewUnsafeFiles)))
		}
		if ds.RemovedWeights > 0 {
			parts = append(parts, fmt.Sprintf("%d weight file(s) removed", ds.RemovedWeights))
		}
		if ds.SoftDeleteSuspected && ds.RemovedWeights == 0 {
			parts = append(parts, "major weight size drop (>25%; soft-delete suspected)")
		}
		if modifiedUnsafeCode && len(parts) == 0 {
			parts = append(parts, "executable code file modified"+sample(ds.SampleChanged))
		}
		if caseOrDupConflict && len(parts) == 0 {
			parts = append(parts, "path case-collision or duplicate conflict"+sample(ds.SampleChanged))
		}
		if len(parts) == 0 {
			return "Destructive or unsafe upstream change detected"
		}
		return strings.Join(parts, "; ")
	case DriftWeightsModified:
		return fmt.Sprintf("%d weight file(s) modified%s", ds.ModifiedWeights, sample(ds.SampleChanged))
	case DriftWeightsAdded:
		return fmt.Sprintf("%d new weight file(s) added%s", ds.AddedWeights, sample(ds.SampleChanged))
	case DriftConfigFix:
		total := ds.AddedFiles + ds.ModifiedFiles + ds.RemovedFiles
		return fmt.Sprintf("Config/tokenizer updated (%d file(s))%s", total, sample(ds.SampleChanged))
	default:
		total := ds.AddedFiles + ds.ModifiedFiles + ds.RemovedFiles
		if total > 0 {
			return fmt.Sprintf("Docs/metadata only (%d file(s))%s", total, sample(ds.SampleChanged))
		}
		return "Docs/metadata commit only (no weight or config changes detected)"
	}
}

// ComputeManifestDiff computes the exact file-level diff and semantic drift class
// between an older archived manifest and a newer archived manifest using SHA-256 and size.
func ComputeManifestDiff(oldM, newM manifest.Manifest) (driftClass string, diff RevisionDiff) {
	upstream := make([]UpstreamTreeFile, 0, len(newM.Files))
	newMap := make(map[string]manifest.FileEntry, len(newM.Files))
	for _, f := range newM.Files {
		norm := normalizeDriftPath(f.Path)
		if norm == "" {
			continue
		}
		upstream = append(upstream, UpstreamTreeFile{
			Path:      norm,
			SizeBytes: f.SizeBytes,
			SHA256:    f.SHA256,
		})
		newMap[norm] = f
	}
	oldMap := make(map[string]manifest.FileEntry, len(oldM.Files))
	for _, f := range oldM.Files {
		norm := normalizeDriftPath(f.Path)
		if norm == "" {
			continue
		}
		oldMap[norm] = f
	}

	var addedBytes, removedBytes int64
	for p, nf := range newMap {
		nsz := nf.SizeBytes
		if nsz < 0 {
			nsz = 0
		}
		of, existed := oldMap[p]
		if !existed {
			addedBytes += nsz
			continue
		}
		osz := of.SizeBytes
		if osz < 0 {
			osz = 0
		}
		if nsz > osz {
			addedBytes += nsz - osz
		} else if osz > nsz {
			removedBytes += osz - nsz
		}
	}
	for p, of := range oldMap {
		if _, exists := newMap[p]; !exists {
			if of.SizeBytes > 0 {
				removedBytes += of.SizeBytes
			}
		}
	}

	ds := ClassifyUpstreamDiff(oldM, upstream, newM.Revision, "", "", time.Time{})
	diff = RevisionDiff{
		AddedFiles:    ds.AddedFiles,
		ModifiedFiles: ds.ModifiedFiles,
		RemovedFiles:  ds.RemovedFiles,
		AddedBytes:    addedBytes,
		RemovedBytes:  removedBytes,
		SampleChanged: ds.SampleChanged,
		Summary:       ds.Summary,
	}
	return ds.Class, diff
}

func cloneManifest(m manifest.Manifest) manifest.Manifest {
	cp := m
	if len(m.IncludePrefixes) > 0 {
		cp.IncludePrefixes = append([]string(nil), m.IncludePrefixes...)
	}
	if len(m.Tags) > 0 {
		cp.Tags = append([]string(nil), m.Tags...)
	}
	if len(m.WebSeeds) > 0 {
		cp.WebSeeds = append([]string(nil), m.WebSeeds...)
	}
	if len(m.Trackers) > 0 {
		cp.Trackers = append([]string(nil), m.Trackers...)
	}
	if len(m.Files) > 0 {
		cp.Files = append([]manifest.FileEntry(nil), m.Files...)
	}
	if len(m.Attestations) > 0 {
		cp.Attestations = append([]manifest.Attestation(nil), m.Attestations...)
	}
	if len(m.Security.PickleFiles) > 0 {
		cp.Security.PickleFiles = append([]string(nil), m.Security.PickleFiles...)
	}
	if len(m.Security.PythonFiles) > 0 {
		cp.Security.PythonFiles = append([]string(nil), m.Security.PythonFiles...)
	}
	return cp
}

func cloneRevisionDiff(d *RevisionDiff) *RevisionDiff {
	if d == nil {
		return nil
	}
	cp := *d
	if len(d.SampleChanged) > 0 {
		cp.SampleChanged = append([]string(nil), d.SampleChanged...)
	}
	return &cp
}

func cloneDriftSummary(d *DriftSummary) *DriftSummary {
	if d == nil {
		return nil
	}
	cp := *d
	if len(d.NewUnsafeFiles) > 0 {
		cp.NewUnsafeFiles = append([]string(nil), d.NewUnsafeFiles...)
	}
	if len(d.SampleChanged) > 0 {
		cp.SampleChanged = append([]string(nil), d.SampleChanged...)
	}
	return &cp
}

func cloneArchivedRevisions(revs []ArchivedRevision) []ArchivedRevision {
	if len(revs) == 0 {
		return nil
	}
	out := make([]ArchivedRevision, len(revs))
	for i := range revs {
		out[i] = revs[i]
		out[i].Manifest = cloneManifest(revs[i].Manifest)
		out[i].Diff = cloneRevisionDiff(revs[i].Diff)
	}
	return out
}

func sanitizeDriftSummary(d DriftSummary) (DriftSummary, bool) {
	cls := sanitizeDriftClass(d.Class)
	if cls == "" {
		return DriftSummary{}, false
	}
	d.Class = cls
	sha := strings.TrimSpace(d.UpstreamCommitSHA)
	if len(sha) > 64 {
		sha = sha[:64]
	}
	if isHex40Lower(strings.ToLower(sha)) {
		sha = strings.ToLower(sha)
	}
	d.UpstreamCommitSHA = sha
	d.CommitTitle = sanitizeDriftString(d.CommitTitle, 140)
	d.CommitDate = sanitizeDriftString(d.CommitDate, 40)
	d.Summary = sanitizeDriftString(d.Summary, 300)
	if d.CheckedAt.IsZero() {
		d.CheckedAt = time.Now().UTC()
	}
	d.CheckedAt = d.CheckedAt.UTC().Truncate(time.Second)
	d.NewUnsafeFiles = sanitizeDriftStringSlice(d.NewUnsafeFiles, 10, 256)
	d.SampleChanged = sanitizeDriftStringSlice(d.SampleChanged, 10, 256)
	return d, true
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func driftSummariesSemanticallyEqual(a, b *DriftSummary) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Class == b.Class &&
		a.UpstreamCommitSHA == b.UpstreamCommitSHA &&
		a.CommitTitle == b.CommitTitle &&
		a.CommitDate == b.CommitDate &&
		a.AddedFiles == b.AddedFiles &&
		a.ModifiedFiles == b.ModifiedFiles &&
		a.RemovedFiles == b.RemovedFiles &&
		a.AddedWeights == b.AddedWeights &&
		a.ModifiedWeights == b.ModifiedWeights &&
		a.RemovedWeights == b.RemovedWeights &&
		a.SizeDeltaBytes == b.SizeDeltaBytes &&
		a.Summary == b.Summary &&
		a.SafeAutoRefresh == b.SafeAutoRefresh &&
		a.SoftDeleteSuspected == b.SoftDeleteSuspected &&
		stringSlicesEqual(a.NewUnsafeFiles, b.NewUnsafeFiles) &&
		stringSlicesEqual(a.SampleChanged, b.SampleChanged)
}

func isHexLower(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func entryInfoHashesV2(e *Entry) []string {
	if e == nil {
		return nil
	}
	seen := make(map[string]bool, 1+len(e.Revisions))
	out := make([]string, 0, 1+len(e.Revisions))
	add := func(raw string) {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" || seen[h] {
			return
		}
		seen[h] = true
		out = append(out, h)
	}
	add(e.Manifest.InfoHashV2)
	for i := range e.Revisions {
		add(e.Revisions[i].Manifest.InfoHashV2)
	}
	return out
}

// diffEntryInfoHashesV2 returns the set difference (existingHashes \ incomingHashes) so unchanged
// multi-revision mirror syncs avoid scanning all entries via gcUnreferencedInfoHashLocked.
func diffEntryInfoHashesV2(existing, incoming *Entry) []string {
	oldHashes := entryInfoHashesV2(existing)
	if len(oldHashes) == 0 {
		return nil
	}
	newHashes := entryInfoHashesV2(incoming)
	newSet := make(map[string]bool, len(newHashes))
	for _, h := range newHashes {
		newSet[h] = true
	}
	var removed []string
	for _, h := range oldHashes {
		if !newSet[h] {
			removed = append(removed, h)
		}
	}
	return removed
}

func estimateArchivedRevisionBytes(rev *ArchivedRevision) int {
	if rev == nil {
		return 0
	}
	total := 1024 + len(rev.Manifest.RepoID) + len(rev.Manifest.MagnetURI) + len(rev.Manifest.Summary)
	for _, ws := range rev.Manifest.WebSeeds {
		total += len(ws) + 8
	}
	for _, tr := range rev.Manifest.Trackers {
		total += len(tr) + 8
	}
	for _, att := range rev.Manifest.Attestations {
		total += len(att.WitnessID) + len(att.PublicKeyHex) + len(att.SignatureHex) + len(att.SignatureV2Hex) + 128
	}
	for _, f := range rev.Manifest.Files {
		total += 160 + len(f.Path)*2 + len(f.SHA256) + len(f.Format)
	}
	return total
}

// appendArchivedRevisionDeduplicated appends displaced onto base (deduplicating against both
// displaced and activeHashV2) and enforces MaxArchivedRevisions, MaxArchivedRevisionTotalFiles,
// and maxArchivedRevisionsBytes while preserving Genesis (index 0) and the newest snapshots.
// Returns the updated slice and any evicted infohash_v2 values eligible for GC.
func appendArchivedRevisionDeduplicated(base []ArchivedRevision, displaced ArchivedRevision, activeHashV2 string) ([]ArchivedRevision, []string) {
	activeH := strings.ToLower(strings.TrimSpace(activeHashV2))
	dispH := strings.ToLower(strings.TrimSpace(displaced.Manifest.InfoHashV2))

	revs := make([]ArchivedRevision, 0, len(base)+1)
	seen := make(map[string]bool, len(base)+1)
	for i := range base {
		h := strings.ToLower(strings.TrimSpace(base[i].Manifest.InfoHashV2))
		if h == "" || h == activeH || h == dispH || seen[h] {
			continue
		}
		seen[h] = true
		revs = append(revs, base[i])
	}
	if dispH != "" && dispH != activeH {
		revs = append(revs, displaced)
	}

	var evicted []string
	recordEvicted := func(r *ArchivedRevision) {
		if h := strings.ToLower(strings.TrimSpace(r.Manifest.InfoHashV2)); h != "" {
			evicted = append(evicted, h)
		}
	}

	if len(revs) > MaxArchivedRevisions {
		keepTailStart := len(revs) - (MaxArchivedRevisions - 1)
		for i := 1; i < keepTailStart; i++ {
			recordEvicted(&revs[i])
		}
		keep := make([]ArchivedRevision, 0, MaxArchivedRevisions)
		keep = append(keep, revs[0]) // Always preserve Genesis (first archived snapshot).
		keep = append(keep, revs[keepTailStart:]...)
		revs = keep
	}

	if len(revs) > 0 {
		revBytes := make([]int, len(revs))
		totalFiles := 0
		totalBytes := 0
		for i := range revs {
			totalFiles += len(revs[i].Manifest.Files)
			rb := estimateArchivedRevisionBytes(&revs[i])
			revBytes[i] = rb
			totalBytes += rb
		}
		for len(revs) > 0 && (totalFiles > MaxArchivedRevisionTotalFiles || totalBytes > maxArchivedRevisionsBytes) {
			evictIdx := 1
			switch len(revs) {
			case 1:
				// Even the sole remaining revision exceeds the per-entry budget; evict so the JSONL line stays bounded.
				evictIdx = 0
			case 2:
				// Preserve Genesis (revs[0]) if it fits on its own; otherwise evict oversized Genesis to keep newest if it fits.
				if len(revs[0].Manifest.Files) > MaxArchivedRevisionTotalFiles || revBytes[0] > maxArchivedRevisionsBytes {
					evictIdx = 0
				} else {
					evictIdx = 1
				}
			default:
				// Evict the oldest middle revision while preserving Genesis (index 0) and newest revisions.
				evictIdx = 1
			}
			recordEvicted(&revs[evictIdx])
			totalFiles -= len(revs[evictIdx].Manifest.Files)
			totalBytes -= revBytes[evictIdx]
			revs = append(revs[:evictIdx], revs[evictIdx+1:]...)
			revBytes = append(revBytes[:evictIdx], revBytes[evictIdx+1:]...)
		}
	}
	if len(revs) == 0 {
		revs = nil
	}
	return revs, evicted
}

// RecordUpstreamDriftSummary persists a zero-download semantic DriftSummary on all verified
// entries matching (repoType, repoID). It only bumps CatalogVersion (and writes catalog.json
// immediately) when the semantic drift state changed relative to existing Entry.Drift.
func (s *Store) RecordUpstreamDriftSummary(repoType, repoID string, drift DriftSummary) bool {
	clean, ok := sanitizeDriftSummary(drift)
	if !ok {
		return false
	}
	wantType := strings.ToLower(strings.TrimSpace(repoType))
	if wantType == "" {
		wantType = "model"
	}
	wantRepo := strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
	if wantRepo == "" {
		return false
	}

	s.mu.Lock()
	var matching []*Entry
	for _, e := range s.byRepoKey[repoLookupKey(wantType, wantRepo)] {
		if e != nil && e.HasTorrentBlob && !IsBitTorrentNativeEntry(e) {
			matching = append(matching, e)
		}
	}
	if len(matching) == 0 {
		s.mu.Unlock()
		return false
	}

	changed := false
	for _, e := range matching {
		prevCommit := e.UpstreamCommitSHA
		prevAhead := e.UpstreamAhead
		semSame := driftSummariesSemanticallyEqual(e.Drift, &clean)

		cp := cloneDriftSummary(&clean)
		e.Drift = cp
		e.UpstreamCheckedAt = clean.CheckedAt
		if isHex40Lower(clean.UpstreamCommitSHA) {
			e.UpstreamCommitSHA = clean.UpstreamCommitSHA
			e.UpstreamAhead = e.Manifest.Revision != "" && !strings.EqualFold(clean.UpstreamCommitSHA, e.Manifest.Revision)
		}

		if !semSame || e.UpstreamCommitSHA != prevCommit || e.UpstreamAhead != prevAhead {
			changed = true
			e.UpdatedAt = clean.CheckedAt
		}
	}

	if changed {
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		_ = s.persistSnapshot(seq, snap)
		return true
	}
	s.markHeartbeatDirtyLocked()
	s.mu.Unlock()
	return false
}

func (s *Store) synthesizeRevisionEntryLocked(parent *Entry, rev *ArchivedRevision) *Entry {
	m := cloneManifest(rev.Manifest)
	eff := manifest.EffectiveSecurity(m)
	updatedAt := rev.ArchivedAt
	if updatedAt.IsZero() {
		updatedAt = m.CreatedAt
	}
	if updatedAt.IsZero() {
		updatedAt = parent.UpdatedAt
	}
	vw := rev.VerifiedWitness
	if vw == 0 && len(m.Attestations) > 0 {
		vw = m.VerifiedWitnessCount()
	}
	cp := &Entry{
		Manifest:            m,
		SeederCount:         rev.SeederCount,
		Health:              ClassifyHealth(rev.SeederCount),
		VerifiedWitness:     vw,
		VerifiedOrg:         parent.isOfficial(),
		HasPickleFiles:      eff.HasPickleFiles,
		HasPythonCode:       eff.HasPythonCode,
		FileCount:           len(m.Files),
		MinQuantBytes:       ComputeMinQuantBytes(m.Files),
		BaseModel:           parent.BaseModel,
		HasTorrentBlob:      rev.HasTorrentBlob,
		UpstreamStatus:      parent.UpstreamStatus,
		UpstreamCheckedAt:   parent.UpstreamCheckedAt,
		UpstreamLatestRev:   parent.UpstreamLatestRev,
		UpstreamCommitSHA:   parent.UpstreamCommitSHA,
		UpstreamAhead:       parent.UpstreamCommitSHA != "" && m.Revision != "" && !strings.EqualFold(parent.UpstreamCommitSHA, m.Revision),
		UpstreamFailStreak:  parent.UpstreamFailStreak,
		UpstreamFirstFailAt: parent.UpstreamFirstFailAt,
		UpstreamPendingKind: parent.UpstreamPendingKind,
		Revisions:           cloneArchivedRevisions(parent.Revisions),
		Drift:               cloneDriftSummary(parent.Drift),
		UpdatedAt:           updatedAt,
	}
	if len(parent.Revisions) > 0 {
		cp.RevisionCount = 1 + len(parent.Revisions)
	}
	if len(eff.PythonFiles) > 0 {
		cp.PythonFiles = append([]string(nil), eff.PythonFiles...)
	}
	return cp
}

// matchRevisionLocked resolves revOrHash against the active entry and its historical revisions.
// Returns (matchedActive, archivedIdx, err). Exact commit SHA or infohash_v2 matches take priority;
// unique >=7-char hex prefixes match commit SHA or infohash_v2; ambiguous prefixes return ErrRevisionAmbiguous.
func matchRevisionLocked(e *Entry, revOrHash string) (bool, int, error) {
	want := strings.ToLower(strings.TrimSpace(revOrHash))
	if want == "" {
		return false, -1, ErrRevisionNotFound
	}

	// Pass 1: exact match on infohash_v2 or revision (case-insensitive).
	if strings.EqualFold(strings.TrimSpace(e.Manifest.InfoHashV2), want) ||
		strings.EqualFold(strings.TrimSpace(e.Manifest.Revision), want) {
		return true, -1, nil
	}
	for i := len(e.Revisions) - 1; i >= 0; i-- {
		rm := &e.Revisions[i].Manifest
		if strings.EqualFold(strings.TrimSpace(rm.InfoHashV2), want) ||
			strings.EqualFold(strings.TrimSpace(rm.Revision), want) {
			return false, i, nil
		}
	}

	// Pass 2: unique >=7-char hex prefix match on commit SHA or infohash_v2.
	if len(want) < 7 || !isHexLower(want) {
		return false, -1, ErrRevisionNotFound
	}
	matchesActive := false
	matchedArchIdx := -1
	matchCount := 0

	matchesManifestPrefix := func(m *manifest.Manifest) bool {
		rev := strings.ToLower(strings.TrimSpace(m.Revision))
		ih := strings.ToLower(strings.TrimSpace(m.InfoHashV2))
		return (rev != "" && strings.HasPrefix(rev, want)) || (ih != "" && strings.HasPrefix(ih, want))
	}

	if matchesManifestPrefix(&e.Manifest) {
		matchesActive = true
		matchCount++
	}
	for i := len(e.Revisions) - 1; i >= 0; i-- {
		if matchesManifestPrefix(&e.Revisions[i].Manifest) {
			matchedArchIdx = i
			matchCount++
		}
	}

	if matchCount == 0 {
		return false, -1, ErrRevisionNotFound
	}
	if matchCount > 1 {
		return false, -1, ErrRevisionAmbiguous
	}
	return matchesActive, matchedArchIdx, nil
}

// GetRevision resolves the active revision or any archived historical revision of (repoType, repoID, subset)
// by exact commit SHA (case-insensitive), unique >=7-char hex prefix, or infohash_v2, returning a
// hydrated Entry with Revisions, Subsets, and live SeederCount.
func (s *Store) GetRevision(repoType, repoID, subset, revOrHash string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	e, ok := s.entries[entrySubsetKey(repoType, repoID, subset)]
	if !ok {
		return nil, false
	}
	matchedActive, archIdx, err := matchRevisionLocked(e, revOrHash)
	if err != nil {
		return nil, false
	}

	var cp *Entry
	if matchedActive {
		cp = cloneEntry(e)
	} else {
		cp = s.synthesizeRevisionEntryLocked(e, &e.Revisions[archIdx])
	}
	subsets := s.listRepoSubsetsLocked(e.Manifest.RepoType, e.Manifest.RepoID)
	if len(subsets) > 1 {
		cp.SubsetCount = len(subsets)
		cp.Subsets = subsets
	}
	return cp, true
}

// ListRevisions returns slim RevisionSummary records for (repoType, repoID, subset) ordered
// with the Current revision first, followed by archived historical revisions newest-to-oldest
// (with Genesis preserved as the final entry), alongside any pending DriftSummary.
func (s *Store) ListRevisions(repoType, repoID, subset string) ([]RevisionSummary, *DriftSummary, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	e, ok := s.entries[entrySubsetKey(repoType, repoID, subset)]
	if !ok {
		return nil, nil, false
	}

	out := make([]RevisionSummary, 0, 1+len(e.Revisions))
	cur := RevisionSummary{
		Revision:        e.Manifest.Revision,
		InfoHashV1:      e.Manifest.InfoHashV1,
		InfoHashV2:      e.Manifest.InfoHashV2,
		MagnetURI:       e.Manifest.MagnetURI,
		TotalSizeBytes:  e.Manifest.TotalSizeBytes,
		FileCount:       len(e.Manifest.Files),
		CreatedAt:       e.Manifest.CreatedAt,
		ArchivedAt:      e.Manifest.CreatedAt,
		VerifiedWitness: e.VerifiedWitness,
		SeederCount:     e.SeederCount,
		SecurityStatus:  e.effectiveSecurity().Status,
		Current:         true,
	}
	out = append(out, cur)

	for i := len(e.Revisions) - 1; i >= 0; i-- {
		rev := e.Revisions[i]
		sec := manifest.EffectiveSecurity(rev.Manifest)
		archivedAt := rev.ArchivedAt
		if archivedAt.IsZero() {
			archivedAt = rev.Manifest.CreatedAt
		}
		vw := rev.VerifiedWitness
		if vw == 0 && len(rev.Manifest.Attestations) > 0 {
			vw = rev.Manifest.VerifiedWitnessCount()
		}
		out = append(out, RevisionSummary{
			Revision:        rev.Manifest.Revision,
			InfoHashV1:      rev.Manifest.InfoHashV1,
			InfoHashV2:      rev.Manifest.InfoHashV2,
			MagnetURI:       rev.Manifest.MagnetURI,
			TotalSizeBytes:  rev.Manifest.TotalSizeBytes,
			FileCount:       len(rev.Manifest.Files),
			CreatedAt:       rev.Manifest.CreatedAt,
			ArchivedAt:      archivedAt,
			SupersededAt:    rev.SupersededAt,
			VerifiedWitness: vw,
			SeederCount:     rev.SeederCount,
			SecurityStatus:  sec.Status,
			DriftClass:      rev.DriftClass,
			Diff:            cloneRevisionDiff(rev.Diff),
			Current:         false,
		})
	}
	return out, cloneDriftSummary(e.Drift), true
}

// PromoteRevision swaps an archived historical revision back to become the active default
// revision while moving the previously active revision into Entry.Revisions.
// Zero data is lost, no .torrent blobs are deleted, and all Ed25519 witness attestations are preserved.
func (s *Store) PromoteRevision(repoType, repoID, subset, revOrHash string) (*Entry, error) {
	if strings.TrimSpace(revOrHash) == "" {
		return nil, ErrRevisionNotFound
	}

	s.mu.Lock()
	k := entrySubsetKey(repoType, repoID, subset)
	existing, ok := s.entries[k]
	if !ok {
		s.mu.Unlock()
		return nil, ErrRevisionNotFound
	}

	matchedActive, archIdx, err := matchRevisionLocked(existing, revOrHash)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if matchedActive {
		res := cloneEntry(existing)
		s.mu.Unlock()
		return res, nil
	}

	target := existing.Revisions[archIdx]
	if !target.HasTorrentBlob {
		s.mu.Unlock()
		return nil, errors.New("catalog: target revision has no verified torrent blob")
	}
	if existing.HasTorrentBlob {
		targetIH := strings.ToLower(strings.TrimSpace(target.Manifest.InfoHashV2))
		if !isHex64Lower(targetIH) {
			s.mu.Unlock()
			return nil, errors.New("catalog: target revision has invalid infohash_v2")
		}
		if fi, statErr := os.Stat(s.torrentPath(targetIH)); statErr != nil || !fi.Mode().IsRegular() || fi.Size() == 0 {
			s.mu.Unlock()
			return nil, errors.New("catalog: target revision .torrent blob missing on disk")
		}
	}
	normType := func(rt string) string {
		s := strings.ToLower(strings.TrimSpace(rt))
		if s == "" {
			return "model"
		}
		return s
	}
	if normType(target.Manifest.RepoType) != normType(existing.Manifest.RepoType) ||
		!strings.EqualFold(strings.Trim(strings.TrimSpace(target.Manifest.RepoID), "/"), strings.Trim(strings.TrimSpace(existing.Manifest.RepoID), "/")) ||
		!strings.EqualFold(torrentpack.SanitizeSubsetLabel(target.Manifest.Subset), torrentpack.SanitizeSubsetLabel(existing.Manifest.Subset)) {
		s.mu.Unlock()
		return nil, errors.New("catalog: target revision repo identity mismatch")
	}
	if target.Manifest.HasInvalidAttestation() {
		s.mu.Unlock()
		return nil, errors.New("catalog: target revision has invalid witness attestation")
	}
	targetWitnesses := target.Manifest.VerifiedWitnessCount()
	if existing.VerifiedWitness > 0 && targetWitnesses == 0 {
		s.mu.Unlock()
		return nil, errors.New("catalog: cannot promote unwitnessed revision over witnessed entry")
	}

	now := time.Now().UTC()

	archivedAt := existing.Manifest.CreatedAt
	if archivedAt.IsZero() {
		archivedAt = existing.UpdatedAt
	}
	if archivedAt.IsZero() {
		archivedAt = now.Truncate(time.Second)
	}
	driftClass, diff := ComputeManifestDiff(existing.Manifest, target.Manifest)
	displaced := ArchivedRevision{
		Manifest:        cloneManifest(existing.Manifest),
		HasTorrentBlob:  existing.HasTorrentBlob,
		VerifiedWitness: existing.VerifiedWitness,
		SeederCount:     existing.SeederCount,
		ArchivedAt:      archivedAt.UTC().Truncate(time.Second),
		SupersededAt:    now.Truncate(time.Second),
		DriftClass:      driftClass,
		Diff:            &diff,
	}

	// Build new Revisions list excluding the promoted target and appending displaced.
	remaining := make([]ArchivedRevision, 0, len(existing.Revisions))
	for i := range existing.Revisions {
		if i == archIdx {
			continue
		}
		remaining = append(remaining, existing.Revisions[i])
	}
	revs, evictedHashes := appendArchivedRevisionDeduplicated(remaining, displaced, target.Manifest.InfoHashV2)

	promotedManifest := cloneManifest(target.Manifest)
	// Summary and Tier are excluded from CanonicalDigest, so preserving editorial metadata
	// never invalidates Ed25519 witness attestations on the promoted revision.
	if existing.Manifest.Summary != "" && promotedManifest.Summary == "" {
		promotedManifest.Summary = existing.Manifest.Summary
	}
	promotedManifest.Tier = existing.Manifest.Tier

	entry := &Entry{
		Manifest:            promotedManifest,
		SeederCount:         target.SeederCount,
		Health:              ClassifyHealth(target.SeederCount),
		VerifiedWitness:     targetWitnesses,
		HasTorrentBlob:      target.HasTorrentBlob,
		BaseModel:           existing.BaseModel,
		UpstreamStatus:      existing.UpstreamStatus,
		UpstreamCheckedAt:   existing.UpstreamCheckedAt,
		UpstreamLatestRev:   existing.UpstreamLatestRev,
		UpstreamCommitSHA:   existing.UpstreamCommitSHA,
		UpstreamFailStreak:  existing.UpstreamFailStreak,
		UpstreamFirstFailAt: existing.UpstreamFirstFailAt,
		UpstreamPendingKind: existing.UpstreamPendingKind,
		Revisions:           revs,
		UpdatedAt:           now.Truncate(time.Second),
	}
	if len(revs) > 0 {
		entry.RevisionCount = 1 + len(revs)
	}
	if isHex40Lower(entry.UpstreamCommitSHA) {
		entry.UpstreamAhead = promotedManifest.Revision != "" && !strings.EqualFold(entry.UpstreamCommitSHA, promotedManifest.Revision)
	}
	entry.refreshCachedMeta()
	if entry.HasTorrentBlob {
		if d, derr := entry.Manifest.CanonicalDigest(); derr == nil {
			entry.cachedDigest = d
			entry.cachedDigestReady = true
		}
	}
	s.recomputeEntryHealthLocked(entry, now)
	s.entries[k] = entry
	s.indexPutRepoKeyLocked(existing, entry)
	s.indexPutFamilyLocked(existing, entry)
	s.indexPutInfoHashLocked(existing, entry)
	s.invalidateEntryIndexesLocked()
	for _, eh := range evictedHashes {
		s.gcUnreferencedInfoHashLocked(eh)
	}

	res := cloneEntry(entry)
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		return nil, err
	}
	return res, nil
}
