package hfclient

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/openface-ai/openface/pkg/torrentpack"
)

// CachedSnapshot describes a Hugging Face snapshot already downloaded on disk
// inside ~/.cache/huggingface/hub/ (or any custom cache folder), ready for zero-duplicate canonical seeding.
type CachedSnapshot struct {
	RepoType     string // "model" or "dataset"
	RepoID       string // e.g. "Qwen/Qwen3-0.6B-FP8"
	Revision     string // Git commit SHA directory name
	SnapshotPath string // Absolute path to snapshot directory (symlinks dereferenced when packing)
	CacheRoot    string // Resolved hub cache directory where this snapshot lives
}

// DefaultHFCacheDir resolves the standard Hugging Face Hub cache directory on macOS/Linux/Windows.
func DefaultHFCacheDir() string {
	if env := os.Getenv("HF_HUB_CACHE"); env != "" {
		return env
	}
	if env := os.Getenv("HF_HOME"); env != "" {
		return filepath.Join(env, "hub")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".cache", "huggingface", "hub")
}

// ExpandCacheDirs parses repeatable and comma-separated cache paths, expands "~/",
// resolves HF_HOME roots that contain a "hub/" subdirectory, and deduplicates paths.
func ExpandCacheDirs(rawDirs []string) []string {
	var inputs []string
	for _, raw := range rawDirs {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p != "" {
				inputs = append(inputs, p)
			}
		}
	}
	if len(inputs) == 0 {
		if def := DefaultHFCacheDir(); def != "" {
			inputs = []string{def}
		}
	}
	home, _ := os.UserHomeDir()
	seen := make(map[string]bool)
	var out []string
	for _, p := range inputs {
		if strings.HasPrefix(p, "~/") && home != "" {
			p = filepath.Join(home, p[2:])
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			abs = filepath.Clean(p)
		}
		// If the user pointed at HF_HOME (containing a hub/ dir with models--*/datasets--*),
		// automatically use <dir>/hub unless <dir> itself already holds models--*/datasets--*.
		if !hasHFCacheEntries(abs) {
			hubSub := filepath.Join(abs, "hub")
			if fi, err := os.Stat(hubSub); err == nil && fi.IsDir() {
				abs = hubSub
			}
		}
		realPath, err := filepath.EvalSymlinks(abs)
		if err != nil {
			realPath = abs
		}
		if seen[realPath] {
			continue
		}
		seen[realPath] = true
		out = append(out, abs)
	}
	return out
}

func hasHFCacheEntries(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() && (strings.HasPrefix(e.Name(), "models--") || strings.HasPrefix(e.Name(), "datasets--")) {
			return true
		}
	}
	return false
}

// ScanLocalCache discovers all cached Hugging Face model and dataset snapshots under a single hubDir.
func ScanLocalCache(hubDir string) ([]CachedSnapshot, error) {
	if hubDir == "" {
		hubDir = DefaultHFCacheDir()
	}
	return ScanLocalCaches([]string{hubDir})
}

// ScanLocalCaches discovers cached Hugging Face snapshots across one or more hub directories
// on the same machine, deduplicating identical (repo_type, repo_id, revision) snapshots.
func ScanLocalCaches(hubDirs []string) ([]CachedSnapshot, error) {
	resolved := ExpandCacheDirs(hubDirs)
	seenSnap := make(map[string]bool)
	var snapshots []CachedSnapshot

	for _, hubDir := range resolved {
		entries, err := os.ReadDir(hubDir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("read cache dir %s: %w", hubDir, err)
		}

		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			name := entry.Name()
			var repoType, rest string
			switch {
			case strings.HasPrefix(name, "models--"):
				repoType = "model"
				rest = strings.TrimPrefix(name, "models--")
			case strings.HasPrefix(name, "datasets--"):
				repoType = "dataset"
				rest = strings.TrimPrefix(name, "datasets--")
			default:
				continue
			}

			// HF cache encodes "<org>/<repo>" as "<org>--<repo>"; split on the first "--"
			// so repository names containing "--" remain intact.
			repoID := rest
			if parts := strings.SplitN(rest, "--", 2); len(parts) == 2 {
				repoID = parts[0] + "/" + parts[1]
			}
			snapRoot := filepath.Join(hubDir, name, "snapshots")
			revs, err := os.ReadDir(snapRoot)
			if err != nil {
				continue
			}
			for _, rev := range revs {
				if !rev.IsDir() || strings.HasPrefix(rev.Name(), ".") {
					continue
				}
				snapPath := filepath.Join(snapRoot, rev.Name())
				files, err := os.ReadDir(snapPath)
				if err != nil || len(files) == 0 {
					continue
				}
				dedupKey := strings.ToLower(repoType + ":" + repoID + "@" + rev.Name())
				if seenSnap[dedupKey] {
					continue
				}
				seenSnap[dedupKey] = true
				snapshots = append(snapshots, CachedSnapshot{
					RepoType:     repoType,
					RepoID:       repoID,
					Revision:     rev.Name(),
					SnapshotPath: snapPath,
					CacheRoot:    hubDir,
				})
			}
		}
	}

	sort.Slice(snapshots, func(i, j int) bool {
		if snapshots[i].RepoID != snapshots[j].RepoID {
			return snapshots[i].RepoID < snapshots[j].RepoID
		}
		return snapshots[i].Revision < snapshots[j].Revision
	})
	return snapshots, nil
}

// VerifySnapshotBlobIntegrity verifies Hugging Face's content-addressed LFS blobs:
// whenever a snapshot file resolves into .../blobs/<64-hex-sha256>, the hashed bytes
// MUST match that 64-hex blob filename. Returns human-readable mismatch descriptions
// for any corrupted, truncated, or modified local shard (even offline).
func VerifySnapshotBlobIntegrity(snapshotPath string, files []torrentpack.PackedFile) []string {
	var problems []string
	for _, f := range files {
		full := filepath.Join(snapshotPath, filepath.FromSlash(f.Path))
		resolved, err := filepath.EvalSymlinks(full)
		if err != nil {
			continue
		}
		parentDir := filepath.Base(filepath.Dir(resolved))
		blobName := strings.ToLower(filepath.Base(resolved))
		if parentDir == "blobs" && isHex64String(blobName) {
			if !strings.EqualFold(f.SHA256Hex, blobName) {
				problems = append(problems, fmt.Sprintf("%s (local sha256=%s != HF blob=%s)", f.Path, f.SHA256Hex[:12], blobName[:12]))
			}
		}
	}
	return problems
}

func isHex64String(s string) bool {
	if len(s) != 64 {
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
