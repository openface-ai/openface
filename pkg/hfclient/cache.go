package hfclient

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// CachedSnapshot describes a Hugging Face snapshot already downloaded on disk
// inside ~/.cache/huggingface/hub/, ready for zero-duplicate canonical seeding.
type CachedSnapshot struct {
	RepoType     string // "model" or "dataset"
	RepoID       string // e.g. "Qwen/Qwen2.5-7B-Instruct"
	Revision     string // Git commit SHA directory name
	SnapshotPath string // Absolute path to snapshot directory (symlinks dereferenced when packing)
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

// ScanLocalCache discovers all cached Hugging Face model and dataset snapshots under hubDir.
func ScanLocalCache(hubDir string) ([]CachedSnapshot, error) {
	if hubDir == "" {
		hubDir = DefaultHFCacheDir()
	}
	entries, err := os.ReadDir(hubDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var snapshots []CachedSnapshot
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
			snapshots = append(snapshots, CachedSnapshot{
				RepoType:     repoType,
				RepoID:       repoID,
				Revision:     rev.Name(),
				SnapshotPath: snapPath,
			})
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
