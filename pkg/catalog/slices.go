package catalog

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/openface-ai/openface/pkg/manifest"
)

// SliceSpec represents one deterministic, piece-aligned file slice inside a verified OpenFace archive.
// Because every file in a canonical OpenFace .torrent starts on a BEP-47/BEP-52 piece boundary,
// volunteer seeders can seed any individual SliceSpec with zero cross-file wasted bytes.
type SliceSpec struct {
	SliceID     string `json:"slice_id"`               // Deterministic ID: "s00", "s01", ...
	FileStart   int    `json:"file_start"`             // Inclusive index into Manifest.Files
	FileEnd     int    `json:"file_end"`               // Exclusive index into Manifest.Files
	FileCount   int    `json:"file_count"`             // Number of files in this slice
	SizeBytes   int64  `json:"size_bytes"`             // Exact total byte size of files in this slice
	FirstPath   string `json:"first_path,omitempty"`   // First file path in slice (for UI clarity)
	LastPath    string `json:"last_path,omitempty"`    // Last file path in slice (for UI clarity)
	SeederCount int    `json:"seeder_count"`           // Live seeders (full + partial) covering this slice
}

// SliceHealth summarizes truthful full vs. partial slice-level replication for a verified archive.
type SliceHealth struct {
	SliceSizeBytes  int64       `json:"slice_size_bytes"`  // Target slice bucket size used for this archive
	TotalSlices     int         `json:"total_slices"`      // Total deterministic slices in archive
	CoveredSlices   int         `json:"covered_slices"`    // Slices with >= 1 active seeder
	CoveragePct     int         `json:"coverage_pct"`      // 0..100 (% of total archive bytes covered by >= 1 seeder)
	CoveredBytes    int64       `json:"covered_bytes"`     // Total bytes in slices with >= 1 active seeder
	FullSeeders     int         `json:"full_seeders"`      // Active peers seeding 100% of this archive
	PartialSeeders  int         `json:"partial_seeders"`   // Unique active peers seeding >= 1 slice (not full)
	MinSliceSeeders int         `json:"min_slice_seeders"` // Minimum replication across all slices (bottleneck)
	MaxSliceSeeders int         `json:"max_slice_seeders"` // Maximum replication across all slices
	Slices          []SliceSpec `json:"slices,omitempty"`
}

// SliceReport is sent by v0.2 volunteer seeders in POST /api/v1/swarm/heartbeat to advertise
// which deterministic slices of a large archive they are actively seeding.
type SliceReport struct {
	InfoHash string   `json:"infohash"`
	SliceIDs []string `json:"slice_ids"`
}

// DefaultSliceTargetBytes selects a deterministic slice bucket target size based on total archive bytes:
//   - <= 4 GB:       whole archive (1 slice; small models stay unsliced like v0.1)
//   - 4 GB .. 100 GB: 8 GB slices (enables small-budget nodes to participate in 20-100 GB repos)
//   - 100 GB .. 2 TB: 64 GB slices
//   - > 2 TB:        250 GB slices (enables 250-500 GB volunteer nodes to archive 20+ TB datasets!)
func DefaultSliceTargetBytes(totalBytes int64) int64 {
	switch {
	case totalBytes <= 4_000_000_000:
		if totalBytes <= 0 {
			return 1
		}
		return totalBytes
	case totalBytes <= 100_000_000_000:
		return 8_000_000_000
	case totalBytes <= 2_000_000_000_000:
		return 64_000_000_000
	default:
		return 250_000_000_000
	}
}

// ComputeSlices deterministically partitions an archive's canonical file list into contiguous
// piece-aligned slices using DefaultSliceTargetBytes.
func ComputeSlices(files []manifest.FileEntry) ([]SliceSpec, int64) {
	var total int64
	for _, f := range files {
		total += f.SizeBytes
	}
	target := DefaultSliceTargetBytes(total)
	return ComputeSlicesWithTarget(files, target), target
}

// ComputeSlicesWithTarget deterministically groups contiguous files into slices bounded by targetBytes.
// A single file larger than targetBytes forms its own 1-file slice so no file is ever dropped or split.
func ComputeSlicesWithTarget(files []manifest.FileEntry, targetBytes int64) []SliceSpec {
	if len(files) == 0 {
		return nil
	}
	if targetBytes <= 0 {
		var total int64
		for _, f := range files {
			total += f.SizeBytes
		}
		return []SliceSpec{{
			SliceID:   "s00",
			FileStart: 0,
			FileEnd:   len(files),
			FileCount: len(files),
			SizeBytes: total,
			FirstPath: files[0].Path,
			LastPath:  files[len(files)-1].Path,
		}}
	}

	var slices []SliceSpec
	start := 0
	var curBytes int64
	for i, f := range files {
		if i > start && curBytes+f.SizeBytes > targetBytes {
			slices = append(slices, SliceSpec{
				FileStart: start,
				FileEnd:   i,
				FileCount: i - start,
				SizeBytes: curBytes,
				FirstPath: files[start].Path,
				LastPath:  files[i-1].Path,
			})
			start = i
			curBytes = 0
		}
		curBytes += f.SizeBytes
	}
	if start < len(files) {
		slices = append(slices, SliceSpec{
			FileStart: start,
			FileEnd:   len(files),
			FileCount: len(files) - start,
			SizeBytes: curBytes,
			FirstPath: files[start].Path,
			LastPath:  files[len(files)-1].Path,
		})
	}

	width := 2
	if len(slices) >= 100 {
		width = 3
	}
	if len(slices) >= 1000 {
		width = 4
	}
	for i := range slices {
		slices[i].SliceID = fmt.Sprintf("s%0*d", width, i)
	}
	return slices
}

// SliceFilePathSet returns the normalized relative file path set covered by sliceIDs for manifest files.
func SliceFilePathSet(files []manifest.FileEntry, specs []SliceSpec, sliceIDs []string) map[string]bool {
	want := make(map[string]bool, len(sliceIDs))
	for _, id := range sliceIDs {
		want[strings.TrimSpace(id)] = true
	}
	paths := make(map[string]bool)
	for _, sl := range specs {
		if !want[sl.SliceID] {
			continue
		}
		for i := sl.FileStart; i < sl.FileEnd && i < len(files); i++ {
			norm := strings.TrimPrefix(filepath.ToSlash(files[i].Path), "/")
			if norm != "" {
				paths[norm] = true
			}
		}
	}
	return paths
}

// cloneSliceHealth deep-copies a SliceHealth struct so concurrent reads never race with heartbeat updates.
func cloneSliceHealth(sh *SliceHealth) *SliceHealth {
	if sh == nil {
		return nil
	}
	cp := *sh
	if len(sh.Slices) > 0 {
		cp.Slices = make([]SliceSpec, len(sh.Slices))
		copy(cp.Slices, sh.Slices)
	}
	return &cp
}
