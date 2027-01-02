// Package catalog manages the OpenFace repository index, Swarm Health tracking,
// endangered-first auto-seeder prioritization, on-demand archive queue, and
// downloadable full-catalog snapshots.
package catalog

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/openface-ai/openface/pkg/bencode"
	"github.com/openface-ai/openface/pkg/hwfit"
	"github.com/openface-ai/openface/pkg/dhtkeep"
	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// HealthStatus reflects the extinction risk of an archived AI asset.
type HealthStatus string

const (
	HealthEndangered HealthStatus = "endangered" // 0-2 active seeders
	HealthVulnerable HealthStatus = "vulnerable" // 3-9 active seeders
	HealthImmortal   HealthStatus = "immortal"   // 10+ active seeders

	UpstreamAlive            = "alive"
	UpstreamDeleted          = "deleted"
	UpstreamGated            = "gated"
	UpstreamModified         = "modified"
	UpstreamBitTorrentNative = "bittorrent_native"

	// Canary hysteresis thresholds prevent transient upstream blips from triggering RESCUED status.
	CanaryMinConfirmations = 3
	CanaryMinConfirmSpan   = 6 * time.Hour
)

// IsRescuedUpstream reports whether an archived repository has been confirmed deleted or gated upstream.
func IsRescuedUpstream(status string) bool {
	s := strings.ToLower(strings.TrimSpace(status))
	return s == UpstreamDeleted || s == UpstreamGated
}

// IsBitTorrentNativeManifest reports whether m is tagged as an official BitTorrent-native release.
func IsBitTorrentNativeManifest(m manifest.Manifest) bool {
	for _, tag := range m.Tags {
		if strings.EqualFold(strings.TrimSpace(tag), "bittorrent-native") {
			return true
		}
	}
	return false
}

// IsBitTorrentNativeEntry reports whether e represents an official BitTorrent-native release
// (distributed natively via BitTorrent rather than mirrored from Hugging Face).
func IsBitTorrentNativeEntry(e *Entry) bool {
	return e != nil && (e.UpstreamStatus == UpstreamBitTorrentNative || IsBitTorrentNativeManifest(e.Manifest))
}

func sanitizeUpstreamStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case UpstreamAlive:
		return UpstreamAlive
	case UpstreamDeleted:
		return UpstreamDeleted
	case UpstreamGated:
		return UpstreamGated
	case UpstreamModified:
		return UpstreamModified
	case UpstreamBitTorrentNative:
		return UpstreamBitTorrentNative
	default:
		return ""
	}
}

// ClassifyHealth maps an active seeder count to an OpenFace survival band.
func ClassifyHealth(seeders int) HealthStatus {
	switch {
	case seeders < 3:
		return HealthEndangered
	case seeders < 10:
		return HealthVulnerable
	default:
		return HealthImmortal
	}
}

// SubsetSummary describes one indexed partition/subset of a multi-subset repository
// for the single-repo Dataset Subset Switcher API response.
type SubsetSummary struct {
	Subset         string       `json:"subset"`
	SizeBytes      int64        `json:"size_bytes"`
	SeederCount    int          `json:"seeder_count"`
	Health         HealthStatus `json:"health"`
	HasTorrentBlob bool         `json:"has_torrent_blob"`
	InfoHashV2     string       `json:"infohash_v2,omitempty"`
	PartIndex      int          `json:"part_index,omitempty"`
	PartTotal      int          `json:"part_total,omitempty"`
}

// Entry combines an immutable OpenFace Manifest with live swarm health telemetry.
type Entry struct {
	Manifest            manifest.Manifest `json:"manifest"`
	SeederCount         int               `json:"seeder_count"`
	SyncingCount        int               `json:"syncing_count,omitempty"`
	TrackerSeeders      int               `json:"tracker_seeders,omitempty"`
	TrackerLeechers     int               `json:"tracker_leechers,omitempty"`
	TrackerScrapedAt    time.Time         `json:"tracker_scraped_at,omitzero"`
	Health              HealthStatus      `json:"health"`
	VerifiedWitness     int               `json:"verified_witnesses"`
	VerifiedOrg         bool              `json:"verified_org"`
	HasPickleFiles      bool              `json:"has_pickle_files,omitempty"`
	HasPythonCode       bool              `json:"has_python_code,omitempty"`
	PythonFiles         []string          `json:"python_files,omitempty"`
	FileCount           int               `json:"file_count,omitempty"`
	MinQuantBytes       int64             `json:"min_quant_bytes,omitempty"`
	BaseModel           string            `json:"base_model,omitempty"`
	SubsetCount         int               `json:"subset_count,omitempty"`
	Subsets             []SubsetSummary   `json:"subsets,omitempty"`
	Variants            []VariantSummary  `json:"variants,omitempty"`
	HasTorrentBlob      bool              `json:"has_torrent_blob"`
	SliceHealth         *SliceHealth      `json:"slice_health,omitempty"`
	DHTRecord           *dhtkeep.Record   `json:"dht_record,omitempty"`
	UpstreamStatus      string            `json:"upstream_status,omitempty"`
	UpstreamCheckedAt   time.Time         `json:"upstream_checked_at,omitzero"`
	UpstreamLatestRev   string            `json:"upstream_latest_rev,omitempty"`
	UpstreamCommitSHA   string            `json:"upstream_commit_sha,omitempty"`
	UpstreamAhead       bool              `json:"upstream_ahead,omitempty"`
	UpstreamFailStreak  int               `json:"upstream_fail_streak,omitempty"`
	UpstreamFirstFailAt time.Time          `json:"upstream_first_fail_at,omitzero"`
	UpstreamPendingKind string             `json:"upstream_pending_kind,omitempty"`
	Revisions           []ArchivedRevision `json:"revisions,omitempty"`
	RevisionCount       int                `json:"revision_count,omitempty"`
	Drift               *DriftSummary      `json:"drift,omitempty"`
	UpdatedAt           time.Time          `json:"updated_at"`

	// Precomputed read-only search/clone/slice metadata (never persisted to catalog.json).
	cachedSecurity      manifest.SecurityAudit `json:"-"`
	cachedOfficial      bool                   `json:"-"`
	cachedFormat        string                 `json:"-"`
	cachedFamily        string                 `json:"-"`
	cachedReady         bool                   `json:"-"`
	cachedFilesSorted   bool                   `json:"-"`
	cachedSlices        []SliceSpec            `json:"-"`
	cachedSliceTarget   int64                  `json:"-"`
	cachedSliceOverride int64                  `json:"-"`
	cachedValidSliceIDs map[string]bool        `json:"-"`
	cachedSlicesReady   bool                   `json:"-"`
	cachedDigest        [32]byte               `json:"-"`
	cachedDigestReady   bool                   `json:"-"`
	hbAppliedSeq        uint64                 `json:"-"` // highest hbSeq applied to this entry's live health counters (protected by s.mu)
	attVersion          uint64                 `json:"-"` // monotonic per-entry attestation version for race-free CoSignEntry rollback
}

var splitGGUFShardRe = regexp.MustCompile(`(?i)^(.+?)-(\d{4,5})-of-(\d{4,5})\.gguf$`)

func safeAddInt64Bytes(a, b int64) int64 {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func hasGGUFSuffixASCII(s string) bool {
	if len(s) < 5 {
		return false
	}
	tail := s[len(s)-5:]
	return tail[0] == '.' &&
		(tail[1] == 'g' || tail[1] == 'G') &&
		(tail[2] == 'g' || tail[2] == 'G') &&
		(tail[3] == 'u' || tail[3] == 'U') &&
		(tail[4] == 'f' || tail[4] == 'F')
}

type ggufQuantGroup struct {
	expectedTotal int
	totalBytes    int64
	shardCount    int
	seenIdx       map[int]bool
}

// ComputeMinQuantBytes returns the smallest viable non-mmproj, non-imatrix GGUF quantization
// size in bytes across files (summing complete 1..N split shard sets matching
// `*-00001-of-0000N.gguf` and skipping invalid/incomplete shard sets), plus the smallest
// `mmproj*.gguf` projector if the repository is a VLM. Returns 0 with zero allocations for
// non-GGUF repos.
func ComputeMinQuantBytes(files []manifest.FileEntry) int64 {
	if len(files) == 0 {
		return 0
	}
	var seenPaths map[string]bool
	var groupTotals map[string]*ggufQuantGroup
	var minMMProj int64

	for _, f := range files {
		if f.SizeBytes <= 0 {
			continue
		}
		trimmed := strings.TrimSpace(f.Path)
		if !hasGGUFSuffixASCII(trimmed) {
			continue
		}
		norm := strings.TrimLeft(strings.ReplaceAll(trimmed, "\\", "/"), "/")
		norm = strings.TrimPrefix(path.Clean(norm), "/")
		if norm == "" || norm == "." {
			continue
		}
		lower := strings.ToLower(norm)
		if seenPaths == nil {
			seenPaths = make(map[string]bool)
		}
		if seenPaths[lower] {
			continue
		}
		seenPaths[lower] = true

		base := path.Base(norm)
		baseLower := strings.ToLower(base)
		if hwfit.IsAuxiliaryGGUFPath(norm) {
			continue
		}
		if strings.Contains(baseLower, "mmproj") {
			if minMMProj == 0 || f.SizeBytes < minMMProj {
				minMMProj = f.SizeBytes
			}
			continue
		}

		groupKey := lower
		shardIdx := 1
		expectedTotal := 0
		if m := splitGGUFShardRe.FindStringSubmatch(base); m != nil {
			idx, _ := strconv.Atoi(m[2])
			total, _ := strconv.Atoi(m[3])
			if idx < 1 || total < 1 || idx > total {
				continue
			}
			if total >= 2 {
				shardIdx = idx
				expectedTotal = total
				dir := path.Dir(norm)
				groupKey = strings.ToLower(dir + "/" + m[1] + "#" + strconv.Itoa(total))
			}
		}

		if groupTotals == nil {
			groupTotals = make(map[string]*ggufQuantGroup)
		}
		grp, exists := groupTotals[groupKey]
		if !exists {
			grp = &ggufQuantGroup{expectedTotal: expectedTotal}
			groupTotals[groupKey] = grp
		}
		if expectedTotal >= 2 {
			if grp.seenIdx == nil {
				grp.seenIdx = make(map[int]bool)
			}
			grp.seenIdx[shardIdx] = true
			grp.shardCount++
		}
		grp.totalBytes = safeAddInt64Bytes(grp.totalBytes, f.SizeBytes)
	}

	var minQuant int64
	for _, grp := range groupTotals {
		if grp.totalBytes <= 0 {
			continue
		}
		if grp.expectedTotal >= 2 {
			if grp.shardCount != grp.expectedTotal || len(grp.seenIdx) != grp.expectedTotal {
				continue
			}
		}
		if minQuant == 0 || grp.totalBytes < minQuant {
			minQuant = grp.totalBytes
		}
	}
	if minQuant == 0 {
		return 0
	}
	if minMMProj > 0 {
		return safeAddInt64Bytes(minQuant, minMMProj)
	}
	return minQuant
}

func (e *Entry) refreshCachedMeta() {
	if e == nil {
		return
	}
	e.cachedSecurity = manifest.EffectiveSecurity(e.Manifest)
	e.cachedOfficial = IsOfficialOrg(e.Manifest.RepoID)
	e.cachedFormat = DetectArchiveFormat(e)
	e.cachedFamily = NormalizeModelFamily(e)
	if len(e.Manifest.Files) > 0 {
		e.MinQuantBytes = ComputeMinQuantBytes(e.Manifest.Files)
	} else if e.MinQuantBytes < 0 {
		e.MinQuantBytes = 0
	}
	e.cachedFilesSorted = isFileListSorted(e.Manifest.Files)
	e.cachedReady = true
}

func isFileListSorted(files []manifest.FileEntry) bool {
	for i := 1; i < len(files); i++ {
		if files[i].Path < files[i-1].Path {
			return false
		}
	}
	return true
}

func (e *Entry) effectiveSecurity() manifest.SecurityAudit {
	if e.cachedReady {
		return e.cachedSecurity
	}
	return manifest.EffectiveSecurity(e.Manifest)
}

func (e *Entry) isOfficial() bool {
	if e.cachedReady {
		return e.cachedOfficial
	}
	return IsOfficialOrg(e.Manifest.RepoID)
}

// TrackerCounts holds aggregated live BitTorrent tracker counts for one infohash_v1.
type TrackerCounts struct {
	Seeders  int
	Leechers int
}

// HeldMeta summarizes live catalog telemetry for an infohash reported in a seeder heartbeat,
// allowing self-healing rebalancing even when the catalog exceeds the /endangered page limit.
type HeldMeta struct {
	SeederCount    int             `json:"seeder_count"`
	Tier           int             `json:"tier"`
	Health         HealthStatus    `json:"health"`
	UpstreamStatus string          `json:"upstream_status,omitempty"`
	DHTRecord      *dhtkeep.Record `json:"dht_record,omitempty"`
}

// ArchiveJob tracks community submissions to archive any Hugging Face repo ("Wayback Machine for AI").
type ArchiveJob struct {
	ID          string    `json:"id"`
	RepoID      string    `json:"repo_id"`
	RepoType    string    `json:"repo_type"`
	Revision    string    `json:"revision"`
	SubmittedBy string    `json:"submitted_by,omitempty"`
	ClaimedBy   string    `json:"claimed_by,omitempty"`
	SourceKey   string    `json:"-"` // Ephemeral salted subnet hash for per-source queue quotas (never persisted)
	Status      string    `json:"status"` // "queued", "indexing", "completed", "failed"
	Error       string    `json:"error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Stats summarizes global OpenFace archival health for the public dashboard.
type Stats struct {
	TotalRepos          int   `json:"total_repos"`
	VerifiedRepos       int   `json:"verified_repos"`
	PendingTargets      int   `json:"pending_targets"`
	TotalModels         int   `json:"total_models"`
	TotalDatasets       int   `json:"total_datasets"`
	TotalBytes          int64 `json:"total_bytes"`
	VerifiedBytes       int64 `json:"verified_bytes"`
	EndangeredCount      int   `json:"endangered_count"`
	PartialSliceRepos    int   `json:"partial_slice_repos"`
	VulnerableCount      int   `json:"vulnerable_count"`
	ImmortalCount       int   `json:"immortal_count"`
	RescuedCount         int   `json:"rescued_count"`
	ActiveSeedNodes      int   `json:"active_seed_nodes"`
	ActiveSyncingNodes   int   `json:"active_syncing_nodes"`
	MaxSwarmSeeders      int   `json:"max_swarm_seeders"`
	ActiveSwarmSeeders   int   `json:"active_swarm_seeders"`
	ActiveSwarmLeechers  int   `json:"active_swarm_leechers"`
	VerifiedWitnessCount int   `json:"verified_witness_count"`
	QueuedJobs           int   `json:"queued_jobs"`
	Tier0CoveragePct     int   `json:"tier0_coverage_pct"`
}

// QueryFilters controls catalog search, filtering, sorting, and server-side pagination.
type QueryFilters struct {
	Query        string
	RepoType     string // "", "model", "dataset"
	Status       string // "", "verified", "target"
	Health       string // "", "endangered", "vulnerable", "immortal"
	Tier         int    // -1 = all
	License      string
	Tag          string // case-insensitive tag filter
	Org          string // case-insensitive organization/author prefix filter (e.g. "Qwen")
	Format       string // "", "gguf", "safetensors", "parquet", "multimodal"
	MinBytes     int64  // optional inclusive lower bound on TotalSizeBytes
	MaxBytes     int64  // optional inclusive upper bound on TotalSizeBytes
	VerifiedOnly  bool   // if true, return only entries with a verified .torrent blob
	OfficialOnly  bool   // if true, return only entries from the curated Official Org allowlist
	SafeOnly      bool   // if true, return only entries with effective security status "safe"
	DedupeRepos   bool   // if true, collapse multiple subsets of the same (repo_type, repo_id) into the top-ranked entry
	Slim          bool   // if true, omit per-file manifest.files and per-slice arrays from paginated list items
	IncludeSlices bool   // when Slim is true, preserve slice_health.slices for the Swarm Pledge simulator
	SortBy        string // "endangered", "relevance", "size_desc", "size_asc", "seeders_desc", "recent", "name_asc"
	Limit        int
	Offset       int
}

// FacetCount pairs a filter option value with its frequency across the catalog.
type FacetCount struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

// SearchFacets provides live filter facets (licenses and popular tags) for the Explore UI.
type SearchFacets struct {
	Licenses []FacetCount `json:"licenses"`
	Tags     []FacetCount `json:"tags"`
}

// SearchPage wraps paginated search results along with exact totals and filter facets.
type SearchPage struct {
	Items      []*Entry     `json:"items"`
	Count      int          `json:"count"`
	Total      int          `json:"total"`
	Page       int          `json:"page"`
	Limit      int          `json:"limit"`
	TotalPages int          `json:"total_pages"`
	Offset     int          `json:"offset"`
	Facets     SearchFacets `json:"facets"`
}

type peerRecord struct {
	PeerID    string    `json:"peer_id"`
	Region    string    `json:"region"`
	SourceKey string    `json:"source_key,omitempty"` // Salted /24 (IPv4) or /48 (IPv6) hash for Sybil dedup across restarts (never exposes raw IP)
	LastSeen  time.Time `json:"last_seen"`
	InfoHash2 string    `json:"infohash_v2"`
}

type persistedState struct {
	Entries           map[string]*Entry                           `json:"entries"`
	Jobs              map[string]*ArchiveJob                      `json:"jobs"`
	Heartbeats        map[string]map[string]peerRecord            `json:"heartbeats,omitempty"`
	SliceHeartbeats   map[string]map[string]map[string]peerRecord `json:"slice_heartbeats,omitempty"`
	SyncingHeartbeats map[string]map[string]peerRecord            `json:"syncing_heartbeats,omitempty"`
}

type snapCacheSlot struct {
	cached     bool
	ver        uint64
	hbVer      uint64
	builtAt    time.Time
	raw        []byte
	gz         []byte
	etag       string
	buildCount uint64
}

type snapBuildCall struct {
	done chan struct{}
	raw  []byte
	gz   []byte
	etag string
	err  error
}

// Store is a thread-safe, file-backed catalog and Swarm Health engine.
//
// Strict lock ordering invariant (NEVER invert):
//   - s.mu (RLock or Lock) BEFORE s.hbMu.Lock() whenever both locks are needed.
//   - s.mu and s.saveMu are NEVER held simultaneously.
//   - s.mu and s.snapMu are NEVER held simultaneously.
type Store struct {
	mu                sync.RWMutex
	hbMu              sync.Mutex // Protects heartbeats, sliceHeartbeats, syncingHeartbeats, hbSeq.
	dataDir           string
	sourceSalt        [16]byte                                    // Ephemeral random salt for privacy-preserving subnet hashing
	entries           map[string]*Entry                           // key: repoType + ":" + repoID ["::" + subset]
	jobs              map[string]*ArchiveJob                      // key: job ID
	heartbeats        map[string]map[string]peerRecord            // infoHashV2 -> peerID -> record (verified full archive; protected by hbMu)
	sliceHeartbeats   map[string]map[string]map[string]peerRecord // infoHashV2 -> sliceID -> peerID -> record (verified partial slice; protected by hbMu)
	syncingHeartbeats map[string]map[string]peerRecord            // infoHashV2 -> peerID -> record (actively downloading/syncing; protected by hbMu)
	hbSeq             uint64                                      // monotonic sequence ordering heartbeat health recomputations (protected by hbMu)
	hbPendingByHash   map[string]int                              // count of in-flight Step-4 writers per infohash_v2 (protected by hbMu)
	peerTTL           time.Duration
	sliceTargetBytes  int64         // 0 = DefaultSliceTargetBytes; overrideable for deterministic tests
	flushInterval     time.Duration // Debounce interval for high-frequency telemetry writes (default 30s)
	dirty             bool
	dirtyAtomic       atomic.Bool   // Mirrors dirty under s.mu so steady-state heartbeats avoid s.mu.Lock() when flush is already armed
	flushTimer        *time.Timer

	// Maintained infohash, repo-key, family-key & snapshot caches (protected by mu / snapMu).
	byInfoHashV2          map[string]*Entry
	byArchivedHashV2      map[string]*Entry   // O(1) secondary index: archived revision infohash_v2 -> owning entry
	byRepoKey             map[string][]*Entry // O(1) secondary index: lower(repoType)+"\x00"+lower(trim(repoID,"/")) -> entries
	byFamilyKey           map[string][]*Entry // O(1) secondary index: lower(repoType)+"\x00"+family -> entries
	snapVersion           uint64              // Bumped ONLY on catalog content mutations (protected by mu)
	hbSnapVersion         atomic.Uint64       // Bumped on heartbeat telemetry changes without busting snapVersion
	snapHeartbeatCooldown time.Duration       // Minimum interval between heartbeat-only JSONL snapshot rebuilds (default 30s)
	snapMu                sync.RWMutex
	snapCached            bool
	snapCachedVer         uint64
	snapCachedHBVer       uint64
	snapBuiltAt           time.Time
	snapBytes             []byte
	snapETag              string
	snapBuildCount        uint64
	snapSlots             [2]snapCacheSlot  // [0]=full, [1]=slim (protected by snapMu)
	snapInflight          [2]*snapBuildCall // singleflight coalescing per (full, slim) (protected by snapMu)

	// Off-lock serialized disk persistence (never acquire s.mu while holding saveMu, and vice versa).
	saveMu       sync.Mutex
	saveSeq      uint64 // monotonic snapshot sequence number (protected by mu)
	lastSavedSeq uint64 // highest sequence durably persisted to disk (protected by saveMu)

	// Cached aggregate active node counts synced from upstream gateway on read-only mirrors (protected by mu).
	upstreamActiveSeedNodes    int
	upstreamActiveSyncingNodes int
	upstreamStatsSyncedAt      time.Time
}

// NewStore opens or initializes an OpenFace catalog directory.
func NewStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dataDir, "torrents"), 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dataDir:               dataDir,
		entries:               make(map[string]*Entry),
		byRepoKey:             make(map[string][]*Entry),
		byFamilyKey:           make(map[string][]*Entry),
		jobs:                  make(map[string]*ArchiveJob),
		heartbeats:            make(map[string]map[string]peerRecord),
		sliceHeartbeats:       make(map[string]map[string]map[string]peerRecord),
		syncingHeartbeats:     make(map[string]map[string]peerRecord),
		peerTTL:               30 * time.Minute,
		flushInterval:         30 * time.Second,
		snapHeartbeatCooldown: 30 * time.Second,
	}
	s.sourceSalt = loadOrCreateSourceSalt(dataDir)
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

// CatalogVersion returns a monotonically increasing version number that increments
// whenever catalog entries mutate (excluding heartbeat-only telemetry updates).
func (s *Store) CatalogVersion() uint64 {
	s.mu.RLock()
	v := s.snapVersion
	s.mu.RUnlock()
	return v
}

// HeartbeatVersion returns a monotonically increasing version number that increments
// on live swarm heartbeat telemetry updates without busting CatalogVersion().
func (s *Store) HeartbeatVersion() uint64 {
	return s.hbSnapVersion.Load()
}

func loadOrCreateSourceSalt(dataDir string) [16]byte {
	var salt [16]byte
	saltPath := filepath.Join(dataDir, ".source_salt")
	if raw, err := os.ReadFile(saltPath); err == nil && len(raw) == len(salt) {
		copy(salt[:], raw)
		return salt
	}
	_, _ = rand.Read(salt[:])
	_ = os.WriteFile(saltPath, salt[:], 0o600)
	return salt
}

func entryKey(repoType, repoID string) string {
	return entrySubsetKey(repoType, repoID, "")
}

func entrySubsetKey(repoType, repoID, subset string) string {
	rt := strings.ToLower(strings.TrimSpace(repoType))
	if rt == "" {
		rt = "model"
	}
	base := rt + ":" + strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
	sub := strings.ToLower(strings.TrimSpace(subset))
	if sub == "" {
		return base
	}
	return base + "::" + sub
}

func repoLookupKey(repoType, repoID string) string {
	rt := strings.ToLower(strings.TrimSpace(repoType))
	if rt == "" {
		rt = "model"
	}
	return rt + "\x00" + strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
}

func (s *Store) rebuildRepoKeyIndexLocked() {
	idx := make(map[string][]*Entry, len(s.entries))
	for _, e := range s.entries {
		if e == nil {
			continue
		}
		rk := repoLookupKey(e.Manifest.RepoType, e.Manifest.RepoID)
		idx[rk] = append(idx[rk], e)
	}
	s.byRepoKey = idx
}

func (s *Store) indexDeleteRepoKeyLocked(e *Entry) {
	if e == nil || s.byRepoKey == nil {
		return
	}
	rk := repoLookupKey(e.Manifest.RepoType, e.Manifest.RepoID)
	list := s.byRepoKey[rk]
	for i, cur := range list {
		if cur == e {
			list[i] = list[len(list)-1]
			list[len(list)-1] = nil
			list = list[:len(list)-1]
			if len(list) == 0 {
				delete(s.byRepoKey, rk)
			} else {
				s.byRepoKey[rk] = list
			}
			return
		}
	}
}

func (s *Store) indexPutRepoKeyLocked(oldEntry, newEntry *Entry) {
	if s.byRepoKey == nil {
		s.rebuildRepoKeyIndexLocked()
		return
	}
	if oldEntry != nil && oldEntry != newEntry {
		oldRK := repoLookupKey(oldEntry.Manifest.RepoType, oldEntry.Manifest.RepoID)
		if newEntry != nil && repoLookupKey(newEntry.Manifest.RepoType, newEntry.Manifest.RepoID) == oldRK {
			list := s.byRepoKey[oldRK]
			for i, cur := range list {
				if cur == oldEntry {
					list[i] = newEntry
					return
				}
			}
			s.byRepoKey[oldRK] = append(list, newEntry)
			return
		}
		s.indexDeleteRepoKeyLocked(oldEntry)
	}
	if newEntry != nil {
		rk := repoLookupKey(newEntry.Manifest.RepoType, newEntry.Manifest.RepoID)
		for _, cur := range s.byRepoKey[rk] {
			if cur == newEntry {
				return
			}
		}
		s.byRepoKey[rk] = append(s.byRepoKey[rk], newEntry)
	}
}

func (s *Store) hasVerifiedSubsetLocked(repoType, repoID string) bool {
	if s.byRepoKey != nil {
		for _, e := range s.byRepoKey[repoLookupKey(repoType, repoID)] {
			if e.Manifest.Subset != "" && e.HasTorrentBlob {
				return true
			}
		}
		return false
	}
	prefix := entryKey(repoType, repoID) + "::"
	for k, e := range s.entries {
		if strings.HasPrefix(k, prefix) && e.HasTorrentBlob {
			return true
		}
	}
	return false
}

// SeedFromFile non-destructively merges curated Noah's Ark targets into the store.
// Already-verified archives (HasTorrentBlob == true) and their live heartbeats are never modified;
// new frontier targets are added and unindexed placeholders refresh their metadata.
func (s *Store) SeedFromFile(seedJSONPath string) (int, error) {
	raw, err := os.ReadFile(seedJSONPath)
	if err != nil {
		return 0, err
	}
	var seeds []struct {
		RepoID         string   `json:"repo_id"`
		RepoType       string   `json:"repo_type"`
		Revision       string   `json:"revision"`
		License        string   `json:"license"`
		Tier           int      `json:"tier"`
		Tags           []string `json:"tags"`
		Summary        string   `json:"summary"`
		TotalSizeBytes int64    `json:"total_size_bytes"`
		SecurityStatus string   `json:"security_status"`
		InitialSeeders int      `json:"initial_seeders"`
		WebSeedBase    string   `json:"webseed_base"`
	}
	if err := json.Unmarshal(raw, &seeds); err != nil {
		return 0, err
	}

	s.mu.Lock()
	now := time.Now().UTC().Truncate(time.Second)
	added := 0
	updated := 0
	for _, item := range seeds {
		k := entryKey(item.RepoType, item.RepoID)
		hasVerifiedSubset := s.hasVerifiedSubsetLocked(item.RepoType, item.RepoID)
		if existing, exists := s.entries[k]; exists {
			if existing.HasTorrentBlob {
				// Never alter cryptographically verified archives, witness signatures, or heartbeats.
				continue
			}
			if hasVerifiedSubset {
				// Remove redundant unindexed parent placeholder once a verified subset archive exists.
				delete(s.entries, k)
				s.indexDeleteRepoKeyLocked(existing)
				s.indexDeleteFamilyLocked(existing)
				updated++
				continue
			}
			// Refresh unindexed placeholder metadata (real byte sizes, summaries, tags, tier) when updated.
			changed := existing.Manifest.TotalSizeBytes != item.TotalSizeBytes ||
				existing.Manifest.Summary != item.Summary ||
				existing.Manifest.License != item.License ||
				existing.Manifest.Tier != item.Tier
			if changed {
				existing.Manifest.TotalSizeBytes = item.TotalSizeBytes
				existing.Manifest.PieceLength = torrentpack.CanonicalPieceLength(item.TotalSizeBytes)
				existing.Manifest.Summary = item.Summary
				existing.Manifest.License = item.License
				existing.Manifest.Tier = item.Tier
				existing.Manifest.Tags = item.Tags
				if ws := strings.TrimSpace(item.WebSeedBase); ws != "" {
					existing.Manifest.WebSeeds = []string{ws}
				} else {
					existing.Manifest.WebSeeds = nil
				}
				if IsBitTorrentNativeManifest(existing.Manifest) && existing.UpstreamStatus == "" {
					existing.UpstreamStatus = UpstreamBitTorrentNative
				}
				existing.UpdatedAt = now
				existing.cachedDigestReady = false
				existing.refreshCachedMeta()
				updated++
			}
			continue
		}
		if hasVerifiedSubset {
			// A verified subset archive for this multi-TB repo already exists; skip unindexed parent placeholder.
			continue
		}

		canonicalName := torrentpack.CanonicalRepoName(item.RepoID, item.Revision)
		// Deterministic placeholder hashes for pre-indexed Tier-0 entries until a worker runs `openface index-hf`.
		v1Sum := sha1.Sum([]byte("openface:seed:" + item.RepoType + ":" + item.RepoID + "@" + item.Revision))
		v2Sum := sha256.Sum256([]byte("openface:seed:" + item.RepoType + ":" + item.RepoID + "@" + item.Revision))
		v1Hex := hex.EncodeToString(v1Sum[:])
		v2Hex := hex.EncodeToString(v2Sum[:])

		var webSeeds []string
		if ws := strings.TrimSpace(item.WebSeedBase); ws != "" {
			webSeeds = []string{ws}
		}
		magnet := torrentpack.BuildMagnetURI(v1Hex, v2Hex, canonicalName, torrentpack.DefaultTrackers, webSeeds)

		isBTNative := false
		for _, tag := range item.Tags {
			if strings.EqualFold(strings.TrimSpace(tag), "bittorrent-native") {
				isBTNative = true
				break
			}
		}
		upstream := ""
		if !isBTNative || len(webSeeds) > 0 {
			upstream = "https://huggingface.co/" + item.RepoID
			if item.RepoType == "dataset" {
				upstream = "https://huggingface.co/datasets/" + item.RepoID
			}
		}

		m := manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			RepoID:         item.RepoID,
			RepoType:       item.RepoType,
			Revision:       item.Revision,
			UpstreamURL:    upstream,
			License:        item.License,
			Tier:           item.Tier,
			Tags:           item.Tags,
			Summary:        item.Summary,
			TotalSizeBytes: item.TotalSizeBytes,
			PieceLength:    torrentpack.CanonicalPieceLength(item.TotalSizeBytes),
			InfoHashV1:     v1Hex,
			InfoHashV2:     v2Hex,
			MagnetURI:      magnet,
			WebSeeds:       webSeeds,
			Trackers:       torrentpack.DefaultTrackers,
			Files:          []manifest.FileEntry{},
			Security: manifest.SecurityAudit{
				Status:         item.SecurityStatus,
				HasPickleFiles: false,
				Notes:          "Curated Noah's Ark entry (awaiting full piece-hash witness run via openface index-hf).",
			},
			CreatedAt: now,
		}

		upstreamStatus := ""
		if isBTNative {
			upstreamStatus = UpstreamBitTorrentNative
		}
		entry := &Entry{
			Manifest:        m,
			SeederCount:     item.InitialSeeders,
			Health:          ClassifyHealth(item.InitialSeeders),
			VerifiedWitness: 0,
			HasTorrentBlob:  false,
			UpstreamStatus:  upstreamStatus,
			UpdatedAt:       now,
		}
		entry.refreshCachedMeta()
		s.entries[k] = entry
		s.indexPutRepoKeyLocked(nil, entry)
		s.indexPutFamilyLocked(nil, entry)
		added++
	}
	if added > 0 || updated > 0 {
		s.rebuildInfoHashIndexLocked()
		s.rebuildFamilyIndexLocked()
		s.invalidateEntryIndexesLocked()
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		if err := s.persistSnapshot(seq, snap); err != nil {
			return 0, err
		}
		return added, nil
	}
	s.mu.Unlock()
	return added, nil
}

// UpsertManifest stores or updates a verified OpenFace archive manifest and optional raw .torrent bytes.
func (s *Store) UpsertManifest(m manifest.Manifest, torrentBytes []byte) (*Entry, error) {
	if m.RepoID == "" || m.InfoHashV2 == "" {
		return nil, errors.New("catalog: manifest requires repo_id and infohash_v2")
	}
	if strings.Contains(m.RepoID, "..") || strings.ContainsAny(m.RepoID, "\\\r\n") {
		return nil, errors.New("catalog: invalid repo_id")
	}
	if m.Subset != "" {
		cleanSub := torrentpack.SanitizeSubsetLabel(m.Subset)
		if cleanSub == "" || len(cleanSub) > 80 {
			return nil, errors.New("catalog: invalid subset label")
		}
		m.Subset = cleanSub
	}
	if len(m.Files) > 250_000 {
		return nil, errors.New("catalog: manifest exceeds maximum 250,000 files")
	}
	if m.RepoType == "" {
		m.RepoType = "model"
	}
	if m.SchemaVersion == "" {
		m.SchemaVersion = manifest.SchemaVersion
	}
	if m.CreatedAt.IsZero() && len(m.Attestations) == 0 {
		m.CreatedAt = time.Now().UTC().Truncate(time.Second)
	}
	uploadedTorrent := len(torrentBytes) > 0
	isPureV1 := uploadedTorrent && torrentpack.IsPureV1Torrent(torrentBytes)
	isPureV1Blob := isPureV1
	var rawAttestations []manifest.Attestation
	if !uploadedTorrent && strings.TrimSpace(m.InfoHashV1) == "" && len(m.Attestations) > 0 {
		rawAttestations = append([]manifest.Attestation(nil), m.Attestations...)
	}
	allowPureV1 := false
	if uploadedTorrent {
		allowPureV1 = isPureV1
	} else {
		allowPureV1 = IsBitTorrentNativeManifest(m) && strings.TrimSpace(m.InfoHashV1) != ""
	}
	if err := validateAndSanitizeManifestWithPureV1(&m, uploadedTorrent, allowPureV1); err != nil {
		return nil, err
	}

	var blobV1 string
	if uploadedTorrent {
		if err := validateTorrentOuterDict(torrentBytes); err != nil {
			return nil, err
		}
		v1, v2, err := torrentpack.VerifyTorrentInfoHashes(torrentBytes)
		if err != nil {
			return nil, fmt.Errorf("catalog: invalid torrent blob: %w", err)
		}
		blobV1 = strings.ToLower(strings.TrimSpace(v1))
		if !strings.EqualFold(v2, m.InfoHashV2) || (m.InfoHashV1 != "" && !strings.EqualFold(blobV1, m.InfoHashV1)) {
			return nil, fmt.Errorf("catalog: torrent infohash mismatch (blob=%s manifest=%s)", v2, m.InfoHashV2)
		}
		if blobV1 != "" && m.MagnetURI != "" && !magnetMatchesInfoHash(m.MagnetURI, m.InfoHashV2, blobV1, isPureV1) {
			if isPureV1 {
				return nil, errors.New("catalog: magnet_uri infohash_v1 does not match pure-v1 torrent blob")
			}
			return nil, errors.New("catalog: magnet_uri infohash_v1 does not match hybrid torrent blob")
		}
	}

	s.mu.Lock()

	k := entrySubsetKey(m.RepoType, m.RepoID, m.Subset)
	existing, exists := s.entries[k]
	hasTorrent := uploadedTorrent
	sameHash := false
	if exists {
		// Preserve existing editorial summary and curation tier without invalidating Ed25519
		// attestations (Summary and Tier are excluded from CanonicalDigest; editorial edits
		// belong strictly to admin PATCH /api/v1/repos/...).
		if existing.Manifest.Summary != "" {
			m.Summary = existing.Manifest.Summary
		}
		if existing.HasTorrentBlob {
			m.Tier = existing.Manifest.Tier
		} else if existing.Manifest.Tier == 0 && m.Tier > 0 {
			m.Tier = 0
		}
		sameHash = strings.EqualFold(strings.TrimSpace(existing.Manifest.InfoHashV2), strings.TrimSpace(m.InfoHashV2))
		existingV1 := strings.ToLower(strings.TrimSpace(existing.Manifest.InfoHashV1))
		incomingV1 := strings.ToLower(strings.TrimSpace(m.InfoHashV1))
		if uploadedTorrent && existing.HasTorrentBlob && sameHash && existingV1 != "" && incomingV1 == "" {
			s.mu.Unlock()
			return nil, errors.New("catalog: cannot strip infohash_v1 from existing verified hybrid archive")
		}
		if !uploadedTorrent && existing.HasTorrentBlob {
			if !sameHash {
				s.mu.Unlock()
				return nil, errors.New("catalog: cannot replace a verified archive with a different infohash_v2 without uploading the matching .torrent blob")
			}
			// Re-publishing an existing verified entry without re-uploading torrentBytes MUST preserve
			// HasTorrentBlob, enforce InfoHashV1 consistency against the existing verified torrent blob,
			// and run full verified-manifest validation (valid PieceLength, matching MagnetURI, etc.).
			if existingV1 != "" {
				if incomingV1 == "" {
					m.InfoHashV1 = existingV1
					if len(rawAttestations) > 0 {
						// Restore incoming raw attestations so co-signatures signed over existingV1
						// are re-verified against the restored InfoHashV1 below.
						m.Attestations = rawAttestations
					}
				} else if existingV1 != incomingV1 {
					s.mu.Unlock()
					return nil, errors.New("catalog: infohash_v1 does not match existing verified torrent blob")
				}
			} else if incomingV1 != "" {
				s.mu.Unlock()
				return nil, errors.New("catalog: cannot attach infohash_v1 to existing verified archive without uploading matching .torrent blob")
			}
			hasTorrent = true
			repubAllowPureV1 := IsBitTorrentNativeManifest(m) && strings.TrimSpace(m.InfoHashV1) != ""
			if rawDisk, rerr := os.ReadFile(s.torrentPath(m.InfoHashV2)); rerr == nil {
				diskPureV1 := torrentpack.IsPureV1Torrent(rawDisk)
				repubAllowPureV1 = diskPureV1
				if diskPureV1 {
					isPureV1Blob = true
				}
			}
			if err := validateAndSanitizeManifestWithPureV1(&m, true, repubAllowPureV1); err != nil {
				s.mu.Unlock()
				return nil, err
			}
		}
		// Stack unique verified Ed25519 attestations across multiple witnesses signing the exact same archive.
		// Keep EXISTING stored attestations first so a re-publish can never overwrite stored witness_id or
		// signed_at; only allow an in-place upgrade from legacy v1 to a cryptographically bound v2 signature
		// (which requires the real private key), and append genuinely new unique canonical keys.
		if existing.HasTorrentBlob && sameHash && len(existing.Manifest.Attestations) > 0 {
			mergeVerifiedAttestations(existing.Manifest.Attestations, &m)
		}
		if existing.HasTorrentBlob && existing.VerifiedWitness > 0 && sameHash && m.VerifiedWitnessCount() == 0 {
			s.mu.Unlock()
			return nil, errors.New("catalog: cannot overwrite a witnessed archive with a manifest that drops verified witness count to zero")
		}
	} else if m.Subset != "" {
		parentKey := entryKey(m.RepoType, m.RepoID)
		if parent, ok := s.entries[parentKey]; ok {
			if m.Summary == "" && parent.Manifest.Summary != "" {
				m.Summary = fmt.Sprintf("Subset %s — %s", m.Subset, parent.Manifest.Summary)
			}
			if parent.Manifest.Tier == 0 && m.Tier > 0 {
				m.Tier = 0
			}
			// If a verified subset archive replaces an unindexed parent placeholder, prune the
			// unindexed placeholder so the dataset is not listed twice in the catalog.
			if hasTorrent && !parent.HasTorrentBlob {
				delete(s.entries, parentKey)
				s.indexDeleteRepoKeyLocked(parent)
				s.indexDeleteFamilyLocked(parent)
			}
		}
	}
	// Write the validated .torrent blob while holding s.mu (after all entry validation checks succeed)
	// so a rejected upsert never leaves orphan files and concurrent GC cannot delete a newly written blob
	// before s.entries[k] references it.
	if uploadedTorrent {
		tPath := s.torrentPath(m.InfoHashV2)
		if err := writeFileAtomic(tPath, torrentBytes, 0o644); err != nil {
			s.mu.Unlock()
			return nil, err
		}
	}

	now := time.Now().UTC()
	var (
		carriedRevisions []ArchivedRevision
		evictedHashes    []string
		carriedDrift     *DriftSummary
	)
	if exists {
		if existing.HasTorrentBlob && hasTorrent && !sameHash {
			// Immutable append-only revision preservation: archive the superseded verified snapshot
			// and keep its .torrent blob and heartbeats alive. Only middle revisions evicted beyond
			// MaxArchivedRevisions (while preserving Genesis at index 0) are eligible for GC.
			archivedAt := existing.Manifest.CreatedAt
			if archivedAt.IsZero() {
				archivedAt = existing.UpdatedAt
			}
			if archivedAt.IsZero() {
				archivedAt = now.Truncate(time.Second)
			}
			driftClass, diff := ComputeManifestDiff(existing.Manifest, m)
			displaced := ArchivedRevision{
				Manifest:        cloneManifest(existing.Manifest),
				HasTorrentBlob:  true,
				VerifiedWitness: existing.VerifiedWitness,
				SeederCount:     existing.SeederCount,
				ArchivedAt:      archivedAt.UTC().Truncate(time.Second),
				SupersededAt:    now.Truncate(time.Second),
				DriftClass:      driftClass,
				Diff:            &diff,
			}
			carriedRevisions, evictedHashes = appendArchivedRevisionDeduplicated(existing.Revisions, displaced, m.InfoHashV2)
			if existing.Drift != nil {
				if strings.EqualFold(existing.Drift.UpstreamCommitSHA, m.Revision) {
					carriedDrift = nil
				} else if strings.EqualFold(existing.Manifest.Revision, m.Revision) {
					carriedDrift = cloneDriftSummary(existing.Drift)
				}
			}
		} else {
			carriedRevisions = cloneArchivedRevisions(existing.Revisions)
			if sameHash && existing.Drift != nil && !strings.EqualFold(existing.Drift.UpstreamCommitSHA, m.Revision) {
				carriedDrift = cloneDriftSummary(existing.Drift)
			}
		}
	}

	entry := &Entry{
		Manifest:        m,
		SeederCount:     0,
		Health:          HealthEndangered,
		VerifiedWitness: m.VerifiedWitnessCount(),
		HasTorrentBlob:  hasTorrent,
		Revisions:       carriedRevisions,
		Drift:           carriedDrift,
		UpdatedAt:       now.Truncate(time.Second),
	}
	if len(carriedRevisions) > 0 {
		entry.RevisionCount = 1 + len(carriedRevisions)
	}
	if exists && existing.HasTorrentBlob && hasTorrent &&
		existing.Manifest.InfoHashV1 != "" && strings.EqualFold(existing.Manifest.InfoHashV1, m.InfoHashV1) {
		entry.TrackerSeeders = existing.TrackerSeeders
		entry.TrackerLeechers = existing.TrackerLeechers
		entry.TrackerScrapedAt = existing.TrackerScrapedAt
	}
	if exists && existing.DHTRecord != nil && strings.EqualFold(existing.Manifest.InfoHashV2, m.InfoHashV2) {
		recCopy := *existing.DHTRecord
		entry.DHTRecord = &recCopy
	}
	if exists && existing.BaseModel != "" {
		entry.BaseModel = existing.BaseModel
	}
	if exists && strings.EqualFold(existing.Manifest.Revision, m.Revision) {
		entry.UpstreamStatus = existing.UpstreamStatus
		entry.UpstreamCheckedAt = existing.UpstreamCheckedAt
		entry.UpstreamLatestRev = existing.UpstreamLatestRev
		entry.UpstreamCommitSHA = existing.UpstreamCommitSHA
		entry.UpstreamAhead = existing.UpstreamAhead
		if entry.UpstreamCommitSHA != "" && strings.EqualFold(entry.UpstreamCommitSHA, m.Revision) {
			entry.UpstreamAhead = false
		}
		entry.UpstreamFailStreak = existing.UpstreamFailStreak
		entry.UpstreamFirstFailAt = existing.UpstreamFirstFailAt
		entry.UpstreamPendingKind = existing.UpstreamPendingKind
	}
	if exists && !sameHash && existing.Drift != nil && strings.EqualFold(existing.Drift.UpstreamCommitSHA, m.Revision) {
		entry.Drift = nil
		entry.UpstreamAhead = false
	}
	if IsBitTorrentNativeManifest(m) || isPureV1Blob {
		entry.UpstreamStatus = UpstreamBitTorrentNative
		entry.UpstreamAhead = false
		entry.UpstreamCommitSHA = ""
		entry.UpstreamLatestRev = ""
		entry.UpstreamFailStreak = 0
		entry.UpstreamFirstFailAt = time.Time{}
		entry.UpstreamPendingKind = ""
		entry.Drift = nil
	}
	entry.refreshCachedMeta()
	if hasTorrent {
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

// Sentinel errors for strict append-only multi-witness co-signing.
var (
	ErrCoSignNotFound     = errors.New("catalog: co-sign target entry not found")
	ErrCoSignUnauthorized = errors.New("catalog: witness key is not authorized for co-signing")
	ErrCoSignInvalid      = errors.New("catalog: invalid co-sign attestation")
)

// CoSignEntry strictly appends a verified v2 Ed25519 attestation from an allowlisted independent
// witness key onto an existing verified catalog entry without modifying Files, Summary, Tier,
// InfoHashV2, or any existing witness attestation.
// All expensive cryptographic hashing and Ed25519 verification happens lock-free so unauthenticated
// spam can never stall the global catalog write lock.
// Returns (entry, added, err); added=false with err=nil signals an idempotent duplicate key.
func (s *Store) CoSignEntry(repoType, repoID, subset, expectedInfoHashV2 string, att manifest.Attestation, allowedKeys map[string]bool) (*Entry, bool, error) {
	pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
	if !ok {
		return nil, false, fmt.Errorf("%w: invalid or small-order Ed25519 public key", ErrCoSignInvalid)
	}
	pkHex := hex.EncodeToString(pk[:])

	// 1. Check allowlist BEFORE acquiring any lock or performing cryptographic work.
	if len(allowedKeys) == 0 {
		return nil, false, ErrCoSignUnauthorized
	}
	authorized := false
	for k, allow := range allowedKeys {
		if !allow {
			continue
		}
		if apk, valid := manifest.ParseCanonicalEd25519PublicKey(k); valid && apk == pk {
			authorized = true
			break
		}
	}
	if !authorized {
		return nil, false, ErrCoSignUnauthorized
	}

	att.WitnessID = strings.TrimSpace(att.WitnessID)
	if att.WitnessID == "" || len(att.WitnessID) > 128 || strings.ContainsAny(att.WitnessID, "\r\n\x00") {
		return nil, false, fmt.Errorf("%w: witness_id must be 1..128 safe characters", ErrCoSignInvalid)
	}
	sigV1Hex := strings.ToLower(strings.TrimSpace(att.SignatureHex))
	sigV2Hex := strings.ToLower(strings.TrimSpace(att.SignatureV2Hex))
	if len(sigV1Hex) != 128 || len(sigV2Hex) != 128 {
		return nil, false, fmt.Errorf("%w: canonical 128-char hex signature_hex and signature_v2_hex are required", ErrCoSignInvalid)
	}
	sigV1Raw, err1 := hex.DecodeString(sigV1Hex)
	sigV2Raw, err2 := hex.DecodeString(sigV2Hex)
	if err1 != nil || err2 != nil || len(sigV1Raw) != 64 || len(sigV2Raw) != 64 ||
		!manifest.ValidateEd25519PublicKey(sigV1Raw[:32]) || !manifest.ValidateEd25519PublicKey(sigV2Raw[:32]) {
		return nil, false, fmt.Errorf("%w: malformed or non-canonical Ed25519 signature", ErrCoSignInvalid)
	}
	if att.SignedAt.IsZero() {
		return nil, false, fmt.Errorf("%w: signed_at is required", ErrCoSignInvalid)
	}
	att.PublicKeyHex = pkHex
	att.SignatureHex = sigV1Hex
	att.SignatureV2Hex = sigV2Hex
	att.SignedAt = att.SignedAt.UTC().Truncate(time.Second)

	k := entrySubsetKey(repoType, repoID, subset)
	wantHash := strings.TrimSpace(expectedInfoHashV2)

	// 2. Snapshot immutable manifest under brief RLock and short-circuit idempotent duplicates.
	s.mu.RLock()
	e, exists := s.entries[k]
	if !exists || !e.HasTorrentBlob {
		s.mu.RUnlock()
		return nil, false, ErrCoSignNotFound
	}
	if wantHash != "" && !strings.EqualFold(e.Manifest.InfoHashV2, wantHash) {
		storedHash := e.Manifest.InfoHashV2
		s.mu.RUnlock()
		return nil, false, fmt.Errorf("%w: infohash_v2 mismatch (got=%s stored=%s)", ErrCoSignInvalid, wantHash, storedHash)
	}
	for _, existing := range e.Manifest.Attestations {
		epk, valid := manifest.ParseCanonicalEd25519PublicKey(existing.PublicKeyHex)
		if valid && epk == pk && strings.TrimSpace(existing.SignatureV2Hex) != "" {
			cp := cloneEntry(e)
			s.mu.RUnlock()
			return cp, false, nil
		}
	}
	snapHash := e.Manifest.InfoHashV2
	manifestCopy := e.Manifest
	manifestCopy.Attestations = nil
	s.mu.RUnlock()

	// 3. Compute CanonicalDigest and verify both v1 + v2 Ed25519 signatures completely lock-free.
	digest, err := manifestCopy.CanonicalDigest()
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrCoSignInvalid, err)
	}
	if !manifest.VerifyAttestationWithDigest(att, digest) {
		return nil, false, fmt.Errorf("%w: Ed25519 v2 signature verification failed", ErrCoSignInvalid)
	}

	// 4. Acquire write lock only to commit copy-on-write attestation slice + snapshot; persist off-lock.
	s.mu.Lock()
	e, exists = s.entries[k]
	if !exists || !e.HasTorrentBlob {
		s.mu.Unlock()
		return nil, false, ErrCoSignNotFound
	}
	if !strings.EqualFold(e.Manifest.InfoHashV2, snapHash) {
		s.mu.Unlock()
		return nil, false, fmt.Errorf("%w: target manifest changed during verification; retry", ErrCoSignInvalid)
	}

	prevAtts := e.Manifest.Attestations
	prevCount := e.VerifiedWitness
	prevUpdated := e.UpdatedAt

	for i, existing := range prevAtts {
		epk, valid := manifest.ParseCanonicalEd25519PublicKey(existing.PublicKeyHex)
		if !valid || epk != pk {
			continue
		}
		if strings.TrimSpace(existing.SignatureV2Hex) == "" {
			// Copy-on-write upgrade from legacy v1 to v2 so concurrent JSON readers never race.
			nextAtts := append([]manifest.Attestation(nil), prevAtts...)
			nextAtts[i] = att
			newUpdated := time.Now().UTC().Truncate(time.Second)
			e.attVersion++
			myAttVer := e.attVersion
			e.Manifest.Attestations = nextAtts
			e.VerifiedWitness = e.Manifest.VerifiedWitnessCount()
			e.UpdatedAt = newUpdated
			res := cloneEntry(e)
			seq, snap := s.prepareSaveLocked(true)
			s.mu.Unlock()
			if err := s.persistSnapshot(seq, snap); err != nil {
				s.mu.Lock()
				if cur, ok := s.entries[k]; ok && cur == e && cur.attVersion == myAttVer {
					e.Manifest.Attestations = prevAtts
					e.VerifiedWitness = prevCount
					e.UpdatedAt = prevUpdated
					e.attVersion++
					s.snapVersion++
				}
				s.mu.Unlock()
				return nil, false, err
			}
			return res, true, nil
		}
		res := cloneEntry(e)
		s.mu.Unlock()
		return res, false, nil
	}

	if len(prevAtts) >= manifest.MaxAttestations {
		s.mu.Unlock()
		return nil, false, fmt.Errorf("%w: maximum attestations (%d) reached", ErrCoSignInvalid, manifest.MaxAttestations)
	}

	nextAtts := make([]manifest.Attestation, len(prevAtts)+1)
	copy(nextAtts, prevAtts)
	nextAtts[len(prevAtts)] = att
	newUpdated := time.Now().UTC().Truncate(time.Second)
	e.attVersion++
	myAttVer := e.attVersion
	e.Manifest.Attestations = nextAtts
	e.VerifiedWitness = e.Manifest.VerifiedWitnessCount()
	e.UpdatedAt = newUpdated
	res := cloneEntry(e)
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		s.mu.Lock()
		if cur, ok := s.entries[k]; ok && cur == e && cur.attVersion == myAttVer {
			e.Manifest.Attestations = prevAtts
			e.VerifiedWitness = prevCount
			e.UpdatedAt = prevUpdated
			e.attVersion++
			s.snapVersion++
		}
		s.mu.Unlock()
		return nil, false, err
	}
	return res, true, nil
}

// DHTRecordUpdate identifies a verified catalog target and its pre-signed BEP-44 record.
type DHTRecordUpdate struct {
	RepoType  string          `json:"repo_type"`
	RepoID    string          `json:"repo_id"`
	Subset    string          `json:"subset,omitempty"`
	DHTRecord *dhtkeep.Record `json:"dht_record"`
}

// UpsertDHTRecord cryptographically verifies a pre-signed BEP-44 DHT envelope against
// (repoType, repoID, subset), the stored verified entry's InfoHashV2, and trustedKeys,
// rejecting invalid signatures, cross-repo replays, and sequence-number rollbacks.
func (s *Store) UpsertDHTRecord(repoType, repoID, subset string, rec *dhtkeep.Record, trustedKeys map[string]bool) error {
	applied, errs := s.UpsertDHTRecordsBatch([]DHTRecordUpdate{{
		RepoType:  repoType,
		RepoID:    repoID,
		Subset:    subset,
		DHTRecord: rec,
	}}, trustedKeys)
	if applied == 0 && len(errs) > 0 {
		return errors.New(errs[0])
	}
	return nil
}

// UpsertDHTRecordsBatch verifies and applies a batch of pre-signed BEP-44 DHT envelopes
// atomically under one lock and a single catalog.json persistence write.
func (s *Store) UpsertDHTRecordsBatch(items []DHTRecordUpdate, trustedKeys map[string]bool) (int, []string) {
	type verifiedItem struct {
		key        string
		repoID     string
		infoHashV2 string
		rec        dhtkeep.Record
	}
	var valid []verifiedItem
	var errs []string
	// Perform Ed25519 verification before taking the store write lock.
	for _, it := range items {
		if it.DHTRecord == nil {
			errs = append(errs, fmt.Sprintf("%s: catalog: nil dht_record", it.RepoID))
			continue
		}
		payload, _, err := it.DHTRecord.VerifyForRepo(it.RepoType, it.RepoID, it.Subset, trustedKeys)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: catalog: invalid dht_record: %v", it.RepoID, err))
			continue
		}
		valid = append(valid, verifiedItem{
			key:        entrySubsetKey(it.RepoType, it.RepoID, it.Subset),
			repoID:     it.RepoID,
			infoHashV2: payload.InfoHashV2,
			rec:        *it.DHTRecord,
		})
	}
	if len(valid) == 0 {
		return 0, errs
	}

	s.mu.Lock()
	applied := 0
	for _, v := range valid {
		e, ok := s.entries[v.key]
		if !ok || !e.HasTorrentBlob {
			errs = append(errs, fmt.Sprintf("%s: catalog: verified entry %s not found for dht_record", v.repoID, v.key))
			continue
		}
		if !strings.EqualFold(v.infoHashV2, e.Manifest.InfoHashV2) {
			errs = append(errs, fmt.Sprintf("%s: catalog: dht_record infohash_v2 %s does not match stored %s", v.repoID, v.infoHashV2, e.Manifest.InfoHashV2))
			continue
		}
		if e.DHTRecord != nil && v.rec.Seq < e.DHTRecord.Seq {
			errs = append(errs, fmt.Sprintf("%s: catalog: refusing dht_record sequence rollback (%d < %d)", v.repoID, v.rec.Seq, e.DHTRecord.Seq))
			continue
		}
		cp := v.rec
		e.DHTRecord = &cp
		applied++
	}
	if applied > 0 {
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		if err := s.persistSnapshot(seq, snap); err != nil {
			errs = append(errs, fmt.Sprintf("catalog: save failed: %v", err))
		}
		return applied, errs
	}
	s.mu.Unlock()
	return applied, errs
}

// ListDHTRecords returns copies of all verified pre-signed BEP-44 records currently stored
// on verified catalog entries (for keyless periodic Mainline DHT republishing).
func (s *Store) ListDHTRecords() []*dhtkeep.Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*dhtkeep.Record, 0, len(s.entries))
	for _, e := range s.entries {
		if !e.HasTorrentBlob || e.DHTRecord == nil {
			continue
		}
		cp := *e.DHTRecord
		out = append(out, &cp)
	}
	return out
}

func (s *Store) gcUnreferencedInfoHashLocked(ih string) {
	ih = strings.ToLower(strings.TrimSpace(ih))
	if ih == "" {
		return
	}
	for _, other := range s.entries {
		if strings.EqualFold(other.Manifest.InfoHashV2, ih) {
			return
		}
		for i := range other.Revisions {
			if strings.EqualFold(other.Revisions[i].Manifest.InfoHashV2, ih) {
				return
			}
		}
	}
	s.hbMu.Lock()
	delete(s.heartbeats, ih)
	delete(s.sliceHeartbeats, ih)
	delete(s.syncingHeartbeats, ih)
	s.hbMu.Unlock()
	_ = os.Remove(s.torrentPath(ih))
}

// Get retrieves a catalog entry by repoType and repoID (main unsliced/full entry).
func (s *Store) Get(repoType, repoID string) (*Entry, bool) {
	return s.GetSubset(repoType, repoID, "")
}

// HasRepo checks whether the catalog contains an entry matching (repoType, repoID, subset)
// without cloning the Entry or its file list. When subset is empty and allowDefaultSubset is true,
// returns true if any subset partition exists for (repoType, repoID).
func (s *Store) HasRepo(repoType, repoID, subset string, allowDefaultSubset bool) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.entries[entrySubsetKey(repoType, repoID, subset)]; ok {
		return true
	}
	if strings.TrimSpace(subset) == "" && allowDefaultSubset {
		return len(s.byRepoKey[repoLookupKey(repoType, repoID)]) > 0
	}
	return false
}

// GetSubset retrieves a catalog entry by repoType, repoID, and optional v0.2 subset label.
func (s *Store) GetSubset(repoType, repoID, subset string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.entries[entrySubsetKey(repoType, repoID, subset)]
	if !ok {
		return nil, false
	}
	return cloneEntry(e), true
}

// GetSubsetWithSubsets atomically fetches a catalog entry plus any sibling subset summaries under
// a single RLock. Exact subset matching is preserved unless fallbackFirst is explicitly true
// (used only by the Web UI ?default_subset=1 route so CLI/proxy callers never silently resolve
// an unsubsetted request to a single partition).
func (s *Store) GetSubsetWithSubsets(repoType, repoID, subset string, fallbackFirst bool) (*Entry, []SubsetSummary, bool) {
	subset = strings.TrimSpace(subset)
	s.mu.RLock()
	defer s.mu.RUnlock()

	subsets := s.listRepoSubsetsLocked(repoType, repoID)
	e, ok := s.entries[entrySubsetKey(repoType, repoID, subset)]
	if !ok && subset == "" && fallbackFirst && len(subsets) > 0 {
		e, ok = s.entries[entrySubsetKey(repoType, repoID, subsets[0].Subset)]
	}
	if !ok {
		return nil, subsets, false
	}
	cp := cloneEntry(e)
	if len(subsets) > 1 {
		cp.SubsetCount = len(subsets)
		cp.Subsets = subsets
	}
	return cp, subsets, true
}

// ListRepoSubsets returns all catalog partitions/subsets sharing (repoType, repoID),
// sorted deterministically by subset label so single-repo pages can render a 1-click switcher.
func (s *Store) ListRepoSubsets(repoType, repoID string) []SubsetSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.listRepoSubsetsLocked(repoType, repoID)
}

func (s *Store) listRepoSubsetsLocked(repoType, repoID string) []SubsetSummary {
	entries := s.byRepoKey[repoLookupKey(repoType, repoID)]
	if len(entries) == 0 {
		return nil
	}
	out := make([]SubsetSummary, 0, len(entries))
	for _, e := range entries {
		out = append(out, SubsetSummary{
			Subset:         e.Manifest.Subset,
			SizeBytes:      e.Manifest.TotalSizeBytes,
			SeederCount:    e.SeederCount,
			Health:         e.Health,
			HasTorrentBlob: e.HasTorrentBlob,
			InfoHashV2:     e.Manifest.InfoHashV2,
			PartIndex:      e.Manifest.PartIndex,
			PartTotal:      e.Manifest.PartTotal,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].HasTorrentBlob != out[j].HasTorrentBlob {
			return out[i].HasTorrentBlob
		}
		return strings.ToLower(out[i].Subset) < strings.ToLower(out[j].Subset)
	})
	return out
}

// HasVerifiedRepo returns true if the catalog currently lists at least one verified entry
// (main archive or any subset) matching (repoType, repoID) and optional revision.
// Used by /ws/... WebSeed redirector so unindexed or delisted/takedown repos return 404.
func (s *Store) HasVerifiedRepo(repoType, repoID, rev string) bool {
	_, ok := s.MaxPadLengthForRepo(repoType, repoID, rev)
	return ok
}

// WebSeedLookupResult carries canonical repo/revision identifiers, the maximum valid BEP-47
// padding length, and (when requested) the exact recorded manifest byte size for a single file.
type WebSeedLookupResult struct {
	MaxPadLen   int64
	CanonRepoID string
	CanonRev    string
	FileSize    int64
	MatchedFile bool
}

// MaxPadLengthForRepo returns the maximum valid BEP-47 padding length (strictly less than the
// maximum PieceLength across matching verified entries) and whether the repo is verified.
func (s *Store) MaxPadLengthForRepo(repoType, repoID, rev string) (int64, bool) {
	res, ok := s.LookupWebSeedFile(repoType, repoID, rev, "")
	return res.MaxPadLen, ok
}

// LookupWebSeedFile looks up a verified catalog archive matching (repoType, repoID, rev) for
// /ws/ BEP-19 WebSeed serving. It returns canonical repoID/rev, the maximum valid BEP-47 pad
// length, and—when filePath is non-empty and matches a manifest file path verbatim—its maximum
// recorded byte size across matching verified entries/revisions using O(log N) binary search
// whenever the file list is sorted.
func (s *Store) LookupWebSeedFile(repoType, repoID, rev, filePath string) (WebSeedLookupResult, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries := s.byRepoKey[repoLookupKey(repoType, repoID)]
	if len(entries) == 0 {
		return WebSeedLookupResult{}, false
	}
	wantRev := strings.TrimSpace(rev)
	if rev != "" && wantRev == "" {
		return WebSeedLookupResult{}, false
	}
	var (
		res         WebSeedLookupResult
		matchedRepo bool
		maxPiece    int64
	)
	recordCanon := func(rID, rRev string) {
		if rID != "" && (res.CanonRepoID == "" || rID < res.CanonRepoID) {
			res.CanonRepoID = rID
		}
		if rRev != "" && (res.CanonRev == "" || rRev < res.CanonRev) {
			res.CanonRev = rRev
		}
	}
	checkFiles := func(files []manifest.FileEntry, sortedKnown, sorted bool) {
		if filePath == "" || len(files) == 0 {
			return
		}
		if !sortedKnown {
			if len(files) > 4096 {
				// Avoid O(N) scan under RLock for huge unsorted revision lists.
				return
			}
			sorted = isFileListSorted(files)
		}
		if sorted {
			idx := sort.Search(len(files), func(i int) bool {
				return files[i].Path >= filePath
			})
			for idx < len(files) && files[idx].Path == filePath {
				if !res.MatchedFile || files[idx].SizeBytes > res.FileSize {
					res.FileSize = files[idx].SizeBytes
				}
				res.MatchedFile = true
				idx++
			}
			return
		}
		if len(files) > 4096 {
			return
		}
		for i := range files {
			if files[i].Path == filePath {
				if !res.MatchedFile || files[i].SizeBytes > res.FileSize {
					res.FileSize = files[i].SizeBytes
				}
				res.MatchedFile = true
			}
		}
	}
	for _, e := range entries {
		if e.HasTorrentBlob {
			if wantRev == "" || strings.EqualFold(e.Manifest.Revision, wantRev) {
				matchedRepo = true
				recordCanon(e.Manifest.RepoID, e.Manifest.Revision)
				if e.Manifest.PieceLength > maxPiece {
					maxPiece = e.Manifest.PieceLength
				}
				checkFiles(e.Manifest.Files, e.cachedReady, e.cachedFilesSorted)
			}
		}
		for i := range e.Revisions {
			r := &e.Revisions[i]
			if !r.HasTorrentBlob {
				continue
			}
			if wantRev == "" || strings.EqualFold(r.Manifest.Revision, wantRev) {
				matchedRepo = true
				recordCanon(r.Manifest.RepoID, r.Manifest.Revision)
				if r.Manifest.PieceLength > maxPiece {
					maxPiece = r.Manifest.PieceLength
				}
				checkFiles(r.Manifest.Files, false, false)
			}
		}
	}
	if !matchedRepo {
		return WebSeedLookupResult{}, false
	}
	if maxPiece <= 0 {
		maxPiece = torrentpack.MaxPieceLength // canonical max piece length fallback (256 MiB)
	}
	if maxPiece < torrentpack.BlockSize {
		maxPiece = torrentpack.BlockSize
	}
	if maxPiece > torrentpack.MaxPieceLength {
		maxPiece = torrentpack.MaxPieceLength
	}
	res.MaxPadLen = maxPiece - 1
	return res, true
}

// UpdateMetadata updates editorial curation fields (tier and/or summary) on an existing catalog entry
// without invalidating cryptographic Ed25519 witness attestations.
func (s *Store) UpdateMetadata(repoType, repoID, subset string, tier *int, summary *string) (*Entry, error) {
	if tier != nil && (*tier < 0 || *tier > 2) {
		return nil, errors.New("catalog: tier must be 0, 1, or 2")
	}
	if summary != nil && len(*summary) > 1000 {
		return nil, errors.New("catalog: summary exceeds 1000 bytes")
	}

	s.mu.Lock()
	k := entrySubsetKey(repoType, repoID, subset)
	e, ok := s.entries[k]
	if !ok {
		s.mu.Unlock()
		return nil, nil
	}
	if tier != nil {
		e.Manifest.Tier = *tier
	}
	if summary != nil {
		e.Manifest.Summary = strings.TrimSpace(*summary)
	}
	e.VerifiedWitness = e.Manifest.VerifiedWitnessCount()
	e.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	e.refreshCachedMeta()

	res := cloneEntry(e)
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		return nil, err
	}
	return res, nil
}

// Delete removes a catalog entry, its heartbeat tracking, and its local .torrent metadata blobs
// (both active and historical revisions, if unreferenced by any other entry). Only affects this
// gateway's editorial index; independent P2P swarms and volunteer disks are unaffected.
func (s *Store) Delete(repoType, repoID, subset string) (bool, error) {
	s.mu.Lock()
	k := entrySubsetKey(repoType, repoID, subset)
	e, ok := s.entries[k]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	hashesToGC := entryInfoHashesV2(e)
	delete(s.entries, k)
	s.indexDeleteRepoKeyLocked(e)
	s.indexDeleteFamilyLocked(e)
	s.indexDeleteInfoHashLocked(e)
	s.invalidateEntryIndexesLocked()
	for _, ih := range hashesToGC {
		s.gcUnreferencedInfoHashLocked(ih)
	}

	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		return true, err
	}
	return true, nil
}

// GetByInfoHash finds a catalog entry by infohash_v2 or infohash_v1, checking active
// entries first and falling back to archived historical revisions (returning a synthesized
// Entry view for that exact revision).
func (s *Store) GetByInfoHash(infoHash string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := strings.ToLower(strings.TrimSpace(infoHash))
	if h == "" {
		return nil, false
	}
	if s.byInfoHashV2 != nil {
		if e, ok := s.byInfoHashV2[h]; ok {
			return cloneEntry(e), true
		}
	}
	for _, e := range s.entries {
		if strings.ToLower(e.Manifest.InfoHashV2) == h || strings.ToLower(e.Manifest.InfoHashV1) == h {
			return cloneEntry(e), true
		}
	}
	if s.byArchivedHashV2 != nil {
		if e, ok := s.byArchivedHashV2[h]; ok {
			for i := range e.Revisions {
				if strings.EqualFold(e.Revisions[i].Manifest.InfoHashV2, h) {
					return s.synthesizeRevisionEntryLocked(e, &e.Revisions[i]), true
				}
			}
		}
	}
	for _, e := range s.entries {
		for i := range e.Revisions {
			rm := &e.Revisions[i].Manifest
			if strings.ToLower(rm.InfoHashV2) == h || (rm.InfoHashV1 != "" && strings.ToLower(rm.InfoHashV1) == h) {
				return s.synthesizeRevisionEntryLocked(e, &e.Revisions[i]), true
			}
		}
	}
	return nil, false
}

// HasTorrent reports whether a non-empty .torrent blob for infoHashV2 exists on disk.
func (s *Store) HasTorrent(infoHashV2 string) bool {
	ih := strings.ToLower(strings.TrimSpace(infoHashV2))
	if !isHex64Lower(ih) {
		return false
	}
	fi, err := os.Stat(s.torrentPath(ih))
	return err == nil && fi.Mode().IsRegular() && fi.Size() > 0
}

// TorrentBytes returns the stored .torrent file for infoHashV2 if available.
func (s *Store) TorrentBytes(infoHashV2 string) ([]byte, error) {
	return s.ReadTorrentBytes(infoHashV2)
}

// ReadTorrentBytes returns the stored .torrent file for infoHashV2 if available.
func (s *Store) ReadTorrentBytes(infoHashV2 string) ([]byte, error) {
	return os.ReadFile(s.torrentPath(strings.ToLower(infoHashV2)))
}

// MissingTorrentInfoHashes returns the lowercase infohash_v2 values of catalog entries
// and archived historical revisions that claim a verified .torrent blob (HasTorrentBlob)
// whose raw file is not yet on disk.
// Used by independent mirrors to fetch and cryptographically verify missing .torrent blobs.
func (s *Store) MissingTorrentInfoHashes() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[string]bool)
	var missing []string
	checkHash := func(raw string) {
		ih := strings.ToLower(strings.TrimSpace(raw))
		if len(ih) != 64 || seen[ih] {
			return
		}
		seen[ih] = true
		if fi, err := os.Stat(s.torrentPath(ih)); err != nil || !fi.Mode().IsRegular() || fi.Size() == 0 {
			missing = append(missing, ih)
		}
	}
	for _, e := range s.entries {
		if e.HasTorrentBlob {
			checkHash(e.Manifest.InfoHashV2)
		}
		for i := range e.Revisions {
			if e.Revisions[i].HasTorrentBlob {
				checkHash(e.Revisions[i].Manifest.InfoHashV2)
			}
		}
	}
	sort.Strings(missing)
	return missing
}

// SaveTorrentBlob cryptographically verifies that raw is a valid canonical .torrent whose
// SHA-256 infohash_v2 matches expectedInfoHashV2 before writing it atomically to disk.
func (s *Store) SaveTorrentBlob(expectedInfoHashV2 string, raw []byte) error {
	want := strings.ToLower(strings.TrimSpace(expectedInfoHashV2))
	if len(want) != 64 {
		return fmt.Errorf("catalog: invalid infohash_v2 %q", expectedInfoHashV2)
	}
	if err := validateTorrentOuterDict(raw); err != nil {
		return err
	}
	_, gotV2, err := torrentpack.VerifyTorrentInfoHashes(raw)
	if err != nil {
		return fmt.Errorf("catalog: invalid torrent blob: %w", err)
	}
	if !strings.EqualFold(gotV2, want) {
		return fmt.Errorf("catalog: torrent infohash_v2 mismatch: got %s want %s", gotV2, want)
	}

	s.mu.Lock()
	tPath := s.torrentPath(want)
	if err := writeFileAtomic(tPath, raw, 0o644); err != nil {
		s.mu.Unlock()
		return err
	}
	changed := false
	isPureV1 := torrentpack.IsPureV1Torrent(raw)
	for _, e := range s.entries {
		if strings.EqualFold(e.Manifest.InfoHashV2, want) {
			if !e.HasTorrentBlob {
				e.HasTorrentBlob = true
				s.refreshCachedSlicesLocked(e)
				changed = true
			}
			if isPureV1 && (e.UpstreamStatus != UpstreamBitTorrentNative || e.Drift != nil || e.UpstreamAhead) {
				e.UpstreamStatus = UpstreamBitTorrentNative
				e.UpstreamAhead = false
				e.UpstreamCommitSHA = ""
				e.UpstreamLatestRev = ""
				e.UpstreamFailStreak = 0
				e.UpstreamFirstFailAt = time.Time{}
				e.UpstreamPendingKind = ""
				e.Drift = nil
				changed = true
			}
		}
		for i := range e.Revisions {
			if strings.EqualFold(e.Revisions[i].Manifest.InfoHashV2, want) && !e.Revisions[i].HasTorrentBlob {
				nextRevs := append([]ArchivedRevision(nil), e.Revisions...)
				nextRevs[i].HasTorrentBlob = true
				e.Revisions = nextRevs
				changed = true
			}
		}
	}
	if changed {
		s.rebuildInfoHashIndexLocked()
		s.invalidateEntryIndexesLocked()
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		return s.persistSnapshot(seq, snap)
	}
	s.mu.Unlock()
	return nil
}

// Search filters and ranks archived repositories (returns the matching slice).
func (s *Store) Search(f QueryFilters) []*Entry {
	return s.SearchPaginated(f).Items
}

// SearchPaginated performs multi-token full-text search, server-side filtering,
// deterministic sorting, facet aggregation, and offset/limit pagination.
func (s *Store) SearchPaginated(f QueryFilters) SearchPage {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tokens := tokenizeSearchQuery(f.Query)
	lic := strings.ToLower(strings.TrimSpace(f.License))
	tag := strings.ToLower(strings.TrimSpace(f.Tag))
	orgSet := parseOrgAllowlist(f.Org)
	format := strings.ToLower(strings.TrimSpace(f.Format))
	status := strings.ToLower(strings.TrimSpace(f.Status))
	if f.VerifiedOnly {
		status = "verified"
	}

	type scoredPtr struct {
		entry       *Entry
		score       int
		subsetCount int
	}
	matched := make([]scoredPtr, 0, len(s.entries))

	licenseCounts := make(map[string]int)
	licenseLabel := make(map[string]string)
	tagCounts := make(map[string]int)

	for _, e := range s.entries {
		// Scope sidebar facets strictly to the requested asset type (Models vs Datasets)
		// so model tabs never show dataset-only licenses/tags and vice versa.
		if f.RepoType != "" && !strings.EqualFold(e.Manifest.RepoType, f.RepoType) {
			continue
		}
		if l := strings.TrimSpace(e.Manifest.License); l != "" {
			lk := strings.ToLower(l)
			licenseCounts[lk]++
			canon := canonicalLicenseLabel(l)
			if prev, exists := licenseLabel[lk]; !exists || (prev == lk && canon != lk) {
				licenseLabel[lk] = canon
			}
		}
		for _, tg := range e.Manifest.Tags {
			tl := strings.ToLower(strings.TrimSpace(tg))
			if tl == "" || strings.Contains(tl, ":") || isNoisyFacetTag(tl) {
				continue
			}
			tagCounts[tl]++
		}

		if status == "verified" && !e.HasTorrentBlob {
			continue
		}
		if status == "target" && e.HasTorrentBlob {
			continue
		}
		if f.OfficialOnly && !e.isOfficial() {
			continue
		}
		if f.SafeOnly && e.effectiveSecurity().Status != "safe" {
			continue
		}
		if f.Health != "" {
			if strings.EqualFold(f.Health, "rescued") {
				if !e.HasTorrentBlob || !IsRescuedUpstream(e.UpstreamStatus) {
					continue
				}
			} else if !strings.EqualFold(string(e.Health), f.Health) {
				continue
			}
		}
		if f.Tier >= 0 && e.Manifest.Tier != f.Tier {
			continue
		}
		if lic != "" && !strings.Contains(strings.ToLower(e.Manifest.License), lic) {
			continue
		}
		if tag != "" && !entryHasTag(e, tag) {
			continue
		}
		if len(orgSet) > 0 && !orgSet[strings.ToLower(repoOrgPrefix(e.Manifest.RepoID))] {
			continue
		}
		if format != "" && !entryMatchesFormat(e, format) {
			continue
		}
		if f.MinBytes > 0 && e.Manifest.TotalSizeBytes < f.MinBytes {
			continue
		}
		if f.MaxBytes > 0 && e.Manifest.TotalSizeBytes > f.MaxBytes {
			continue
		}
		score := 0
		if len(tokens) > 0 {
			var ok bool
			score, ok = scoreSearchTokens(e, tokens)
			if !ok {
				continue
			}
		}
		matched = append(matched, scoredPtr{entry: e, score: score})
	}

	sortMode := strings.ToLower(strings.TrimSpace(f.SortBy))
	if sortMode == "" && len(tokens) > 0 {
		sortMode = "relevance"
	}

	tieBreak := func(a, b *Entry) bool {
		if a.HasTorrentBlob != b.HasTorrentBlob {
			return a.HasTorrentBlob
		}
		aOff, bOff := a.isOfficial(), b.isOfficial()
		if aOff != bOff {
			return aOff
		}
		aSafe := a.effectiveSecurity().Status == "safe"
		bSafe := b.effectiveSecurity().Status == "safe"
		if aSafe != bSafe {
			return aSafe
		}
		if a.Manifest.Tier != b.Manifest.Tier {
			return a.Manifest.Tier < b.Manifest.Tier
		}
		if a.SeederCount != b.SeederCount {
			return a.SeederCount > b.SeederCount
		}
		if !strings.EqualFold(a.Manifest.RepoID, b.Manifest.RepoID) {
			return strings.ToLower(a.Manifest.RepoID) < strings.ToLower(b.Manifest.RepoID)
		}
		return strings.ToLower(a.Manifest.Subset) < strings.ToLower(b.Manifest.Subset)
	}

	switch sortMode {
	case "relevance":
		sort.Slice(matched, func(i, j int) bool {
			if matched[i].score != matched[j].score {
				return matched[i].score > matched[j].score
			}
			return tieBreak(matched[i].entry, matched[j].entry)
		})
	case "size_desc":
		sort.Slice(matched, func(i, j int) bool {
			if matched[i].entry.Manifest.TotalSizeBytes != matched[j].entry.Manifest.TotalSizeBytes {
				return matched[i].entry.Manifest.TotalSizeBytes > matched[j].entry.Manifest.TotalSizeBytes
			}
			return tieBreak(matched[i].entry, matched[j].entry)
		})
	case "size_asc":
		sort.Slice(matched, func(i, j int) bool {
			if matched[i].entry.Manifest.TotalSizeBytes != matched[j].entry.Manifest.TotalSizeBytes {
				return matched[i].entry.Manifest.TotalSizeBytes < matched[j].entry.Manifest.TotalSizeBytes
			}
			return tieBreak(matched[i].entry, matched[j].entry)
		})
	case "seeders_desc":
		sort.Slice(matched, func(i, j int) bool {
			if matched[i].entry.SeederCount != matched[j].entry.SeederCount {
				return matched[i].entry.SeederCount > matched[j].entry.SeederCount
			}
			return tieBreak(matched[i].entry, matched[j].entry)
		})
	case "recent":
		sort.Slice(matched, func(i, j int) bool {
			if !matched[i].entry.UpdatedAt.Equal(matched[j].entry.UpdatedAt) {
				return matched[i].entry.UpdatedAt.After(matched[j].entry.UpdatedAt)
			}
			return tieBreak(matched[i].entry, matched[j].entry)
		})
	case "name_asc":
		sort.Slice(matched, func(i, j int) bool {
			ai := strings.ToLower(matched[i].entry.Manifest.RepoID)
			aj := strings.ToLower(matched[j].entry.Manifest.RepoID)
			if ai != aj {
				return ai < aj
			}
			return strings.ToLower(matched[i].entry.Manifest.Subset) < strings.ToLower(matched[j].entry.Manifest.Subset)
		})
	default:
		// Default "endangered": Verified archives first, then confirmed upstream-deleted/gated
		// RESCUED archives still below Immortal (<10 seeders), then Tier-0, then lowest
		// bottleneck replication, then lowest slice coverage percentage.
		sort.Slice(matched, func(i, j int) bool {
			a, b := matched[i].entry, matched[j].entry
			if a.HasTorrentBlob != b.HasTorrentBlob {
				return a.HasTorrentBlob
			}
			aRescuedNeed := IsRescuedUpstream(a.UpstreamStatus) && a.SeederCount < 10
			bRescuedNeed := IsRescuedUpstream(b.UpstreamStatus) && b.SeederCount < 10
			if aRescuedNeed != bRescuedNeed {
				return aRescuedNeed
			}
			if a.Manifest.Tier != b.Manifest.Tier {
				return a.Manifest.Tier < b.Manifest.Tier
			}
			if a.SeederCount != b.SeederCount {
				return a.SeederCount < b.SeederCount
			}
			ci, cj := entryCoveragePct(a), entryCoveragePct(b)
			if ci != cj {
				return ci < cj
			}
			aIsModel := !strings.EqualFold(a.Manifest.RepoType, "dataset")
			bIsModel := !strings.EqualFold(b.Manifest.RepoType, "dataset")
			if aIsModel != bIsModel {
				return aIsModel
			}
			if a.Manifest.RepoID != b.Manifest.RepoID {
				return a.Manifest.RepoID < b.Manifest.RepoID
			}
			return a.Manifest.Subset < b.Manifest.Subset
		})
	}

	dedupedApplied := false
	if f.DedupeRepos && len(matched) > 1 {
		dedupedApplied = true
		seenIdx := make(map[string]int, len(matched))
		deduped := make([]scoredPtr, 0, len(matched))
		for _, se := range matched {
			rk := entryKey(se.entry.Manifest.RepoType, se.entry.Manifest.RepoID)
			if idx, exists := seenIdx[rk]; exists {
				deduped[idx].subsetCount++
				continue
			}
			se.subsetCount = 1
			seenIdx[rk] = len(deduped)
			deduped = append(deduped, se)
		}
		for i := range deduped {
			if deduped[i].subsetCount <= 1 {
				deduped[i].subsetCount = 0
			}
		}
		matched = deduped
	}

	total := len(matched)
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}
	limit := f.Limit
	if limit <= 0 {
		limit = total
		if limit == 0 {
			limit = 25
		}
	}

	start := offset
	if start > total {
		start = total
	}
	var end int
	if limit > total-start {
		end = total
	} else {
		end = start + limit
	}

	items := make([]*Entry, 0, end-start)
	for _, se := range matched[start:end] {
		cp := cloneEntryForSearch(se.entry, f.Slim, f.IncludeSlices)
		if dedupedApplied {
			cp.SubsetCount = se.subsetCount
		}
		items = append(items, cp)
	}

	totalPages := 1
	if total > 0 && limit > 0 {
		totalPages = ((total - 1) / limit) + 1
	}
	page := 1
	if limit > 0 {
		q := offset / limit
		if q >= math.MaxInt {
			page = math.MaxInt
		} else {
			page = q + 1
		}
	}

	namedLicenses := make(map[string]int, len(licenseCounts))
	for lk, c := range licenseCounts {
		namedLicenses[licenseLabel[lk]] = c
	}

	return SearchPage{
		Items:      items,
		Count:      len(items),
		Total:      total,
		Page:       page,
		Limit:      limit,
		TotalPages: totalPages,
		Offset:     offset,
		Facets: SearchFacets{
			Licenses: topFacets(namedLicenses, 20),
			Tags:     topFacets(tagCounts, 16),
		},
	}
}

func canonicalLicenseLabel(raw string) string {
	s := strings.TrimSpace(raw)
	switch strings.ToLower(s) {
	case "mit":
		return "MIT"
	case "apache-2.0":
		return "Apache-2.0"
	case "odc-by":
		return "ODC-BY"
	case "cc-by-4.0":
		return "CC-BY-4.0"
	case "cc-by-sa-4.0":
		return "CC-BY-SA-4.0"
	case "cc0-1.0":
		return "CC0-1.0"
	case "bsd-3-clause":
		return "BSD-3-Clause"
	case "bsd-2-clause":
		return "BSD-2-Clause"
	case "gpl-3.0":
		return "GPL-3.0"
	case "lgpl-3.0":
		return "LGPL-3.0"
	case "mpl-2.0":
		return "MPL-2.0"
	case "agpl-3.0":
		return "AGPL-3.0"
	default:
		return s
	}
}

func isNoisyFacetTag(tagLower string) bool {
	switch tagLower {
	case "safetensors", "llm", "apache-2.0", "mit", "endpoints_compatible", "transformers", "pytorch", "text-generation", "conversational", "custom_code", "autotrain_compatible":
		return true
	}
	return false
}

func tokenizeSearchQuery(raw string) []string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(raw)))
	if len(fields) > 12 {
		fields = fields[:12]
	}
	return fields
}

func entryHasTag(e *Entry, wantLower string) bool {
	for _, tg := range e.Manifest.Tags {
		if strings.EqualFold(strings.TrimSpace(tg), wantLower) {
			return true
		}
	}
	return false
}

// MaxOrgFilterEntries caps the number of comma-separated orgs in QueryFilters.Org.
const MaxOrgFilterEntries = 25

const maxOrgFilterRawBytes = 4096

func parseOrgAllowlist(raw string) map[string]bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	if len(raw) > maxOrgFilterRawBytes {
		raw = raw[:maxOrgFilterRawBytes]
		if comma := strings.LastIndexByte(raw, ','); comma >= 0 {
			raw = raw[:comma]
		}
	}
	var out map[string]bool
	const maxSegments = MaxOrgFilterEntries * 4
	scanned := 0
	for part := range strings.SplitSeq(raw, ",") {
		scanned++
		if scanned > maxSegments {
			break
		}
		o := strings.ToLower(strings.TrimSpace(part))
		if o == "" || len(o) > 120 {
			continue
		}
		if out == nil {
			out = make(map[string]bool, 4)
		}
		if out[o] {
			continue
		}
		out[o] = true
		if len(out) >= MaxOrgFilterEntries {
			break
		}
	}
	return out
}

func repoOrgPrefix(repoID string) string {
	trimmed := strings.Trim(strings.TrimSpace(repoID), "/")
	if slash := strings.IndexByte(trimmed, '/'); slash > 0 {
		return trimmed[:slash]
	}
	return ""
}

func entryMatchesFormat(e *Entry, format string) bool {
	repoLower := strings.ToLower(e.Manifest.RepoID)
	summaryLower := strings.ToLower(e.Manifest.Summary)
	switch format {
	case "gguf":
		if strings.Contains(repoLower, "gguf") || entryHasTag(e, "gguf") {
			return true
		}
		for _, f := range e.Manifest.Files {
			if strings.HasSuffix(strings.ToLower(f.Path), ".gguf") {
				return true
			}
		}
		return false
	case "safetensors":
		if entryHasTag(e, "safetensors") {
			return true
		}
		for _, f := range e.Manifest.Files {
			if strings.HasSuffix(strings.ToLower(f.Path), ".safetensors") {
				return true
			}
		}
		return false
	case "parquet":
		for _, f := range e.Manifest.Files {
			p := strings.ToLower(f.Path)
			if strings.HasSuffix(p, ".parquet") || strings.HasSuffix(p, ".arrow") {
				return true
			}
		}
		return strings.EqualFold(e.Manifest.RepoType, "dataset") && entryHasTag(e, "parquet")
	case "multimodal":
		keywords := []string{"multimodal", "vision", "image-to-text", "text-to-image", "text-to-video", "image-to-video", "audio", "speech", "automatic-speech-recognition", "text-to-speech", "diffusion", "ocr", "vlm", "video"}
		for _, kw := range keywords {
			if entryHasTag(e, kw) {
				return true
			}
		}
		for _, kw := range []string{"-vl-", "vl-", "vision", "flux", "wan2", "whisper", "kokoro", "chatterbox", "sam2", "stable-diffusion", "ocr", "qwen-image", "molmo"} {
			if strings.Contains(repoLower, kw) || strings.Contains(summaryLower, kw) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

func scoreSearchTokens(e *Entry, tokens []string) (int, bool) {
	repoLower := strings.ToLower(e.Manifest.RepoID)
	orgLower := strings.ToLower(repoOrgPrefix(e.Manifest.RepoID))
	repoName := repoLower
	if slash := strings.IndexByte(repoLower, '/'); slash >= 0 && slash+1 < len(repoLower) {
		repoName = repoLower[slash+1:]
	}
	subLower := strings.ToLower(e.Manifest.Subset)
	sumLower := strings.ToLower(e.Manifest.Summary)
	licLower := strings.ToLower(e.Manifest.License)
	typeLower := strings.ToLower(e.Manifest.RepoType)
	ih2Lower := strings.ToLower(e.Manifest.InfoHashV2)
	ih1Lower := strings.ToLower(e.Manifest.InfoHashV1)
	tagsLower := make([]string, len(e.Manifest.Tags))
	for i, tg := range e.Manifest.Tags {
		tagsLower[i] = strings.ToLower(tg)
	}

	totalScore := 0
	for _, tok := range tokens {
		tokScore := 0
		switch {
		case repoLower == tok || repoName == tok:
			tokScore += 200
		case strings.HasPrefix(repoName, tok) || strings.HasPrefix(repoLower, tok):
			tokScore += 100
		case strings.Contains(repoLower, tok):
			tokScore += 60
		}
		if orgLower != "" && orgLower == tok {
			tokScore += 60
		}
		if subLower != "" {
			if subLower == tok {
				tokScore += 70
			} else if strings.Contains(subLower, tok) {
				tokScore += 45
			}
		}
		for _, tg := range tagsLower {
			if tg == tok {
				tokScore += 45
				break
			} else if strings.Contains(tg, tok) {
				tokScore += 25
				break
			}
		}
		if licLower != "" && strings.Contains(licLower, tok) {
			tokScore += 30
		}
		if typeLower == tok {
			tokScore += 25
		}
		if len(tok) >= 6 && (strings.HasPrefix(ih2Lower, tok) || strings.HasPrefix(ih1Lower, tok)) {
			tokScore += 90
		}
		if strings.Contains(sumLower, tok) {
			tokScore += 15
		}
		if tokScore == 0 {
			return 0, false
		}
		totalScore += tokScore
	}
	if e.HasTorrentBlob {
		totalScore += 12
	}
	// Trust & safety ranking adjustments: boost official orgs and clean SafeTensors/Parquet
	// archives above unverified orgs, custom .py code, and pickle weight forks by default.
	if e.isOfficial() {
		totalScore += 45
	} else if e.Manifest.Tier > 0 {
		totalScore -= 15
	}
	sec := e.effectiveSecurity()
	if sec.Status == "safe" {
		totalScore += 15
	}
	if sec.HasPythonCode {
		totalScore -= 20
	}
	if sec.HasPickleFiles {
		totalScore -= 25
	}
	if totalScore < 1 {
		totalScore = 1
	}
	return totalScore, true
}

func topFacets(counts map[string]int, maxItems int) []FacetCount {
	out := make([]FacetCount, 0, len(counts))
	for k, c := range counts {
		out = append(out, FacetCount{Value: k, Count: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return strings.ToLower(out[i].Value) < strings.ToLower(out[j].Value)
	})
	if maxItems > 0 && len(out) > maxItems {
		out = out[:maxItems]
	}
	return out
}

func entryCoveragePct(e *Entry) int {
	if e.SliceHealth != nil {
		return e.SliceHealth.CoveragePct
	}
	if e.SeederCount > 0 {
		return 100
	}
	return 0
}

// RecordHeartbeat updates live swarm health for v0.1 full-archive heartbeats.
func (s *Store) RecordHeartbeat(peerID, region string, infoHashes []string) int {
	return s.RecordHeartbeatV2(peerID, region, infoHashes, nil)
}

// RecordHeartbeatV2 updates live swarm health for both full-archive seeders (v0.1/v0.2) and
// partial slice seeders (v0.2). Only verified catalog infohashes and valid deterministic slice IDs
// are tracked, preventing unbounded memory flooding while decaying expired peers via peerTTL.
func (s *Store) RecordHeartbeatV2(peerID, region string, infoHashes []string, sliceReports []SliceReport) int {
	return s.RecordHeartbeatFromSource(peerID, region, "", infoHashes, sliceReports)
}

// RecordHeartbeatFromSource records a heartbeat while binding it to an ephemeral salted /24 (IPv4)
// or /48 (IPv6) subnet key so a single IP or subnet cannot Sybil-inflate seeder_count to game
// swarm health or trick volunteer seeders into evicting endangered archives.
func (s *Store) RecordHeartbeatFromSource(peerID, region, sourceIP string, infoHashes []string, sliceReports []SliceReport) int {
	return s.RecordHeartbeatV3(peerID, region, sourceIP, infoHashes, sliceReports, nil)
}

type sliceHealthSig struct {
	present         bool
	totalSlices     int
	coveredSlices   int
	coveragePct     int
	coveredBytes    int64
	fullSeeders     int
	partialSeeders  int
	minSliceSeeders int
	maxSliceSeeders int
	perSliceSeeders []int
}

func captureSliceHealthSig(sh *SliceHealth) sliceHealthSig {
	if sh == nil {
		return sliceHealthSig{}
	}
	sig := sliceHealthSig{
		present:         true,
		totalSlices:     sh.TotalSlices,
		coveredSlices:   sh.CoveredSlices,
		coveragePct:     sh.CoveragePct,
		coveredBytes:    sh.CoveredBytes,
		fullSeeders:     sh.FullSeeders,
		partialSeeders:  sh.PartialSeeders,
		minSliceSeeders: sh.MinSliceSeeders,
		maxSliceSeeders: sh.MaxSliceSeeders,
	}
	if len(sh.Slices) > 0 {
		sig.perSliceSeeders = make([]int, len(sh.Slices))
		for i := range sh.Slices {
			sig.perSliceSeeders[i] = sh.Slices[i].SeederCount
		}
	}
	return sig
}

func sliceHealthMatchesSig(sh *SliceHealth, sig sliceHealthSig) bool {
	if sh == nil {
		return !sig.present
	}
	if !sig.present ||
		sh.TotalSlices != sig.totalSlices ||
		sh.CoveredSlices != sig.coveredSlices ||
		sh.CoveragePct != sig.coveragePct ||
		sh.CoveredBytes != sig.coveredBytes ||
		sh.FullSeeders != sig.fullSeeders ||
		sh.PartialSeeders != sig.partialSeeders ||
		sh.MinSliceSeeders != sig.minSliceSeeders ||
		sh.MaxSliceSeeders != sig.maxSliceSeeders ||
		len(sh.Slices) != len(sig.perSliceSeeders) {
		return false
	}
	for i := range sh.Slices {
		if sh.Slices[i].SeederCount != sig.perSliceSeeders[i] {
			return false
		}
	}
	return true
}

// RecordHeartbeatV3 extends RecordHeartbeatFromSource with syncingHashes (archives currently
// downloading or queued in a watch-dir that are not yet 100% verified on disk). Syncing peers
// remain counted in active_seed_nodes and populate Entry.SyncingCount, but never inflate
// verified seeder_count or mask truly 0-copy endangered archives.
//
// Concurrency design (M-9):
//  1. Input normalization, deduplication, and subnet hashing execute completely lock-free.
//  2. Entry & slice-layout lookups execute under a brief s.mu.RLock() (never blocking readers).
//  3. Peer-table admission, pruning, and health recomputation execute exclusively under s.hbMu.Lock().
//  4. s.mu.Lock() is acquired ONLY when an entry's visible health counters actually changed or
//     when the debounced disk flush timer is not yet armed, keeping steady-state heartbeats
//     completely off the global catalog write lock.
func (s *Store) RecordHeartbeatV3(peerID, region, sourceIP string, infoHashes []string, sliceReports []SliceReport, syncingHashes []string) int {
	// Step 1: Lock-free input trimming, capping, deduplication, and subnet hashing.
	peerID = strings.TrimSpace(peerID)
	if peerID == "" || len(peerID) > 128 || (len(infoHashes) == 0 && len(sliceReports) == 0 && len(syncingHashes) == 0) {
		return 0
	}
	region = strings.TrimSpace(region)
	if len(region) > 64 {
		region = region[:64]
	}
	if len(infoHashes) > 1000 {
		infoHashes = infoHashes[:1000]
	}
	if len(sliceReports) > 500 {
		sliceReports = sliceReports[:500]
	}
	if len(syncingHashes) > 500 {
		syncingHashes = syncingHashes[:500]
	}

	candidateHashes := make(map[string]struct{}, len(infoHashes)+len(syncingHashes)+len(sliceReports))
	verifiedSet := make(map[string]bool, len(infoHashes))
	normVerified := make([]string, 0, len(infoHashes))
	for _, ih := range infoHashes {
		h := strings.ToLower(strings.TrimSpace(ih))
		if h == "" || verifiedSet[h] {
			continue
		}
		verifiedSet[h] = true
		candidateHashes[h] = struct{}{}
		normVerified = append(normVerified, h)
	}

	seenSyncing := make(map[string]bool, len(syncingHashes))
	normSyncing := make([]string, 0, len(syncingHashes))
	for _, ih := range syncingHashes {
		h := strings.ToLower(strings.TrimSpace(ih))
		if h == "" || verifiedSet[h] || seenSyncing[h] {
			continue
		}
		seenSyncing[h] = true
		candidateHashes[h] = struct{}{}
		normSyncing = append(normSyncing, h)
	}

	type normSliceReport struct {
		hash     string
		sliceIDs []string
	}
	sliceHashSet := make(map[string]bool, len(sliceReports))
	normSlices := make([]normSliceReport, 0, len(sliceReports))
	for _, rep := range sliceReports {
		h := strings.ToLower(strings.TrimSpace(rep.InfoHash))
		if h == "" || len(rep.SliceIDs) == 0 {
			continue
		}
		ids := rep.SliceIDs
		if len(ids) > 256 {
			ids = ids[:256]
		}
		cleanIDs := make([]string, 0, len(ids))
		seenID := make(map[string]bool, len(ids))
		for _, rawID := range ids {
			sid := strings.TrimSpace(rawID)
			if sid == "" || seenID[sid] {
				continue
			}
			seenID[sid] = true
			cleanIDs = append(cleanIDs, sid)
		}
		if len(cleanIDs) == 0 {
			continue
		}
		candidateHashes[h] = struct{}{}
		sliceHashSet[h] = true
		normSlices = append(normSlices, normSliceReport{hash: h, sliceIDs: cleanIDs})
	}
	if len(candidateHashes) == 0 {
		return 0
	}

	sourceKey := hashSourceSubnet(s.sourceSalt, sourceIP)
	now := time.Now().UTC()

	// Step 2: Brief read-only snapshot of matching verified entries & precomputed slice layouts under s.mu.RLock().
	type hbEntryMeta struct {
		entryKey         string
		entry            *Entry
		isArchived       bool
		totalSizeBytes   int64
		slices           []SliceSpec
		sliceTarget      int64
		validSlices      map[string]bool
		trackerSeeders   int
		trackerLeechers  int
		trackerExpired   bool
		prevSeederCount  int
		prevSyncingCount int
		prevHealth       HealthStatus
		prevSliceSig     sliceHealthSig
	}

	metas := make(map[string]*hbEntryMeta, len(candidateHashes))
	s.mu.RLock()
	peerTTL := s.peerTTL
	sliceOverride := s.sliceTargetBytes
	captureEntry := func(h string, e *Entry) {
		if e == nil || !e.HasTorrentBlob {
			return
		}
		var slices []SliceSpec
		var sliceTarget int64
		var validSlices map[string]bool
		if e.cachedSlicesReady && e.cachedSliceOverride == sliceOverride {
			slices = e.cachedSlices
			sliceTarget = e.cachedSliceTarget
			if sliceHashSet[h] {
				validSlices = e.cachedValidSliceIDs
			}
		} else {
			slices, sliceTarget = s.computeEntrySlicesLocked(e)
			if sliceHashSet[h] && len(slices) > 0 {
				validSlices = make(map[string]bool, len(slices))
				for _, sl := range slices {
					validSlices[sl.SliceID] = true
				}
			}
		}
		ts, tl := s.freshTrackerCountsLocked(e, now)
		trackerExpired := ts == 0 && tl == 0 && !e.TrackerScrapedAt.IsZero() && now.Sub(e.TrackerScrapedAt) > trackerScrapeTTL
		metas[h] = &hbEntryMeta{
			entryKey:         entrySubsetKey(e.Manifest.RepoType, e.Manifest.RepoID, e.Manifest.Subset),
			entry:            e,
			totalSizeBytes:   e.Manifest.TotalSizeBytes,
			slices:           slices,
			sliceTarget:      sliceTarget,
			validSlices:      validSlices,
			trackerSeeders:   ts,
			trackerLeechers:  tl,
			trackerExpired:   trackerExpired,
			prevSeederCount:  e.SeederCount,
			prevSyncingCount: e.SyncingCount,
			prevHealth:       e.Health,
			prevSliceSig:     captureSliceHealthSig(e.SliceHealth),
		}
	}
	captureArchived := func(h string, e *Entry, rev *ArchivedRevision) {
		if e == nil || rev == nil || !rev.HasTorrentBlob {
			return
		}
		metas[h] = &hbEntryMeta{
			entryKey:        entrySubsetKey(e.Manifest.RepoType, e.Manifest.RepoID, e.Manifest.Subset),
			entry:           e,
			isArchived:      true,
			totalSizeBytes:  rev.Manifest.TotalSizeBytes,
			prevSeederCount: rev.SeederCount,
			prevHealth:      ClassifyHealth(rev.SeederCount),
		}
	}
	if s.byInfoHashV2 != nil {
		for h := range candidateHashes {
			if e, ok := s.byInfoHashV2[h]; ok {
				captureEntry(h, e)
				continue
			}
			if s.byArchivedHashV2 != nil {
				if e, ok := s.byArchivedHashV2[h]; ok {
					for i := range e.Revisions {
						if e.Revisions[i].HasTorrentBlob && strings.EqualFold(e.Revisions[i].Manifest.InfoHashV2, h) {
							captureArchived(h, e, &e.Revisions[i])
							break
						}
					}
				}
			}
		}
	} else {
		for _, e := range s.entries {
			if e.HasTorrentBlob && e.Manifest.InfoHashV2 != "" {
				h := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
				if _, wanted := candidateHashes[h]; wanted {
					captureEntry(h, e)
				}
			}
			for i := range e.Revisions {
				rev := &e.Revisions[i]
				if !rev.HasTorrentBlob || rev.Manifest.InfoHashV2 == "" {
					continue
				}
				h := strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))
				if _, wanted := candidateHashes[h]; wanted {
					if _, already := metas[h]; !already {
						captureArchived(h, e, rev)
					}
				}
			}
		}
	}
	s.mu.RUnlock()

	if len(metas) == 0 {
		return 0
	}

	// Step 3: Peer admission, map writes, expiration pruning, and health calculation under s.hbMu (NEVER s.mu!).
	const (
		maxPeersPerHash   = 5000
		maxPeersPerSlice  = 2000
		maxPeersPerSubnet = 4 // caps distinct peer_ids per /24 or /48 subnet to block table-fill OOM/eviction
	)
	type hbComputed struct {
		hash         string
		meta         *hbEntryMeta
		seederCount  int
		syncingCount int
		health       HealthStatus
		sh           *SliceHealth
		hbSeq        uint64
	}

	cutoff := now.Add(-peerTTL)
	touched := make(map[string]struct{}, len(metas))
	var results []hbComputed

	anyEntryChanged := false
	s.hbMu.Lock()
	for _, h := range normVerified {
		if _, exists := metas[h]; !exists {
			continue
		}
		wasEmpty := len(s.heartbeats[h]) == 0
		if s.heartbeats[h] == nil {
			s.heartbeats[h] = make(map[string]peerRecord)
		}
		if !canAcceptPeerRecord(s.heartbeats[h], peerID, sourceKey, cutoff, maxPeersPerHash, maxPeersPerSubnet) {
			if len(s.heartbeats[h]) == 0 {
				delete(s.heartbeats, h)
			}
			continue
		}
		if s.peerOwnedByOtherSourceOnHashHBLocked(h, peerID, sourceKey, cutoff) {
			if len(s.heartbeats[h]) == 0 {
				delete(s.heartbeats, h)
			}
			continue
		}
		if wasEmpty {
			anyEntryChanged = true
		}
		s.heartbeats[h][peerID] = peerRecord{
			PeerID:    peerID,
			Region:    region,
			SourceKey: sourceKey,
			LastSeen:  now,
			InfoHash2: h,
		}
		touched[h] = struct{}{}
		// Transition cleanly from syncing -> verified complete immediately.
		if sp := s.syncingHeartbeats[h]; sp != nil {
			delete(sp, peerID)
			if len(sp) == 0 {
				delete(s.syncingHeartbeats, h)
			}
		}
	}

	for _, h := range normSyncing {
		if _, exists := metas[h]; !exists {
			continue
		}
		wasEmpty := len(s.syncingHeartbeats[h]) == 0
		if s.syncingHeartbeats[h] == nil {
			s.syncingHeartbeats[h] = make(map[string]peerRecord)
		}
		if !canAcceptPeerRecord(s.syncingHeartbeats[h], peerID, sourceKey, cutoff, maxPeersPerHash, maxPeersPerSubnet) {
			if len(s.syncingHeartbeats[h]) == 0 {
				delete(s.syncingHeartbeats, h)
			}
			continue
		}
		if s.peerOwnedByOtherSourceOnHashHBLocked(h, peerID, sourceKey, cutoff) {
			if len(s.syncingHeartbeats[h]) == 0 {
				delete(s.syncingHeartbeats, h)
			}
			continue
		}
		if wasEmpty {
			anyEntryChanged = true
		}
		s.syncingHeartbeats[h][peerID] = peerRecord{
			PeerID:    peerID,
			Region:    region,
			SourceKey: sourceKey,
			LastSeen:  now,
			InfoHash2: h,
		}
		touched[h] = struct{}{}
		// If this peer explicitly says it is syncing (not yet verified), clear any stale
		// pre-v0.3.3 optimistic full-seeder record for the same (hash, peerID).
		if hp := s.heartbeats[h]; hp != nil {
			delete(hp, peerID)
			if len(hp) == 0 {
				delete(s.heartbeats, h)
			}
		}
	}

	for _, rep := range normSlices {
		meta, exists := metas[rep.hash]
		if !exists || len(meta.validSlices) == 0 {
			continue
		}
		if s.peerOwnedByOtherSourceOnHashHBLocked(rep.hash, peerID, sourceKey, cutoff) {
			continue
		}
		wasEmptyHash := len(s.sliceHeartbeats[rep.hash]) == 0
		if s.sliceHeartbeats[rep.hash] == nil {
			s.sliceHeartbeats[rep.hash] = make(map[string]map[string]peerRecord)
		}
		for _, sid := range rep.sliceIDs {
			if !meta.validSlices[sid] {
				continue
			}
			if s.sliceHeartbeats[rep.hash][sid] == nil {
				s.sliceHeartbeats[rep.hash][sid] = make(map[string]peerRecord)
			}
			if !canAcceptPeerRecord(s.sliceHeartbeats[rep.hash][sid], peerID, sourceKey, cutoff, maxPeersPerSlice, maxPeersPerSubnet) {
				if len(s.sliceHeartbeats[rep.hash][sid]) == 0 {
					delete(s.sliceHeartbeats[rep.hash], sid)
				}
				continue
			}
			if wasEmptyHash {
				anyEntryChanged = true
			}
			s.sliceHeartbeats[rep.hash][sid][peerID] = peerRecord{
				PeerID:    peerID,
				Region:    region,
				SourceKey: sourceKey,
				LastSeen:  now,
				InfoHash2: rep.hash,
			}
			touched[rep.hash] = struct{}{}
		}
		if len(s.sliceHeartbeats[rep.hash]) == 0 {
			delete(s.sliceHeartbeats, rep.hash)
		}
	}

	hasPendingOverlap := false
	if len(touched) > 0 {
		s.hbSeq++
		mySeq := s.hbSeq
		results = make([]hbComputed, 0, len(touched))
		for h := range touched {
			meta := metas[h]
			sc, syncC, health, sh := s.computeHealthFromHeartbeatsHBLocked(
				h, meta.totalSizeBytes, meta.slices, meta.sliceTarget,
				meta.trackerSeeders, meta.trackerLeechers, peerTTL, now,
			)
			if meta.isArchived {
				if sc != meta.prevSeederCount {
					anyEntryChanged = true
				}
			} else if sc != meta.prevSeederCount ||
				syncC != meta.prevSyncingCount ||
				health != meta.prevHealth ||
				meta.trackerExpired ||
				!sliceHealthMatchesSig(sh, meta.prevSliceSig) {
				anyEntryChanged = true
			}
			if s.hbPendingByHash[h] > 0 {
				hasPendingOverlap = true
			}
			results = append(results, hbComputed{
				hash:         h,
				meta:         meta,
				seederCount:  sc,
				syncingCount: syncC,
				health:       health,
				sh:           sh,
				hbSeq:        mySeq,
			})
		}
		if anyEntryChanged || hasPendingOverlap || !s.dirtyAtomic.Load() {
			if s.hbPendingByHash == nil {
				s.hbPendingByHash = make(map[string]int, len(results))
			}
			for _, res := range results {
				s.hbPendingByHash[res.hash]++
			}
			hasPendingOverlap = true
		}
	}
	s.hbMu.Unlock()

	if len(results) == 0 {
		return 0
	}

	// Step 4: Only acquire s.mu.Lock() if an entry's visible counters changed, another writer
	// is concurrently in-flight for the same hash (preventing stale-count fast-path races), or
	// the flush timer is not yet armed. Always bump hbSnapVersion without touching snapVersion (M-10).
	updated := 0
	for _, res := range results {
		if res.seederCount > 0 || res.syncingCount > 0 || (res.sh != nil && res.sh.CoveredSlices > 0) {
			updated++
		}
	}

	if !hasPendingOverlap {
		s.hbSnapVersion.Add(1)
		return updated
	}

	defer func() {
		s.hbMu.Lock()
		for _, res := range results {
			if n := s.hbPendingByHash[res.hash] - 1; n <= 0 {
				delete(s.hbPendingByHash, res.hash)
			} else {
				s.hbPendingByHash[res.hash] = n
			}
		}
		s.hbMu.Unlock()
	}()

	s.mu.Lock()
	for _, res := range results {
		cur, ok := s.entries[res.meta.entryKey]
		if !ok {
			s.gcUnreferencedInfoHashLocked(res.hash)
			continue
		}
		if res.meta.isArchived {
			// If this archived revision was concurrently promoted to active, refresh active health cleanly.
			if cur.HasTorrentBlob && strings.EqualFold(cur.Manifest.InfoHashV2, res.hash) {
				s.recomputeEntryHealthLocked(cur, now)
				continue
			}
			revIdx := -1
			for i := range cur.Revisions {
				if cur.Revisions[i].HasTorrentBlob && strings.EqualFold(cur.Revisions[i].Manifest.InfoHashV2, res.hash) {
					revIdx = i
					break
				}
			}
			if revIdx < 0 {
				s.gcUnreferencedInfoHashLocked(res.hash)
				continue
			}
			if res.hbSeq <= cur.Revisions[revIdx].hbAppliedSeq {
				continue
			}
			nextRevs := append([]ArchivedRevision(nil), cur.Revisions...)
			nextRevs[revIdx].SeederCount = res.seederCount
			nextRevs[revIdx].hbAppliedSeq = res.hbSeq
			cur.Revisions = nextRevs
			continue
		}
		if cur != res.meta.entry || !cur.HasTorrentBlob {
			// If the previously active revision was concurrently archived into cur.Revisions,
			// update its archived seeder count without touching the newly active revision's health.
			revIdx := -1
			for i := range cur.Revisions {
				if cur.Revisions[i].HasTorrentBlob && strings.EqualFold(cur.Revisions[i].Manifest.InfoHashV2, res.hash) {
					revIdx = i
					break
				}
			}
			if revIdx >= 0 {
				if res.hbSeq <= cur.Revisions[revIdx].hbAppliedSeq {
					continue
				}
				nextRevs := append([]ArchivedRevision(nil), cur.Revisions...)
				nextRevs[revIdx].SeederCount = res.seederCount
				nextRevs[revIdx].hbAppliedSeq = res.hbSeq
				cur.Revisions = nextRevs
				continue
			}
			s.gcUnreferencedInfoHashLocked(res.hash)
			continue
		}
		if res.hbSeq <= cur.hbAppliedSeq {
			continue
		}
		prevSeeders := cur.SeederCount
		prevSyncing := cur.SyncingCount
		prevCovered := 0
		if cur.SliceHealth != nil {
			prevCovered = cur.SliceHealth.CoveredSlices
		}
		curTS, curTL := s.freshTrackerCountsLocked(cur, now)
		if curTS != res.meta.trackerSeeders || curTL != res.meta.trackerLeechers {
			// Tracker scrape updated concurrently; recompute cleanly using s.mu -> s.hbMu order.
			s.recomputeEntryHealthLocked(cur, now)
		} else {
			if res.meta.trackerExpired && !cur.TrackerScrapedAt.IsZero() && now.Sub(cur.TrackerScrapedAt) > trackerScrapeTTL {
				cur.TrackerSeeders = 0
				cur.TrackerLeechers = 0
			}
			cur.SeederCount = res.seederCount
			cur.SyncingCount = res.syncingCount
			cur.Health = res.health
			cur.SliceHealth = res.sh
			cur.hbAppliedSeq = res.hbSeq
		}
		if cur.SeederCount != prevSeeders || cur.SyncingCount != prevSyncing || (cur.SliceHealth != nil && cur.SliceHealth.CoveredSlices != prevCovered) {
			cur.UpdatedAt = now.Truncate(time.Second)
		}
	}
	s.markHeartbeatDirtyLocked()
	s.mu.Unlock()
	return updated
}

// LookupHeldMeta returns live seeder/tier/health/upstream/DHT metadata for the requested
// verified infohash_v2 values so seeders can rebalance even when the catalog exceeds 500 repos.
func (s *Store) LookupHeldMeta(hashes []string) map[string]HeldMeta {
	if len(hashes) == 0 {
		return nil
	}
	if len(hashes) > 1500 {
		hashes = hashes[:1500]
	}
	want := make(map[string]struct{}, len(hashes))
	for _, raw := range hashes {
		h := strings.ToLower(strings.TrimSpace(raw))
		if isHex64Lower(h) {
			want[h] = struct{}{}
		}
	}
	if len(want) == 0 {
		return nil
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]HeldMeta, len(want))
	fill := func(h string, e *Entry) {
		if e == nil || !e.HasTorrentBlob {
			return
		}
		var dhtCopy *dhtkeep.Record
		if e.DHTRecord != nil {
			cp := *e.DHTRecord
			dhtCopy = &cp
		}
		out[h] = HeldMeta{
			SeederCount:    e.SeederCount,
			Tier:           e.Manifest.Tier,
			Health:         e.Health,
			UpstreamStatus: e.UpstreamStatus,
			DHTRecord:      dhtCopy,
		}
	}
	fillArchived := func(h string, e *Entry, rev *ArchivedRevision) {
		if e == nil || rev == nil || !rev.HasTorrentBlob {
			return
		}
		out[h] = HeldMeta{
			SeederCount:    rev.SeederCount,
			Tier:           e.Manifest.Tier,
			Health:         ClassifyHealth(rev.SeederCount),
			UpstreamStatus: e.UpstreamStatus,
		}
	}
	if s.byInfoHashV2 != nil {
		for h := range want {
			if e, ok := s.byInfoHashV2[h]; ok {
				fill(h, e)
				continue
			}
			if s.byArchivedHashV2 != nil {
				if e, ok := s.byArchivedHashV2[h]; ok {
					for i := range e.Revisions {
						if e.Revisions[i].HasTorrentBlob && strings.EqualFold(e.Revisions[i].Manifest.InfoHashV2, h) {
							fillArchived(h, e, &e.Revisions[i])
							break
						}
					}
				}
			}
		}
		return out
	}
	for _, e := range s.entries {
		if e.HasTorrentBlob {
			h := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
			if _, needed := want[h]; needed {
				fill(h, e)
			}
		}
		for i := range e.Revisions {
			rev := &e.Revisions[i]
			if !rev.HasTorrentBlob {
				continue
			}
			h := strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))
			if _, needed := want[h]; needed {
				if _, already := out[h]; !already {
					fillArchived(h, e, rev)
				}
			}
		}
	}
	return out
}

// SetUpstreamSwarmStats caches aggregate active seed/syncing node counts synced from an upstream
// OpenFace primary gateway so read-only mirrors report accurate global node telemetry.
func (s *Store) SetUpstreamSwarmStats(activeSeedNodes, activeSyncingNodes int, syncedAt time.Time) {
	if activeSeedNodes < 0 {
		activeSeedNodes = 0
	}
	if activeSyncingNodes < 0 {
		activeSyncingNodes = 0
	}
	if syncedAt.IsZero() {
		syncedAt = time.Now().UTC()
	}
	s.mu.Lock()
	s.upstreamActiveSeedNodes = activeSeedNodes
	s.upstreamActiveSyncingNodes = activeSyncingNodes
	s.upstreamStatsSyncedAt = syncedAt.UTC()
	s.mu.Unlock()
}

func (s *Store) peerOwnedByOtherSourceOnHashHBLocked(h, peerID, sourceKey string, cutoff time.Time) bool {
	if sourceKey == "" {
		return false
	}
	if peerOwnedByOtherSource(s.heartbeats[h], peerID, sourceKey, cutoff) ||
		peerOwnedByOtherSource(s.syncingHeartbeats[h], peerID, sourceKey, cutoff) {
		return true
	}
	for _, slicePeers := range s.sliceHeartbeats[h] {
		if peerOwnedByOtherSource(slicePeers, peerID, sourceKey, cutoff) {
			return true
		}
	}
	return false
}

func peerOwnedByOtherSource(m map[string]peerRecord, peerID, sourceKey string, cutoff time.Time) bool {
	if m == nil || sourceKey == "" {
		return false
	}
	rec, exists := m[peerID]
	if !exists || rec.LastSeen.Before(cutoff) {
		return false
	}
	return rec.SourceKey != "" && rec.SourceKey != sourceKey
}

func canAcceptPeerRecord(m map[string]peerRecord, peerID, sourceKey string, cutoff time.Time, maxTotal, maxPerSubnet int) bool {
	if rec, exists := m[peerID]; exists {
		if !rec.LastSeen.Before(cutoff) {
			// Bind an active peer_id to its originating subnet so another source cannot hijack
			// or overwrite the peer record (and its SourceKey).
			if sourceKey != "" && rec.SourceKey != "" && rec.SourceKey != sourceKey {
				return false
			}
			return true
		}
		// Expired record: remove and evaluate fresh admission against subnet/total caps.
		delete(m, peerID)
	}
	if sourceKey != "" && maxPerSubnet > 0 {
		subnetCount := 0
		for pid, rec := range m {
			if rec.LastSeen.Before(cutoff) {
				delete(m, pid)
				continue
			}
			if rec.SourceKey == sourceKey {
				subnetCount++
			}
		}
		if subnetCount >= maxPerSubnet {
			return false
		}
	}
	if len(m) >= maxTotal {
		for pid, rec := range m {
			if rec.LastSeen.Before(cutoff) {
				delete(m, pid)
			}
		}
		if len(m) >= maxTotal {
			return false
		}
	}
	return true
}

func (s *Store) invalidateEntryIndexesLocked() {
	s.snapVersion++
}

func (s *Store) isInfoHashReferencedLocked(ih string, skip *Entry) bool {
	for _, other := range s.entries {
		if other == nil || other == skip {
			continue
		}
		if other.HasTorrentBlob && strings.EqualFold(strings.TrimSpace(other.Manifest.InfoHashV2), ih) {
			return true
		}
		for i := range other.Revisions {
			if other.Revisions[i].HasTorrentBlob && strings.EqualFold(strings.TrimSpace(other.Revisions[i].Manifest.InfoHashV2), ih) {
				return true
			}
		}
	}
	return false
}

func (s *Store) rebuildInfoHashIndexLocked() {
	idx := make(map[string]*Entry, len(s.entries))
	archIdx := make(map[string]*Entry)
	for _, e := range s.entries {
		if e == nil {
			continue
		}
		if e.HasTorrentBlob && e.Manifest.InfoHashV2 != "" {
			idx[strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))] = e
		} else if !e.HasTorrentBlob && (e.SeederCount != 0 || e.SyncingCount != 0) {
			// Ensure unindexed placeholder targets never report synthetic seeder counts.
			e.SeederCount = 0
			e.SyncingCount = 0
			e.Health = ClassifyHealth(0)
			if e.Manifest.InfoHashV2 != "" {
				lh := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
				if !s.isInfoHashReferencedLocked(lh, e) {
					s.hbMu.Lock()
					delete(s.heartbeats, lh)
					delete(s.sliceHeartbeats, lh)
					delete(s.syncingHeartbeats, lh)
					s.hbMu.Unlock()
				}
			}
		}
		for i := range e.Revisions {
			rev := &e.Revisions[i]
			if rev.HasTorrentBlob && rev.Manifest.InfoHashV2 != "" {
				archIdx[strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))] = e
			}
		}
	}
	s.byInfoHashV2 = idx
	s.byArchivedHashV2 = archIdx
}

func (s *Store) indexPutInfoHashLocked(oldEntry, newEntry *Entry) {
	if s.byInfoHashV2 == nil || s.byArchivedHashV2 == nil {
		s.rebuildInfoHashIndexLocked()
		return
	}
	if oldEntry != nil && oldEntry != newEntry {
		if oldEntry.HasTorrentBlob && oldEntry.Manifest.InfoHashV2 != "" {
			oldH := strings.ToLower(strings.TrimSpace(oldEntry.Manifest.InfoHashV2))
			if s.byInfoHashV2[oldH] == oldEntry {
				delete(s.byInfoHashV2, oldH)
				for _, other := range s.entries {
					if other != nil && other != oldEntry && other.HasTorrentBlob &&
						strings.EqualFold(strings.TrimSpace(other.Manifest.InfoHashV2), oldH) {
						s.byInfoHashV2[oldH] = other
						break
					}
				}
			}
		}
		for i := range oldEntry.Revisions {
			rev := &oldEntry.Revisions[i]
			if !rev.HasTorrentBlob || rev.Manifest.InfoHashV2 == "" {
				continue
			}
			archH := strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))
			if s.byArchivedHashV2[archH] == oldEntry {
				delete(s.byArchivedHashV2, archH)
				for _, other := range s.entries {
					if other == nil || other == oldEntry {
						continue
					}
					found := false
					for j := range other.Revisions {
						if other.Revisions[j].HasTorrentBlob &&
							strings.EqualFold(strings.TrimSpace(other.Revisions[j].Manifest.InfoHashV2), archH) {
							s.byArchivedHashV2[archH] = other
							found = true
							break
						}
					}
					if found {
						break
					}
				}
			}
		}
	}
	if newEntry != nil {
		if newEntry.HasTorrentBlob && newEntry.Manifest.InfoHashV2 != "" {
			s.byInfoHashV2[strings.ToLower(strings.TrimSpace(newEntry.Manifest.InfoHashV2))] = newEntry
		}
		for i := range newEntry.Revisions {
			rev := &newEntry.Revisions[i]
			if rev.HasTorrentBlob && rev.Manifest.InfoHashV2 != "" {
				s.byArchivedHashV2[strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))] = newEntry
			}
		}
	}
}

func (s *Store) indexDeleteInfoHashLocked(e *Entry) {
	if e == nil || s.byInfoHashV2 == nil {
		return
	}
	s.indexPutInfoHashLocked(e, nil)
}

func (s *Store) refreshCachedSlicesLocked(e *Entry) ([]SliceSpec, int64) {
	slices, target := s.computeEntrySlicesLocked(e)
	var valid map[string]bool
	if len(slices) > 0 {
		valid = make(map[string]bool, len(slices))
		for _, sl := range slices {
			valid[sl.SliceID] = true
		}
	}
	e.cachedSlices = slices
	e.cachedSliceTarget = target
	e.cachedSliceOverride = s.sliceTargetBytes
	e.cachedValidSliceIDs = valid
	e.cachedSlicesReady = true
	return slices, target
}

func (s *Store) computeEntrySlicesLocked(e *Entry) ([]SliceSpec, int64) {
	if len(e.Manifest.Files) == 0 {
		return nil, 0
	}
	if s.sliceTargetBytes > 0 {
		return ComputeSlicesWithTarget(e.Manifest.Files, s.sliceTargetBytes), s.sliceTargetBytes
	}
	return ComputeSlices(e.Manifest.Files)
}

// recomputeEntryHealthLocked prunes expired peers for entry e and computes truthful full + slice-level replication.
// Caller MUST hold s.mu.Lock() (acquires s.hbMu.Lock() internally in strict s.mu -> s.hbMu order).
func (s *Store) recomputeEntryHealthLocked(e *Entry, now time.Time) {
	if !e.HasTorrentBlob {
		e.SeederCount = 0
		e.SyncingCount = 0
		e.Health = ClassifyHealth(0)
		e.SliceHealth = nil
		return
	}
	h := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
	slices, sliceTarget := s.refreshCachedSlicesLocked(e)
	ts, tl := s.freshTrackerCountsLocked(e, now)
	if ts == 0 && tl == 0 && !e.TrackerScrapedAt.IsZero() && now.Sub(e.TrackerScrapedAt) > trackerScrapeTTL {
		e.TrackerSeeders = 0
		e.TrackerLeechers = 0
	}

	s.hbMu.Lock()
	seederCount, syncingCount, health, sh := s.computeHealthFromHeartbeatsHBLocked(
		h, e.Manifest.TotalSizeBytes, slices, sliceTarget, ts, tl, s.peerTTL, now,
	)
	var revCounts []int
	if len(e.Revisions) > 0 {
		cutoff := now.Add(-s.peerTTL)
		for i := range e.Revisions {
			rh := strings.ToLower(strings.TrimSpace(e.Revisions[i].Manifest.InfoHashV2))
			if rh == "" || !e.Revisions[i].HasTorrentBlob {
				continue
			}
			peers := s.heartbeats[rh]
			if len(peers) == 0 {
				if e.Revisions[i].SeederCount != 0 {
					if revCounts == nil {
						revCounts = make([]int, len(e.Revisions))
						for j := range e.Revisions {
							revCounts[j] = e.Revisions[j].SeederCount
						}
					}
					revCounts[i] = 0
				}
				continue
			}
			uniq := make(map[string]bool, len(peers))
			for pid, rec := range peers {
				if rec.LastSeen.Before(cutoff) {
					delete(peers, pid)
				} else {
					uniq[peerCountKey(pid, rec)] = true
				}
			}
			if len(peers) == 0 {
				delete(s.heartbeats, rh)
			}
			if len(uniq) != e.Revisions[i].SeederCount {
				if revCounts == nil {
					revCounts = make([]int, len(e.Revisions))
					for j := range e.Revisions {
						revCounts[j] = e.Revisions[j].SeederCount
					}
				}
				revCounts[i] = len(uniq)
			}
		}
	}
	seq := s.hbSeq
	s.hbMu.Unlock()

	e.SeederCount = seederCount
	e.SyncingCount = syncingCount
	e.Health = health
	e.SliceHealth = sh
	e.hbAppliedSeq = seq
	if revCounts != nil {
		nextRevs := append([]ArchivedRevision(nil), e.Revisions...)
		for i := range nextRevs {
			nextRevs[i].SeederCount = revCounts[i]
			nextRevs[i].hbAppliedSeq = seq
		}
		e.Revisions = nextRevs
	} else if len(e.Revisions) > 0 && seq > 0 {
		nextRevs := append([]ArchivedRevision(nil), e.Revisions...)
		for i := range nextRevs {
			if seq > nextRevs[i].hbAppliedSeq {
				nextRevs[i].hbAppliedSeq = seq
			}
		}
		e.Revisions = nextRevs
	}
}

// computeHealthFromHeartbeatsHBLocked prunes expired peers for infohash h and computes updated
// full/syncing/slice replication counts. Caller MUST hold s.hbMu.Lock() and MUST NOT rely on s.mu.
func (s *Store) computeHealthFromHeartbeatsHBLocked(
	h string,
	totalSizeBytes int64,
	slices []SliceSpec,
	sliceTarget int64,
	trackerSeeders int,
	_ int,
	peerTTL time.Duration,
	now time.Time,
) (int, int, HealthStatus, *SliceHealth) {
	cutoff := now.Add(-peerTTL)

	// 1. Prune and count verified full-archive peers (deduplicated by ephemeral /24 or /48 SourceKey).
	fullPeers := make(map[string]bool)
	if peers, ok := s.heartbeats[h]; ok {
		for pid, rec := range peers {
			if rec.LastSeen.Before(cutoff) {
				delete(peers, pid)
			} else {
				fullPeers[peerCountKey(pid, rec)] = true
			}
		}
		if len(peers) == 0 {
			delete(s.heartbeats, h)
		}
	}

	// 1b. Prune and count peers actively syncing this archive (excluding already-verified full peers).
	syncingPeers := make(map[string]bool)
	if peers, ok := s.syncingHeartbeats[h]; ok {
		for pid, rec := range peers {
			if rec.LastSeen.Before(cutoff) {
				delete(peers, pid)
				continue
			}
			ck := peerCountKey(pid, rec)
			if !fullPeers[ck] {
				syncingPeers[ck] = true
			}
		}
		if len(peers) == 0 {
			delete(s.syncingHeartbeats, h)
		}
	}
	syncingCount := len(syncingPeers)

	// 2. Prune slice peers and compute per-slice replication.
	partialPeers := make(map[string]bool)
	sliceMap := s.sliceHeartbeats[h]
	if sliceMap != nil {
		for sid, peers := range sliceMap {
			for pid, rec := range peers {
				if rec.LastSeen.Before(cutoff) {
					delete(peers, pid)
				}
			}
			if len(peers) == 0 {
				delete(sliceMap, sid)
			}
		}
		if len(sliceMap) == 0 {
			delete(s.sliceHeartbeats, h)
		}
	}

	if len(slices) == 0 {
		effSeeders := len(fullPeers)
		if trackerSeeders > effSeeders {
			effSeeders = trackerSeeders
		}
		sh := &SliceHealth{
			SliceSizeBytes:  totalSizeBytes,
			TotalSlices:     1,
			CoveredSlices:   boolToInt(effSeeders > 0),
			CoveragePct:     boolToInt(effSeeders > 0) * 100,
			CoveredBytes:    int64(boolToInt(effSeeders > 0)) * totalSizeBytes,
			FullSeeders:     len(fullPeers),
			MinSliceSeeders: len(fullPeers),
			MaxSliceSeeders: len(fullPeers),
		}
		return effSeeders, syncingCount, ClassifyHealth(effSeeders), sh
	}

	// Copy the slice layout template so shared e.cachedSlices is never mutated in place.
	shSlices := make([]SliceSpec, len(slices))
	copy(shSlices, slices)
	sh := &SliceHealth{
		SliceSizeBytes: sliceTarget,
		TotalSlices:    len(shSlices),
		FullSeeders:    len(fullPeers),
		Slices:         shSlices,
	}

	var totalBytes int64
	for i := range sh.Slices {
		totalBytes += sh.Slices[i].SizeBytes
	}
	archiveTotal := totalSizeBytes
	if totalBytes > archiveTotal {
		archiveTotal = totalBytes
	}
	hasNonDust := false
	if archiveTotal >= (1 << 30) {
		for i := range sh.Slices {
			if sh.Slices[i].SizeBytes >= (32 << 20) {
				hasNonDust = true
				break
			}
		}
	}

	minRep := -1
	maxRep := 0
	for i := range sh.Slices {
		sl := &sh.Slices[i]

		// Deduplicate peers covering this slice by Sybil-resistant subnet key (full peers + slice peers).
		seenSlice := make(map[string]bool, len(fullPeers))
		for k := range fullPeers {
			seenSlice[k] = true
		}
		if sliceMap != nil {
			for pid, rec := range sliceMap[sl.SliceID] {
				ck := peerCountKey(pid, rec)
				if !seenSlice[ck] {
					seenSlice[ck] = true
					partialPeers[ck] = true
				}
			}
		}
		count := len(seenSlice)
		sl.SeederCount = count
		if count > 0 {
			sh.CoveredSlices++
			sh.CoveredBytes += sl.SizeBytes
		}
		// Ignore dust/metadata-only slices (<32 MiB on >=1 GiB archives when at least one non-dust
		// slice exists) so a 370 B README slice never forces a seeded archive to SeederCount = 0.
		isDust := hasNonDust && sl.SizeBytes < (32<<20)
		if !isDust && (minRep < 0 || count < minRep) {
			minRep = count
		}
		if count > maxRep {
			maxRep = count
		}
	}
	if minRep < 0 {
		minRep = 0
	}
	sh.PartialSeeders = len(partialPeers)
	sh.MinSliceSeeders = minRep
	sh.MaxSliceSeeders = maxRep
	if totalBytes > 0 {
		sh.CoveragePct = int((sh.CoveredBytes * 100) / totalBytes)
		if sh.CoveredSlices == sh.TotalSlices {
			sh.CoveragePct = 100
		}
	} else if sh.CoveredSlices == sh.TotalSlices && sh.TotalSlices > 0 {
		sh.CoveragePct = 100
	}

	// Effective archive replication equals max(heartbeat bottleneck replication, live BitTorrent tracker
	// full-seeder count). A BitTorrent tracker "seeder" holds 100% of pieces, so 2-minute heartbeats
	// from openface-seeder nodes never wipe out qBittorrent/Transmission/aria2c/CLI P2P seeders.
	effSeeders := sh.MinSliceSeeders
	if trackerSeeders > effSeeders {
		effSeeders = trackerSeeders
	}
	return effSeeders, syncingCount, ClassifyHealth(effSeeders), sh
}

const trackerScrapeTTL = 45 * time.Minute

func (s *Store) freshTrackerCountsLocked(e *Entry, now time.Time) (int, int) {
	if !e.HasTorrentBlob {
		return 0, 0
	}
	if !e.TrackerScrapedAt.IsZero() && now.Sub(e.TrackerScrapedAt) > trackerScrapeTTL {
		return 0, 0
	}
	ts := e.TrackerSeeders
	if ts < 0 {
		ts = 0
	}
	tl := e.TrackerLeechers
	if tl < 0 {
		tl = 0
	}
	return ts, tl
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func hasUnsafeRevisionRune(s string) bool {
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// SubmitArchiveJob enqueues a user-submitted Hugging Face repo for distributed streaming indexing.
func (s *Store) SubmitArchiveJob(repoType, repoID, revision, submittedBy string) (*ArchiveJob, error) {
	return s.SubmitArchiveJobFromSource(repoType, repoID, revision, submittedBy, "")
}

// SubmitArchiveJobFromSource enforces per-subnet active job quotas (max 5 active jobs per /24 or /48),
// deduplicates active jobs, and rejects repositories already verified at the same revision.
func (s *Store) SubmitArchiveJobFromSource(repoType, repoID, revision, submittedBy, sourceIP string) (*ArchiveJob, error) {
	cleanID, ok := normalizeAndValidateRepoID(repoID)
	if !ok {
		return nil, errors.New("catalog: repo_id must be a valid name or org/name identifier")
	}
	repoID = cleanID
	if err := TyposquatError(repoID); err != nil {
		return nil, err
	}
	if repoType != "dataset" {
		repoType = "model"
	}
	revision = strings.TrimSpace(revision)
	if revision == "" {
		revision = "main"
	}
	if len(revision) > 128 || revision == "." || strings.Contains(revision, "..") || strings.ContainsAny(revision, "/\\?#@\x00") || hasUnsafeRevisionRune(revision) {
		return nil, errors.New("catalog: invalid revision identifier")
	}
	submittedBy = strings.TrimSpace(submittedBy)
	if len(submittedBy) > 64 {
		submittedBy = submittedBy[:64]
	}
	sourceKey := hashSourceSubnet(s.sourceSalt, sourceIP)

	s.mu.Lock()

	// Reject redundant submissions for repositories already verified at the exact same revision.
	if existingEntry, ok := s.entries[entryKey(repoType, repoID)]; ok && existingEntry.HasTorrentBlob {
		if revision == "main" || strings.EqualFold(existingEntry.Manifest.Revision, revision) {
			s.mu.Unlock()
			return nil, fmt.Errorf("catalog: %s is already cryptographically indexed and verified (rev=%s)",
				repoID, existingEntry.Manifest.Revision)
		}
	}

	activeQueued := 0
	sourceQueued := 0
	nowCheck := time.Now().UTC()
	// Deduplicate active queued/indexing submissions for the exact same repo@revision,
	// and enforce a 24h cooldown on recent terminal failures (401/403/404/oversized).
	for _, existing := range s.jobs {
		if existing.Status == "queued" || existing.Status == "indexing" {
			activeQueued++
			if sourceKey != "" && existing.SourceKey == sourceKey {
				sourceQueued++
			}
			if strings.EqualFold(existing.RepoType, repoType) &&
				strings.EqualFold(existing.RepoID, repoID) &&
				strings.EqualFold(existing.Revision, revision) {
				cp := *existing
				s.mu.Unlock()
				return &cp, nil
			}
			continue
		}
		if existing.Status == "failed" &&
			strings.EqualFold(existing.RepoType, repoType) &&
			strings.EqualFold(existing.RepoID, repoID) &&
			strings.EqualFold(existing.Revision, revision) &&
			!existing.UpdatedAt.IsZero() && nowCheck.Sub(existing.UpdatedAt) < failedJobCooldown &&
			isTerminalArchiveJobError(existing.Error) {
			errMsg := existing.Error
			s.mu.Unlock()
			return nil, fmt.Errorf("catalog: %s@%s recently failed permanently (%s); retry cooldown active for 24h",
				repoID, revision, errMsg)
		}
	}
	if sourceKey != "" && sourceQueued >= 5 {
		s.mu.Unlock()
		return nil, errors.New("catalog: too many active archive jobs from your network (max 5 concurrent); wait for queued jobs to finish")
	}
	if activeQueued >= 200 {
		s.mu.Unlock()
		return nil, errors.New("catalog: archive queue is temporarily full (200 active jobs); please retry later")
	}

	// Prune oldest completed/failed jobs if total job history exceeds 500 entries.
	if len(s.jobs) >= 500 {
		var done []*ArchiveJob
		for _, j := range s.jobs {
			if j.Status == "completed" || j.Status == "failed" {
				done = append(done, j)
			}
		}
		sort.Slice(done, func(i, j int) bool { return done[i].UpdatedAt.Before(done[j].UpdatedAt) })
		for i := 0; i < len(done) && len(s.jobs) >= 450; i++ {
			delete(s.jobs, done[i].ID)
		}
	}

	now := time.Now().UTC().Truncate(time.Second)
	var rndSuffix [4]byte
	_, _ = rand.Read(rndSuffix[:])
	idSum := sha256.Sum256([]byte(fmt.Sprintf("%s:%s@%s:%d:%x", repoType, repoID, revision, time.Now().UTC().UnixNano(), rndSuffix)))
	job := &ArchiveJob{
		ID:          hex.EncodeToString(idSum[:8]) + hex.EncodeToString(rndSuffix[:]),
		RepoID:      repoID,
		RepoType:    repoType,
		Revision:    revision,
		SubmittedBy: submittedBy,
		SourceKey:   sourceKey,
		Status:      "queued",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	s.jobs[job.ID] = job
	cp := *job
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		return nil, err
	}
	return &cp, nil
}

const failedJobCooldown = 24 * time.Hour

func isTerminalArchiveJobError(errMsg string) bool {
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if lower == "" {
		return false
	}
	if strings.Contains(lower, "exceeds max limit") {
		return true
	}
	return containsHTTPCode(lower, "401") || containsHTTPCode(lower, "403") || containsHTTPCode(lower, "404")
}

func containsHTTPCode(s, code string) bool {
	isHexOrDigit := func(b byte) bool {
		return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')
	}
	for i := 0; i <= len(s)-len(code); i++ {
		if s[i:i+len(code)] != code {
			continue
		}
		beforeOK := i == 0 || !isHexOrDigit(s[i-1])
		afterIdx := i + len(code)
		afterOK := afterIdx == len(s) || !isHexOrDigit(s[afterIdx])
		if beforeOK && afterOK {
			return true
		}
	}
	return false
}

func isSafeRepoPart(s string) bool {
	if s == "" || len(s) > 120 || s == "." || s == ".." || strings.Contains(s, "..") {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}

// ListArchiveJobs returns recent archive submissions ordered newest-first.
func (s *Store) ListArchiveJobs(limit int) []*ArchiveJob {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*ArchiveJob, 0, len(s.jobs))
	for _, j := range s.jobs {
		cp := *j
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Stats calculates aggregate OpenFace archival and Swarm Health metrics.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var st Stats
	tier0Total := 0
	tier0Safe := 0
	uniquePeers := make(map[string]bool)
	syncingPeers := make(map[string]bool)
	witnessKeys := make(map[[32]byte]bool)
	now := time.Now().UTC()
	cutoff := now.Add(-s.peerTTL)

	for _, e := range s.entries {
		st.TotalRepos++
		if e.HasTorrentBlob {
			st.VerifiedRepos++
			st.VerifiedBytes += e.Manifest.TotalSizeBytes
			if IsRescuedUpstream(e.UpstreamStatus) {
				st.RescuedCount++
			}
			for _, att := range e.Manifest.Attestations {
				if pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex); ok {
					witnessKeys[pk] = true
				}
			}
			ts, tl := s.freshTrackerCountsLocked(e, now)
			effSeeders := ts
			if e.SliceHealth != nil {
				if e.SliceHealth.MinSliceSeeders > effSeeders {
					effSeeders = e.SliceHealth.MinSliceSeeders
				}
			} else if e.SeederCount > effSeeders && (e.TrackerSeeders == 0 || ts == e.TrackerSeeders) {
				// Mirror/snapshot fallback when SliceHealth is absent and SeederCount came from heartbeats
				// (or when tracker scrape has not expired).
				effSeeders = e.SeederCount
			}
			if effSeeders > st.MaxSwarmSeeders {
				st.MaxSwarmSeeders = effSeeders
			}
			st.ActiveSwarmSeeders += effSeeders
			st.ActiveSwarmLeechers += tl
			if effSeeders == 0 && e.SliceHealth != nil && (e.SliceHealth.CoveredSlices > 0 || e.SliceHealth.PartialSeeders > 0) {
				st.PartialSliceRepos++
			}
		} else {
			st.PendingTargets++
		}
		if e.Manifest.RepoType == "dataset" {
			st.TotalDatasets++
		} else {
			st.TotalModels++
		}
		st.TotalBytes += e.Manifest.TotalSizeBytes
		switch e.Health {
		case HealthEndangered:
			st.EndangeredCount++
		case HealthVulnerable:
			st.VulnerableCount++
		case HealthImmortal:
			st.ImmortalCount++
		}
		if e.Manifest.Tier == 0 {
			tier0Total++
			if e.HasTorrentBlob {
				tier0Safe++
			}
		}
	}

	s.hbMu.Lock()
	for _, peers := range s.heartbeats {
		for pid, rec := range peers {
			if rec.LastSeen.After(cutoff) {
				uniquePeers[peerCountKey(pid, rec)] = true
			}
		}
	}
	for _, sliceMap := range s.sliceHeartbeats {
		for _, peers := range sliceMap {
			for pid, rec := range peers {
				if rec.LastSeen.After(cutoff) {
					uniquePeers[peerCountKey(pid, rec)] = true
				}
			}
		}
	}
	for _, peers := range s.syncingHeartbeats {
		for pid, rec := range peers {
			if rec.LastSeen.After(cutoff) {
				k := peerCountKey(pid, rec)
				uniquePeers[k] = true
				syncingPeers[k] = true
			}
		}
	}
	s.hbMu.Unlock()
	st.ActiveSeedNodes = len(uniquePeers)
	st.ActiveSyncingNodes = len(syncingPeers)
	if !s.upstreamStatsSyncedAt.IsZero() && now.Sub(s.upstreamStatsSyncedAt) <= s.peerTTL {
		if s.upstreamActiveSeedNodes > st.ActiveSeedNodes {
			st.ActiveSeedNodes = s.upstreamActiveSeedNodes
		}
		if s.upstreamActiveSyncingNodes > st.ActiveSyncingNodes {
			st.ActiveSyncingNodes = s.upstreamActiveSyncingNodes
		}
	}
	st.VerifiedWitnessCount = len(witnessKeys)

	for _, j := range s.jobs {
		if j.Status == "queued" || j.Status == "indexing" {
			st.QueuedJobs++
		}
	}
	if tier0Total > 0 {
		st.Tier0CoveragePct = (tier0Safe * 100) / tier0Total
	}
	return st
}

// ExportSnapshotJSONL renders the entire OpenFace catalog as deterministic newline-delimited JSON
// so any mirror can sync or seed the full metadata index via BitTorrent/Git/IPFS.
func (s *Store) ExportSnapshotJSONL() ([]byte, error) {
	data, _, err := s.ExportSnapshotJSONLWithETag()
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// ExportSnapshotJSONLWithETag returns a cached immutable JSONL catalog snapshot and its weak ETag.
// Content mutations (s.snapVersion) invalidate and rebuild immediately; heartbeat-only telemetry
// updates (s.hbSnapVersion) are coalesced behind snapHeartbeatCooldown (default 30s) so
// unauthenticated heartbeat floods can never bust the snapshot cache (M-10).
func (s *Store) ExportSnapshotJSONLWithETag() ([]byte, string, error) {
	raw, _, etag, err := s.ExportSnapshotJSONLEncoded(false)
	return raw, etag, err
}

// ExportSnapshotJSONLEncoded returns cached immutable JSONL bytes, pre-gzipped bytes, and ETag
// for either the full catalog snapshot (slim=false) or fast metadata-only snapshot (slim=true,
// stripping Manifest.Files and SliceHealth.Slices). Concurrent misses coalesce via singleflight
// and perform JSON serialization + gzip compression completely off s.mu.
func (s *Store) ExportSnapshotJSONLEncoded(slim bool) ([]byte, []byte, string, error) {
	slotIdx := 0
	if slim {
		slotIdx = 1
	}

	s.mu.RLock()
	curContentVer := s.snapVersion
	cooldown := s.snapHeartbeatCooldown
	s.mu.RUnlock()
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	curHBVer := s.hbSnapVersion.Load()

	s.snapMu.RLock()
	slot := &s.snapSlots[slotIdx]
	if slot.cached && slot.ver == curContentVer &&
		(slot.hbVer == curHBVer || time.Since(slot.builtAt) < cooldown) {
		raw, gz, etag := slot.raw, slot.gz, slot.etag
		s.snapMu.RUnlock()
		return raw, gz, etag, nil
	}
	s.snapMu.RUnlock()

	s.snapMu.Lock()
	slot = &s.snapSlots[slotIdx]
	if slot.cached && slot.ver == curContentVer &&
		(slot.hbVer == curHBVer || time.Since(slot.builtAt) < cooldown) {
		raw, gz, etag := slot.raw, slot.gz, slot.etag
		s.snapMu.Unlock()
		return raw, gz, etag, nil
	}
	if call := s.snapInflight[slotIdx]; call != nil {
		s.snapMu.Unlock()
		<-call.done
		return call.raw, call.gz, call.etag, call.err
	}
	call := &snapBuildCall{done: make(chan struct{})}
	s.snapInflight[slotIdx] = call
	s.snapMu.Unlock()

	var (
		raw       []byte
		gz        []byte
		etag      string
		buildErr  error
		completed bool
	)
	defer func() {
		builtAt := time.Now()
		s.snapMu.Lock()
		if s.snapInflight[slotIdx] == call {
			s.snapInflight[slotIdx] = nil
		}
		if !completed && buildErr == nil {
			buildErr = errors.New("catalog: snapshot build aborted")
		}
		if completed && buildErr == nil {
			slot := &s.snapSlots[slotIdx]
			if !slot.cached || curContentVer > slot.ver ||
				(curContentVer == slot.ver && curHBVer >= slot.hbVer) {
				slot.cached = true
				slot.ver = curContentVer
				slot.hbVer = curHBVer
				slot.builtAt = builtAt
				slot.raw = raw
				slot.gz = gz
				slot.etag = etag
				slot.buildCount++
				if slotIdx == 0 {
					s.snapCached = true
					s.snapCachedVer = curContentVer
					s.snapCachedHBVer = curHBVer
					s.snapBuiltAt = builtAt
					s.snapBytes = raw
					s.snapETag = etag
					s.snapBuildCount = slot.buildCount
				}
			}
		}
		call.raw = raw
		call.gz = gz
		call.etag = etag
		call.err = buildErr
		close(call.done)
		s.snapMu.Unlock()
	}()

	// Brief read-locked clone only; JSONL marshaling + gzip compression run completely off-lock.
	var clones []*Entry
	func() {
		s.mu.RLock()
		defer s.mu.RUnlock()
		curContentVer = s.snapVersion
		curHBVer = s.hbSnapVersion.Load()
		keys := make([]string, 0, len(s.entries))
		for k := range s.entries {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		clones = make([]*Entry, 0, len(keys))
		for _, k := range keys {
			clones = append(clones, cloneEntryForSearch(s.entries[k], slim, !slim))
		}
	}()

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, cp := range clones {
		if err := enc.Encode(cp); err != nil {
			buildErr = err
			break
		}
	}
	if buildErr == nil {
		raw = buf.Bytes()
		sum := sha256.Sum256(raw)
		if slim {
			etag = `W/"` + hex.EncodeToString(sum[:16]) + `-slim"`
		} else {
			etag = `W/"` + hex.EncodeToString(sum[:16]) + `"`
		}
		var gzBuf bytes.Buffer
		gzw, gerr := gzip.NewWriterLevel(&gzBuf, gzip.DefaultCompression)
		if gerr != nil {
			buildErr = gerr
		} else {
			if _, werr := gzw.Write(raw); werr != nil {
				_ = gzw.Close()
				buildErr = werr
			} else if cerr := gzw.Close(); cerr != nil {
				buildErr = cerr
			} else {
				gz = gzBuf.Bytes()
			}
		}
	}
	completed = true
	return raw, gz, etag, buildErr
}

// SnapshotBuildCount reports the cumulative number of snapshot cache builds for full or slim mode.
func (s *Store) SnapshotBuildCount(slim bool) uint64 {
	slotIdx := 0
	if slim {
		slotIdx = 1
	}
	s.snapMu.RLock()
	n := s.snapSlots[slotIdx].buildCount
	s.snapMu.RUnlock()
	return n
}

// ImportSnapshotJSONL merges a catalog JSONL snapshot from an upstream OpenFace mirror,
// enabling hot-standby mirror replication and anti-shutdown resilience.
func (s *Store) ImportSnapshotJSONL(jsonlData []byte) (int, error) {
	return s.ImportSnapshotJSONLVerified(jsonlData, nil, false, false)
}

const (
	maxSnapshotJSONLLineBytes = 32 << 20 // 32 MiB per JSONL line (matches snapshotcache cap)
	maxSnapshotJSONLEntries   = 100_000  // hard cap on non-empty entries per snapshot
)

// readBoundedJSONLLine streams a single '\n'-delimited line from br with a hard memory cap
// of maxBytes. Blank/whitespace-only lines allocate nothing; oversized lines are drained to
// '\n' or EOF and reported with oversized=true.
func readBoundedJSONLLine(br *bufio.Reader, maxBytes int) (line []byte, oversized bool, err error) {
	frag, rerr := br.ReadSlice('\n')
	if rerr == nil || rerr == io.EOF {
		trimmed := bytes.TrimSpace(frag)
		if len(trimmed) == 0 {
			return nil, false, rerr
		}
		if len(trimmed) > maxBytes {
			return nil, true, rerr
		}
		cp := make([]byte, len(trimmed))
		copy(cp, trimmed)
		return cp, false, rerr
	}
	if rerr != bufio.ErrBufferFull {
		return nil, false, rerr
	}
	var buf []byte
	buf = append(buf, frag...)
	for rerr == bufio.ErrBufferFull {
		frag, rerr = br.ReadSlice('\n')
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else {
				buf = append(buf, frag...)
			}
		}
	}
	if rerr != nil && rerr != io.EOF {
		return nil, oversized, rerr
	}
	if oversized {
		return nil, true, rerr
	}
	trimmed := bytes.TrimSpace(buf)
	if len(trimmed) == 0 {
		return nil, false, rerr
	}
	return trimmed, false, rerr
}

// mergeVerifiedAttestations stacks unique verified Ed25519 attestations from existingAtts
// and m.Attestations against m.CanonicalDigest(). Existing verified attestations are preserved
// first so re-publishes and mirror syncs can never downgrade v2 signatures to legacy v1,
// overwrite stored witness_id/signed_at metadata, or strip co-signers. Only an in-place
// upgrade from legacy v1 to a cryptographically bound v2 signature is permitted for an existing key.
func mergeVerifiedAttestations(existingAtts []manifest.Attestation, m *manifest.Manifest) {
	if len(existingAtts) == 0 {
		return
	}
	digest, derr := m.CanonicalDigest()
	if derr != nil {
		return
	}
	mergeVerifiedAttestationsWithDigest(existingAtts, m, digest)
}

func mergeVerifiedAttestationsWithDigest(existingAtts []manifest.Attestation, m *manifest.Manifest, digest [32]byte) {
	if len(existingAtts) == 0 {
		return
	}
	merged := make([]manifest.Attestation, 0, len(existingAtts)+len(m.Attestations))
	idxByKey := make(map[[32]byte]int, len(existingAtts)+len(m.Attestations))
	for _, oldAtt := range existingAtts {
		if len(merged) >= manifest.MaxAttestations {
			break
		}
		pk, ok := manifest.ParseCanonicalEd25519PublicKey(oldAtt.PublicKeyHex)
		if !ok {
			continue
		}
		if _, dup := idxByKey[pk]; dup {
			continue
		}
		if manifest.VerifyAttestationWithDigest(oldAtt, digest) {
			oldAtt.PublicKeyHex = hex.EncodeToString(pk[:])
			idxByKey[pk] = len(merged)
			merged = append(merged, oldAtt)
		}
	}
	for _, newAtt := range m.Attestations {
		pk, ok := manifest.ParseCanonicalEd25519PublicKey(newAtt.PublicKeyHex)
		if !ok || !manifest.VerifyAttestationWithDigest(newAtt, digest) {
			continue
		}
		newAtt.PublicKeyHex = hex.EncodeToString(pk[:])
		if prevIdx, existsKey := idxByKey[pk]; existsKey {
			// Permit upgrading an unsigned-label v1 record to a signed v2 record only.
			if strings.TrimSpace(merged[prevIdx].SignatureV2Hex) == "" && strings.TrimSpace(newAtt.SignatureV2Hex) != "" {
				merged[prevIdx] = newAtt
			}
			continue
		}
		if len(merged) >= manifest.MaxAttestations {
			break
		}
		idxByKey[pk] = len(merged)
		merged = append(merged, newAtt)
	}
	m.Attestations = merged
}

func attestationsEqual(a, b []manifest.Attestation) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].WitnessID != b[i].WitnessID ||
			a[i].PublicKeyHex != b[i].PublicKeyHex ||
			a[i].SignatureHex != b[i].SignatureHex ||
			a[i].SignatureV2Hex != b[i].SignatureV2Hex ||
			!a[i].SignedAt.Equal(b[i].SignedAt) {
			return false
		}
	}
	return true
}

// ImportSnapshotJSONLVerified merges an upstream JSONL snapshot while optionally enforcing
// Ed25519 trusted-witness verification (preventing mirror poisoning) and reconciling upstream
// removals/takedowns (cleaning up delisted entries, .torrent blobs, and heartbeats).
// All JSONL streaming, unmarshaling, manifest validation, Ed25519 witness verification, and
// BEP-44 DHT record checks run completely off-lock so read traffic never stalls during sync.
func (s *Store) ImportSnapshotJSONLVerified(jsonlData []byte, trustedWitnesses map[string]bool, enforceWitness bool, reconcileRemovals bool) (int, error) {
	type preparedEntry struct {
		key   string
		entry Entry
	}

	br := bufio.NewReaderSize(bytes.NewReader(jsonlData), 64*1024)
	seenKeys := make(map[string]bool)
	var prepared []preparedEntry
	nonEmptyCount := 0
	truncated := false

	var (
		dhtTrusted    map[string]bool
		parsedTrusted map[[32]byte]string
	)
	if enforceWitness {
		dhtTrusted = trustedWitnesses
		parsedTrusted = manifest.PreparseTrustedKeys(trustedWitnesses)
	}

	for {
		line, oversized, rerr := readBoundedJSONLLine(br, maxSnapshotJSONLLineBytes)
		if oversized {
			truncated = true
			nonEmptyCount++
			if nonEmptyCount > maxSnapshotJSONLEntries {
				break
			}
			if rerr != nil {
				break
			}
			continue
		}
		if len(line) > 0 {
			nonEmptyCount++
			if nonEmptyCount > maxSnapshotJSONLEntries {
				truncated = true
				break
			}
			var incoming Entry
			if err := json.Unmarshal(line, &incoming); err == nil {
				listedRepo := strings.TrimSpace(incoming.Manifest.RepoID)
				if listedRepo != "" {
					// Upstream still lists this key even if InfoHashV2 is cleared or the line fails validation/witness
					// checks below, so one bad or tampered line never counts as an upstream removal of a verified entry.
					listedType := strings.ToLower(strings.TrimSpace(incoming.Manifest.RepoType))
					if listedType == "" {
						listedType = "model"
					}
					listedSubset := strings.TrimSpace(incoming.Manifest.Subset)
					seenKeys[entrySubsetKey(listedType, listedRepo, listedSubset)] = true
					if cleanSub := torrentpack.SanitizeSubsetLabel(listedSubset); cleanSub != "" && cleanSub != listedSubset {
						seenKeys[entrySubsetKey(listedType, listedRepo, cleanSub)] = true
					}
					if incoming.Manifest.InfoHashV2 != "" {
						if incoming.Manifest.RepoType == "" {
							incoming.Manifest.RepoType = "model"
						}
						if incoming.Manifest.SchemaVersion == "" {
							incoming.Manifest.SchemaVersion = manifest.SchemaVersion
						}
						rejectInvalid := enforceWitness && incoming.HasTorrentBlob
						diskPureV1 := false
						if incoming.HasTorrentBlob {
							if ih := strings.ToLower(strings.TrimSpace(incoming.Manifest.InfoHashV2)); isHex64Lower(ih) {
								if rawDisk, rerr := os.ReadFile(s.torrentPath(ih)); rerr == nil && torrentpack.IsPureV1Torrent(rawDisk) {
									diskPureV1 = true
								}
							}
						}
						allowPureV1 := diskPureV1 || (IsBitTorrentNativeManifest(incoming.Manifest) && strings.TrimSpace(incoming.Manifest.InfoHashV1) != "")
						digest, hasDigest, trustedOK, verr := validateAndSanitizeManifestCoreWithPureV1(&incoming.Manifest, incoming.HasTorrentBlob, rejectInvalid, parsedTrusted, allowPureV1)
						valid := verr == nil && (!rejectInvalid || trustedOK)
						if valid {
							k := entrySubsetKey(incoming.Manifest.RepoType, incoming.Manifest.RepoID, incoming.Manifest.Subset)
							seenKeys[k] = true
							if incoming.SeederCount < 0 {
								incoming.SeederCount = 0
							}
							if incoming.SyncingCount < 0 {
								incoming.SyncingCount = 0
							}
							if incoming.TrackerSeeders < 0 {
								incoming.TrackerSeeders = 0
							}
							if incoming.TrackerLeechers < 0 {
								incoming.TrackerLeechers = 0
							}
							incoming.Health = ClassifyHealth(incoming.SeederCount)
							// validateAndSanitizeManifestWithDigest already stripped invalid/duplicate attestations.
							incoming.VerifiedWitness = len(incoming.Manifest.Attestations)
							if incoming.HasTorrentBlob && !hasDigest {
								if d, derr := incoming.Manifest.CanonicalDigest(); derr == nil {
									digest = d
									hasDigest = true
								}
							}
							if hasDigest {
								incoming.cachedDigest = digest
								incoming.cachedDigestReady = true
							}
							incoming.Subsets = nil
							incoming.SubsetCount = 0
							incoming.Variants = nil
							if incoming.HasTorrentBlob {
								incoming.UpstreamStatus = sanitizeUpstreamStatus(incoming.UpstreamStatus)
								incoming.UpstreamPendingKind = sanitizeUpstreamStatus(incoming.UpstreamPendingKind)
								sha := strings.ToLower(strings.TrimSpace(incoming.UpstreamCommitSHA))
								if isHex40Lower(sha) {
									incoming.UpstreamCommitSHA = sha
									incoming.UpstreamAhead = incoming.Manifest.Revision != "" && !strings.EqualFold(sha, incoming.Manifest.Revision)
								} else {
									incoming.UpstreamCommitSHA = ""
									incoming.UpstreamAhead = false
								}
								if incoming.Drift != nil {
									if cleanDrift, ok := sanitizeDriftSummary(*incoming.Drift); ok {
										incoming.Drift = &cleanDrift
									} else {
										incoming.Drift = nil
									}
								}
								if IsBitTorrentNativeManifest(incoming.Manifest) || diskPureV1 || incoming.UpstreamStatus == UpstreamBitTorrentNative {
									incoming.UpstreamStatus = UpstreamBitTorrentNative
									incoming.UpstreamAhead = false
									incoming.UpstreamCommitSHA = ""
									incoming.UpstreamLatestRev = ""
									incoming.UpstreamFailStreak = 0
									incoming.UpstreamFirstFailAt = time.Time{}
									incoming.UpstreamPendingKind = ""
									incoming.Drift = nil
								}
								if len(incoming.Revisions) > 0 {
									maxInspect := MaxArchivedRevisions * 2
									inspectLen := len(incoming.Revisions)
									if inspectLen > maxInspect {
										inspectLen = maxInspect
									}
									validRevs := make([]ArchivedRevision, 0, min(inspectLen, MaxArchivedRevisions))
									seenRevHash := map[string]bool{
										strings.ToLower(strings.TrimSpace(incoming.Manifest.InfoHashV2)): true,
									}
									totalRevFiles := 0
									for i := 0; i < inspectLen && len(validRevs) < MaxArchivedRevisions; i++ {
										rev := incoming.Revisions[i]
										if !rev.HasTorrentBlob || strings.TrimSpace(rev.Manifest.InfoHashV2) == "" {
											continue
										}
										if rev.Manifest.RepoType == "" {
											rev.Manifest.RepoType = "model"
										}
										if rev.Manifest.SchemaVersion == "" {
											rev.Manifest.SchemaVersion = manifest.SchemaVersion
										}
										if !strings.EqualFold(rev.Manifest.RepoType, incoming.Manifest.RepoType) ||
											!strings.EqualFold(strings.Trim(strings.TrimSpace(rev.Manifest.RepoID), "/"), incoming.Manifest.RepoID) ||
											!strings.EqualFold(torrentpack.SanitizeSubsetLabel(rev.Manifest.Subset), incoming.Manifest.Subset) {
											continue
										}
										rh := strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))
										if seenRevHash[rh] {
											continue
										}
										if totalRevFiles+len(rev.Manifest.Files) > MaxArchivedRevisionTotalFiles {
											continue
										}
										// Single-pass structural validation + CanonicalDigest + Ed25519 verification
										// using pre-parsed trusted witness keys.
										_, _, revTrustedOK, rerr := validateAndSanitizeManifestCore(&rev.Manifest, true, enforceWitness, parsedTrusted)
										if rerr != nil {
											continue
										}
										if enforceWitness && !revTrustedOK {
											continue
										}
										rh = strings.ToLower(strings.TrimSpace(rev.Manifest.InfoHashV2))
										if seenRevHash[rh] {
											continue
										}
										seenRevHash[rh] = true
										totalRevFiles += len(rev.Manifest.Files)
										if rev.SeederCount < 0 {
											rev.SeederCount = 0
										}
										rev.VerifiedWitness = len(rev.Manifest.Attestations)
										rev.DriftClass = sanitizeDriftClass(rev.DriftClass)
										if rev.Diff != nil {
											diffCopy := cloneRevisionDiff(rev.Diff)
											diffCopy.SampleChanged = sanitizeDriftStringSlice(diffCopy.SampleChanged, 10, 256)
											diffCopy.Summary = sanitizeDriftString(diffCopy.Summary, 300)
											rev.Diff = diffCopy
										}
										validRevs = append(validRevs, rev)
									}
									incoming.Revisions = validRevs
								}
								if len(incoming.Revisions) > 0 {
									incoming.RevisionCount = 1 + len(incoming.Revisions)
								} else {
									incoming.Revisions = nil
									incoming.RevisionCount = 0
								}
							} else {
								if IsBitTorrentNativeManifest(incoming.Manifest) {
									incoming.UpstreamStatus = UpstreamBitTorrentNative
								} else {
									incoming.UpstreamStatus = ""
								}
								incoming.UpstreamCheckedAt = time.Time{}
								incoming.UpstreamLatestRev = ""
								incoming.UpstreamCommitSHA = ""
								incoming.UpstreamAhead = false
								incoming.UpstreamFailStreak = 0
								incoming.UpstreamFirstFailAt = time.Time{}
								incoming.UpstreamPendingKind = ""
								incoming.Revisions = nil
								incoming.RevisionCount = 0
								incoming.Drift = nil
							}
							if incoming.DHTRecord != nil {
								payload, _, derr := incoming.DHTRecord.VerifyForRepo(
									incoming.Manifest.RepoType, incoming.Manifest.RepoID, incoming.Manifest.Subset,
									dhtTrusted,
								)
								if derr != nil || !strings.EqualFold(payload.InfoHashV2, incoming.Manifest.InfoHashV2) {
									incoming.DHTRecord = nil
								}
							}
							prepared = append(prepared, preparedEntry{key: k, entry: incoming})
						}
					}
				}
			} else {
				truncated = true
			}
		}
		if rerr != nil {
			if rerr != io.EOF {
				truncated = true
			}
			break
		}
	}

	s.mu.Lock()

	imported := 0
	now := time.Now().UTC()

	for _, item := range prepared {
		k := item.key
		incoming := item.entry

		var replacedOldHashes []string
		if existing, ok := s.entries[k]; ok {
			// Never let an unverified placeholder overwrite a locally verified entry.
			if existing.HasTorrentBlob && !incoming.HasTorrentBlob {
				continue
			}
			sameHash := strings.EqualFold(strings.TrimSpace(existing.Manifest.InfoHashV2), strings.TrimSpace(incoming.Manifest.InfoHashV2))
			if existing.HasTorrentBlob && sameHash {
				// Enforce InfoHashV1 consistency on same-hash mirror sync (prevent stripping or injection).
				existingV1 := strings.ToLower(strings.TrimSpace(existing.Manifest.InfoHashV1))
				incomingV1 := strings.ToLower(strings.TrimSpace(incoming.Manifest.InfoHashV1))
				if existingV1 != incomingV1 {
					continue
				}
				// Preserve existing verified v2 attestations and co-signers (v2-upgrade-only merge).
				if len(existing.Manifest.Attestations) > 0 {
					if !existing.cachedDigestReady {
						if d, derr := existing.Manifest.CanonicalDigest(); derr == nil {
							existing.cachedDigest = d
							existing.cachedDigestReady = true
						}
					}
					sameDigest := incoming.cachedDigestReady && existing.cachedDigestReady && existing.cachedDigest == incoming.cachedDigest
					if sameDigest && attestationsEqual(existing.Manifest.Attestations, incoming.Manifest.Attestations) {
						// Fast path: identical canonical digest & already-verified attestations; zero Ed25519 work under lock.
						incoming.VerifiedWitness = len(incoming.Manifest.Attestations)
					} else {
						if incoming.cachedDigestReady {
							mergeVerifiedAttestationsWithDigest(existing.Manifest.Attestations, &incoming.Manifest, incoming.cachedDigest)
						} else {
							mergeVerifiedAttestations(existing.Manifest.Attestations, &incoming.Manifest)
						}
						incoming.VerifiedWitness = len(incoming.Manifest.Attestations)
					}
				}
				if existing.VerifiedWitness > 0 && incoming.VerifiedWitness == 0 {
					continue
				}
				// Never regress an existing verified DHTRecord to an older sequence number on same-hash mirror sync.
				if existing.DHTRecord != nil && (incoming.DHTRecord == nil || existing.DHTRecord.Seq > incoming.DHTRecord.Seq) {
					cpDHT := *existing.DHTRecord
					incoming.DHTRecord = &cpDHT
				}
				if len(existing.Revisions) > 0 {
					replacedOldHashes = diffEntryInfoHashesV2(existing, &incoming)
				}
			} else if existing.HasTorrentBlob && !sameHash {
				replacedOldHashes = diffEntryInfoHashesV2(existing, &incoming)
			}
		}

		cp := incoming
		cp.refreshCachedMeta()
		if cp.HasTorrentBlob {
			if cp.SliceHealth == nil {
				s.recomputeEntryHealthLocked(&cp, now)
			} else {
				s.refreshCachedSlicesLocked(&cp)
			}
		}
		prevEntry := s.entries[k]
		s.entries[k] = &cp
		s.indexPutRepoKeyLocked(prevEntry, &cp)
		s.indexPutFamilyLocked(prevEntry, &cp)
		for _, oldH := range replacedOldHashes {
			s.gcUnreferencedInfoHashLocked(oldH)
		}
		imported++
	}

	removed := 0
	if reconcileRemovals && !truncated && imported > 0 {
		var toRemove []string
		for k := range s.entries {
			if !seenKeys[k] {
				toRemove = append(toRemove, k)
			}
		}
		// A truncated, seized, or compromised upstream must not empty mirrors in a single sync.
		// Ordinary takedowns arrive a few at a time; a mass drop is held for operator review.
		if len(toRemove) > maxReconcileRemovals(len(s.entries)) {
			log.Printf("[catalog] SECURITY: upstream snapshot would remove %d of %d entries; holding removals (limit %d per sync)",
				len(toRemove), len(s.entries), maxReconcileRemovals(len(s.entries)))
			toRemove = nil
		}
		for _, k := range toRemove {
			e := s.entries[k]
			hashesToGC := entryInfoHashesV2(e)
			delete(s.entries, k)
			s.indexDeleteRepoKeyLocked(e)
			s.indexDeleteFamilyLocked(e)
			for _, ih := range hashesToGC {
				s.gcUnreferencedInfoHashLocked(ih)
			}
			removed++
		}
	}

	if imported > 0 || removed > 0 {
		s.rebuildInfoHashIndexLocked()
		s.rebuildFamilyIndexLocked()
		s.invalidateEntryIndexesLocked()
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		if err := s.persistSnapshot(seq, snap); err != nil {
			return imported, err
		}
		return imported, nil
	}
	s.mu.Unlock()
	return imported, nil
}

// maxReconcileRemovals caps how many entries one upstream sync may delete: 5% of the
// catalog, but never fewer than 10 so small mirrors still follow ordinary takedowns.
func maxReconcileRemovals(total int) int {
	if n := total / 20; n > 10 {
		return n
	}
	return 10
}

// Sentinel errors for archive job completion guards.
var (
	ErrArchiveJobNotFound    = errors.New("catalog: archive job not found")
	ErrArchiveJobNotIndexing = errors.New("catalog: archive job is not currently claimed for indexing")
	ErrArchiveJobOwnership   = errors.New("catalog: archive job is owned by another worker")
)

func sanitizeWorkerID(workerID string) string {
	workerID = strings.TrimSpace(workerID)
	if len(workerID) > 64 {
		workerID = workerID[:64]
	}
	if workerID == "" {
		return "anonymous-worker"
	}
	return workerID
}

// ClaimNextArchiveJob atomically claims the oldest queued archival job for a distributed worker.
func (s *Store) ClaimNextArchiveJob(workerID string) (*ArchiveJob, bool) {
	workerID = sanitizeWorkerID(workerID)
	s.mu.Lock()

	var oldest *ArchiveJob
	staleCutoff := time.Now().UTC().Add(-2 * time.Hour)
	for _, j := range s.jobs {
		claimable := j.Status == "queued" || (j.Status == "indexing" && j.UpdatedAt.Before(staleCutoff))
		if !claimable {
			continue
		}
		if oldest == nil || j.CreatedAt.Before(oldest.CreatedAt) {
			oldest = j
		}
	}
	if oldest == nil {
		s.mu.Unlock()
		return nil, false
	}
	oldest.Status = "indexing"
	oldest.ClaimedBy = workerID
	oldest.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	cp := *oldest
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	_ = s.persistSnapshot(seq, snap)
	return &cp, true
}

// CompleteArchiveJob records the final outcome of a claimed archival job.
func (s *Store) CompleteArchiveJob(jobID, status, errMsg string) (*ArchiveJob, error) {
	return s.CompleteArchiveJobForWorker(jobID, "", status, errMsg)
}

// CompleteArchiveJobForWorker records the final outcome of an actively claimed archival job,
// verifying that the job is in "indexing" state and strictly owned by workerID whenever the job has an owner.
func (s *Store) CompleteArchiveJobForWorker(jobID, workerID, status, errMsg string) (*ArchiveJob, error) {
	s.mu.Lock()

	j, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", ErrArchiveJobNotFound, jobID)
	}
	if j.Status != "indexing" {
		st := j.Status
		s.mu.Unlock()
		return nil, fmt.Errorf("%w (status=%s)", ErrArchiveJobNotIndexing, st)
	}
	w := strings.TrimSpace(workerID)
	if len(w) > 64 {
		w = w[:64]
	}
	owner := strings.TrimSpace(j.ClaimedBy)
	if owner == "" {
		// Legacy compatibility for in-flight jobs claimed before ClaimedBy existed.
		owner = strings.TrimSpace(j.SubmittedBy)
	}
	if owner != "" && (w == "" || w != owner) {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w (claimed by %q)", ErrArchiveJobOwnership, owner)
	}
	if status != "completed" && status != "failed" {
		status = "completed"
	}
	if len(errMsg) > 512 {
		errMsg = errMsg[:512]
	}
	j.Status = status
	j.Error = errMsg
	j.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	cp := *j
	seq, snap := s.prepareSaveLocked(true)
	s.mu.Unlock()
	if err := s.persistSnapshot(seq, snap); err != nil {
		return nil, err
	}
	return &cp, nil
}

// UpdateTrackerScrape incorporates a live BEP-15 UDP tracker seeder count into verified catalog entries only.
func (s *Store) UpdateTrackerScrape(infoHashV1 string, seeders int) bool {
	h := strings.ToLower(strings.TrimSpace(infoHashV1))
	if h == "" {
		return false
	}
	return s.UpdateTrackerScrapeBatch(map[string]TrackerCounts{
		h: {Seeders: seeders},
	}) > 0
}

// UpdateTrackerScrapeBatch atomically applies aggregated multi-tracker BEP-15 UDP scrape counts
// across verified catalog entries, preserving them across subsequent HTTP heartbeats.
func (s *Store) UpdateTrackerScrapeBatch(counts map[string]TrackerCounts) int {
	if len(counts) == 0 {
		return 0
	}
	norm := make(map[string]TrackerCounts, len(counts))
	for ih, tc := range counts {
		h := strings.ToLower(strings.TrimSpace(ih))
		if len(h) != 40 {
			continue
		}
		if tc.Seeders < 0 {
			tc.Seeders = 0
		}
		if tc.Leechers < 0 {
			tc.Leechers = 0
		}
		norm[h] = tc
	}
	if len(norm) == 0 {
		return 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	changed := 0
	matched := 0
	for _, e := range s.entries {
		if !e.HasTorrentBlob {
			continue
		}
		h := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV1))
		tc, ok := norm[h]
		if !ok {
			continue
		}
		matched++
		prevSeeders := e.SeederCount
		prevTS := e.TrackerSeeders
		prevTL := e.TrackerLeechers

		e.TrackerSeeders = tc.Seeders
		e.TrackerLeechers = tc.Leechers
		e.TrackerScrapedAt = now.Truncate(time.Second)
		s.recomputeEntryHealthLocked(e, now)
		if e.SeederCount != prevSeeders || e.TrackerSeeders != prevTS || e.TrackerLeechers != prevTL {
			e.UpdatedAt = now.Truncate(time.Second)
			changed++
		}
	}
	if matched > 0 {
		s.markHeartbeatDirtyLocked()
	}
	return changed
}

// ListInfoHashesV1 returns v1 infohashes for verified catalog entries only (never unindexed placeholders).
func (s *Store) ListInfoHashesV1() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.entries))
	for _, e := range s.entries {
		if e.HasTorrentBlob && len(e.Manifest.InfoHashV1) == 40 {
			out = append(out, e.Manifest.InfoHashV1)
		}
	}
	return out
}

// NextCanaryTarget selects the verified (repo_type, repo_id) pair whose oldest upstream
// check timestamp is stalest (never-checked repos first), deduplicating across subsets so
// multi-partition datasets are probed once per cycle. Repos checked within minAge or whose
// canonical key ("type:repo_id") has an active backoff in skipUntil are skipped so transient
// failures never head-of-line starve the rest of the catalog.
func (s *Store) NextCanaryTarget(now time.Time, minAge time.Duration, skipUntil map[string]time.Time) (repoType, repoID string, ok bool) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	type cand struct {
		repoType  string
		repoID    string
		checkedAt time.Time
	}
	byRepo := make(map[string]cand)
	for _, e := range s.entries {
		if !e.HasTorrentBlob || e.Manifest.RepoID == "" || IsBitTorrentNativeEntry(e) {
			continue
		}
		rt := strings.ToLower(strings.TrimSpace(e.Manifest.RepoType))
		if rt == "" {
			rt = "model"
		}
		k := entryKey(rt, e.Manifest.RepoID)
		if skipUntil != nil {
			if until, blocked := skipUntil[k]; blocked && now.Before(until) {
				continue
			}
		}
		cur, exists := byRepo[k]
		if !exists || e.UpstreamCheckedAt.Before(cur.checkedAt) {
			byRepo[k] = cand{
				repoType:  rt,
				repoID:    e.Manifest.RepoID,
				checkedAt: e.UpstreamCheckedAt,
			}
		}
	}
	if len(byRepo) == 0 {
		return "", "", false
	}
	var best cand
	found := false
	for _, c := range byRepo {
		if minAge > 0 && !c.checkedAt.IsZero() && now.Sub(c.checkedAt) < minAge {
			continue
		}
		if !found || c.checkedAt.Before(best.checkedAt) ||
			(c.checkedAt.Equal(best.checkedAt) && (c.repoType < best.repoType ||
				(c.repoType == best.repoType && strings.ToLower(c.repoID) < strings.ToLower(best.repoID)))) {
			best = c
			found = true
		}
	}
	if !found {
		return "", "", false
	}
	return best.repoType, best.repoID, true
}

// RecordUpstreamCheck updates upstream liveness telemetry for all verified catalog entries
// belonging to (repoType, repoID). To prevent transient upstream blips from triggering false
// RESCUED badges, transitions to "deleted" or "gated" require at least CanaryMinConfirmations
// consecutive observations spanning at least CanaryMinConfirmSpan. Sibling subsets of the same
// repository synchronize their streak and confirmed status deterministically.
func (s *Store) RecordUpstreamCheck(repoType, repoID, observedStatus, latestRev string, now time.Time) (statusChanged bool, confirmedStatus string) {
	obs := sanitizeUpstreamStatus(observedStatus)
	if obs == "" {
		return false, ""
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC().Truncate(time.Second)
	latestRev = strings.TrimSpace(latestRev)
	wantType := strings.ToLower(strings.TrimSpace(repoType))
	if wantType == "" {
		wantType = "model"
	}
	wantRepo := strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))

	s.mu.Lock()
	var matching []*Entry
	for _, e := range s.byRepoKey[repoLookupKey(wantType, wantRepo)] {
		if !e.HasTorrentBlob || IsBitTorrentNativeEntry(e) {
			continue
		}
		matching = append(matching, e)
	}
	if len(matching) == 0 {
		s.mu.Unlock()
		return false, ""
	}

	// Aggregate repo-wide streak across sibling subsets so newly added subsets inherit the repo's
	// sustained deletion/gating confirmation instead of lagging for 6 hours.
	repoAlreadyConfirmed := false
	maxStreak := 0
	var earliestFail time.Time
	if obs == UpstreamDeleted || obs == UpstreamGated {
		for _, e := range matching {
			if e.UpstreamStatus == obs {
				repoAlreadyConfirmed = true
			}
			if e.UpstreamPendingKind == obs {
				if e.UpstreamFailStreak > maxStreak {
					maxStreak = e.UpstreamFailStreak
				}
				if !e.UpstreamFirstFailAt.IsZero() && (earliestFail.IsZero() || e.UpstreamFirstFailAt.Before(earliestFail)) {
					earliestFail = e.UpstreamFirstFailAt
				}
			}
		}
		maxStreak++
		if earliestFail.IsZero() {
			earliestFail = now
		}
	}

	for _, e := range matching {
		prevStatus := e.UpstreamStatus
		prevCommit := e.UpstreamCommitSHA
		prevAhead := e.UpstreamAhead
		prevHadDrift := e.Drift != nil
		e.UpstreamCheckedAt = now

		switch obs {
		case UpstreamAlive, UpstreamModified:
			e.UpstreamFailStreak = 0
			e.UpstreamFirstFailAt = time.Time{}
			e.UpstreamPendingKind = ""
			if latestRev != "" {
				e.UpstreamLatestRev = latestRev
			}
			if isHex40Lower(latestRev) {
				e.UpstreamCommitSHA = latestRev
				e.UpstreamAhead = e.Manifest.Revision != "" && !strings.EqualFold(latestRev, e.Manifest.Revision)
				if !e.UpstreamAhead || (e.Drift != nil && strings.ToLower(strings.TrimSpace(e.Drift.UpstreamCommitSHA)) != latestRev) {
					e.Drift = nil
				}
			} else if latestRev != "" && strings.EqualFold(latestRev, e.Manifest.Revision) {
				e.UpstreamAhead = false
				e.Drift = nil
			}
			if latestRev != "" && e.Manifest.Revision != "" && !strings.EqualFold(latestRev, e.Manifest.Revision) {
				e.UpstreamStatus = UpstreamModified
			} else {
				e.UpstreamStatus = UpstreamAlive
			}
		case UpstreamDeleted, UpstreamGated:
			e.UpstreamPendingKind = obs
			e.UpstreamFailStreak = maxStreak
			e.UpstreamFirstFailAt = earliestFail
			if repoAlreadyConfirmed ||
				(maxStreak >= CanaryMinConfirmations && now.Sub(earliestFail) >= CanaryMinConfirmSpan) {
				e.UpstreamStatus = obs
				e.UpstreamAhead = false
				e.Drift = nil
			}
		}

		if e.UpstreamStatus != prevStatus || e.UpstreamCommitSHA != prevCommit || e.UpstreamAhead != prevAhead || (prevHadDrift && e.Drift == nil) {
			statusChanged = true
			e.UpdatedAt = now
		}
		if confirmedStatus == "" || IsRescuedUpstream(e.UpstreamStatus) {
			confirmedStatus = e.UpstreamStatus
		}
	}

	if statusChanged {
		seq, snap := s.prepareSaveLocked(true)
		s.mu.Unlock()
		_ = s.persistSnapshot(seq, snap)
		return statusChanged, confirmedStatus
	}
	s.markHeartbeatDirtyLocked()
	s.mu.Unlock()
	return statusChanged, confirmedStatus
}

// RecordUpstreamDrift records a commit SHA observation from upstream and reports whether
// the archived repository is behind upstream (UpstreamAhead == true). It ONLY marks
// UpstreamAhead=true when latestCommitSHA is a valid 40-char lowercase hex SHA that differs
// from entry.Manifest.Revision, and resets UpstreamAhead=false when they match.
func (s *Store) RecordUpstreamDrift(repoType, repoID, latestCommitSHA string, checkedAt time.Time) (drifted bool) {
	if checkedAt.IsZero() {
		checkedAt = time.Now().UTC()
	}
	sha := strings.TrimSpace(latestCommitSHA)
	if !isHex40Lower(sha) {
		// Record check timestamp without marking drift on invalid/non-40-hex SHAs.
		wantType := strings.ToLower(strings.TrimSpace(repoType))
		if wantType == "" {
			wantType = "model"
		}
		wantRepo := strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
		ts := checkedAt.UTC().Truncate(time.Second)
		s.mu.Lock()
		for _, e := range s.byRepoKey[repoLookupKey(wantType, wantRepo)] {
			if e.HasTorrentBlob && !IsBitTorrentNativeEntry(e) {
				e.UpstreamCheckedAt = ts
			}
		}
		s.mu.Unlock()
		return false
	}
	s.RecordUpstreamCheck(repoType, repoID, UpstreamAlive, sha, checkedAt)
	wantType := strings.ToLower(strings.TrimSpace(repoType))
	if wantType == "" {
		wantType = "model"
	}
	wantRepo := strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, e := range s.byRepoKey[repoLookupKey(wantType, wantRepo)] {
		if e.HasTorrentBlob && e.UpstreamAhead {
			return true
		}
	}
	return false
}

// SitemapRepo holds minimal verified repository metadata for /sitemap.xml generation.
type SitemapRepo struct {
	RepoType  string
	RepoID    string
	UpdatedAt time.Time
}

// ListVerifiedSitemapRepos returns up to 50,000 deduplicated verified repositories sorted
// deterministically (models then datasets, then RepoID ascending) for XML sitemap rendering.
func (s *Store) ListVerifiedSitemapRepos() []SitemapRepo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	byKey := make(map[string]SitemapRepo, len(s.entries))
	for _, e := range s.entries {
		if e == nil || !e.HasTorrentBlob || e.Manifest.RepoID == "" {
			continue
		}
		rt := strings.ToLower(strings.TrimSpace(e.Manifest.RepoType))
		if rt != "dataset" {
			rt = "model"
		}
		ts := e.UpdatedAt
		if ts.IsZero() {
			ts = e.Manifest.CreatedAt
		}
		k := repoLookupKey(rt, e.Manifest.RepoID)
		if prev, ok := byKey[k]; !ok || ts.After(prev.UpdatedAt) {
			byKey[k] = SitemapRepo{
				RepoType:  rt,
				RepoID:    e.Manifest.RepoID,
				UpdatedAt: ts,
			}
		}
	}
	out := make([]SitemapRepo, 0, len(byKey))
	for _, item := range byKey {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RepoType != out[j].RepoType {
			return out[i].RepoType == "model"
		}
		return strings.ToLower(out[i].RepoID) < strings.ToLower(out[j].RepoID)
	})
	const maxSitemapURLs = 49998 // leaves room for / and /#guides within the 50,000 Sitemap 0.9 limit
	if len(out) > maxSitemapURLs {
		out = out[:maxSitemapURLs]
	}
	return out
}

// WitnessSummary summarizes an active cryptographic witness key across the catalog.
type WitnessSummary struct {
	WitnessID     string `json:"witness_id"`
	PublicKeyHex  string `json:"public_key_hex"`
	VerifiedCount int    `json:"verified_count"`
}

// ListWitnesses aggregates unique canonical, non-small-order Ed25519 witness keys with verified
// manifest signatures, using spoof-resistant witness labels (verified v2 or pinned key-to-name map).
func (s *Store) ListWitnesses() []WitnessSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	byKey := make(map[[32]byte]*WitnessSummary)
	hasV2 := make(map[[32]byte]bool)
	for _, e := range s.entries {
		seen := make(map[[32]byte]bool, len(e.Manifest.Attestations))
		for _, att := range e.Manifest.Attestations {
			pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
			if !ok || seen[pk] {
				continue
			}
			seen[pk] = true
			label := manifest.DisplayWitnessLabel(att)
			isV2 := strings.TrimSpace(att.SignatureV2Hex) != ""
			ws, exists := byKey[pk]
			if !exists {
				ws = &WitnessSummary{
					WitnessID:    label,
					PublicKeyHex: hex.EncodeToString(pk[:]),
				}
				byKey[pk] = ws
				hasV2[pk] = isV2
			} else if !hasV2[pk] && isV2 {
				ws.WitnessID = label
				hasV2[pk] = true
			}
			ws.VerifiedCount++
		}
	}
	out := make([]WitnessSummary, 0, len(byKey))
	for _, ws := range byKey {
		out = append(out, *ws)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].VerifiedCount > out[j].VerifiedCount })
	return out
}

func (s *Store) torrentPath(infoHashV2 string) string {
	safe := filepath.Base(strings.ToLower(infoHashV2))
	return filepath.Join(s.dataDir, "torrents", safe+".torrent")
}

func (s *Store) statePath() string {
	return filepath.Join(s.dataDir, "catalog.json")
}

func (s *Store) load() error {
	raw, err := os.ReadFile(s.statePath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var st persistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return err
	}
	if st.Entries != nil {
		s.entries = st.Entries
	}
	if st.Jobs != nil {
		s.jobs = st.Jobs
	}
	if st.Heartbeats != nil {
		s.heartbeats = st.Heartbeats
	}
	if st.SliceHeartbeats != nil {
		s.sliceHeartbeats = st.SliceHeartbeats
	}
	if st.SyncingHeartbeats != nil {
		s.syncingHeartbeats = st.SyncingHeartbeats
	}
	now := time.Now().UTC()
	// Build repo-key index first so hasVerifiedSubsetLocked is O(1) during load.
	s.rebuildRepoKeyIndexLocked()
	stateChanged := false
	for k, e := range s.entries {
		if !e.HasTorrentBlob && e.Manifest.Subset == "" && s.hasVerifiedSubsetLocked(e.Manifest.RepoType, e.Manifest.RepoID) {
			delete(s.entries, k)
			s.indexDeleteRepoKeyLocked(e)
			stateChanged = true
			continue
		}
		if e.Manifest.RepoType == "" {
			e.Manifest.RepoType = "model"
		}
		e.VerifiedWitness = e.Manifest.VerifiedWitnessCount()
		for i := range e.Revisions {
			if e.Revisions[i].Manifest.RepoType == "" {
				e.Revisions[i].Manifest.RepoType = e.Manifest.RepoType
			}
			e.Revisions[i].VerifiedWitness = e.Revisions[i].Manifest.VerifiedWitnessCount()
		}
		if len(e.Revisions) > 0 {
			e.RevisionCount = 1 + len(e.Revisions)
		} else {
			e.RevisionCount = 0
		}
		e.refreshCachedMeta()
		if e.HasTorrentBlob {
			if e.UpstreamStatus != UpstreamBitTorrentNative {
				isBTNative := IsBitTorrentNativeManifest(e.Manifest)
				if !isBTNative {
					if ih := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2)); isHex64Lower(ih) {
						if rawDisk, rerr := os.ReadFile(s.torrentPath(ih)); rerr == nil && torrentpack.IsPureV1Torrent(rawDisk) {
							isBTNative = true
						}
					}
				}
				if isBTNative {
					e.UpstreamStatus = UpstreamBitTorrentNative
					e.UpstreamAhead = false
					e.UpstreamCommitSHA = ""
					e.UpstreamLatestRev = ""
					e.UpstreamFailStreak = 0
					e.UpstreamFirstFailAt = time.Time{}
					e.UpstreamPendingKind = ""
					e.Drift = nil
					stateChanged = true
				}
			} else if e.Drift != nil || e.UpstreamAhead {
				e.UpstreamAhead = false
				e.Drift = nil
				stateChanged = true
			}
			if d, derr := e.Manifest.CanonicalDigest(); derr == nil {
				e.cachedDigest = d
				e.cachedDigestReady = true
			}
			if e.DHTRecord != nil {
				if payload, _, derr := e.DHTRecord.VerifyForRepo(e.Manifest.RepoType, e.Manifest.RepoID, e.Manifest.Subset, nil); derr != nil ||
					!strings.EqualFold(payload.InfoHashV2, e.Manifest.InfoHashV2) {
					e.DHTRecord = nil
				}
			}
			// Ensure verified entries always have up-to-date SliceHealth and cached slices after upgrades/restarts.
			if len(s.heartbeats) > 0 || len(s.sliceHeartbeats) > 0 || len(s.syncingHeartbeats) > 0 || e.SliceHealth == nil {
				s.recomputeEntryHealthLocked(e, now)
			} else {
				s.refreshCachedSlicesLocked(e)
			}
		} else {
			e.SeederCount = 0
			e.SyncingCount = 0
			e.Health = ClassifyHealth(0)
			e.SliceHealth = nil
			e.DHTRecord = nil
		}
	}
	s.rebuildRepoKeyIndexLocked()
	s.rebuildFamilyIndexLocked()
	if len(s.entries) > 0 {
		s.rebuildInfoHashIndexLocked()
	}
	if stateChanged {
		seq, snap := s.prepareSaveLocked(true)
		_ = s.persistSnapshot(seq, snap)
	}
	return nil
}

// Flush persists any debounced telemetry updates (heartbeats / tracker scrapes) immediately.
// Safe to call concurrently and during graceful server shutdown.
func (s *Store) Flush() error {
	s.mu.Lock()
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	if s.dirty {
		seq, snap := s.prepareSaveLocked(false)
		s.mu.Unlock()
		return s.persistSnapshot(seq, snap)
	}
	needSeq := s.saveSeq
	s.mu.Unlock()

	s.saveMu.Lock()
	flushed := s.lastSavedSeq >= needSeq
	s.saveMu.Unlock()
	if flushed {
		return nil
	}

	s.mu.Lock()
	seq, snap := s.prepareSaveLocked(false)
	s.mu.Unlock()
	return s.persistSnapshot(seq, snap)
}

func (s *Store) armFlushTimerLocked() {
	if s.flushTimer != nil {
		return
	}
	delay := s.flushInterval
	if delay <= 0 {
		delay = 30 * time.Second
	}
	s.flushTimer = time.AfterFunc(delay, func() {
		_ = s.Flush()
	})
}

func (s *Store) markDirtyLocked() {
	s.dirty = true
	s.dirtyAtomic.Store(true)
	s.snapVersion++
	s.armFlushTimerLocked()
}

// markHeartbeatDirtyLocked schedules a debounced disk flush and records a live telemetry
// version bump WITHOUT bumping s.snapVersion (so heartbeats, tracker scrape updates, and
// unchanged upstream canary checks never bust CatalogVersion() or snapshot/feed caches; M-10).
func (s *Store) markHeartbeatDirtyLocked() {
	s.dirty = true
	s.dirtyAtomic.Store(true)
	s.hbSnapVersion.Add(1)
	s.armFlushTimerLocked()
}

func (s *Store) prepareSaveLocked(bumpVersion bool) (uint64, persistedState) {
	if bumpVersion {
		s.snapVersion++
	}
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	s.dirty = false
	s.dirtyAtomic.Store(false)
	s.saveSeq++
	return s.saveSeq, s.snapshotPersistedStateLocked()
}

func (s *Store) snapshotPersistedStateLocked() persistedState {
	entries := make(map[string]*Entry, len(s.entries))
	for k, e := range s.entries {
		if e == nil {
			continue
		}
		cp := *e
		if len(e.Revisions) > 0 {
			cp.Revisions = cloneArchivedRevisions(e.Revisions)
			cp.RevisionCount = 1 + len(cp.Revisions)
		} else {
			cp.Revisions = nil
			cp.RevisionCount = 0
		}
		cp.Drift = cloneDriftSummary(e.Drift)
		entries[k] = &cp
	}

	jobs := make(map[string]*ArchiveJob, len(s.jobs))
	for k, j := range s.jobs {
		if j == nil {
			continue
		}
		cp := *j
		jobs[k] = &cp
	}

	s.hbMu.Lock()
	var heartbeats map[string]map[string]peerRecord
	if len(s.heartbeats) > 0 {
		heartbeats = make(map[string]map[string]peerRecord, len(s.heartbeats))
		for ih, peers := range s.heartbeats {
			if len(peers) == 0 {
				continue
			}
			pc := make(map[string]peerRecord, len(peers))
			for pid, rec := range peers {
				pc[pid] = rec
			}
			heartbeats[ih] = pc
		}
	}

	var sliceHeartbeats map[string]map[string]map[string]peerRecord
	if len(s.sliceHeartbeats) > 0 {
		sliceHeartbeats = make(map[string]map[string]map[string]peerRecord, len(s.sliceHeartbeats))
		for ih, slices := range s.sliceHeartbeats {
			if len(slices) == 0 {
				continue
			}
			sc := make(map[string]map[string]peerRecord, len(slices))
			for sid, peers := range slices {
				if len(peers) == 0 {
					continue
				}
				pc := make(map[string]peerRecord, len(peers))
				for pid, rec := range peers {
					pc[pid] = rec
				}
				sc[sid] = pc
			}
			if len(sc) > 0 {
				sliceHeartbeats[ih] = sc
			}
		}
	}

	var syncingHeartbeats map[string]map[string]peerRecord
	if len(s.syncingHeartbeats) > 0 {
		syncingHeartbeats = make(map[string]map[string]peerRecord, len(s.syncingHeartbeats))
		for ih, peers := range s.syncingHeartbeats {
			if len(peers) == 0 {
				continue
			}
			pc := make(map[string]peerRecord, len(peers))
			for pid, rec := range peers {
				pc[pid] = rec
			}
			syncingHeartbeats[ih] = pc
		}
	}
	s.hbMu.Unlock()

	return persistedState{
		Entries:           entries,
		Jobs:              jobs,
		Heartbeats:        heartbeats,
		SliceHeartbeats:   sliceHeartbeats,
		SyncingHeartbeats: syncingHeartbeats,
	}
}

func (s *Store) persistSnapshot(seq uint64, st persistedState) error {
	s.saveMu.Lock()
	if seq <= s.lastSavedSeq {
		// A newer snapshot was already durably persisted; skip stale write so older state can never overwrite newer state.
		s.saveMu.Unlock()
		return nil
	}
	// Compact JSON cuts catalog.json size ~45% and serialization CPU ~3x at 1,000-10,000+ repos.
	raw, err := json.Marshal(st)
	if err == nil {
		err = writeFileAtomic(s.statePath(), raw, 0o644)
	}
	if err == nil {
		s.lastSavedSeq = seq
	}
	s.saveMu.Unlock()
	if err != nil {
		s.mu.Lock()
		s.markDirtyLocked()
		s.mu.Unlock()
		return err
	}
	return nil
}

func writeFileAtomic(dest string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dest)
	f, err := os.CreateTemp(dir, ".openface-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		return err
	}
	ok = true
	return nil
}

func cloneEntry(e *Entry) *Entry {
	return cloneEntryForSearch(e, false, true)
}

func cloneEntryForSearch(e *Entry, slim, includeSlices bool) *Entry {
	cp := *e
	if len(e.Manifest.Attestations) > 0 {
		cp.Manifest.Attestations = append([]manifest.Attestation(nil), e.Manifest.Attestations...)
	}
	if len(e.Subsets) > 0 {
		cp.Subsets = append([]SubsetSummary(nil), e.Subsets...)
	}
	if len(e.Variants) > 0 && !slim {
		cp.Variants = append([]VariantSummary(nil), e.Variants...)
	} else {
		cp.Variants = nil
	}
	cp.VerifiedOrg = e.isOfficial()
	cp.FileCount = len(e.Manifest.Files)
	if !e.cachedReady && len(e.Manifest.Files) > 0 {
		cp.MinQuantBytes = ComputeMinQuantBytes(e.Manifest.Files)
	} else if cp.MinQuantBytes < 0 {
		cp.MinQuantBytes = 0
	}
	eff := e.effectiveSecurity()
	cp.HasPickleFiles = eff.HasPickleFiles
	cp.HasPythonCode = eff.HasPythonCode
	if len(eff.PythonFiles) > 0 {
		cp.PythonFiles = append([]string(nil), eff.PythonFiles...)
	} else {
		cp.PythonFiles = nil
	}
	cp.Drift = cloneDriftSummary(e.Drift)
	if len(e.Revisions) > 0 {
		cp.RevisionCount = 1 + len(e.Revisions)
	} else {
		cp.RevisionCount = 0
	}
	if slim {
		cp.Manifest.Files = nil
		cp.Revisions = nil
		cp.DHTRecord = nil
		if e.SliceHealth != nil {
			if includeSlices {
				cp.SliceHealth = cloneSliceHealth(e.SliceHealth)
			} else {
				sh := *e.SliceHealth
				sh.Slices = nil
				cp.SliceHealth = &sh
			}
		}
	} else {
		cp.Revisions = cloneArchivedRevisions(e.Revisions)
		cp.SliceHealth = cloneSliceHealth(e.SliceHealth)
		if e.DHTRecord != nil {
			d := *e.DHTRecord
			cp.DHTRecord = &d
		}
	}
	return &cp
}

func peerCountKey(pid string, rec peerRecord) string {
	if rec.SourceKey != "" {
		return "sub:" + rec.SourceKey
	}
	return "peer:" + pid
}

// hashSourceSubnet hashes the /24 (IPv4) or /48 (IPv6) prefix of ipStr using an ephemeral
// random per-boot salt so Sybil deduplication works without ever persisting or exposing raw IPs.
func hashSourceSubnet(salt [16]byte, ipStr string) string {
	ipStr = strings.TrimSpace(ipStr)
	if ipStr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(ipStr); err == nil {
		ipStr = host
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return ""
	}
	var prefix []byte
	if ip4 := ip.To4(); ip4 != nil {
		prefix = []byte{4, ip4[0], ip4[1], ip4[2], 0}
	} else if ip16 := ip.To16(); ip16 != nil {
		prefix = make([]byte, 7)
		prefix[0] = 6
		copy(prefix[1:], ip16[:6])
	} else {
		return ""
	}
	h := sha256.New()
	h.Write(salt[:])
	h.Write(prefix)
	return hex.EncodeToString(h.Sum(nil)[:12])
}

func normalizeAndValidateRepoID(raw string) (string, bool) {
	trimmed := strings.Trim(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", false
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 1 && len(parts) != 2 {
		return "", false
	}
	for _, p := range parts {
		if !isSafeRepoPart(p) {
			return "", false
		}
	}
	return strings.Join(parts, "/"), true
}

// validateAndSanitizeManifest rejects poisoned manifests (bad repo IDs/types, file paths,
// SSRF/non-HTTPS WebSeeds, unsafe trackers, mismatched magnets, negative sizes, invalid SHA-256
// digests) and strips forged or duplicate Ed25519 attestations using a single CanonicalDigest calculation.
func validateAndSanitizeManifest(m *manifest.Manifest, hasTorrent bool) error {
	_, _, err := validateAndSanitizeManifestWithDigest(m, hasTorrent)
	return err
}

func validateAndSanitizeManifestWithPureV1(m *manifest.Manifest, hasTorrent, allowPureV1 bool) error {
	_, _, _, err := validateAndSanitizeManifestCoreWithPureV1(m, hasTorrent, false, nil, allowPureV1)
	return err
}

func validateAndSanitizeManifestWithDigest(m *manifest.Manifest, hasTorrent bool) ([32]byte, bool, error) {
	digest, hasDigest, _, err := validateAndSanitizeManifestCore(m, hasTorrent, false, nil)
	return digest, hasDigest, err
}

func validateAndSanitizeManifestCore(
	m *manifest.Manifest,
	hasTorrent bool,
	rejectInvalidAtt bool,
	parsedTrusted map[[32]byte]string,
) ([32]byte, bool, bool, error) {
	allowPureV1 := IsBitTorrentNativeManifest(*m) && strings.TrimSpace(m.InfoHashV1) != ""
	return validateAndSanitizeManifestCoreWithPureV1(m, hasTorrent, rejectInvalidAtt, parsedTrusted, allowPureV1)
}

func validateAndSanitizeManifestCoreWithPureV1(
	m *manifest.Manifest,
	hasTorrent bool,
	rejectInvalidAtt bool,
	parsedTrusted map[[32]byte]string,
	allowPureV1 bool,
) ([32]byte, bool, bool, error) {
	var zero [32]byte
	cleanID, ok := normalizeAndValidateRepoID(m.RepoID)
	if !ok {
		return zero, false, false, fmt.Errorf("catalog: invalid repo_id %q (must be name or org/name using [A-Za-z0-9._-])", m.RepoID)
	}
	m.RepoID = cleanID
	if m.RepoType != "" && m.RepoType != "model" && m.RepoType != "dataset" {
		return zero, false, false, fmt.Errorf("catalog: invalid repo_type %q", m.RepoType)
	}
	if m.Subset != "" {
		cleanSub := torrentpack.SanitizeSubsetLabel(m.Subset)
		if cleanSub == "" || len(cleanSub) > 80 {
			return zero, false, false, errors.New("catalog: invalid subset label")
		}
		m.Subset = cleanSub
	}
	if len(m.Files) > 250_000 {
		return zero, false, false, errors.New("catalog: manifest exceeds maximum 250,000 files")
	}
	if len(m.Attestations) > manifest.MaxAttestations {
		return zero, false, false, fmt.Errorf("catalog: manifest exceeds maximum %d attestations", manifest.MaxAttestations)
	}
	if m.TotalSizeBytes < 0 {
		return zero, false, false, errors.New("catalog: negative total_size_bytes")
	}
	if !torrentpack.IsCanonicalManifestPackingVersion(m.PackingVersion) {
		return zero, false, false, fmt.Errorf("catalog: non-canonical packing_version %q (expected \"\", %q, %q, or %q)", m.PackingVersion, torrentpack.PackProfileV1, torrentpack.PackProfileV1_1, torrentpack.PackProfileV1_2)
	}
	if (hasTorrent || m.PieceLength != 0) && !torrentpack.IsValidPieceLength(m.PieceLength) {
		return zero, false, false, fmt.Errorf("catalog: invalid piece_length %d (must be a power of 2 in [%d, %d])", m.PieceLength, torrentpack.BlockSize, torrentpack.MaxPieceLength)
	}
	m.InfoHashV1 = strings.ToLower(strings.TrimSpace(m.InfoHashV1))
	if m.InfoHashV1 != "" && !isHex40Lower(m.InfoHashV1) {
		return zero, false, false, errors.New("catalog: invalid infohash_v1 (expected 40-hex string)")
	}
	if hasTorrent {
		ih := strings.ToLower(strings.TrimSpace(m.InfoHashV2))
		if !isHex64Lower(ih) {
			return zero, false, false, errors.New("catalog: verified manifest requires 64-hex infohash_v2")
		}
		m.InfoHashV2 = ih
		if m.MagnetURI != "" {
			if !magnetMatchesInfoHash(m.MagnetURI, ih, m.InfoHashV1, allowPureV1) {
				if allowPureV1 {
					return zero, false, false, errors.New("catalog: magnet_uri is invalid, unsafe, or does not match manifest infohash")
				}
				return zero, false, false, errors.New("catalog: magnet_uri is invalid, unsafe, or does not match manifest infohash_v2")
			}
		}
	} else if m.MagnetURI != "" {
		if !magnetParamsAreSafe(m.MagnetURI) {
			return zero, false, false, errors.New("catalog: magnet_uri contains unsafe tracker/webseed parameters or control characters")
		}
	}
	if len(m.WebSeeds) > 16 {
		return zero, false, false, errors.New("catalog: manifest exceeds maximum 16 webseeds")
	}
	for _, ws := range m.WebSeeds {
		if !isSafePublicWebSeedURL(ws) {
			return zero, false, false, fmt.Errorf("catalog: unsafe or non-HTTPS webseed URL %q", ws)
		}
	}
	if len(m.Trackers) > 32 {
		return zero, false, false, errors.New("catalog: manifest exceeds maximum 32 trackers")
	}
	for _, tr := range m.Trackers {
		if !isSafePublicTrackerURL(tr) {
			return zero, false, false, fmt.Errorf("catalog: unsafe or unsupported tracker URL %q", tr)
		}
	}
	for _, f := range m.Files {
		if f.Path == "" || strings.HasPrefix(f.Path, "/") || strings.Contains(f.Path, "..") || strings.ContainsAny(f.Path, "\\\r\n\x00") {
			return zero, false, false, fmt.Errorf("catalog: unsafe file path %q", f.Path)
		}
		if f.SizeBytes < 0 {
			return zero, false, false, fmt.Errorf("catalog: negative size for file %q", f.Path)
		}
		if f.SHA256 != "" && !isHex64Lower(strings.ToLower(f.SHA256)) {
			return zero, false, false, fmt.Errorf("catalog: invalid SHA-256 digest for file %q", f.Path)
		}
	}
	// Strip forged, non-canonical, small-order, or duplicate Ed25519 attestations with a single
	// CanonicalDigest calculation; optionally fail closed on any invalid attestation and check
	// membership in parsedTrusted in the same pass.
	if len(m.Attestations) > 0 {
		digest, err := m.CanonicalDigest()
		if err != nil {
			return zero, false, false, fmt.Errorf("catalog: manifest digest error: %w", err)
		}
		valid := make([]manifest.Attestation, 0, len(m.Attestations))
		seen := make(map[[32]byte]bool, len(m.Attestations))
		trustedOK := false
		for _, att := range m.Attestations {
			pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
			if !ok || !manifest.VerifyAttestationWithDigest(att, digest) {
				if rejectInvalidAtt {
					return zero, false, false, errors.New("catalog: manifest contains invalid witness attestation")
				}
				continue
			}
			if _, allowed := parsedTrusted[pk]; allowed {
				trustedOK = true
			}
			if seen[pk] {
				continue
			}
			seen[pk] = true
			att.PublicKeyHex = hex.EncodeToString(pk[:])
			valid = append(valid, att)
		}
		m.Attestations = valid
		return digest, true, trustedOK, nil
	}
	return zero, false, false, nil
}

// validateTorrentOuterDict inspects outer .torrent metadata (url-list, httpseeds, announce,
// announce-list, nodes) to prevent SSRF or internal tracker injection into verified infohashes.
func validateTorrentOuterDict(raw []byte) error {
	val, err := bencode.Unmarshal(raw)
	if err != nil {
		return fmt.Errorf("catalog: invalid torrent bencode: %w", err)
	}
	root, ok := val.(map[string]any)
	if !ok {
		return errors.New("catalog: torrent root must be a dictionary")
	}
	if _, hasNodes := root["nodes"]; hasNodes {
		return errors.New("catalog: torrent outer dict must not contain untrusted DHT nodes")
	}
	checkWebSeedVal := func(v any) error {
		switch tv := v.(type) {
		case []byte:
			if len(tv) > 0 && !isSafePublicWebSeedURL(string(tv)) {
				return fmt.Errorf("catalog: unsafe torrent url-list entry %q", string(tv))
			}
		case []any:
			if len(tv) > 32 {
				return errors.New("catalog: torrent url-list exceeds 32 entries")
			}
			for _, item := range tv {
				if b, ok := item.([]byte); ok && len(b) > 0 && !isSafePublicWebSeedURL(string(b)) {
					return fmt.Errorf("catalog: unsafe torrent url-list entry %q", string(b))
				}
			}
		}
		return nil
	}
	if err := checkWebSeedVal(root["url-list"]); err != nil {
		return err
	}
	if err := checkWebSeedVal(root["httpseeds"]); err != nil {
		return err
	}
	checkTracker := func(rawURL string) error {
		if !isSafePublicTrackerURL(rawURL) {
			return fmt.Errorf("catalog: unsafe or unsupported torrent tracker URL %q", rawURL)
		}
		return nil
	}
	if ann, ok := root["announce"].([]byte); ok && len(ann) > 0 {
		if err := checkTracker(string(ann)); err != nil {
			return err
		}
	}
	const maxAnnounceListURLs = 64
	if tiers, ok := root["announce-list"].([]any); ok {
		if len(tiers) > maxAnnounceListURLs {
			return fmt.Errorf("catalog: torrent announce-list exceeds %d tiers", maxAnnounceListURLs)
		}
		totalTrackers := 0
		for _, tier := range tiers {
			list, ok := tier.([]any)
			if !ok {
				continue
			}
			for _, item := range list {
				if b, ok := item.([]byte); ok && len(b) > 0 {
					totalTrackers++
					if totalTrackers > maxAnnounceListURLs {
						return fmt.Errorf("catalog: torrent announce-list exceeds %d tracker URLs", maxAnnounceListURLs)
					}
					if err := checkTracker(string(b)); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

const maxMagnetURIBytes = 16 * 1024

func hasASCIIControl(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func isSafePublicTrackerURL(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 2048 || hasASCIIControl(trimmed) {
		return false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "udp" && scheme != "https" {
		return false
	}
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(u.Hostname())), ".")
	if host == "onion" || strings.HasSuffix(host, ".onion") {
		return false
	}
	return isSafePublicHost(host)
}

func isValidOnionHost(h string) bool {
	if !strings.HasSuffix(h, ".onion") || len(h) <= len(".onion") || len(h) > 253 {
		return false
	}
	labels := strings.Split(h, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		first, last := label[0], label[len(label)-1]
		if !((first >= 'a' && first <= 'z') || (first >= '0' && first <= '9')) ||
			!((last >= 'a' && last <= 'z') || (last >= '0' && last <= '9')) {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return false
			}
		}
	}
	return true
}

func isSafePublicWebSeedURL(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 2048 || hasASCIIControl(trimmed) {
		return false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	h := strings.TrimRight(strings.ToLower(strings.TrimSpace(u.Hostname())), ".")
	if h == "" || h == "onion" {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		if strings.HasSuffix(h, ".onion") {
			return isValidOnionHost(h)
		}
		return isSafePublicHost(h)
	case "http":
		// Allow valid Tor .onion WebSeed mirrors over HTTP (matching mirror.DefaultTorOnionURL);
		// keep all clearnet/non-.onion WebSeeds strictly HTTPS.
		return isValidOnionHost(h)
	default:
		return false
	}
}

func isSafePublicHost(rawHost string) bool {
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(rawHost)), ".")
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		inner := strings.TrimRight(strings.TrimSpace(host[1:len(host)-1]), ".")
		if !strings.Contains(inner, ":") {
			return false
		}
		host = inner
	}
	if host == "" || strings.HasPrefix(host, ".") || strings.Contains(host, "..") || strings.Contains(host, "%") ||
		host == "onion" || strings.HasSuffix(host, ".onion") ||
		host == "localhost" || strings.HasSuffix(host, ".localhost") ||
		host == "local" || strings.HasSuffix(host, ".local") ||
		host == "internal" || strings.HasSuffix(host, ".internal") ||
		host == "home.arpa" || strings.HasSuffix(host, ".home.arpa") {
		return false
	}
	if strings.Contains(host, ":") {
		if _, err := netip.ParseAddr(host); err != nil {
			return false
		}
	}
	if fastfetch.IsNonCanonicalIPv4Literal(host) {
		return false
	}
	if ip := fastfetch.ParseHostIP(host); ip != nil {
		return !isPrivateOrReservedIP(ip)
	}
	return true
}

func isPrivateOrReservedIP(ip net.IP) bool {
	return fastfetch.IsBlockedIP(ip, false)
}

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func magnetParamsAreSafe(magnetURI string) bool {
	if len(magnetURI) > maxMagnetURIBytes || hasASCIIControl(magnetURI) {
		return false
	}
	if !strings.HasPrefix(magnetURI, "magnet:?") {
		return false
	}
	q, err := url.ParseQuery(strings.TrimPrefix(magnetURI, "magnet:?"))
	if err != nil {
		return false
	}
	for k, vals := range q {
		switch k {
		case "xt", "dn":
			for _, v := range vals {
				if hasASCIIControl(v) {
					return false
				}
			}
		case "xl":
			for _, xl := range vals {
				if !isASCIIDigits(xl) {
					return false
				}
			}
		case "ws", "as":
			for _, ws := range vals {
				if !isSafePublicWebSeedURL(ws) {
					return false
				}
			}
		case "tr":
			for _, tr := range vals {
				if !isSafePublicTrackerURL(tr) {
					return false
				}
			}
		default:
			// Strictly reject xs, x.pe, indexed keys (ws.0, tr.0, xt.1), uppercase keys (WS, TR, AS, XT), and unknown params.
			return false
		}
	}
	return true
}

func magnetMatchesInfoHashV2(magnetURI, ihV2Lower, ihV1Lower string) bool {
	return magnetMatchesInfoHash(magnetURI, ihV2Lower, ihV1Lower, false)
}

func magnetMatchesInfoHash(magnetURI, ihV2Lower, ihV1Lower string, allowPureV1 bool) bool {
	if len(magnetURI) > maxMagnetURIBytes || hasASCIIControl(magnetURI) {
		return false
	}
	if !strings.HasPrefix(magnetURI, "magnet:?") {
		return false
	}
	q, err := url.ParseQuery(strings.TrimPrefix(magnetURI, "magnet:?"))
	if err != nil {
		return false
	}
	wantV2 := ""
	if ihV2Lower != "" {
		wantV2 = "urn:btmh:1220" + ihV2Lower
	}
	wantV1 := ""
	if ihV1Lower != "" {
		wantV1 = "urn:btih:" + ihV1Lower
	}
	hasV2 := false
	hasV1 := false
	for k, vals := range q {
		switch k {
		case "xt":
			for _, xt := range vals {
				if hasASCIIControl(xt) {
					return false
				}
				norm := strings.ToLower(strings.TrimSpace(xt))
				switch {
				case wantV2 != "" && norm == wantV2:
					hasV2 = true
				case wantV1 != "" && norm == wantV1:
					hasV1 = true
				default:
					return false
				}
			}
		case "dn":
			for _, dn := range vals {
				if hasASCIIControl(dn) {
					return false
				}
			}
		case "xl":
			for _, xl := range vals {
				if !isASCIIDigits(xl) {
					return false
				}
			}
		case "ws", "as":
			for _, ws := range vals {
				if !isSafePublicWebSeedURL(ws) {
					return false
				}
			}
		case "tr":
			for _, tr := range vals {
				if !isSafePublicTrackerURL(tr) {
					return false
				}
			}
		default:
			// Strictly reject xs, x.pe, indexed keys (ws.0, tr.0, xt.1), uppercase keys (WS, TR, AS, XT), and unknown params.
			return false
		}
	}
	if hasV2 {
		return true
	}
	return allowPureV1 && wantV1 != "" && hasV1
}

func isHex40Lower(s string) bool {
	if len(s) != 40 {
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

func isHex64Lower(s string) bool {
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
