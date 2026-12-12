// Package catalog manages the OpenFace repository index, Swarm Health tracking,
// endangered-first auto-seeder prioritization, on-demand archive queue, and
// downloadable full-catalog snapshots.
package catalog

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/openface-ai/openface/pkg/bencode"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// HealthStatus reflects the extinction risk of an archived AI asset.
type HealthStatus string

const (
	HealthEndangered HealthStatus = "endangered" // 0-2 active seeders
	HealthVulnerable HealthStatus = "vulnerable" // 3-9 active seeders
	HealthImmortal   HealthStatus = "immortal"   // 10+ active seeders
)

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

// Entry combines an immutable OpenFace Manifest with live swarm health telemetry.
type Entry struct {
	Manifest         manifest.Manifest `json:"manifest"`
	SeederCount      int               `json:"seeder_count"`
	SyncingCount     int               `json:"syncing_count,omitempty"`
	TrackerSeeders   int               `json:"tracker_seeders,omitempty"`
	TrackerLeechers  int               `json:"tracker_leechers,omitempty"`
	TrackerScrapedAt time.Time         `json:"tracker_scraped_at,omitempty"`
	Health           HealthStatus      `json:"health"`
	VerifiedWitness  int               `json:"verified_witnesses"`
	VerifiedOrg      bool              `json:"verified_org"`
	HasPickleFiles   bool              `json:"has_pickle_files,omitempty"`
	HasPythonCode    bool              `json:"has_python_code,omitempty"`
	PythonFiles      []string          `json:"python_files,omitempty"`
	FileCount        int               `json:"file_count,omitempty"`
	SubsetCount      int               `json:"subset_count,omitempty"`
	HasTorrentBlob   bool              `json:"has_torrent_blob"`
	SliceHealth      *SliceHealth      `json:"slice_health,omitempty"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

// TrackerCounts holds aggregated live BitTorrent tracker counts for one infohash_v1.
type TrackerCounts struct {
	Seeders  int
	Leechers int
}

// ArchiveJob tracks community submissions to archive any Hugging Face repo ("Wayback Machine for AI").
type ArchiveJob struct {
	ID          string    `json:"id"`
	RepoID      string    `json:"repo_id"`
	RepoType    string    `json:"repo_type"`
	Revision    string    `json:"revision"`
	SubmittedBy string    `json:"submitted_by,omitempty"`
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
	EndangeredCount     int   `json:"endangered_count"`
	VulnerableCount     int   `json:"vulnerable_count"`
	ImmortalCount       int   `json:"immortal_count"`
	ActiveSeedNodes     int   `json:"active_seed_nodes"`
	MaxSwarmSeeders     int   `json:"max_swarm_seeders"`
	ActiveSwarmSeeders  int   `json:"active_swarm_seeders"`
	ActiveSwarmLeechers int   `json:"active_swarm_leechers"`
	QueuedJobs          int   `json:"queued_jobs"`
	Tier0CoveragePct    int   `json:"tier0_coverage_pct"`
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

// Store is a thread-safe, file-backed catalog and Swarm Health engine.
type Store struct {
	mu                sync.RWMutex
	dataDir           string
	sourceSalt        [16]byte                                    // Ephemeral random salt for privacy-preserving subnet hashing
	entries           map[string]*Entry                           // key: repoType + ":" + repoID ["::" + subset]
	jobs              map[string]*ArchiveJob                      // key: job ID
	heartbeats        map[string]map[string]peerRecord            // infoHashV2 -> peerID -> record (verified full archive)
	sliceHeartbeats   map[string]map[string]map[string]peerRecord // infoHashV2 -> sliceID -> peerID -> record (verified partial slice)
	syncingHeartbeats map[string]map[string]peerRecord            // infoHashV2 -> peerID -> record (actively downloading/syncing)
	peerTTL           time.Duration
	sliceTargetBytes  int64         // 0 = DefaultSliceTargetBytes; overrideable for deterministic tests
	flushInterval     time.Duration // Debounce interval for high-frequency telemetry writes (default 30s)
	dirty             bool
	flushTimer        *time.Timer
}

// NewStore opens or initializes an OpenFace catalog directory.
func NewStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dataDir, "torrents"), 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dataDir:           dataDir,
		entries:           make(map[string]*Entry),
		jobs:              make(map[string]*ArchiveJob),
		heartbeats:        make(map[string]map[string]peerRecord),
		sliceHeartbeats:   make(map[string]map[string]map[string]peerRecord),
		syncingHeartbeats: make(map[string]map[string]peerRecord),
		peerTTL:           30 * time.Minute,
		flushInterval:     30 * time.Second,
	}
	s.sourceSalt = loadOrCreateSourceSalt(dataDir)
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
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
	if repoType == "" {
		repoType = "model"
	}
	base := strings.ToLower(repoType + ":" + strings.Trim(repoID, "/"))
	sub := strings.ToLower(strings.TrimSpace(subset))
	if sub == "" {
		return base
	}
	return base + "::" + sub
}

func (s *Store) hasVerifiedSubsetLocked(repoType, repoID string) bool {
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
	s.mu.Lock()
	defer s.mu.Unlock()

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
				if item.WebSeedBase != "" {
					existing.Manifest.WebSeeds = []string{item.WebSeedBase}
				}
				existing.UpdatedAt = now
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

		webSeeds := []string{item.WebSeedBase}
		magnet := torrentpack.BuildMagnetURI(v1Hex, v2Hex, canonicalName, torrentpack.DefaultTrackers, webSeeds)

		upstream := "https://huggingface.co/" + item.RepoID
		if item.RepoType == "dataset" {
			upstream = "https://huggingface.co/datasets/" + item.RepoID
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

		s.entries[k] = &Entry{
			Manifest:        m,
			SeederCount:     item.InitialSeeders,
			Health:          ClassifyHealth(item.InitialSeeders),
			VerifiedWitness: 0,
			HasTorrentBlob:  false,
			UpdatedAt:       now,
		}
		added++
	}
	if added > 0 || updated > 0 {
		if err := s.saveLocked(); err != nil {
			return 0, err
		}
	}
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
	if err := validateAndSanitizeManifest(&m, len(torrentBytes) > 0); err != nil {
		return nil, err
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

	if len(torrentBytes) > 0 {
		if err := validateTorrentOuterDict(torrentBytes); err != nil {
			return nil, err
		}
		v1, v2, err := torrentpack.VerifyTorrentInfoHashes(torrentBytes)
		if err != nil {
			return nil, fmt.Errorf("catalog: invalid torrent blob: %w", err)
		}
		if v2 != m.InfoHashV2 || (m.InfoHashV1 != "" && v1 != m.InfoHashV1) {
			return nil, fmt.Errorf("catalog: torrent infohash mismatch (blob=%s manifest=%s)", v2, m.InfoHashV2)
		}
		tPath := s.torrentPath(m.InfoHashV2)
		if err := writeFileAtomic(tPath, torrentBytes, 0o644); err != nil {
			return nil, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	k := entrySubsetKey(m.RepoType, m.RepoID, m.Subset)
	existing, exists := s.entries[k]
	var replacedOldHash string
	hasTorrent := len(torrentBytes) > 0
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
		sameHash := strings.EqualFold(existing.Manifest.InfoHashV2, m.InfoHashV2)
		// Stack unique verified Ed25519 attestations across multiple witnesses signing the exact same archive.
		// Keep EXISTING stored attestations first so a re-publish can never overwrite stored witness_id or
		// signed_at; only allow an in-place upgrade from legacy v1 to a cryptographically bound v2 signature
		// (which requires the real private key), and append genuinely new unique canonical keys.
		if existing.HasTorrentBlob && sameHash && len(existing.Manifest.Attestations) > 0 {
			if digest, derr := m.CanonicalDigest(); derr == nil {
				merged := make([]manifest.Attestation, 0, len(existing.Manifest.Attestations)+len(m.Attestations))
				idxByKey := make(map[[32]byte]int, len(existing.Manifest.Attestations)+len(m.Attestations))
				for _, oldAtt := range existing.Manifest.Attestations {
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
		}
		if !hasTorrent && sameHash {
			hasTorrent = existing.HasTorrentBlob
		}
		if existing.HasTorrentBlob && !sameHash && existing.Manifest.InfoHashV2 != "" {
			replacedOldHash = strings.ToLower(strings.TrimSpace(existing.Manifest.InfoHashV2))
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
			}
		}
	}

	now := time.Now().UTC()
	entry := &Entry{
		Manifest:        m,
		SeederCount:     0,
		Health:          HealthEndangered,
		VerifiedWitness: m.VerifiedWitnessCount(),
		HasTorrentBlob:  hasTorrent,
		UpdatedAt:       now.Truncate(time.Second),
	}
	if exists && existing.HasTorrentBlob && hasTorrent &&
		existing.Manifest.InfoHashV1 != "" && strings.EqualFold(existing.Manifest.InfoHashV1, m.InfoHashV1) {
		entry.TrackerSeeders = existing.TrackerSeeders
		entry.TrackerLeechers = existing.TrackerLeechers
		entry.TrackerScrapedAt = existing.TrackerScrapedAt
	}
	s.recomputeEntryHealthLocked(entry, now)
	s.entries[k] = entry
	if replacedOldHash != "" {
		s.gcUnreferencedInfoHashLocked(replacedOldHash)
	}

	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return cloneEntry(entry), nil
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
	}
	delete(s.heartbeats, ih)
	delete(s.sliceHeartbeats, ih)
	delete(s.syncingHeartbeats, ih)
	_ = os.Remove(s.torrentPath(ih))
}

// Get retrieves a catalog entry by repoType and repoID (main unsliced/full entry).
func (s *Store) Get(repoType, repoID string) (*Entry, bool) {
	return s.GetSubset(repoType, repoID, "")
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

// HasVerifiedRepo returns true if the catalog currently lists at least one verified entry
// (main archive or any subset) matching (repoType, repoID) and optional revision.
// Used by /ws/... WebSeed redirector so unindexed or delisted/takedown repos return 404.
func (s *Store) HasVerifiedRepo(repoType, repoID, rev string) bool {
	_, ok := s.MaxPadLengthForRepo(repoType, repoID, rev)
	return ok
}

// MaxPadLengthForRepo returns the maximum valid BEP-47 padding length (strictly less than the
// maximum PieceLength across matching verified entries) and whether the repo is verified.
func (s *Store) MaxPadLengthForRepo(repoType, repoID, rev string) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	wantType := strings.ToLower(strings.TrimSpace(repoType))
	if wantType == "" {
		wantType = "model"
	}
	wantRepo := strings.ToLower(strings.Trim(strings.TrimSpace(repoID), "/"))
	wantRev := strings.TrimSpace(rev)
	found := false
	var maxPiece int64
	for _, e := range s.entries {
		if !e.HasTorrentBlob {
			continue
		}
		if !strings.EqualFold(e.Manifest.RepoType, wantType) {
			continue
		}
		if strings.ToLower(strings.Trim(e.Manifest.RepoID, "/")) != wantRepo {
			continue
		}
		if wantRev == "" || strings.EqualFold(e.Manifest.Revision, wantRev) {
			found = true
			if e.Manifest.PieceLength > maxPiece {
				maxPiece = e.Manifest.PieceLength
			}
		}
	}
	if !found {
		return 0, false
	}
	if maxPiece <= 0 {
		maxPiece = 32 << 20 // canonical max piece length fallback (32 MiB)
	}
	if maxPiece > 32<<20 {
		maxPiece = 32 << 20
	}
	return maxPiece - 1, true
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
	defer s.mu.Unlock()

	k := entrySubsetKey(repoType, repoID, subset)
	e, ok := s.entries[k]
	if !ok {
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

	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return cloneEntry(e), nil
}

// Delete removes a catalog entry, its heartbeat tracking, and its local .torrent metadata blob
// (if unreferenced by any other entry). Only affects this gateway's editorial index; independent
// P2P swarms and volunteer disks are unaffected.
func (s *Store) Delete(repoType, repoID, subset string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := entrySubsetKey(repoType, repoID, subset)
	e, ok := s.entries[k]
	if !ok {
		return false, nil
	}
	ih := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
	delete(s.entries, k)
	if ih != "" {
		s.gcUnreferencedInfoHashLocked(ih)
	}

	if err := s.saveLocked(); err != nil {
		return true, err
	}
	return true, nil
}

// GetByInfoHash finds a catalog entry by infohash_v2 or infohash_v1.
func (s *Store) GetByInfoHash(infoHash string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := strings.ToLower(strings.TrimSpace(infoHash))
	for _, e := range s.entries {
		if strings.ToLower(e.Manifest.InfoHashV2) == h || strings.ToLower(e.Manifest.InfoHashV1) == h {
			return cloneEntry(e), true
		}
	}
	return nil, false
}

// ReadTorrentBytes returns the stored .torrent file for infoHashV2 if available.
func (s *Store) ReadTorrentBytes(infoHashV2 string) ([]byte, error) {
	return os.ReadFile(s.torrentPath(strings.ToLower(infoHashV2)))
}

// MissingTorrentInfoHashes returns the lowercase infohash_v2 values of catalog entries
// that claim a verified .torrent blob (HasTorrentBlob) whose raw file is not yet on disk.
// Used by independent mirrors to fetch and cryptographically verify missing .torrent blobs.
func (s *Store) MissingTorrentInfoHashes() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[string]bool)
	var missing []string
	for _, e := range s.entries {
		if !e.HasTorrentBlob {
			continue
		}
		ih := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
		if len(ih) != 64 || seen[ih] {
			continue
		}
		seen[ih] = true
		if fi, err := os.Stat(s.torrentPath(ih)); err != nil || !fi.Mode().IsRegular() || fi.Size() == 0 {
			missing = append(missing, ih)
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
	defer s.mu.Unlock()
	tPath := s.torrentPath(want)
	if err := writeFileAtomic(tPath, raw, 0o644); err != nil {
		return err
	}
	changed := false
	for _, e := range s.entries {
		if strings.EqualFold(e.Manifest.InfoHashV2, want) && !e.HasTorrentBlob {
			e.HasTorrentBlob = true
			changed = true
		}
	}
	if changed {
		return s.saveLocked()
	}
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
	org := strings.ToLower(strings.TrimSpace(f.Org))
	format := strings.ToLower(strings.TrimSpace(f.Format))
	status := strings.ToLower(strings.TrimSpace(f.Status))
	if f.VerifiedOnly {
		status = "verified"
	}

	type scoredEntry struct {
		entry *Entry
		score int
	}
	var matched []scoredEntry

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
		if f.OfficialOnly && !IsOfficialOrg(e.Manifest.RepoID) {
			continue
		}
		if f.Health != "" && !strings.EqualFold(string(e.Health), f.Health) {
			continue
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
		if org != "" && !strings.EqualFold(repoOrgPrefix(e.Manifest.RepoID), org) {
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
		matched = append(matched, scoredEntry{entry: cloneEntry(e), score: score})
	}

	sortMode := strings.ToLower(strings.TrimSpace(f.SortBy))
	if sortMode == "" && len(tokens) > 0 {
		sortMode = "relevance"
	}

	tieBreak := func(a, b *Entry) bool {
		if a.HasTorrentBlob != b.HasTorrentBlob {
			return a.HasTorrentBlob
		}
		if a.Manifest.Tier != b.Manifest.Tier {
			return a.Manifest.Tier < b.Manifest.Tier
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
		// Default "endangered": Verified archives first, then Tier-0, then lowest bottleneck replication,
		// then lowest slice coverage percentage so volunteers rescue endangered slices first.
		sort.Slice(matched, func(i, j int) bool {
			a, b := matched[i].entry, matched[j].entry
			if a.HasTorrentBlob != b.HasTorrentBlob {
				return a.HasTorrentBlob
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
			if a.Manifest.RepoID != b.Manifest.RepoID {
				return a.Manifest.RepoID < b.Manifest.RepoID
			}
			return a.Manifest.Subset < b.Manifest.Subset
		})
	}

	if f.DedupeRepos && len(matched) > 1 {
		seenIdx := make(map[string]int, len(matched))
		deduped := make([]scoredEntry, 0, len(matched))
		for _, se := range matched {
			rk := entryKey(se.entry.Manifest.RepoType, se.entry.Manifest.RepoID)
			if idx, exists := seenIdx[rk]; exists {
				deduped[idx].entry.SubsetCount++
				continue
			}
			se.entry.SubsetCount = 1
			seenIdx[rk] = len(deduped)
			deduped = append(deduped, se)
		}
		for i := range deduped {
			if deduped[i].entry.SubsetCount <= 1 {
				deduped[i].entry.SubsetCount = 0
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
	end := start + limit
	if end > total {
		end = total
	}

	items := make([]*Entry, 0, end-start)
	for _, se := range matched[start:end] {
		if f.Slim {
			se.entry.Manifest.Files = nil
			if !f.IncludeSlices && se.entry.SliceHealth != nil {
				se.entry.SliceHealth.Slices = nil
			}
		}
		items = append(items, se.entry)
	}

	totalPages := 1
	if total > 0 && limit > 0 {
		totalPages = (total + limit - 1) / limit
	}
	page := 1
	if limit > 0 {
		page = (offset / limit) + 1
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

// RecordHeartbeatV3 extends RecordHeartbeatFromSource with syncingHashes (archives currently
// downloading or queued in a watch-dir that are not yet 100% verified on disk). Syncing peers
// remain counted in active_seed_nodes and populate Entry.SyncingCount, but never inflate
// verified seeder_count or mask truly 0-copy endangered archives.
func (s *Store) RecordHeartbeatV3(peerID, region, sourceIP string, infoHashes []string, sliceReports []SliceReport, syncingHashes []string) int {
	peerID = strings.TrimSpace(peerID)
	if peerID == "" || len(peerID) > 128 || (len(infoHashes) == 0 && len(sliceReports) == 0 && len(syncingHashes) == 0) {
		return 0
	}
	region = strings.TrimSpace(region)
	if len(region) > 64 {
		region = region[:64]
	}
	if len(infoHashes) > 500 {
		infoHashes = infoHashes[:500]
	}
	if len(sliceReports) > 500 {
		sliceReports = sliceReports[:500]
	}
	if len(syncingHashes) > 500 {
		syncingHashes = syncingHashes[:500]
	}
	sourceKey := hashSourceSubnet(s.sourceSalt, sourceIP)

	s.mu.Lock()
	defer s.mu.Unlock()

	known := make(map[string]*Entry, len(s.entries))
	for _, e := range s.entries {
		if e.HasTorrentBlob && e.Manifest.InfoHashV2 != "" {
			known[strings.ToLower(e.Manifest.InfoHashV2)] = e
		} else if !e.HasTorrentBlob && (e.SeederCount != 0 || e.SyncingCount != 0) {
			// Ensure unindexed placeholder targets never report synthetic seeder counts.
			e.SeederCount = 0
			e.SyncingCount = 0
			e.Health = ClassifyHealth(0)
			if e.Manifest.InfoHashV2 != "" {
				lh := strings.ToLower(e.Manifest.InfoHashV2)
				delete(s.heartbeats, lh)
				delete(s.sliceHeartbeats, lh)
				delete(s.syncingHeartbeats, lh)
			}
		}
	}

	const (
		maxPeersPerHash   = 5000
		maxPeersPerSlice  = 2000
		maxPeersPerSubnet = 4 // caps distinct peer_ids per /24 or /48 subnet to block table-fill OOM/eviction
	)
	now := time.Now().UTC()
	cutoff := now.Add(-s.peerTTL)
	touched := make(map[string]*Entry)
	verifiedSet := make(map[string]bool, len(infoHashes))
	for _, ih := range infoHashes {
		h := strings.ToLower(strings.TrimSpace(ih))
		entry, exists := known[h]
		if !exists {
			continue
		}
		verifiedSet[h] = true
		if s.heartbeats[h] == nil {
			s.heartbeats[h] = make(map[string]peerRecord)
		}
		if !canAcceptPeerRecord(s.heartbeats[h], peerID, sourceKey, cutoff, maxPeersPerHash, maxPeersPerSubnet) {
			continue
		}
		s.heartbeats[h][peerID] = peerRecord{
			PeerID:    peerID,
			Region:    region,
			SourceKey: sourceKey,
			LastSeen:  now,
			InfoHash2: h,
		}
		touched[h] = entry
		// Transition cleanly from syncing -> verified complete immediately.
		if sp := s.syncingHeartbeats[h]; sp != nil {
			delete(sp, peerID)
			if len(sp) == 0 {
				delete(s.syncingHeartbeats, h)
			}
		}
	}

	for _, ih := range syncingHashes {
		h := strings.ToLower(strings.TrimSpace(ih))
		entry, exists := known[h]
		if !exists || verifiedSet[h] {
			continue
		}
		if s.syncingHeartbeats[h] == nil {
			s.syncingHeartbeats[h] = make(map[string]peerRecord)
		}
		if !canAcceptPeerRecord(s.syncingHeartbeats[h], peerID, sourceKey, cutoff, maxPeersPerHash, maxPeersPerSubnet) {
			continue
		}
		s.syncingHeartbeats[h][peerID] = peerRecord{
			PeerID:    peerID,
			Region:    region,
			SourceKey: sourceKey,
			LastSeen:  now,
			InfoHash2: h,
		}
		touched[h] = entry
		// If this peer explicitly says it is syncing (not yet verified), clear any stale
		// pre-v0.3.3 optimistic full-seeder record for the same (hash, peerID).
		if hp := s.heartbeats[h]; hp != nil {
			delete(hp, peerID)
			if len(hp) == 0 {
				delete(s.heartbeats, h)
			}
		}
	}

	validSlicesCache := make(map[string]map[string]bool)
	for _, rep := range sliceReports {
		h := strings.ToLower(strings.TrimSpace(rep.InfoHash))
		entry, exists := known[h]
		if !exists || len(rep.SliceIDs) == 0 {
			continue
		}
		validSlices, cached := validSlicesCache[h]
		if !cached {
			validSlices = s.validSliceIDsLocked(entry)
			validSlicesCache[h] = validSlices
		}
		if len(validSlices) == 0 {
			continue
		}
		ids := rep.SliceIDs
		if len(ids) > 256 {
			ids = ids[:256]
		}
		if s.sliceHeartbeats[h] == nil {
			s.sliceHeartbeats[h] = make(map[string]map[string]peerRecord)
		}
		for _, rawID := range ids {
			sid := strings.TrimSpace(rawID)
			if !validSlices[sid] {
				continue
			}
			if s.sliceHeartbeats[h][sid] == nil {
				s.sliceHeartbeats[h][sid] = make(map[string]peerRecord)
			}
			if !canAcceptPeerRecord(s.sliceHeartbeats[h][sid], peerID, sourceKey, cutoff, maxPeersPerSlice, maxPeersPerSubnet) {
				continue
			}
			s.sliceHeartbeats[h][sid][peerID] = peerRecord{
				PeerID:    peerID,
				Region:    region,
				SourceKey: sourceKey,
				LastSeen:  now,
				InfoHash2: h,
			}
			touched[h] = entry
		}
	}

	updated := 0
	for _, e := range touched {
		prevSeeders := e.SeederCount
		prevSyncing := e.SyncingCount
		prevCovered := 0
		if e.SliceHealth != nil {
			prevCovered = e.SliceHealth.CoveredSlices
		}
		s.recomputeEntryHealthLocked(e, now)
		if e.SeederCount != prevSeeders || e.SyncingCount != prevSyncing || (e.SliceHealth != nil && e.SliceHealth.CoveredSlices != prevCovered) {
			e.UpdatedAt = now.Truncate(time.Second)
		}
		if e.SeederCount > 0 || e.SyncingCount > 0 || (e.SliceHealth != nil && e.SliceHealth.CoveredSlices > 0) {
			updated++
		}
	}
	if len(touched) > 0 {
		s.markDirtyLocked()
	}
	return updated
}

func canAcceptPeerRecord(m map[string]peerRecord, peerID, sourceKey string, cutoff time.Time, maxTotal, maxPerSubnet int) bool {
	if _, exists := m[peerID]; exists {
		return true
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

func (s *Store) validSliceIDsLocked(e *Entry) map[string]bool {
	slices, _ := s.computeEntrySlicesLocked(e)
	out := make(map[string]bool, len(slices))
	for _, sl := range slices {
		out[sl.SliceID] = true
	}
	return out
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
func (s *Store) recomputeEntryHealthLocked(e *Entry, now time.Time) {
	if !e.HasTorrentBlob {
		e.SeederCount = 0
		e.SyncingCount = 0
		e.Health = ClassifyHealth(0)
		e.SliceHealth = nil
		return
	}
	h := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
	cutoff := now.Add(-s.peerTTL)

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
	e.SyncingCount = len(syncingPeers)

	// 2. Prune slice peers and compute per-slice replication.
	slices, sliceTarget := s.computeEntrySlicesLocked(e)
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
		ts, tl := s.freshTrackerCountsLocked(e, now)
		if ts == 0 && tl == 0 && !e.TrackerScrapedAt.IsZero() && now.Sub(e.TrackerScrapedAt) > trackerScrapeTTL {
			e.TrackerSeeders = 0
			e.TrackerLeechers = 0
		}
		effSeeders := len(fullPeers)
		if ts > effSeeders {
			effSeeders = ts
		}
		e.SeederCount = effSeeders
		e.Health = ClassifyHealth(e.SeederCount)
		e.SliceHealth = &SliceHealth{
			SliceSizeBytes:  e.Manifest.TotalSizeBytes,
			TotalSlices:     1,
			CoveredSlices:   boolToInt(effSeeders > 0),
			CoveragePct:     boolToInt(effSeeders > 0) * 100,
			CoveredBytes:    int64(boolToInt(effSeeders > 0)) * e.Manifest.TotalSizeBytes,
			FullSeeders:     len(fullPeers),
			MinSliceSeeders: len(fullPeers),
			MaxSliceSeeders: len(fullPeers),
		}
		return
	}

	sh := &SliceHealth{
		SliceSizeBytes: sliceTarget,
		TotalSlices:    len(slices),
		FullSeeders:    len(fullPeers),
		Slices:         slices,
	}

	var totalBytes int64
	minRep := -1
	maxRep := 0
	for i := range sh.Slices {
		sl := &sh.Slices[i]
		totalBytes += sl.SizeBytes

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
		if minRep < 0 || count < minRep {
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

	e.SliceHealth = sh
	// Effective archive replication equals max(heartbeat bottleneck replication, live BitTorrent tracker
	// full-seeder count). A BitTorrent tracker "seeder" holds 100% of pieces, so 2-minute heartbeats
	// from openface-seeder nodes never wipe out qBittorrent/Transmission/aria2c/CLI P2P seeders.
	ts, tl := s.freshTrackerCountsLocked(e, now)
	if ts == 0 && tl == 0 && !e.TrackerScrapedAt.IsZero() && now.Sub(e.TrackerScrapedAt) > trackerScrapeTTL {
		e.TrackerSeeders = 0
		e.TrackerLeechers = 0
	}
	effSeeders := sh.MinSliceSeeders
	if ts > effSeeders {
		effSeeders = ts
	}
	e.SeederCount = effSeeders
	e.Health = ClassifyHealth(e.SeederCount)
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

// SubmitArchiveJob enqueues a user-submitted Hugging Face repo for distributed streaming indexing.
func (s *Store) SubmitArchiveJob(repoType, repoID, revision, submittedBy string) (*ArchiveJob, error) {
	return s.SubmitArchiveJobFromSource(repoType, repoID, revision, submittedBy, "")
}

// SubmitArchiveJobFromSource enforces per-subnet active job quotas (max 5 active jobs per /24 or /48),
// deduplicates active jobs, and rejects repositories already verified at the same revision.
func (s *Store) SubmitArchiveJobFromSource(repoType, repoID, revision, submittedBy, sourceIP string) (*ArchiveJob, error) {
	repoID = strings.Trim(strings.TrimSpace(repoID), "/")
	parts := strings.Split(repoID, "/")
	if len(parts) != 2 || !isSafeRepoPart(parts[0]) || !isSafeRepoPart(parts[1]) {
		return nil, errors.New("catalog: repo_id must be a valid org/name identifier")
	}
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
	if len(revision) > 128 || strings.Contains(revision, "..") || strings.ContainsAny(revision, "/\\?#@\r\n\t ") {
		return nil, errors.New("catalog: invalid revision identifier")
	}
	submittedBy = strings.TrimSpace(submittedBy)
	if len(submittedBy) > 64 {
		submittedBy = submittedBy[:64]
	}
	sourceKey := hashSourceSubnet(s.sourceSalt, sourceIP)

	s.mu.Lock()
	defer s.mu.Unlock()

	// Reject redundant submissions for repositories already verified at the exact same revision.
	if existingEntry, ok := s.entries[entryKey(repoType, repoID)]; ok && existingEntry.HasTorrentBlob {
		if revision == "main" || strings.EqualFold(existingEntry.Manifest.Revision, revision) {
			return nil, fmt.Errorf("catalog: %s is already cryptographically indexed and verified (rev=%s)",
				repoID, existingEntry.Manifest.Revision)
		}
	}

	activeQueued := 0
	sourceQueued := 0
	// Deduplicate active queued/indexing submissions for the exact same repo@revision.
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
				return &cp, nil
			}
		}
	}
	if sourceKey != "" && sourceQueued >= 5 {
		return nil, errors.New("catalog: too many active archive jobs from your network (max 5 concurrent); wait for queued jobs to finish")
	}
	if activeQueued >= 200 {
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
	idSum := sha256.Sum256([]byte(fmt.Sprintf("%s:%s@%s:%d", repoType, repoID, revision, now.UnixNano())))
	job := &ArchiveJob{
		ID:          hex.EncodeToString(idSum[:8]),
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
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	cp := *job
	return &cp, nil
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
	now := time.Now().UTC()
	cutoff := now.Add(-s.peerTTL)

	for _, e := range s.entries {
		st.TotalRepos++
		if e.HasTorrentBlob {
			st.VerifiedRepos++
			st.VerifiedBytes += e.Manifest.TotalSizeBytes
			ts, tl := s.freshTrackerCountsLocked(e, now)
			if ts > st.MaxSwarmSeeders {
				st.MaxSwarmSeeders = ts
			}
			st.ActiveSwarmSeeders += ts
			st.ActiveSwarmLeechers += tl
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
				uniquePeers[peerCountKey(pid, rec)] = true
			}
		}
	}
	st.ActiveSeedNodes = len(uniquePeers)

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
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, k := range keys {
		if err := enc.Encode(cloneEntry(s.entries[k])); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// ImportSnapshotJSONL merges a catalog JSONL snapshot from an upstream OpenFace mirror,
// enabling hot-standby mirror replication and anti-shutdown resilience.
func (s *Store) ImportSnapshotJSONL(jsonlData []byte) (int, error) {
	return s.ImportSnapshotJSONLVerified(jsonlData, nil, false, false)
}

// ImportSnapshotJSONLVerified merges an upstream JSONL snapshot while optionally enforcing
// Ed25519 trusted-witness verification (preventing mirror poisoning) and reconciling upstream
// removals/takedowns (cleaning up delisted entries, .torrent blobs, and heartbeats).
func (s *Store) ImportSnapshotJSONLVerified(jsonlData []byte, trustedWitnesses map[string]bool, enforceWitness bool, reconcileRemovals bool) (int, error) {
	lines := strings.Split(strings.TrimSpace(string(jsonlData)), "\n")
	s.mu.Lock()
	defer s.mu.Unlock()

	imported := 0
	seenKeys := make(map[string]bool, len(lines))
	now := time.Now().UTC()

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var incoming Entry
		if err := json.Unmarshal([]byte(line), &incoming); err != nil {
			continue
		}
		if incoming.Manifest.RepoID == "" || incoming.Manifest.InfoHashV2 == "" {
			continue
		}
		if err := validateAndSanitizeManifest(&incoming.Manifest, incoming.HasTorrentBlob); err != nil {
			continue
		}
		if incoming.Manifest.RepoType == "" {
			incoming.Manifest.RepoType = "model"
		}
		if enforceWitness && incoming.HasTorrentBlob {
			if _, ok := incoming.Manifest.VerifyTrustedWitness(trustedWitnesses); !ok {
				continue
			}
		}

		k := entrySubsetKey(incoming.Manifest.RepoType, incoming.Manifest.RepoID, incoming.Manifest.Subset)
		seenKeys[k] = true

		var replacedOldHash string
		if existing, ok := s.entries[k]; ok {
			// Never let an unverified placeholder overwrite a locally verified entry.
			if existing.HasTorrentBlob && !incoming.HasTorrentBlob {
				continue
			}
			if existing.HasTorrentBlob && !strings.EqualFold(existing.Manifest.InfoHashV2, incoming.Manifest.InfoHashV2) {
				replacedOldHash = strings.ToLower(strings.TrimSpace(existing.Manifest.InfoHashV2))
			}
		}

		incoming.Health = ClassifyHealth(incoming.SeederCount)
		incoming.VerifiedWitness = incoming.Manifest.VerifiedWitnessCount()
		cp := incoming
		if cp.HasTorrentBlob && cp.SliceHealth == nil {
			s.recomputeEntryHealthLocked(&cp, now)
		}
		s.entries[k] = &cp
		if replacedOldHash != "" {
			s.gcUnreferencedInfoHashLocked(replacedOldHash)
		}
		imported++
	}

	removed := 0
	if reconcileRemovals && imported > 0 {
		for k, e := range s.entries {
			if seenKeys[k] {
				continue
			}
			ih := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
			delete(s.entries, k)
			if ih != "" {
				s.gcUnreferencedInfoHashLocked(ih)
			}
			removed++
		}
	}

	if imported > 0 || removed > 0 {
		if err := s.saveLocked(); err != nil {
			return imported, err
		}
	}
	return imported, nil
}

// ClaimNextArchiveJob atomically claims the oldest queued archival job for a distributed worker.
func (s *Store) ClaimNextArchiveJob(workerID string) (*ArchiveJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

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
		return nil, false
	}
	oldest.Status = "indexing"
	oldest.SubmittedBy = workerID
	oldest.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	_ = s.saveLocked()
	cp := *oldest
	return &cp, true
}

// CompleteArchiveJob records the final outcome of a claimed archival job.
func (s *Store) CompleteArchiveJob(jobID, status, errMsg string) (*ArchiveJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("catalog: archive job %q not found", jobID)
	}
	if status != "completed" && status != "failed" {
		status = "completed"
	}
	j.Status = status
	j.Error = errMsg
	j.UpdatedAt = time.Now().UTC().Truncate(time.Second)
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	cp := *j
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
		s.markDirtyLocked()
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
	prunedPlaceholder := false
	for k, e := range s.entries {
		if !e.HasTorrentBlob && e.Manifest.Subset == "" && s.hasVerifiedSubsetLocked(e.Manifest.RepoType, e.Manifest.RepoID) {
			delete(s.entries, k)
			prunedPlaceholder = true
			continue
		}
		e.VerifiedWitness = e.Manifest.VerifiedWitnessCount()
		if e.HasTorrentBlob {
			// Ensure verified entries always have up-to-date SliceHealth and witness counts after upgrades/restarts.
			if len(s.heartbeats) > 0 || len(s.sliceHeartbeats) > 0 || len(s.syncingHeartbeats) > 0 || e.SliceHealth == nil {
				s.recomputeEntryHealthLocked(e, now)
			}
		} else {
			e.SeederCount = 0
			e.SyncingCount = 0
			e.Health = ClassifyHealth(0)
			e.SliceHealth = nil
		}
	}
	if prunedPlaceholder {
		_ = s.saveLocked()
	}
	return nil
}

// Flush persists any debounced telemetry updates (heartbeats / tracker scrapes) immediately.
// Safe to call concurrently and during graceful server shutdown.
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	if !s.dirty {
		return nil
	}
	return s.saveLocked()
}

func (s *Store) markDirtyLocked() {
	s.dirty = true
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

func (s *Store) saveLocked() error {
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	st := persistedState{
		Entries:           s.entries,
		Jobs:              s.jobs,
		Heartbeats:        s.heartbeats,
		SliceHeartbeats:   s.sliceHeartbeats,
		SyncingHeartbeats: s.syncingHeartbeats,
	}
	// Compact JSON cuts catalog.json size ~45% and serialization CPU ~3x at 1,000-10,000+ repos.
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.statePath(), raw, 0o644); err != nil {
		return err
	}
	s.dirty = false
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
	cp := *e
	cp.SliceHealth = cloneSliceHealth(e.SliceHealth)
	cp.VerifiedOrg = IsOfficialOrg(e.Manifest.RepoID)
	cp.FileCount = len(e.Manifest.Files)
	eff := manifest.EffectiveSecurity(e.Manifest)
	cp.HasPickleFiles = eff.HasPickleFiles
	cp.HasPythonCode = eff.HasPythonCode
	if len(eff.PythonFiles) > 0 {
		cp.PythonFiles = append([]string(nil), eff.PythonFiles...)
	} else {
		cp.PythonFiles = nil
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

// validateAndSanitizeManifest rejects poisoned manifests (bad repo IDs/types, file paths,
// SSRF/non-HTTPS WebSeeds, mismatched magnets, negative sizes, invalid SHA-256 digests) and
// strips forged or duplicate Ed25519 attestations using a single CanonicalDigest calculation.
func validateAndSanitizeManifest(m *manifest.Manifest, hasTorrent bool) error {
	repoParts := strings.Split(strings.Trim(strings.TrimSpace(m.RepoID), "/"), "/")
	if len(repoParts) != 2 || !isSafeRepoPart(repoParts[0]) || !isSafeRepoPart(repoParts[1]) {
		return fmt.Errorf("catalog: invalid repo_id %q (must be org/name using [A-Za-z0-9._-])", m.RepoID)
	}
	m.RepoID = repoParts[0] + "/" + repoParts[1]
	if m.RepoType != "" && m.RepoType != "model" && m.RepoType != "dataset" {
		return fmt.Errorf("catalog: invalid repo_type %q", m.RepoType)
	}
	if m.Subset != "" {
		cleanSub := torrentpack.SanitizeSubsetLabel(m.Subset)
		if cleanSub == "" || len(cleanSub) > 80 {
			return errors.New("catalog: invalid subset label")
		}
		m.Subset = cleanSub
	}
	if len(m.Files) > 250_000 {
		return errors.New("catalog: manifest exceeds maximum 250,000 files")
	}
	if len(m.Attestations) > manifest.MaxAttestations {
		return fmt.Errorf("catalog: manifest exceeds maximum %d attestations", manifest.MaxAttestations)
	}
	if m.TotalSizeBytes < 0 {
		return errors.New("catalog: negative total_size_bytes")
	}
	if hasTorrent {
		ih := strings.ToLower(strings.TrimSpace(m.InfoHashV2))
		if !isHex64Lower(ih) {
			return errors.New("catalog: verified manifest requires 64-hex infohash_v2")
		}
		m.InfoHashV2 = ih
		if m.MagnetURI != "" {
			if !strings.HasPrefix(m.MagnetURI, "magnet:?") || !strings.Contains(strings.ToLower(m.MagnetURI), ih) {
				return errors.New("catalog: magnet_uri does not match manifest infohash_v2")
			}
		}
	}
	if len(m.WebSeeds) > 16 {
		return errors.New("catalog: manifest exceeds maximum 16 webseeds")
	}
	for _, ws := range m.WebSeeds {
		if !isSafePublicWebSeedURL(ws) {
			return fmt.Errorf("catalog: unsafe or non-HTTPS webseed URL %q", ws)
		}
	}
	if len(m.Trackers) > 32 {
		return errors.New("catalog: manifest exceeds maximum 32 trackers")
	}
	for _, f := range m.Files {
		if f.Path == "" || strings.Contains(f.Path, "..") || strings.ContainsAny(f.Path, "\\\r\n") {
			return fmt.Errorf("catalog: unsafe file path %q", f.Path)
		}
		if f.SizeBytes < 0 {
			return fmt.Errorf("catalog: negative size for file %q", f.Path)
		}
		if f.SHA256 != "" && !isHex64Lower(strings.ToLower(f.SHA256)) {
			return fmt.Errorf("catalog: invalid SHA-256 digest for file %q", f.Path)
		}
	}
	// Strip forged, non-canonical, small-order, or duplicate Ed25519 attestations with a single CanonicalDigest calculation.
	if len(m.Attestations) > 0 {
		digest, err := m.CanonicalDigest()
		if err != nil {
			return fmt.Errorf("catalog: manifest digest error: %w", err)
		}
		valid := make([]manifest.Attestation, 0, len(m.Attestations))
		seen := make(map[[32]byte]bool, len(m.Attestations))
		for _, att := range m.Attestations {
			pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
			if !ok || seen[pk] {
				continue
			}
			if manifest.VerifyAttestationWithDigest(att, digest) {
				seen[pk] = true
				att.PublicKeyHex = hex.EncodeToString(pk[:])
				valid = append(valid, att)
			}
		}
		m.Attestations = valid
	}
	return nil
}

// validateTorrentOuterDict inspects outer .torrent metadata (url-list, httpseeds, announce,
// announce-list) to prevent SSRF or internal tracker injection into verified infohashes.
func validateTorrentOuterDict(raw []byte) error {
	val, err := bencode.Unmarshal(raw)
	if err != nil {
		return fmt.Errorf("catalog: invalid torrent bencode: %w", err)
	}
	root, ok := val.(map[string]any)
	if !ok {
		return errors.New("catalog: torrent root must be a dictionary")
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
		u, err := url.Parse(strings.TrimSpace(rawURL))
		if err != nil || u.Host == "" || u.User != nil {
			return fmt.Errorf("catalog: malformed torrent tracker URL %q", rawURL)
		}
		if u.Scheme != "udp" && u.Scheme != "https" && u.Scheme != "http" {
			return fmt.Errorf("catalog: unsupported torrent tracker scheme %q", u.Scheme)
		}
		host := strings.ToLower(u.Hostname())
		if host == "" || host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
			return fmt.Errorf("catalog: unsafe torrent tracker host %q", host)
		}
		if ip := net.ParseIP(host); ip != nil && isPrivateOrReservedIP(ip) {
			return fmt.Errorf("catalog: private torrent tracker IP %q", host)
		}
		return nil
	}
	if ann, ok := root["announce"].([]byte); ok && len(ann) > 0 {
		if err := checkTracker(string(ann)); err != nil {
			return err
		}
	}
	if tiers, ok := root["announce-list"].([]any); ok {
		for _, tier := range tiers {
			list, ok := tier.([]any)
			if !ok {
				continue
			}
			for _, item := range list {
				if b, ok := item.([]byte); ok && len(b) > 0 {
					if err := checkTracker(string(b)); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func isSafePublicWebSeedURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return false
	}
	if ip := net.ParseIP(host); ip != nil && isPrivateOrReservedIP(ip) {
		return false
	}
	return true
}

func isPrivateOrReservedIP(ip net.IP) bool {
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast()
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
