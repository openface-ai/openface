// Package catalog manages the OpenFace repository index, Swarm Health tracking,
// endangered-first auto-seeder prioritization, on-demand archive queue, and
// downloadable full-catalog snapshots.
package catalog

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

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
	Manifest        manifest.Manifest `json:"manifest"`
	SeederCount     int               `json:"seeder_count"`
	Health          HealthStatus      `json:"health"`
	VerifiedWitness int               `json:"verified_witnesses"`
	HasTorrentBlob  bool              `json:"has_torrent_blob"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// ArchiveJob tracks community submissions to archive any Hugging Face repo ("Wayback Machine for AI").
type ArchiveJob struct {
	ID          string    `json:"id"`
	RepoID      string    `json:"repo_id"`
	RepoType    string    `json:"repo_type"`
	Revision    string    `json:"revision"`
	SubmittedBy string    `json:"submitted_by,omitempty"`
	Status      string    `json:"status"` // "queued", "indexing", "completed", "failed"
	Error       string    `json:"error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Stats summarizes global OpenFace archival health for the public dashboard.
type Stats struct {
	TotalRepos       int   `json:"total_repos"`
	VerifiedRepos    int   `json:"verified_repos"`
	PendingTargets   int   `json:"pending_targets"`
	TotalModels      int   `json:"total_models"`
	TotalDatasets    int   `json:"total_datasets"`
	TotalBytes       int64 `json:"total_bytes"`
	VerifiedBytes    int64 `json:"verified_bytes"`
	EndangeredCount  int   `json:"endangered_count"`
	VulnerableCount  int   `json:"vulnerable_count"`
	ImmortalCount    int   `json:"immortal_count"`
	ActiveSeedNodes  int   `json:"active_seed_nodes"`
	QueuedJobs       int   `json:"queued_jobs"`
	Tier0CoveragePct int   `json:"tier0_coverage_pct"`
}

// QueryFilters controls catalog search and filtering.
type QueryFilters struct {
	Query    string
	RepoType string // "", "model", "dataset"
	Health   string // "", "endangered", "vulnerable", "immortal"
	Tier     int    // -1 = all
	License  string
	SortBy   string // "endangered", "size_desc", "size_asc", "seeders_desc", "recent"
	Limit    int
}

type peerRecord struct {
	PeerID    string
	Region    string
	LastSeen  time.Time
	InfoHash2 string
}

type persistedState struct {
	Entries map[string]*Entry      `json:"entries"`
	Jobs    map[string]*ArchiveJob `json:"jobs"`
}

// Store is a thread-safe, file-backed catalog and Swarm Health engine.
type Store struct {
	mu         sync.RWMutex
	dataDir    string
	entries    map[string]*Entry      // key: repoType + ":" + repoID
	jobs       map[string]*ArchiveJob // key: job ID
	heartbeats map[string]map[string]peerRecord // infoHashV2 -> peerID -> record
	peerTTL    time.Duration
}

// NewStore opens or initializes an OpenFace catalog directory.
func NewStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dataDir, "torrents"), 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dataDir:    dataDir,
		entries:    make(map[string]*Entry),
		jobs:       make(map[string]*ArchiveJob),
		heartbeats: make(map[string]map[string]peerRecord),
		peerTTL:    30 * time.Minute,
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func entryKey(repoType, repoID string) string {
	if repoType == "" {
		repoType = "model"
	}
	return strings.ToLower(repoType + ":" + strings.Trim(repoID, "/"))
}

// SeedFromFile loads curated Noah's Ark entries when the store is empty.
func (s *Store) SeedFromFile(seedJSONPath string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.entries) > 0 {
		return 0, nil
	}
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
	for _, item := range seeds {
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

		s.entries[entryKey(item.RepoType, item.RepoID)] = &Entry{
			Manifest:        m,
			SeederCount:     item.InitialSeeders,
			Health:          ClassifyHealth(item.InitialSeeders),
			VerifiedWitness: 0,
			HasTorrentBlob:  false,
			UpdatedAt:       now,
		}
		added++
	}
	if err := s.saveLocked(); err != nil {
		return 0, err
	}
	return added, nil
}

// UpsertManifest stores or updates a verified OpenFace archive manifest and optional raw .torrent bytes.
func (s *Store) UpsertManifest(m manifest.Manifest, torrentBytes []byte) (*Entry, error) {
	if m.RepoID == "" || m.InfoHashV2 == "" {
		return nil, errors.New("catalog: manifest requires repo_id and infohash_v2")
	}
	if m.RepoType == "" {
		m.RepoType = "model"
	}
	if m.SchemaVersion == "" {
		m.SchemaVersion = manifest.SchemaVersion
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC().Truncate(time.Second)
	}

	if len(torrentBytes) > 0 {
		v1, v2, err := torrentpack.VerifyTorrentInfoHashes(torrentBytes)
		if err != nil {
			return nil, fmt.Errorf("catalog: invalid torrent blob: %w", err)
		}
		if v2 != m.InfoHashV2 || (m.InfoHashV1 != "" && v1 != m.InfoHashV1) {
			return nil, fmt.Errorf("catalog: torrent infohash mismatch (blob=%s manifest=%s)", v2, m.InfoHashV2)
		}
		tPath := s.torrentPath(m.InfoHashV2)
		if err := os.WriteFile(tPath, torrentBytes, 0o644); err != nil {
			return nil, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	k := entryKey(m.RepoType, m.RepoID)
	existing, exists := s.entries[k]
	seeders := 1
	hasTorrent := len(torrentBytes) > 0
	if exists {
		// Preserve existing human summary and tier when a fresh HF index replaces a curated Ark target.
		if m.Summary == "" {
			m.Summary = existing.Manifest.Summary
		}
		if existing.Manifest.Tier == 0 {
			m.Tier = 0
		}
		seeders = existing.SeederCount
		if seeders == 0 {
			seeders = 0 // Truthful until real seeder heartbeats or tracker scrapes report peers.
		}
		if !hasTorrent {
			hasTorrent = existing.HasTorrentBlob
		}
	} else {
		seeders = 0
	}

	entry := &Entry{
		Manifest:        m,
		SeederCount:     seeders,
		Health:          ClassifyHealth(seeders),
		VerifiedWitness: m.VerifiedWitnessCount(),
		HasTorrentBlob:  hasTorrent,
		UpdatedAt:       time.Now().UTC().Truncate(time.Second),
	}
	s.entries[k] = entry

	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return cloneEntry(entry), nil
}

// Get retrieves a catalog entry by repoType and repoID.
func (s *Store) Get(repoType, repoID string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.entries[entryKey(repoType, repoID)]
	if !ok {
		return nil, false
	}
	return cloneEntry(e), true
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

// Search filters and ranks archived repositories.
func (s *Store) Search(f QueryFilters) []*Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	q := strings.ToLower(strings.TrimSpace(f.Query))
	lic := strings.ToLower(strings.TrimSpace(f.License))
	var out []*Entry

	for _, e := range s.entries {
		if f.RepoType != "" && !strings.EqualFold(e.Manifest.RepoType, f.RepoType) {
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
		if q != "" && !matchesQuery(e, q) {
			continue
		}
		out = append(out, cloneEntry(e))
	}

	switch f.SortBy {
	case "size_desc":
		sort.Slice(out, func(i, j int) bool { return out[i].Manifest.TotalSizeBytes > out[j].Manifest.TotalSizeBytes })
	case "size_asc":
		sort.Slice(out, func(i, j int) bool { return out[i].Manifest.TotalSizeBytes < out[j].Manifest.TotalSizeBytes })
	case "seeders_desc":
		sort.Slice(out, func(i, j int) bool { return out[i].SeederCount > out[j].SeederCount })
	case "recent":
		sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	default:
		// Default "endangered": Verified real archives first, then Tier-0 lowest seeder count first.
		sort.Slice(out, func(i, j int) bool {
			if out[i].HasTorrentBlob != out[j].HasTorrentBlob {
				return out[i].HasTorrentBlob
			}
			if out[i].Manifest.Tier != out[j].Manifest.Tier {
				return out[i].Manifest.Tier < out[j].Manifest.Tier
			}
			if out[i].SeederCount != out[j].SeederCount {
				return out[i].SeederCount < out[j].SeederCount
			}
			return out[i].Manifest.RepoID < out[j].Manifest.RepoID
		})
	}

	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out
}

// RecordHeartbeat updates live swarm health when a volunteer openface-seeder reports active infohashes.
// Only infohashes present in the catalog are tracked (preventing unbounded memory flooding), and
// expired peers are pruned so SeederCount accurately reflects live redundancy for self-healing.
func (s *Store) RecordHeartbeat(peerID, region string, infoHashes []string) int {
	peerID = strings.TrimSpace(peerID)
	if peerID == "" || len(peerID) > 128 || len(infoHashes) == 0 {
		return 0
	}
	if len(infoHashes) > 500 {
		infoHashes = infoHashes[:500]
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	known := make(map[string]*Entry, len(s.entries))
	for _, e := range s.entries {
		if e.HasTorrentBlob && e.Manifest.InfoHashV2 != "" {
			known[strings.ToLower(e.Manifest.InfoHashV2)] = e
		} else if !e.HasTorrentBlob && e.SeederCount != 0 {
			// Ensure unindexed placeholder targets never report synthetic seeder counts.
			e.SeederCount = 0
			e.Health = ClassifyHealth(0)
			if e.Manifest.InfoHashV2 != "" {
				delete(s.heartbeats, strings.ToLower(e.Manifest.InfoHashV2))
			}
		}
	}

	now := time.Now().UTC()
	cutoff := now.Add(-s.peerTTL)
	updated := 0

	for _, ih := range infoHashes {
		h := strings.ToLower(strings.TrimSpace(ih))
		if _, exists := known[h]; !exists {
			continue
		}
		if s.heartbeats[h] == nil {
			s.heartbeats[h] = make(map[string]peerRecord)
		}
		s.heartbeats[h][peerID] = peerRecord{
			PeerID:    peerID,
			Region:    region,
			LastSeen:  now,
			InfoHash2: h,
		}
	}

	// Recompute live counts and prune expired peers across tracked entries.
	for h, e := range known {
		peers, ok := s.heartbeats[h]
		if !ok {
			continue
		}
		active := 0
		for pid, rec := range peers {
			if rec.LastSeen.Before(cutoff) {
				delete(peers, pid)
			} else {
				active++
			}
		}
		if len(peers) == 0 {
			delete(s.heartbeats, h)
		}
		if e.SeederCount != active {
			e.SeederCount = active
			e.Health = ClassifyHealth(e.SeederCount)
			e.UpdatedAt = now.Truncate(time.Second)
		}
		if active > 0 {
			updated++
		}
	}
	_ = s.saveLocked()
	return updated
}

// SubmitArchiveJob enqueues a user-submitted Hugging Face repo for distributed streaming indexing.
func (s *Store) SubmitArchiveJob(repoType, repoID, revision, submittedBy string) (*ArchiveJob, error) {
	repoID = strings.Trim(strings.TrimSpace(repoID), "/")
	if repoID == "" || !strings.Contains(repoID, "/") {
		return nil, errors.New("catalog: repo_id must be in org/name format")
	}
	if repoType != "dataset" {
		repoType = "model"
	}
	if revision == "" {
		revision = "main"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Deduplicate active queued/indexing submissions for the exact same repo@revision.
	for _, existing := range s.jobs {
		if strings.EqualFold(existing.RepoType, repoType) &&
			strings.EqualFold(existing.RepoID, repoID) &&
			strings.EqualFold(existing.Revision, revision) &&
			(existing.Status == "queued" || existing.Status == "indexing") {
			cp := *existing
			return &cp, nil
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
	cutoff := time.Now().UTC().Add(-s.peerTTL)

	for _, e := range s.entries {
		st.TotalRepos++
		if e.HasTorrentBlob {
			st.VerifiedRepos++
			st.VerifiedBytes += e.Manifest.TotalSizeBytes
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
				uniquePeers[pid] = true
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
		if err := enc.Encode(s.entries[k]); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// ImportSnapshotJSONL merges a catalog JSONL snapshot from an upstream OpenFace mirror,
// enabling hot-standby mirror replication and anti-shutdown resilience.
func (s *Store) ImportSnapshotJSONL(jsonlData []byte) (int, error) {
	lines := strings.Split(strings.TrimSpace(string(jsonlData)), "\n")
	s.mu.Lock()
	defer s.mu.Unlock()

	imported := 0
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
		k := entryKey(incoming.Manifest.RepoType, incoming.Manifest.RepoID)
		if existing, ok := s.entries[k]; ok {
			if incoming.SeederCount < existing.SeederCount {
				incoming.SeederCount = existing.SeederCount
			}
			if !incoming.HasTorrentBlob && existing.HasTorrentBlob {
				incoming.HasTorrentBlob = true
			}
		}
		incoming.Health = ClassifyHealth(incoming.SeederCount)
		incoming.VerifiedWitness = incoming.Manifest.VerifiedWitnessCount()
		cp := incoming
		s.entries[k] = &cp
		imported++
	}
	if imported > 0 {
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

// UpdateTrackerScrape incorporates live BEP-15 UDP tracker seeder counts into catalog health.
func (s *Store) UpdateTrackerScrape(infoHashV1 string, seeders int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	h := strings.ToLower(strings.TrimSpace(infoHashV1))
	for _, e := range s.entries {
		if strings.ToLower(e.Manifest.InfoHashV1) == h {
			if seeders > e.SeederCount {
				e.SeederCount = seeders
				e.Health = ClassifyHealth(e.SeederCount)
				e.UpdatedAt = time.Now().UTC().Truncate(time.Second)
				_ = s.saveLocked()
				return true
			}
			return false
		}
	}
	return false
}

// ListInfoHashesV1 returns all v1 infohashes in the catalog for periodic tracker scraping.
func (s *Store) ListInfoHashesV1() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.entries))
	for _, e := range s.entries {
		if len(e.Manifest.InfoHashV1) == 40 {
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

// ListWitnesses aggregates unique Ed25519 witness keys with verified manifest signatures.
func (s *Store) ListWitnesses() []WitnessSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	byKey := make(map[string]*WitnessSummary)
	for _, e := range s.entries {
		m := e.Manifest
		for _, att := range m.Attestations {
			if !m.VerifyAttestation(att) {
				continue
			}
			ws, ok := byKey[att.PublicKeyHex]
			if !ok {
				ws = &WitnessSummary{
					WitnessID:    att.WitnessID,
					PublicKeyHex: att.PublicKeyHex,
				}
				byKey[att.PublicKeyHex] = ws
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
	return nil
}

func (s *Store) saveLocked() error {
	st := persistedState{
		Entries: s.entries,
		Jobs:    s.jobs,
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.statePath() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.statePath())
}

func matchesQuery(e *Entry, q string) bool {
	if strings.Contains(strings.ToLower(e.Manifest.RepoID), q) ||
		strings.Contains(strings.ToLower(e.Manifest.Summary), q) ||
		strings.Contains(strings.ToLower(e.Manifest.License), q) ||
		strings.Contains(strings.ToLower(e.Manifest.InfoHashV2), q) {
		return true
	}
	for _, tag := range e.Manifest.Tags {
		if strings.Contains(strings.ToLower(tag), q) {
			return true
		}
	}
	return false
}

func cloneEntry(e *Entry) *Entry {
	cp := *e
	return &cp
}
