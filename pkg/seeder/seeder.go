// Package seeder implements OpenFace's self-healing "Endangered First" community seeder.
// It queries the Swarm Health API for under-replicated high-priority AI models and datasets,
// enforces the operator's STORAGE_BUDGET, adopts whole repos when they fit (v0.1 compatible),
// adopts piece-aligned endangered slices when large multi-TB archives exceed remaining budget (v0.2),
// and automatically swaps heavily over-replicated repos (>25 seeders) to rescue endangered Tier-0
// archives (<3 seeders)—without ever remotely wiping delisted archives from volunteer disks.
package seeder

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

const (
	DefaultOverReplicatedThreshold = 25
	DefaultEndangeredThreshold     = 3
	DefaultMinHoldDuration         = 30 * time.Minute
)

// Config controls how a volunteer node participates in the OpenFace survival swarm.
type Config struct {
	PeerID                  string
	Region                  string
	CatalogAPI              string        // e.g. "https://openface.co" or "http://openface-api:8080"
	Mirrors                 []string      // Optional failover mirror base URLs (defaults to official HTTPS mirrors when CatalogAPI is https://openface.co)
	DataDir                 string        // Local storage directory for archived repos & manifests
	WatchDir                string        // Optional BitTorrent client watch directory for .torrent auto-load
	StorageBudget           int64         // Max bytes this volunteer node commits to seeding
	Strategy                string        // "endangered-first" (default) or "tier0-only"
	PollInterval            time.Duration // How often to rebalance and send swarm heartbeats
	EnableEmbeddedP2P       bool          // Run native BitTorrent/DHT/WebSeed engine directly in-process
	ListenPort              int           // BitTorrent listen port (0 = ephemeral)
	MaxUploadBytesPerSec    int64         // Optional upload bandwidth cap per second (0 = unlimited)
	LatencyPadMin           time.Duration // Optional minimum outbound P2P/DHT RTT padding (0 = off)
	LatencyPadMax           time.Duration // Optional maximum outbound P2P/DHT RTT padding (0 = off)
	DisableRebalance        bool          // Set true to disable automatic over-replicated -> endangered Tier-0 swaps
	OverReplicatedThreshold int           // Eviction eligibility threshold (default 25 active seeders)
	EndangeredThreshold     int           // Rescue trigger threshold for Tier-0 repos (default 3 active seeders)
	MinHoldDuration         time.Duration   // Minimum hold time before an adopted repo can be swapped (0 = 30m default; <0 = no hold)
	TrustedWitnesses        map[string]bool // Optional explicit Ed25519 witness public key set (hex); defaults to OpenFace pins when CatalogAPI is openface.co
	AllowUnverified         bool            // Set true to allow adopting manifests without trusted Ed25519 witness attestation
	DryRun                  bool
}

// Daemon runs the self-healing replication loop.
type Daemon struct {
	cfg              Config
	httpClient       *http.Client
	p2pEngine        *p2p.Engine
	progressFn       func() []p2p.TorrentProgress // optional override for testing; defaults to p2pEngine.Progress
	trustedWitnesses map[string]bool
	enforceWitness   bool
	adopted          map[string]adoptedRepo // infohash_v2 -> adopted repo (full or sliced)
	usedBytes        int64
	progress         map[string]*transferTracker // key (torrent name or infohash) -> progress state
	lastHeartbeatSig string
}

type transferTracker struct {
	lastBytes      int64
	lastSample     time.Time
	loggedComplete bool
}

type adoptedRepo struct {
	RepoID      string    `json:"repo_id"`
	RepoType    string    `json:"repo_type"`
	Subset      string    `json:"subset,omitempty"`
	InfoHashV1  string    `json:"infohash_v1,omitempty"`
	InfoHashV2  string    `json:"infohash_v2"`
	TorrentName string    `json:"torrent_name,omitempty"`
	MagnetURI   string    `json:"magnet_uri,omitempty"`
	SizeBytes   int64     `json:"size_bytes"`            // Bytes committed by this node (full or slice sum)
	Full        bool      `json:"full"`                  // true = seeding whole archive (v0.1 default); false = seeding Slices only
	Slices      []string  `json:"slices,omitempty"`      // Deterministic slice IDs seeded when Full == false
	SliceFiles  []string  `json:"slice_files,omitempty"` // Repo-relative file paths for restart recovery
	AdoptedAt   time.Time `json:"adopted_at"`
}

// ParseByteSize parses human-friendly budget strings like "500GB", "2TB", "50GiB", "100MB".
func ParseByteSize(raw string) (int64, error) {
	s := strings.ToUpper(strings.TrimSpace(raw))
	if s == "" {
		return 100 * 1000 * 1000 * 1000, nil // Default 100GB
	}
	multipliers := []struct {
		suffix string
		mult   int64
	}{
		{"TIB", 1 << 40},
		{"TB", 1_000_000_000_000},
		{"GIB", 1 << 30},
		{"GB", 1_000_000_000},
		{"MIB", 1 << 20},
		{"MB", 1_000_000},
		{"KIB", 1 << 10},
		{"KB", 1_000},
		{"B", 1},
	}
	for _, m := range multipliers {
		if strings.HasSuffix(s, m.suffix) {
			numStr := strings.TrimSpace(strings.TrimSuffix(s, m.suffix))
			val, err := strconv.ParseFloat(numStr, 64)
			if err != nil || val <= 0 {
				return 0, fmt.Errorf("invalid storage budget %q", raw)
			}
			return int64(val * float64(m.mult)), nil
		}
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("invalid storage budget %q", raw)
	}
	return val, nil
}

// NewDaemon initializes a self-healing OpenFace community seeder.
func NewDaemon(cfg Config) (*Daemon, error) {
	if cfg.CatalogAPI == "" {
		cfg.CatalogAPI = "https://openface.co"
	}
	cfg.CatalogAPI = strings.TrimRight(cfg.CatalogAPI, "/")
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Minute
	}
	if cfg.OverReplicatedThreshold <= 0 {
		cfg.OverReplicatedThreshold = DefaultOverReplicatedThreshold
	}
	if cfg.EndangeredThreshold <= 0 {
		cfg.EndangeredThreshold = DefaultEndangeredThreshold
	}
	if cfg.MinHoldDuration == 0 {
		cfg.MinHoldDuration = DefaultMinHoldDuration
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	if cfg.PeerID == "" {
		cfg.PeerID = loadOrCreatePeerID(cfg.DataDir)
	}
	if cfg.WatchDir != "" {
		if err := os.MkdirAll(cfg.WatchDir, 0o755); err != nil {
			return nil, err
		}
	}

	var trusted map[string]bool
	var enforce bool
	if len(cfg.TrustedWitnesses) > 0 {
		trusted = make(map[string]bool, len(cfg.TrustedWitnesses))
		for k, v := range cfg.TrustedWitnesses {
			if v {
				trusted[strings.ToLower(strings.TrimSpace(k))] = true
			}
		}
		enforce = true
	} else {
		trusted, enforce = manifest.ResolveTrustedWitnessKeys(cfg.CatalogAPI, "")
	}

	d := &Daemon{
		cfg:              cfg,
		httpClient:       &http.Client{Timeout: 30 * time.Second},
		trustedWitnesses: trusted,
		enforceWitness:   enforce,
		adopted:          make(map[string]adoptedRepo),
		progress:         make(map[string]*transferTracker),
	}
	if cfg.EnableEmbeddedP2P && !cfg.DryRun {
		eng, err := p2p.NewEngine(p2p.Config{
			DataDir:              filepath.Join(cfg.DataDir, "swarm"),
			ListenPort:           cfg.ListenPort,
			Seed:                 true,
			MaxUploadBytesPerSec: cfg.MaxUploadBytesPerSec,
			LatencyPadMin:        cfg.LatencyPadMin,
			LatencyPadMax:        cfg.LatencyPadMax,
		})
		if err != nil {
			return nil, err
		}
		d.p2pEngine = eng
		d.progressFn = eng.Progress
	}
	d.loadState()
	return d, nil
}

// Close releases any embedded BitTorrent engine resources.
func (d *Daemon) Close() {
	if d.p2pEngine != nil {
		d.p2pEngine.Close()
	}
}

// Run executes one immediate sync cycle and then loops on PollInterval until ctx is canceled.
func (d *Daemon) Run(ctx context.Context) error {
	log.Printf("[openface-seeder] starting peer=%s budget=%d bytes strategy=%s rebalance=%v (>%d -> <%d) api=%s",
		d.cfg.PeerID, d.cfg.StorageBudget, d.cfg.Strategy, !d.cfg.DisableRebalance,
		d.cfg.OverReplicatedThreshold, d.cfg.EndangeredThreshold, d.cfg.CatalogAPI)

	if err := d.SyncOnce(ctx); err != nil {
		log.Printf("[openface-seeder] initial sync warning: %v", err)
	}
	d.logTransferProgress()

	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()
	progressTicker := time.NewTicker(5 * time.Second)
	defer progressTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("[openface-seeder] shutting down gracefully")
			return nil
		case <-progressTicker.C:
			d.logTransferProgress()
		case <-ticker.C:
			if err := d.SyncOnce(ctx); err != nil {
				log.Printf("[openface-seeder] sync error: %v", err)
			}
		}
	}
}

func (d *Daemon) logTransferProgress() {
	if d.p2pEngine == nil || d.cfg.DryRun {
		return
	}
	items := d.p2pEngine.Progress()
	if len(items) == 0 {
		return
	}
	now := time.Now()
	seen := make(map[string]bool, len(items))
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })

	for _, tp := range items {
		key := tp.Name
		if key == "" {
			key = tp.InfoHash
		}
		seen[key] = true
		label := d.labelForProgress(tp)
		tr, ok := d.progress[key]
		if !ok {
			tr = &transferTracker{lastBytes: tp.BytesCompleted, lastSample: now}
			d.progress[key] = tr
			if tp.Seeding {
				tr.loggedComplete = true
				log.Printf("[openface-seeder] verified & seeding %s (%s, 100%% verified, peers=%d)",
					label, formatHumanBytes(tp.TargetBytes), tp.ActivePeers)
			}
			continue
		}

		if tp.Seeding {
			if !tr.loggedComplete {
				tr.loggedComplete = true
				log.Printf("[openface-seeder] verified & seeding %s (%s, 100%% verified, peers=%d)",
					label, formatHumanBytes(tp.TargetBytes), tp.ActivePeers)
			}
			tr.lastBytes = tp.BytesCompleted
			tr.lastSample = now
			continue
		}

		tr.loggedComplete = false
		if tp.TargetBytes <= 0 {
			continue
		}
		dt := now.Sub(tr.lastSample).Seconds()
		var rateBps float64
		if dt > 0 && tp.BytesCompleted >= tr.lastBytes {
			rateBps = float64(tp.BytesCompleted-tr.lastBytes) / dt
		}
		pct := (float64(tp.BytesCompleted) / float64(tp.TargetBytes)) * 100
		if pct > 100 {
			pct = 100
		}
		log.Printf("[openface-seeder] downloading %s: %.1f%% (%s / %s, %s/s, peers=%d)",
			label, pct, formatHumanBytes(tp.BytesCompleted), formatHumanBytes(tp.TargetBytes),
			formatHumanBytes(int64(rateBps)), tp.ActivePeers)
		tr.lastBytes = tp.BytesCompleted
		tr.lastSample = now
	}

	for key := range d.progress {
		if !seen[key] {
			delete(d.progress, key)
		}
	}
}

func (d *Daemon) labelForProgress(tp p2p.TorrentProgress) string {
	for _, rec := range d.adopted {
		if (rec.TorrentName != "" && rec.TorrentName == tp.Name) ||
			(rec.InfoHashV1 != "" && strings.EqualFold(rec.InfoHashV1, tp.InfoHash)) ||
			(len(tp.InfoHash) == 40 && strings.HasPrefix(rec.InfoHashV2, tp.InfoHash)) {
			lbl := rec.RepoID
			if rec.Subset != "" {
				lbl += " [" + rec.Subset + "]"
			}
			if !rec.Full && len(rec.Slices) > 0 {
				lbl += fmt.Sprintf(" (%d slice(s))", len(rec.Slices))
			}
			return lbl
		}
	}
	if tp.Name != "" {
		return tp.Name
	}
	return tp.InfoHash
}

func formatHumanBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const (
		kb = 1000.0
		mb = 1000.0 * kb
		gb = 1000.0 * mb
		tb = 1000.0 * gb
	)
	f := float64(n)
	switch {
	case f >= tb:
		return fmt.Sprintf("%.2f TB", f/tb)
	case f >= gb:
		return fmt.Sprintf("%.2f GB", f/gb)
	case f >= mb:
		return fmt.Sprintf("%.1f MB", f/mb)
	case f >= kb:
		return fmt.Sprintf("%.1f KB", f/kb)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func (d *Daemon) remainingBudget() int64 {
	if d.cfg.StorageBudget <= 0 {
		return 1<<62 - 1
	}
	rem := d.cfg.StorageBudget - d.usedBytes
	if rem < 0 {
		return 0
	}
	return rem
}

// SyncOnce fetches the current Endangered Priority List, adopts whole repos that fit within
// STORAGE_BUDGET (v0.1 behavior), adopts deterministic piece-aligned slices for verified archives
// exceeding remaining budget (v0.2 behavior), rebalances over-replicated (>25) repos when Tier-0
// archives drop below <3 seeders, and sends full + slice swarm heartbeats.
func (d *Daemon) SyncOnce(ctx context.Context) error {
	entries, err := d.fetchEndangeredList(ctx)
	if err != nil {
		return err
	}

	catalogByHash := make(map[string]catalog.Entry, len(entries))
	for _, entry := range entries {
		ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
		if isHex64(ih) && entry.HasTorrentBlob {
			catalogByHash[ih] = entry
		}
	}

	stateDirty := false
	// Pass 1: Adopt endangered verified archives (whole or sliced) that fit inside remaining budget.
	for _, entry := range entries {
		if d.tryAdoptEntry(ctx, entry) {
			stateDirty = true
		}
	}

	// Pass 2: Self-healing rebalance — if a Tier-0 archive is endangered (<3 seeders) and couldn't
	// fit in remaining budget, swap out confirmed heavily over-replicated (>25 seeders) repos!
	// Sovereignty rule: repos absent/delisted from the catalog are NEVER remotely wiped.
	if !d.cfg.DisableRebalance && d.cfg.StorageBudget > 0 {
		if d.rebalanceForEndangeredTier0(ctx, entries, catalogByHash) {
			stateDirty = true
		}
	}

	if d.cfg.DryRun {
		return nil
	}

	if stateDirty {
		d.saveState()
	}

	if err := d.sendHeartbeat(ctx); err != nil {
		return fmt.Errorf("heartbeat failed: %w", err)
	}
	return nil
}

func (d *Daemon) isExternalWatchOnly() bool {
	return d.p2pEngine == nil && d.progressFn == nil && d.cfg.WatchDir != ""
}

func (d *Daemon) tryAdoptEntry(ctx context.Context, entry catalog.Entry) bool {
	ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
	if !isHex64(ih) || !entry.HasTorrentBlob {
		// Skip unindexed targets or malformed infohashes (protects budget and filesystem paths).
		return false
	}
	if d.cfg.Strategy == "tier0-only" && entry.Manifest.Tier != 0 {
		return false
	}

	existing, already := d.adopted[ih]
	if already && existing.Full {
		return false
	}

	rem := d.remainingBudget()
	if d.cfg.StorageBudget > 0 && rem <= 0 {
		return false
	}

	sz := entry.Manifest.TotalSizeBytes
	if sz <= 0 {
		return false
	}
	// Path A (v0.1 compatible): Whole archive fits within remaining budget -> seed whole!
	if !already && (d.cfg.StorageBudget == 0 || sz <= rem) {
		if d.cfg.DryRun {
			d.usedBytes += sz
			d.adopted[ih] = adoptedRepo{RepoID: entry.Manifest.RepoID, InfoHashV2: ih, SizeBytes: sz, Full: true}
			log.Printf("[openface-seeder] [dry-run] would adopt FULL %s (%s, seeders=%d, size=%dB) -> simulated budget %d / %d bytes",
				entryLabel(entry), entry.Health, entry.SeederCount, sz, d.usedBytes, d.cfg.StorageBudget)
			return false
		}
		if err := d.adoptEntry(ctx, entry, nil); err != nil {
			log.Printf("[openface-seeder] failed to adopt %s: %v", entryLabel(entry), err)
			return false
		}
		d.adopted[ih] = adoptedRepo{
			RepoID:      entry.Manifest.RepoID,
			RepoType:    entry.Manifest.RepoType,
			Subset:      entry.Manifest.Subset,
			InfoHashV1:  strings.ToLower(entry.Manifest.InfoHashV1),
			InfoHashV2:  ih,
			TorrentName: torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision),
			MagnetURI:   entry.Manifest.MagnetURI,
			SizeBytes:   sz,
			Full:        true,
			AdoptedAt:   time.Now().UTC(),
		}
		d.usedBytes += sz
		log.Printf("[openface-seeder] adopted FULL %s (tier=%d seeders=%d) -> budget used %d / %d bytes",
			entryLabel(entry), entry.Manifest.Tier, entry.SeederCount, d.usedBytes, d.cfg.StorageBudget)
		return true
	}

	// Path B (v0.2): Verified archive exceeds remaining budget -> adopt endangered piece-aligned slices!
	// Skip slice adoption in pure external watch-dir mode (ENABLE_P2P=false) because external clients
	// do not receive partial slice torrents; adopting slices without embedded P2P would waste budget.
	if d.isExternalWatchOnly() {
		return false
	}
	slices := entrySlices(entry)
	if len(slices) <= 1 {
		return false
	}

	alreadySlice := make(map[string]bool, len(existing.Slices))
	for _, sid := range existing.Slices {
		alreadySlice[sid] = true
	}

	candidates := make([]catalog.SliceSpec, 0, len(slices))
	for _, sl := range slices {
		if !alreadySlice[sl.SliceID] {
			candidates = append(candidates, sl)
		}
	}
	if len(candidates) == 0 {
		return false
	}

	// Prioritize least-replicated endangered slices first; break ties deterministically
	// by hash(peerID, infohash, sliceID) so concurrent volunteer nodes spread across slices.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].SeederCount != candidates[j].SeederCount {
			return candidates[i].SeederCount < candidates[j].SeederCount
		}
		return d.sliceTieKey(ih, candidates[i].SliceID) < d.sliceTieKey(ih, candidates[j].SliceID)
	})

	var chosen []catalog.SliceSpec
	var addedBytes int64
	for _, sl := range candidates {
		if sl.SizeBytes <= 0 {
			continue
		}
		if d.cfg.StorageBudget > 0 && addedBytes+sl.SizeBytes > rem {
			continue
		}
		chosen = append(chosen, sl)
		addedBytes += sl.SizeBytes
	}
	if len(chosen) == 0 {
		return false
	}

	mergedSliceIDs := append([]string(nil), existing.Slices...)
	for _, sl := range chosen {
		mergedSliceIDs = append(mergedSliceIDs, sl.SliceID)
	}
	sort.Strings(mergedSliceIDs)

	promotedFull := len(mergedSliceIDs) >= len(slices)
	var allowedPaths map[string]bool
	var sliceFileList []string
	if !promotedFull {
		allowedPaths = catalog.SliceFilePathSet(entry.Manifest.Files, slices, mergedSliceIDs)
		sliceFileList = make([]string, 0, len(allowedPaths))
		for p := range allowedPaths {
			sliceFileList = append(sliceFileList, p)
		}
		sort.Strings(sliceFileList)
	}

	if d.cfg.DryRun {
		d.usedBytes += addedBytes
		d.adopted[ih] = adoptedRepo{RepoID: entry.Manifest.RepoID, InfoHashV2: ih, SizeBytes: existing.SizeBytes + addedBytes, Full: promotedFull, Slices: mergedSliceIDs}
		log.Printf("[openface-seeder] [dry-run] would adopt SLICES %v of %s (added=%dB) -> simulated budget %d / %d bytes",
			mergedSliceIDs, entryLabel(entry), addedBytes, d.usedBytes, d.cfg.StorageBudget)
		return false
	}

	if err := d.adoptEntry(ctx, entry, allowedPaths); err != nil {
		log.Printf("[openface-seeder] failed to adopt slices for %s: %v", entryLabel(entry), err)
		return false
	}

	rec := adoptedRepo{
		RepoID:      entry.Manifest.RepoID,
		RepoType:    entry.Manifest.RepoType,
		Subset:      entry.Manifest.Subset,
		InfoHashV1:  strings.ToLower(entry.Manifest.InfoHashV1),
		InfoHashV2:  ih,
		TorrentName: torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision),
		MagnetURI:   entry.Manifest.MagnetURI,
		SizeBytes:   existing.SizeBytes + addedBytes,
		Full:        promotedFull,
		AdoptedAt:   time.Now().UTC(),
	}
	if !promotedFull {
		rec.Slices = mergedSliceIDs
		rec.SliceFiles = sliceFileList
	} else {
		rec.SizeBytes = sz
		addedBytes = sz - existing.SizeBytes
	}
	d.adopted[ih] = rec
	d.usedBytes += addedBytes
	if promotedFull {
		log.Printf("[openface-seeder] promoted %s to FULL coverage (%d/%d slices) -> budget used %d / %d bytes",
			entryLabel(entry), len(slices), len(slices), d.usedBytes, d.cfg.StorageBudget)
	} else {
		log.Printf("[openface-seeder] adopted SLICES %v (%d/%d slices, +%dB) of %s -> budget used %d / %d bytes",
			rec.Slices, len(rec.Slices), len(slices), addedBytes, entryLabel(entry), d.usedBytes, d.cfg.StorageBudget)
	}
	return true
}

// rebalanceForEndangeredTier0 swaps confirmed heavily over-replicated (>OverReplicatedThreshold)
// archives out of local budget whenever an endangered Tier-0 archive (<EndangeredThreshold) needs rescue.
// Archives absent from catalogByHash (e.g. delisted) are NEVER touched, preserving local sovereignty.
func (d *Daemon) rebalanceForEndangeredTier0(ctx context.Context, entries []catalog.Entry, catalogByHash map[string]catalog.Entry) bool {
	changed := false
	now := time.Now().UTC()

	for _, target := range entries {
		ih := strings.ToLower(strings.TrimSpace(target.Manifest.InfoHashV2))
		if !isHex64(ih) || !target.HasTorrentBlob || target.Manifest.Tier != 0 {
			continue
		}
		if existing, ok := d.adopted[ih]; ok && existing.Full {
			continue
		}
		neededBytes := d.endangeredRescueBytesNeeded(target)
		if neededBytes <= 0 || neededBytes <= d.remainingBudget() || neededBytes > d.cfg.StorageBudget {
			continue
		}

		// Gather confirmed over-replicated repos currently held by this node.
		type evictCand struct {
			ih      string
			rec     adoptedRepo
			tier    int
			seeders int
		}
		var evictable []evictCand
		for heldIH, rec := range d.adopted {
			if heldIH == ih {
				continue
			}
			live, inCatalog := catalogByHash[heldIH]
			if !inCatalog {
				// Never remotely wipe an archive just because a gateway delisted it!
				continue
			}
			// Require higher replication safety margin (2x) before ever swapping out a held Tier-0 archive.
			evictThreshold := d.cfg.OverReplicatedThreshold
			if live.Manifest.Tier == 0 {
				evictThreshold = d.cfg.OverReplicatedThreshold * 2
			}
			if live.SeederCount <= evictThreshold {
				continue
			}
			if d.cfg.MinHoldDuration > 0 && !rec.AdoptedAt.IsZero() && now.Sub(rec.AdoptedAt) < d.cfg.MinHoldDuration {
				continue
			}
			evictable = append(evictable, evictCand{
				ih:      heldIH,
				rec:     rec,
				tier:    live.Manifest.Tier,
				seeders: live.SeederCount,
			})
		}
		if len(evictable) == 0 {
			break
		}

		// Evict non-Tier-0 before Tier-0, highest seeder count first, oldest first.
		sort.Slice(evictable, func(i, j int) bool {
			if evictable[i].tier != evictable[j].tier {
				return evictable[i].tier > evictable[j].tier
			}
			if evictable[i].seeders != evictable[j].seeders {
				return evictable[i].seeders > evictable[j].seeders
			}
			return evictable[i].rec.AdoptedAt.Before(evictable[j].rec.AdoptedAt)
		})

		var toEvict []evictCand
		var freed int64
		for _, cand := range evictable {
			toEvict = append(toEvict, cand)
			freed += cand.rec.SizeBytes
			if d.remainingBudget()+freed >= neededBytes {
				break
			}
		}
		if d.remainingBudget()+freed < neededBytes {
			continue
		}

		if d.cfg.DryRun {
			log.Printf("[openface-seeder] [dry-run] rebalance would evict %d over-replicated archive(s) (%dB) to rescue Tier-0 %s",
				len(toEvict), freed, entryLabel(target))
			continue
		}

		// Verify the rescue target's Ed25519 witness attestation AND pre-fetch/verify its canonical
		// .torrent blob BEFORE evicting any healthy local archive (prevents compromised gateways from
		// causing destructive evictions using forged/unreachable Tier-0 entries).
		if err := d.verifyEntryWitness(target); err != nil {
			log.Printf("[openface-seeder] rebalance aborted before eviction for %s: %v", entryLabel(target), err)
			continue
		}
		if _, err := d.fetchAndVerifyTorrent(ctx, target); err != nil {
			log.Printf("[openface-seeder] rebalance aborted before eviction for %s (torrent unavailable/invalid): %v", entryLabel(target), err)
			continue
		}

		for _, cand := range toEvict {
			d.evictAdopted(cand.ih, cand.rec, cand.seeders, entryLabel(target))
			changed = true
		}
		if d.tryAdoptEntry(ctx, target) {
			changed = true
		}
	}
	return changed
}

// endangeredRescueBytesNeeded returns the minimum bytes required to rescue target (either whole repo
// or its smallest unadopted endangered slice), or 0 if target is not endangered below EndangeredThreshold.
func (d *Daemon) endangeredRescueBytesNeeded(target catalog.Entry) int64 {
	if target.Manifest.TotalSizeBytes <= 0 {
		return 0
	}
	ih := strings.ToLower(strings.TrimSpace(target.Manifest.InfoHashV2))
	existing, already := d.adopted[ih]
	if target.SeederCount < d.cfg.EndangeredThreshold && !already {
		if target.Manifest.TotalSizeBytes <= d.cfg.StorageBudget {
			return target.Manifest.TotalSizeBytes
		}
	}
	if d.isExternalWatchOnly() {
		return 0
	}
	// Check endangered unadopted slices for large archives (or partially held archives).
	slices := entrySlices(target)
	if len(slices) <= 1 {
		if target.SeederCount < d.cfg.EndangeredThreshold && !already {
			return target.Manifest.TotalSizeBytes
		}
		return 0
	}
	held := make(map[string]bool, len(existing.Slices))
	for _, sid := range existing.Slices {
		held[sid] = true
	}
	var smallestEndangered int64
	for _, sl := range slices {
		if held[sl.SliceID] || sl.SizeBytes <= 0 {
			continue
		}
		if sl.SeederCount < d.cfg.EndangeredThreshold {
			if smallestEndangered == 0 || sl.SizeBytes < smallestEndangered {
				smallestEndangered = sl.SizeBytes
			}
		}
	}
	return smallestEndangered
}

func (d *Daemon) evictAdopted(ih string, rec adoptedRepo, liveSeeders int, rescueTarget string) {
	droppedName := rec.TorrentName
	if d.p2pEngine != nil {
		if name, ok := d.p2pEngine.DropArchive(ih, rec.InfoHashV1, rec.TorrentName); ok && name != "" {
			droppedName = name
		}
	}

	safeName := safeArtifactName(rec.RepoID, rec.Subset)
	_ = os.Remove(filepath.Join(d.cfg.DataDir, "torrents", ih+".torrent"))
	_ = os.Remove(filepath.Join(d.cfg.DataDir, "manifests", safeName+".manifest.json"))
	if d.cfg.WatchDir != "" && rec.Full {
		_ = os.Remove(filepath.Join(d.cfg.WatchDir, safeName+".torrent"))
	}
	if droppedName != "" {
		safeRemoveUnder(filepath.Join(d.cfg.DataDir, "swarm"), droppedName)
	}

	delete(d.adopted, ih)
	d.usedBytes -= rec.SizeBytes
	if d.usedBytes < 0 {
		d.usedBytes = 0
	}
	log.Printf("[openface-seeder] rebalanced: evicted over-replicated %s (seeders=%d, freed=%dB) to rescue endangered Tier-0 %s",
		rec.RepoID, liveSeeders, rec.SizeBytes, rescueTarget)
}

func (d *Daemon) sliceTieKey(infoHash, sliceID string) string {
	sum := sha256.Sum256([]byte(d.cfg.PeerID + ":" + infoHash + ":" + sliceID))
	return hex.EncodeToString(sum[:8])
}

func entrySlices(entry catalog.Entry) []catalog.SliceSpec {
	if entry.SliceHealth != nil && len(entry.SliceHealth.Slices) > 0 {
		return entry.SliceHealth.Slices
	}
	if len(entry.Manifest.Files) > 0 {
		sl, _ := catalog.ComputeSlices(entry.Manifest.Files)
		return sl
	}
	return nil
}

func entryLabel(entry catalog.Entry) string {
	if entry.Manifest.Subset != "" {
		return entry.Manifest.RepoID + " [" + entry.Manifest.Subset + "]"
	}
	return entry.Manifest.RepoID
}

func (d *Daemon) apiCandidates() []string {
	return mirror.BuildCandidateList(d.cfg.CatalogAPI, d.cfg.Mirrors)
}

func (d *Daemon) fetchEndangeredList(ctx context.Context) ([]catalog.Entry, error) {
	path := "/api/v1/swarm/endangered?limit=500&verified=true"
	resp, winner, err := mirror.GetWithFailover(ctx, d.httpClient, d.apiCandidates(), path)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s%s returned HTTP %d", winner, path, resp.StatusCode)
	}
	if winner != d.cfg.CatalogAPI {
		log.Printf("[openface-seeder] failover: fetched endangered list from mirror %s", winner)
	}
	var payload struct {
		Items []catalog.Entry `json:"items"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 50<<20)).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Items, nil
}

func (d *Daemon) verifyEntryWitness(entry catalog.Entry) error {
	if d.cfg.AllowUnverified {
		return nil
	}
	if entry.Manifest.HasInvalidAttestation() {
		return fmt.Errorf("SECURITY: rejected tampered manifest for %s (invalid Ed25519 signature)", entryLabel(entry))
	}
	if d.enforceWitness {
		if _, ok := entry.Manifest.VerifyTrustedWitness(d.trustedWitnesses); !ok {
			return fmt.Errorf("SECURITY: rejected unverified manifest for %s (no valid signature from a trusted witness)", entryLabel(entry))
		}
	}
	return nil
}

func (d *Daemon) fetchAndVerifyTorrent(ctx context.Context, entry catalog.Entry) ([]byte, error) {
	ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
	if !isHex64(ih) {
		return nil, fmt.Errorf("invalid infohash_v2 %q", entry.Manifest.InfoHashV2)
	}
	torrentDir := filepath.Join(d.cfg.DataDir, "torrents")
	localTorrentPath := filepath.Join(torrentDir, ih+".torrent")
	tBytes, _ := os.ReadFile(localTorrentPath)
	if len(tBytes) > 0 {
		if v1, v2, err := torrentpack.VerifyTorrentInfoHashes(tBytes); err != nil || !strings.EqualFold(v2, ih) ||
			(entry.Manifest.InfoHashV1 != "" && !strings.EqualFold(v1, entry.Manifest.InfoHashV1)) {
			log.Printf("[openface-seeder] discarding corrupted local torrent cache %s; refetching...", localTorrentPath)
			_ = os.Remove(localTorrentPath)
			tBytes = nil
		}
	}
	if len(tBytes) == 0 && entry.HasTorrentBlob {
		tPath := fmt.Sprintf("/api/v1/torrents/%s.torrent", ih)
		if resp, _, err := mirror.GetWithFailover(ctx, d.httpClient, d.apiCandidates(), tPath); err == nil {
			if resp.StatusCode == http.StatusOK {
				tBytes, _ = io.ReadAll(io.LimitReader(resp.Body, 32<<20))
			}
			resp.Body.Close()
		}
	}
	if len(tBytes) == 0 {
		return nil, fmt.Errorf("failed to download .torrent blob for %s (%s)", entryLabel(entry), ih)
	}
	// Cryptographically verify downloaded .torrent against manifest infohash_v2 + infohash_v1
	// so a compromised mirror or MITM can never poison volunteer seeders!
	v1, v2, err := torrentpack.VerifyTorrentInfoHashes(tBytes)
	if err != nil {
		return nil, fmt.Errorf("invalid .torrent blob for %s: %w", entryLabel(entry), err)
	}
	if !strings.EqualFold(v2, ih) || (entry.Manifest.InfoHashV1 != "" && !strings.EqualFold(v1, entry.Manifest.InfoHashV1)) {
		return nil, fmt.Errorf("SECURITY: rejected poisoned .torrent for %s (blob v2=%s != manifest v2=%s)", entryLabel(entry), v2, ih)
	}
	if err := os.MkdirAll(torrentDir, 0o755); err == nil {
		_ = os.WriteFile(localTorrentPath, tBytes, 0o644)
	}
	return tBytes, nil
}

func (d *Daemon) adoptEntry(ctx context.Context, entry catalog.Entry, allowedPaths map[string]bool) error {
	ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
	if !isHex64(ih) {
		return fmt.Errorf("invalid infohash_v2 %q", entry.Manifest.InfoHashV2)
	}
	if err := d.verifyEntryWitness(entry); err != nil {
		return err
	}
	tBytes, err := d.fetchAndVerifyTorrent(ctx, entry)
	if err != nil {
		return err
	}

	safeName := safeArtifactName(entry.Manifest.RepoID, entry.Manifest.Subset)
	manifestDir := filepath.Join(d.cfg.DataDir, "manifests")
	if err := os.MkdirAll(manifestDir, 0o755); err != nil {
		return err
	}
	rawManifest, err := json.MarshalIndent(entry.Manifest, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(manifestDir, safeName+".manifest.json"), rawManifest, 0o644); err != nil {
		return err
	}

	// Write magnet pointer file for aria2c / scripts (only for full archive handoffs).
	if len(allowedPaths) == 0 {
		magnetPath := filepath.Join(d.cfg.DataDir, "magnets.txt")
		f, err := os.OpenFile(magnetPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err == nil {
			_, _ = fmt.Fprintf(f, "%s\n", entry.Manifest.MagnetURI)
			_ = f.Close()
		}
	}

	// Only drop into external BitTorrent client watchDir for whole-archive adoption so external clients don't exceed budget!
	// Merge DefaultTrackers (including udp://tracker.openface.co:6969/announce) into watch-dir copies
	// while keeping the info dict and infohash 100% identical.
	if len(allowedPaths) == 0 && d.cfg.WatchDir != "" {
		watchBytes := tBytes
		if merged, mErr := torrentpack.MergeTrackersInTorrent(tBytes, torrentpack.DefaultTrackers); mErr == nil && len(merged) > 0 {
			watchBytes = merged
		}
		_ = os.WriteFile(filepath.Join(d.cfg.WatchDir, safeName+".torrent"), watchBytes, 0o644)
	}
	if d.p2pEngine != nil {
		if _, err := d.p2pEngine.SeedArchiveSlice(tBytes, entry.Manifest.MagnetURI, allowedPaths); err != nil {
			log.Printf("[openface-seeder] embedded p2p warning for %s: %v", entryLabel(entry), err)
		}
	}
	return nil
}

func (d *Daemon) isRecordVerifiedComplete(ih string, rec adoptedRepo, progress []p2p.TorrentProgress) bool {
	// Embedded P2P mode: only count an archive/slice as verified once 100% of assigned bytes are verified on disk.
	if d.progressFn != nil {
		wantV2 := strings.ToLower(strings.TrimSpace(ih))
		wantV1 := strings.ToLower(strings.TrimSpace(rec.InfoHashV1))
		wantName := strings.TrimSpace(rec.TorrentName)
		for _, tp := range progress {
			tih := strings.ToLower(strings.TrimSpace(tp.InfoHash))
			matched := (wantV1 != "" && tih == wantV1) ||
				(wantV2 != "" && len(tih) == 40 && strings.HasPrefix(wantV2, tih)) ||
				(wantName != "" && tp.Name == wantName)
			if matched {
				return tp.Seeding
			}
		}
		return false
	}
	// External watch-dir handoff mode (ENABLE_P2P=false): openface-seeder hands off .torrent files
	// to qBittorrent/Transmission/aria2c without observing local completion. Report ALL watch-dir
	// records as syncing so the external client's real left=0 tracker announce reports verified seeds
	// (and stale partial-slice records never claim phantom slice coverage).
	if d.cfg.WatchDir != "" {
		return false
	}
	return true
}

func (d *Daemon) sendHeartbeat(ctx context.Context) error {
	if len(d.adopted) == 0 {
		return nil
	}
	var progress []p2p.TorrentProgress
	if d.progressFn != nil {
		progress = d.progressFn()
	}

	fullHashes := make([]string, 0, len(d.adopted))
	syncingHashes := make([]string, 0)
	var sliceReports []catalog.SliceReport
	for ih, rec := range d.adopted {
		if !d.isRecordVerifiedComplete(ih, rec, progress) {
			syncingHashes = append(syncingHashes, ih)
			continue
		}
		if rec.Full {
			fullHashes = append(fullHashes, ih)
		} else if len(rec.Slices) > 0 {
			sliceReports = append(sliceReports, catalog.SliceReport{
				InfoHash: ih,
				SliceIDs: rec.Slices,
			})
		}
	}
	if len(fullHashes) == 0 && len(sliceReports) == 0 && len(syncingHashes) == 0 {
		return nil
	}
	sort.Strings(fullHashes)
	sort.Strings(syncingHashes)
	sort.Slice(sliceReports, func(i, j int) bool { return sliceReports[i].InfoHash < sliceReports[j].InfoHash })

	payload := map[string]any{
		"peer_id":    d.cfg.PeerID,
		"region":     d.cfg.Region,
		"infohashes": fullHashes,
	}
	if len(sliceReports) > 0 {
		payload["slices"] = sliceReports
	}
	if len(syncingHashes) > 0 {
		payload["syncing_infohashes"] = syncingHashes
	}
	body, _ := json.Marshal(payload)
	resp, winner, err := mirror.PostJSONWithFailover(ctx, d.httpClient, d.apiCandidates(), "/api/v1/swarm/heartbeat", body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat HTTP %d", resp.StatusCode)
	}
	sig := fmt.Sprintf("full=%d|slices=%d|sync=%d|%s|%s",
		len(fullHashes), len(sliceReports), len(syncingHashes),
		strings.Join(fullHashes, ","), strings.Join(syncingHashes, ","))
	if sig != d.lastHeartbeatSig {
		d.lastHeartbeatSig = sig
		log.Printf("[openface-seeder] heartbeat synced with %s (peer=%s, full=%d, slices=%d, syncing=%d)",
			winner, d.cfg.PeerID, len(fullHashes), len(sliceReports), len(syncingHashes))
	}
	return nil
}

func (d *Daemon) statePath() string {
	return filepath.Join(d.cfg.DataDir, "seeder_state.json")
}

func (d *Daemon) loadState() {
	raw, err := os.ReadFile(d.statePath())
	if err != nil {
		return
	}
	var items []adoptedRepo
	if err := json.Unmarshal(raw, &items); err != nil {
		return
	}
	dropped := false
	for _, it := range items {
		ih := strings.ToLower(strings.TrimSpace(it.InfoHashV2))
		if !isHex64(ih) {
			dropped = true
			continue
		}
		it.InfoHashV2 = ih
		// v0.1 backward compatibility: state files without "full" or "slices" represent whole archives!
		if !it.Full && len(it.Slices) == 0 {
			it.Full = true
		}
		if it.SizeBytes < 0 {
			it.SizeBytes = 0
		}
		d.adopted[ih] = it
		d.usedBytes += it.SizeBytes
		if d.p2pEngine != nil {
			// Guard against corrupted/incomplete partial slice state missing slice_files:
			// never pass nil allowedPaths for a partial record, which would call DownloadAll() and exceed budget.
			if !it.Full && len(it.SliceFiles) == 0 {
				log.Printf("[openface-seeder] skipping P2P restore for partial slice record %s missing slice_files (protects storage budget)", it.RepoID)
				continue
			}
			tPath := filepath.Join(d.cfg.DataDir, "torrents", ih+".torrent")
			tBytes, _ := os.ReadFile(tPath)
			if len(tBytes) > 0 {
				if v1, v2, err := torrentpack.VerifyTorrentInfoHashes(tBytes); err != nil || !strings.EqualFold(v2, ih) ||
					(it.InfoHashV1 != "" && !strings.EqualFold(v1, it.InfoHashV1)) {
					log.Printf("[openface-seeder] discarding corrupted cached torrent %s on startup; will refetch", tPath)
					_ = os.Remove(tPath)
					tBytes = nil
				}
			}
			if len(tBytes) > 0 || it.MagnetURI != "" {
				var allowed map[string]bool
				if !it.Full && len(it.SliceFiles) > 0 {
					allowed = make(map[string]bool, len(it.SliceFiles))
					for _, p := range it.SliceFiles {
						allowed[p] = true
					}
				}
				if _, err := d.p2pEngine.SeedArchiveSlice(tBytes, it.MagnetURI, allowed); err != nil {
					log.Printf("[openface-seeder] restore p2p warning for %s: %v", it.RepoID, err)
				}
			}
		}
	}
	if dropped {
		d.saveState()
	}
}

func (d *Daemon) saveState() {
	items := make([]adoptedRepo, 0, len(d.adopted))
	for _, it := range d.adopted {
		items = append(items, it)
	}
	raw, err := json.MarshalIndent(items, "", "  ")
	if err != nil {
		return
	}
	tmp := d.statePath() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err == nil {
		_ = os.Rename(tmp, d.statePath())
	}
}

func isHex64(s string) bool {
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

func safeArtifactName(repoID, subset string) string {
	raw := strings.ReplaceAll(strings.Trim(repoID, "/"), "/", "--")
	if subset != "" {
		raw += "--" + subset
	}
	clean := torrentpack.SanitizeSubsetLabel(raw)
	if clean == "" {
		return "archive"
	}
	if len(clean) > 160 {
		clean = clean[:160]
	}
	return clean
}

// safeRemoveUnder deletes targetName ONLY if the resolved path sits strictly inside rootDir.
func safeRemoveUnder(rootDir, targetName string) {
	if targetName == "" || strings.Contains(targetName, "..") || strings.ContainsAny(targetName, "/\\") {
		return
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return
	}
	candidate, err := filepath.Abs(filepath.Join(absRoot, targetName))
	if err != nil {
		return
	}
	if candidate == absRoot || !strings.HasPrefix(candidate, absRoot+string(filepath.Separator)) {
		return
	}
	_ = os.RemoveAll(candidate)
}

// loadOrCreatePeerID persists a stable node identity inside DataDir so container upgrades
// or restarts never temporarily double-count the same machine in swarm heartbeats.
func loadOrCreatePeerID(dataDir string) string {
	idPath := filepath.Join(dataDir, "peer_id")
	if raw, err := os.ReadFile(idPath); err == nil {
		if id := strings.TrimSpace(string(raw)); id != "" && len(id) <= 128 {
			return id
		}
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		id := "openface-node-" + hex.EncodeToString(b[:])
		_ = os.WriteFile(idPath, []byte(id+"\n"), 0o644)
		return id
	}
	host, _ := os.Hostname()
	id := fmt.Sprintf("openface-node-%s", host)
	_ = os.WriteFile(idPath, []byte(id+"\n"), 0o644)
	return id
}
