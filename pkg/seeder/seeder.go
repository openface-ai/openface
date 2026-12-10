// Package seeder implements OpenFace's self-healing "Endangered First" community seeder.
// It queries the Swarm Health API for under-replicated high-priority AI models and datasets,
// enforces the operator's STORAGE_BUDGET, adopts whole repos when they fit (v0.1 compatible),
// and automatically adopts piece-aligned endangered slices when large multi-TB archives exceed
// remaining budget (v0.2), reporting both full and slice-level swarm heartbeats.
package seeder

import (
	"bytes"
	"context"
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
	"github.com/openface-ai/openface/pkg/p2p"
)

// Config controls how a volunteer node participates in the OpenFace survival swarm.
type Config struct {
	PeerID            string
	Region            string
	CatalogAPI        string        // e.g. "https://openface.co" or "http://openface-api:8080"
	DataDir           string        // Local storage directory for archived repos & manifests
	WatchDir          string        // Optional BitTorrent client watch directory for .torrent auto-load
	StorageBudget     int64         // Max bytes this volunteer node commits to seeding
	Strategy          string        // "endangered-first" (default) or "tier0-only"
	PollInterval      time.Duration // How often to rebalance and send swarm heartbeats
	EnableEmbeddedP2P bool          // Run native BitTorrent/DHT/WebSeed engine directly in-process
	ListenPort        int           // BitTorrent listen port (0 = ephemeral)
	DryRun            bool
}

// Daemon runs the self-healing replication loop.
type Daemon struct {
	cfg        Config
	httpClient *http.Client
	p2pEngine  *p2p.Engine
	adopted    map[string]adoptedRepo // infohash_v2 -> adopted repo (full or sliced)
	usedBytes  int64
}

type adoptedRepo struct {
	RepoID     string    `json:"repo_id"`
	RepoType   string    `json:"repo_type"`
	Subset     string    `json:"subset,omitempty"`
	InfoHashV2 string    `json:"infohash_v2"`
	MagnetURI  string    `json:"magnet_uri,omitempty"`
	SizeBytes  int64     `json:"size_bytes"`            // Bytes committed by this node (full or slice sum)
	Full       bool      `json:"full"`                  // true = seeding whole archive (v0.1 default); false = seeding Slices only
	Slices     []string  `json:"slices,omitempty"`      // Deterministic slice IDs seeded when Full == false
	SliceFiles []string  `json:"slice_files,omitempty"` // Repo-relative file paths for restart recovery
	AdoptedAt  time.Time `json:"adopted_at"`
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
	if cfg.PeerID == "" {
		host, _ := os.Hostname()
		cfg.PeerID = fmt.Sprintf("openface-node-%s", host)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	if cfg.WatchDir != "" {
		if err := os.MkdirAll(cfg.WatchDir, 0o755); err != nil {
			return nil, err
		}
	}

	d := &Daemon{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		adopted:    make(map[string]adoptedRepo),
	}
	if cfg.EnableEmbeddedP2P && !cfg.DryRun {
		eng, err := p2p.NewEngine(p2p.Config{
			DataDir:    filepath.Join(cfg.DataDir, "swarm"),
			ListenPort: cfg.ListenPort,
			Seed:       true,
		})
		if err != nil {
			return nil, err
		}
		d.p2pEngine = eng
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
	log.Printf("[openface-seeder] starting peer=%s budget=%d bytes strategy=%s api=%s",
		d.cfg.PeerID, d.cfg.StorageBudget, d.cfg.Strategy, d.cfg.CatalogAPI)

	if err := d.SyncOnce(ctx); err != nil {
		log.Printf("[openface-seeder] initial sync warning: %v", err)
	}

	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("[openface-seeder] shutting down gracefully")
			return nil
		case <-ticker.C:
			if err := d.SyncOnce(ctx); err != nil {
				log.Printf("[openface-seeder] sync error: %v", err)
			}
		}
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
// exceeding remaining budget (v0.2 behavior), and sends full + slice swarm heartbeats.
func (d *Daemon) SyncOnce(ctx context.Context) error {
	entries, err := d.fetchEndangeredList(ctx)
	if err != nil {
		return err
	}

	stateDirty := false
	for _, entry := range entries {
		ih := strings.TrimSpace(entry.Manifest.InfoHashV2)
		if ih == "" || !entry.HasTorrentBlob {
			// Skip unindexed catalog targets so we never burn storage budget on entries without a verified .torrent.
			continue
		}
		if d.cfg.Strategy == "tier0-only" && entry.Manifest.Tier != 0 {
			continue
		}

		existing, already := d.adopted[ih]
		if already && existing.Full {
			continue
		}

		rem := d.remainingBudget()
		if d.cfg.StorageBudget > 0 && rem <= 0 {
			break
		}

		sz := entry.Manifest.TotalSizeBytes
		// Path A (v0.1 compatible): Whole archive fits within remaining budget -> seed whole!
		if !already && (d.cfg.StorageBudget == 0 || sz <= rem) {
			if d.cfg.DryRun {
				log.Printf("[openface-seeder] [dry-run] would adopt FULL %s (%s, seeders=%d, size=%dB)",
					entryLabel(entry), entry.Health, entry.SeederCount, sz)
				continue
			}
			if err := d.adoptEntry(ctx, entry, nil); err != nil {
				log.Printf("[openface-seeder] failed to adopt %s: %v", entryLabel(entry), err)
				continue
			}
			d.adopted[ih] = adoptedRepo{
				RepoID:     entry.Manifest.RepoID,
				RepoType:   entry.Manifest.RepoType,
				Subset:     entry.Manifest.Subset,
				InfoHashV2: ih,
				MagnetURI:  entry.Manifest.MagnetURI,
				SizeBytes:  sz,
				Full:       true,
				AdoptedAt:  time.Now().UTC(),
			}
			d.usedBytes += sz
			stateDirty = true
			log.Printf("[openface-seeder] adopted FULL %s (tier=%d seeders=%d) -> budget used %d / %d bytes",
				entryLabel(entry), entry.Manifest.Tier, entry.SeederCount, d.usedBytes, d.cfg.StorageBudget)
			continue
		}

		// Path B (v0.2): Verified archive exceeds remaining budget -> adopt endangered piece-aligned slices!
		slices := entrySlices(entry)
		if len(slices) <= 1 {
			// Single-slice/single-file archive doesn't fit remaining budget.
			continue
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
			continue
		}

		// Prioritize least-replicated endangered slices first; break ties deterministically
		// by hash(peerID, infohash, sliceID) so concurrent volunteer nodes spread across slices!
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
			continue
		}

		// Combine previously adopted slices + newly chosen slices for this archive.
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
			log.Printf("[openface-seeder] [dry-run] would adopt SLICES %v of %s (added=%dB)",
				mergedSliceIDs, entryLabel(entry), addedBytes)
			continue
		}

		if err := d.adoptEntry(ctx, entry, allowedPaths); err != nil {
			log.Printf("[openface-seeder] failed to adopt slices for %s: %v", entryLabel(entry), err)
			continue
		}

		rec := adoptedRepo{
			RepoID:     entry.Manifest.RepoID,
			RepoType:   entry.Manifest.RepoType,
			Subset:     entry.Manifest.Subset,
			InfoHashV2: ih,
			MagnetURI:  entry.Manifest.MagnetURI,
			SizeBytes:  existing.SizeBytes + addedBytes,
			Full:       promotedFull,
			AdoptedAt:  time.Now().UTC(),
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
		stateDirty = true
		if promotedFull {
			log.Printf("[openface-seeder] promoted %s to FULL coverage (%d/%d slices) -> budget used %d / %d bytes",
				entryLabel(entry), len(slices), len(slices), d.usedBytes, d.cfg.StorageBudget)
		} else {
			log.Printf("[openface-seeder] adopted SLICES %v (%d/%d slices, +%dB) of %s -> budget used %d / %d bytes",
				rec.Slices, len(rec.Slices), len(slices), addedBytes, entryLabel(entry), d.usedBytes, d.cfg.StorageBudget)
		}
	}

	if stateDirty {
		d.saveState()
	}

	if err := d.sendHeartbeat(ctx); err != nil {
		return fmt.Errorf("heartbeat failed: %w", err)
	}
	return nil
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

func (d *Daemon) fetchEndangeredList(ctx context.Context) ([]catalog.Entry, error) {
	u := d.cfg.CatalogAPI + "/api/v1/swarm/endangered?limit=100&verified=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned HTTP %d", u, resp.StatusCode)
	}
	var payload struct {
		Items []catalog.Entry `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Items, nil
}

func (d *Daemon) adoptEntry(ctx context.Context, entry catalog.Entry, allowedPaths map[string]bool) error {
	safeName := strings.ReplaceAll(entry.Manifest.RepoID, "/", "--")
	if entry.Manifest.Subset != "" {
		safeName += "--" + entry.Manifest.Subset
	}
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

	// Load cached local .torrent blob first, or fetch from catalog API.
	torrentDir := filepath.Join(d.cfg.DataDir, "torrents")
	localTorrentPath := filepath.Join(torrentDir, entry.Manifest.InfoHashV2+".torrent")
	tBytes, _ := os.ReadFile(localTorrentPath)
	if len(tBytes) == 0 && entry.HasTorrentBlob {
		tURL := fmt.Sprintf("%s/api/v1/torrents/%s.torrent", d.cfg.CatalogAPI, entry.Manifest.InfoHashV2)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, tURL, nil)
		if err == nil {
			resp, err := d.httpClient.Do(req)
			if err == nil && resp.StatusCode == http.StatusOK {
				tBytes, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
			} else if resp != nil {
				resp.Body.Close()
			}
		}
	}
	if len(tBytes) == 0 {
		return fmt.Errorf("failed to download .torrent blob for %s (%s)", entryLabel(entry), entry.Manifest.InfoHashV2)
	}
	if err := os.MkdirAll(torrentDir, 0o755); err == nil {
		_ = os.WriteFile(localTorrentPath, tBytes, 0o644)
	}
	// Only drop into external BitTorrent client watchDir for whole-archive adoption so external clients don't exceed budget!
	if len(allowedPaths) == 0 && d.cfg.WatchDir != "" {
		_ = os.WriteFile(filepath.Join(d.cfg.WatchDir, safeName+".torrent"), tBytes, 0o644)
	}
	if d.p2pEngine != nil {
		if _, err := d.p2pEngine.SeedArchiveSlice(tBytes, entry.Manifest.MagnetURI, allowedPaths); err != nil {
			log.Printf("[openface-seeder] embedded p2p warning for %s: %v", entryLabel(entry), err)
		}
	}
	return nil
}

func (d *Daemon) sendHeartbeat(ctx context.Context) error {
	if len(d.adopted) == 0 {
		return nil
	}
	fullHashes := make([]string, 0, len(d.adopted))
	var sliceReports []catalog.SliceReport
	for ih, rec := range d.adopted {
		if rec.Full {
			fullHashes = append(fullHashes, ih)
		} else if len(rec.Slices) > 0 {
			sliceReports = append(sliceReports, catalog.SliceReport{
				InfoHash: ih,
				SliceIDs: rec.Slices,
			})
		}
	}
	if len(fullHashes) == 0 && len(sliceReports) == 0 {
		return nil
	}
	sort.Strings(fullHashes)
	sort.Slice(sliceReports, func(i, j int) bool { return sliceReports[i].InfoHash < sliceReports[j].InfoHash })

	payload := map[string]any{
		"peer_id":    d.cfg.PeerID,
		"region":     d.cfg.Region,
		"infohashes": fullHashes,
	}
	if len(sliceReports) > 0 {
		payload["slices"] = sliceReports
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.CatalogAPI+"/api/v1/swarm/heartbeat", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat HTTP %d", resp.StatusCode)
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
		ih := strings.TrimSpace(it.InfoHashV2)
		if ih == "" {
			dropped = true
			continue
		}
		// v0.1 backward compatibility: state files without "full" or "slices" represent whole archives!
		if !it.Full && len(it.Slices) == 0 {
			it.Full = true
		}
		d.adopted[ih] = it
		d.usedBytes += it.SizeBytes
		if d.p2pEngine != nil {
			tBytes, _ := os.ReadFile(filepath.Join(d.cfg.DataDir, "torrents", ih+".torrent"))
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
	_ = os.WriteFile(d.statePath(), raw, 0o644)
}
