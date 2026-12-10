// Package seeder implements OpenFace's self-healing "Endangered First" community seeder.
// It queries the Swarm Health API for under-replicated high-priority AI models, enforces
// the operator's STORAGE_BUDGET, drops canonical .torrent files into a BitTorrent client
// watch directory (Transmission/qBittorrent/aria2c), and reports live heartbeats.
package seeder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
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
	adopted    map[string]adoptedRepo // infohash_v2 -> adopted repo
	usedBytes  int64
}

type adoptedRepo struct {
	RepoID     string    `json:"repo_id"`
	RepoType   string    `json:"repo_type"`
	InfoHashV2 string    `json:"infohash_v2"`
	MagnetURI  string    `json:"magnet_uri,omitempty"`
	SizeBytes  int64     `json:"size_bytes"`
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

// SyncOnce fetches the current Endangered Priority List, adopts repos that fit within
// STORAGE_BUDGET, emits .torrent/magnet handoff files, and reports a Swarm Heartbeat.
func (d *Daemon) SyncOnce(ctx context.Context) error {
	entries, err := d.fetchEndangeredList(ctx)
	if err != nil {
		return err
	}

	newlyAdopted := 0
	for _, entry := range entries {
		ih := strings.TrimSpace(entry.Manifest.InfoHashV2)
		if ih == "" || !entry.HasTorrentBlob {
			// Skip unindexed catalog targets so we never burn storage budget on entries without a verified .torrent.
			continue
		}
		if _, already := d.adopted[ih]; already {
			continue
		}
		if d.cfg.Strategy == "tier0-only" && entry.Manifest.Tier != 0 {
			continue
		}
		sz := entry.Manifest.TotalSizeBytes
		if d.cfg.StorageBudget > 0 && d.usedBytes+sz > d.cfg.StorageBudget {
			continue
		}

		if d.cfg.DryRun {
			log.Printf("[openface-seeder] [dry-run] would adopt %s (%s, seeders=%d, size=%dB)",
				entry.Manifest.RepoID, entry.Health, entry.SeederCount, sz)
			continue
		}

		if err := d.adoptEntry(ctx, entry); err != nil {
			log.Printf("[openface-seeder] failed to adopt %s: %v", entry.Manifest.RepoID, err)
			continue
		}
		d.adopted[ih] = adoptedRepo{
			RepoID:     entry.Manifest.RepoID,
			RepoType:   entry.Manifest.RepoType,
			InfoHashV2: ih,
			MagnetURI:  entry.Manifest.MagnetURI,
			SizeBytes:  sz,
			AdoptedAt:  time.Now().UTC(),
		}
		d.usedBytes += sz
		newlyAdopted++
		log.Printf("[openface-seeder] adopted %s (tier=%d seeders=%d) -> budget used %d / %d bytes",
			entry.Manifest.RepoID, entry.Manifest.Tier, entry.SeederCount, d.usedBytes, d.cfg.StorageBudget)
	}

	if newlyAdopted > 0 {
		d.saveState()
	}

	if err := d.sendHeartbeat(ctx); err != nil {
		return fmt.Errorf("heartbeat failed: %w", err)
	}
	return nil
}

func (d *Daemon) fetchEndangeredList(ctx context.Context) ([]catalog.Entry, error) {
	u := d.cfg.CatalogAPI + "/api/v1/swarm/endangered?limit=100"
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

func (d *Daemon) adoptEntry(ctx context.Context, entry catalog.Entry) error {
	safeName := strings.ReplaceAll(entry.Manifest.RepoID, "/", "--")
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

	// Write magnet pointer file for aria2c / scripts.
	magnetPath := filepath.Join(d.cfg.DataDir, "magnets.txt")
	f, err := os.OpenFile(magnetPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err == nil {
		_, _ = fmt.Fprintf(f, "%s\n", entry.Manifest.MagnetURI)
		_ = f.Close()
	}

	// Fetch raw .torrent blob if hosted by catalog; hand off to watchDir AND/OR embedded P2P swarm!
	var tBytes []byte
	if entry.HasTorrentBlob {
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
		return fmt.Errorf("failed to download .torrent blob for %s (%s)", entry.Manifest.RepoID, entry.Manifest.InfoHashV2)
	}
	torrentDir := filepath.Join(d.cfg.DataDir, "torrents")
	if err := os.MkdirAll(torrentDir, 0o755); err == nil {
		_ = os.WriteFile(filepath.Join(torrentDir, entry.Manifest.InfoHashV2+".torrent"), tBytes, 0o644)
	}
	if d.cfg.WatchDir != "" {
		_ = os.WriteFile(filepath.Join(d.cfg.WatchDir, safeName+".torrent"), tBytes, 0o644)
	}
	if d.p2pEngine != nil {
		if _, err := d.p2pEngine.SeedArchive(tBytes, entry.Manifest.MagnetURI); err != nil {
			log.Printf("[openface-seeder] embedded p2p warning for %s: %v", entry.Manifest.RepoID, err)
		}
	}
	return nil
}

func (d *Daemon) sendHeartbeat(ctx context.Context) error {
	if len(d.adopted) == 0 {
		return nil
	}
	hashes := make([]string, 0, len(d.adopted))
	for ih := range d.adopted {
		hashes = append(hashes, ih)
	}
	body, _ := json.Marshal(map[string]any{
		"peer_id":    d.cfg.PeerID,
		"region":     d.cfg.Region,
		"infohashes": hashes,
	})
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
		d.adopted[ih] = it
		d.usedBytes += it.SizeBytes
		if d.p2pEngine != nil {
			tBytes, _ := os.ReadFile(filepath.Join(d.cfg.DataDir, "torrents", ih+".torrent"))
			if len(tBytes) > 0 || it.MagnetURI != "" {
				if _, err := d.p2pEngine.SeedArchive(tBytes, it.MagnetURI); err != nil {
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
