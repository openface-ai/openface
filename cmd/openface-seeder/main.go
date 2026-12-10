// Command openface-seeder runs a self-healing community seeder node with embedded
// BitTorrent + Mainline DHT + BEP-19 WebSeed swarming and watch-folder handoff.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/openface-ai/openface/pkg/seeder"
)

func main() {
	api := flag.String("api", envOr("OPENFACE_API", "https://openface.co"), "OpenFace catalog API URL")
	peerID := flag.String("peer-id", envOr("OPENFACE_PEER_ID", ""), "Unique seeder node identifier")
	region := flag.String("region", envOr("OPENFACE_REGION", "global"), "Geographic region label (e.g. eu-central, us-east)")
	dataDir := flag.String("data-dir", envOr("OPENFACE_DATA_DIR", "/data"), "Local storage directory")
	watchDir := flag.String("watch-dir", envOr("TORRENT_WATCH_DIR", ""), "Optional BitTorrent client watch folder (defaults to <data-dir>/watch)")
	budgetStr := flag.String("budget", envOr("STORAGE_BUDGET", "500GB"), "Maximum storage budget (e.g. 100GB, 500GB, 2TB)")
	strategy := flag.String("strategy", envOr("STRATEGY", "endangered-first"), "Replication strategy: endangered-first or tier0-only")
	enableP2P := flag.Bool("p2p", envOr("ENABLE_P2P", "true") == "true", "Run embedded BitTorrent + Mainline DHT + WebSeed engine")
	listenPort := flag.Int("listen-port", envIntOr("TORRENT_PORT", 6881), "BitTorrent TCP/UDP listen port (0 = ephemeral)")
	enableRebalance := flag.Bool("rebalance", envOr("ENABLE_REBALANCE", "true") == "true", "Automatically swap over-replicated repos (>25 seeders) to rescue endangered Tier-0 repos (<3 seeders)")
	overSeeders := flag.Int("rebalance-over-seeders", envIntOr("REBALANCE_OVER_SEEDERS", seeder.DefaultOverReplicatedThreshold), "Over-replicated seeder count threshold for rebalancing eviction")
	endangeredSeeders := flag.Int("rebalance-endangered-seeders", envIntOr("REBALANCE_ENDANGERED_SEEDERS", seeder.DefaultEndangeredThreshold), "Tier-0 seeder count threshold triggering rescue rebalancing")
	minHoldStr := flag.String("rebalance-min-hold", envOr("REBALANCE_MIN_HOLD", "30m"), "Minimum duration to hold an adopted repo before eligible for rebalance swap")
	pollSec := flag.Int("poll-seconds", 300, "Swarm rebalance & heartbeat interval in seconds")
	dryRun := flag.Bool("dry-run", false, "Log planned adoptions without writing files or sending heartbeats")
	once := flag.Bool("once", false, "Run a single sync cycle and exit")
	flag.Parse()

	budgetBytes, err := seeder.ParseByteSize(*budgetStr)
	if err != nil {
		log.Fatalf("invalid STORAGE_BUDGET %q: %v", *budgetStr, err)
	}
	minHold, err := time.ParseDuration(*minHoldStr)
	if err != nil {
		log.Fatalf("invalid REBALANCE_MIN_HOLD %q: %v", *minHoldStr, err)
	}

	resolvedWatchDir := strings.TrimSpace(*watchDir)
	if resolvedWatchDir == "" {
		resolvedWatchDir = filepath.Join(*dataDir, "watch")
	}

	d, err := seeder.NewDaemon(seeder.Config{
		PeerID:                  *peerID,
		Region:                  *region,
		CatalogAPI:              *api,
		DataDir:                 *dataDir,
		WatchDir:                resolvedWatchDir,
		StorageBudget:           budgetBytes,
		Strategy:                *strategy,
		PollInterval:            time.Duration(*pollSec) * time.Second,
		EnableEmbeddedP2P:       *enableP2P,
		ListenPort:              *listenPort,
		DisableRebalance:        !*enableRebalance,
		OverReplicatedThreshold: *overSeeders,
		EndangeredThreshold:     *endangeredSeeders,
		MinHoldDuration:         minHold,
		DryRun:                  *dryRun,
	})
	if err != nil {
		log.Fatalf("failed to initialize openface-seeder: %v", err)
	}
	defer d.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *once {
		if err := d.SyncOnce(ctx); err != nil {
			log.Fatalf("sync failed: %v", err)
		}
		return
	}

	if err := d.Run(ctx); err != nil {
		log.Fatalf("seeder exited with error: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
