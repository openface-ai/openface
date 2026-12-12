package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/seeder"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

const (
	defaultSeedListenPort    = 6883
	defaultPullSeedUploadCap = 5_000_000 // Polite 5 MB/s default upload cap for interactive `openface pull` opt-in
)

type seedConfig struct {
	Enabled            bool   `json:"enabled"`
	Prompted           bool   `json:"prompted"`
	CatalogAPI         string `json:"api"`
	PeerID             string `json:"peer_id"`
	Region             string `json:"region"`
	ListenPort         int    `json:"listen_port"`
	MaxUploadBytesPerS int64  `json:"max_upload_bps"`
	LatencyPad         string `json:"latency_pad,omitempty"`
	Autostart          bool   `json:"autostart,omitempty"`
}

type seedRegistryEntry struct {
	RepoID      string    `json:"repo_id"`
	RepoType    string    `json:"repo_type"`
	Subset      string    `json:"subset,omitempty"`
	InfoHashV1  string    `json:"infohash_v1,omitempty"`
	InfoHashV2  string    `json:"infohash_v2"`
	TorrentName string    `json:"torrent_name"`
	SourceDir   string    `json:"source_dir"`
	SizeBytes   int64     `json:"size_bytes"`
	Files       []string  `json:"files,omitempty"`
	AddedAt     time.Time `json:"added_at"`
}

func defaultSeedHome() string {
	if env := strings.TrimSpace(os.Getenv("OPENFACE_HOME")); env != "" {
		return filepath.Join(env, "seed")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".openface", "seed")
	}
	return filepath.Join(os.TempDir(), "openface-seed")
}

func seedConfigPath(home string) string   { return filepath.Join(home, "config.json") }
func seedRegistryPath(home string) string { return filepath.Join(home, "registry.json") }
func seedPIDPath(home string) string      { return filepath.Join(home, "daemon.pid") }
func seedLogPath(home string) string      { return filepath.Join(home, "daemon.log") }
func seedTorrentsDir(home string) string  { return filepath.Join(home, "torrents") }
func seedDataDir(home string) string      { return filepath.Join(home, "data") }

func loadSeedConfig(home string) seedConfig {
	cfg := seedConfig{
		CatalogAPI: "https://openface.co",
		Region:     "global",
		ListenPort: defaultSeedListenPort,
	}
	raw, err := os.ReadFile(seedConfigPath(home))
	if err == nil {
		_ = json.Unmarshal(raw, &cfg)
	}
	if cfg.CatalogAPI == "" {
		cfg.CatalogAPI = "https://openface.co"
	}
	cfg.CatalogAPI = strings.TrimRight(cfg.CatalogAPI, "/")
	if cfg.Region == "" {
		cfg.Region = "global"
	}
	if cfg.ListenPort < 0 || cfg.ListenPort > 65535 {
		cfg.ListenPort = defaultSeedListenPort
	}
	if cfg.PeerID == "" {
		var b [6]byte
		if _, err := rand.Read(b[:]); err == nil {
			cfg.PeerID = "openface-pull-" + hex.EncodeToString(b[:])
		} else {
			cfg.PeerID = fmt.Sprintf("openface-pull-%d", time.Now().Unix())
		}
	}
	return cfg
}

func saveSeedConfig(home string, cfg seedConfig) error {
	if err := os.MkdirAll(home, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := seedConfigPath(home) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, seedConfigPath(home))
}

func loadSeedRegistry(home string) []seedRegistryEntry {
	raw, err := os.ReadFile(seedRegistryPath(home))
	if err != nil {
		return nil
	}
	var items []seedRegistryEntry
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil
	}
	return items
}

func saveSeedRegistry(home string, items []seedRegistryEntry) error {
	if err := os.MkdirAll(home, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(items, "", "  ")
	if err != nil {
		return err
	}
	tmp := seedRegistryPath(home) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, seedRegistryPath(home))
}

type daemonPIDRecord struct {
	PID       int       `json:"pid"`
	Exe       string    `json:"exe,omitempty"`
	StartedAt time.Time `json:"started_at,omitempty"`
}

func readDaemonPID(home string) int {
	raw, err := os.ReadFile(seedPIDPath(home))
	if err != nil {
		return 0
	}
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "{") {
		var rec daemonPIDRecord
		if json.Unmarshal([]byte(trimmed), &rec) == nil && rec.PID > 0 {
			return rec.PID
		}
		return 0
	}
	pid, err := strconv.Atoi(trimmed)
	if err != nil || pid <= 0 {
		return 0
	}
	return pid
}

func writeDaemonPID(home string, pid int) error {
	if err := os.MkdirAll(home, 0o755); err != nil {
		return err
	}
	exe, _ := os.Executable()
	rec := daemonPIDRecord{
		PID:       pid,
		Exe:       exe,
		StartedAt: time.Now().UTC(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp := seedPIDPath(home) + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, seedPIDPath(home))
}

func isSeedDaemonRunning(home string) (int, bool) {
	pid := readDaemonPID(home)
	if pid <= 0 {
		return 0, false
	}
	if hasLock, held := isDaemonLockHeld(home); hasLock {
		if !held {
			return 0, false
		}
		return pid, isProcessAlive(pid)
	}
	// Legacy pre-v0.3.4 daemons without daemon.lock (or Windows): check PID ownership/liveness.
	return pid, isProcessAlive(pid)
}

func isValidHex64(s string) bool {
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

func cmdSeed(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printSeedUsage()
		return nil
	}
	switch args[0] {
	case "on", "start":
		return cmdSeedOn(args[1:])
	case "off", "stop":
		return cmdSeedOff(args[1:])
	case "status":
		return cmdSeedStatus(args[1:])
	case "rm", "remove":
		return cmdSeedRemove(args[1:])
	case "run":
		return cmdSeedRun(args[1:])
	default:
		return fmt.Errorf("unknown seed subcommand %q (expected: on, off, status, rm, run)", args[0])
	}
}

func printSeedUsage() {
	fmt.Print(`openface seed — Lightweight zero-copy background seeder for pulled models & datasets

Usage:
  openface seed on [flags]      Enable & start background seeding for pulled repos
  openface seed off             Stop background seeder (never deletes downloaded models)
  openface seed status          Show daemon status, upload cap, and seeded repos
  openface seed rm <repo_id>    Stop seeding a specific repo (keeps files on disk)
  openface seed run             Run the background seeder loop in the foreground

Flags for "openface seed on":
  --max-upload <rate>     Optional upload cap per second (e.g. 5MB, 20MB, 0=unlimited)
  --latency-pad <range>   Optional P2P/DHT RTT padding (e.g. 50ms-200ms, 0=off; pair with VPN)
  --port <port>           BitTorrent TCP/UDP listen port (default: 6883, 0=ephemeral)
  --api <url>           OpenFace catalog API URL (default: https://openface.co)
  --region <label>      Optional region tag for heartbeats (default: global)
  --autostart           Also install user login autostart (macOS launchd / Linux systemd)
  --home <dir>          State directory (default: ~/.openface/seed)
`)
}

func parseUploadCap(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" || strings.EqualFold(s, "unlimited") || strings.EqualFold(s, "none") {
		return 0, nil
	}
	s = strings.TrimSuffix(strings.TrimSuffix(s, "/s"), "/S")
	return seeder.ParseByteSize(s)
}

func cmdSeedOn(args []string) error {
	fs := flag.NewFlagSet("seed on", flag.ExitOnError)
	home := fs.String("home", defaultSeedHome(), "State directory for background seeder")
	api := fs.String("api", "", "OpenFace catalog API URL")
	region := fs.String("region", "", "Region label for heartbeats")
	port := fs.Int("port", -1, "BitTorrent TCP/UDP listen port (0 = ephemeral)")
	maxUp := fs.String("max-upload", "", "Max upload rate per second (e.g. 5MB, 20MB, 0=unlimited)")
	latencyPad := fs.String("latency-pad", "", "Optional P2P/DHT outbound RTT padding (e.g. 50ms-200ms, 0=off)")
	autostart := fs.Bool("autostart", false, "Install user login autostart (macOS launchd / Linux systemd)")
	if err := fs.Parse(reorderFlags(args, map[string]bool{"autostart": true})); err != nil {
		return err
	}

	cfg := loadSeedConfig(*home)
	prevPort := cfg.ListenPort
	prevUp := cfg.MaxUploadBytesPerS
	prevAPI := cfg.CatalogAPI
	prevPad := cfg.LatencyPad
	cfg.Enabled = true
	cfg.Prompted = true
	if strings.TrimSpace(*api) != "" {
		cfg.CatalogAPI = strings.TrimRight(strings.TrimSpace(*api), "/")
	}
	if strings.TrimSpace(*region) != "" {
		cfg.Region = strings.TrimSpace(*region)
	}
	if *port >= 0 {
		if *port > 65535 {
			return fmt.Errorf("invalid --port %d", *port)
		}
		cfg.ListenPort = *port
	}
	if strings.TrimSpace(*maxUp) != "" {
		bps, err := parseUploadCap(*maxUp)
		if err != nil {
			return fmt.Errorf("invalid --max-upload %q: %w", *maxUp, err)
		}
		cfg.MaxUploadBytesPerS = bps
	}
	if strings.TrimSpace(*latencyPad) != "" {
		lo, hi, err := p2p.ParseLatencyPad(*latencyPad)
		if err != nil {
			return err
		}
		if lo == 0 && hi == 0 {
			cfg.LatencyPad = ""
		} else {
			cfg.LatencyPad = strings.TrimSpace(*latencyPad)
		}
	}
	if *autostart {
		cfg.Autostart = true
	}
	if err := saveSeedConfig(*home, cfg); err != nil {
		return err
	}

	settingsChanged := cfg.ListenPort != prevPort || cfg.MaxUploadBytesPerS != prevUp || cfg.CatalogAPI != prevAPI || cfg.LatencyPad != prevPad
	var pid int
	var err error
	if *autostart {
		// Stop any manually spawned daemon before letting launchd/systemd own the single daemon instance
		// (prevents duplicate-daemon restart loops).
		if curPID, running := isSeedDaemonRunning(*home); running {
			_ = terminateProcess(curPID, 3*time.Second)
			_ = os.Remove(seedPIDPath(*home))
		}
		if svcPath, aErr := installAutostartService(*home); aErr != nil {
			fmt.Fprintf(os.Stderr, "[openface] warning: could not configure login autostart: %v\n", aErr)
			pid, err = ensureSeedDaemonRunning(*home, "", settingsChanged)
		} else {
			fmt.Printf("[openface] login autostart installed (%s)\n", svcPath)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if p, running := isSeedDaemonRunning(*home); running {
					pid = p
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if pid == 0 {
				pid, err = ensureSeedDaemonRunning(*home, "", false)
			}
		}
	} else {
		pid, err = ensureSeedDaemonRunning(*home, "", settingsChanged)
	}
	if err != nil {
		return err
	}

	capLabel := "unlimited"
	if cfg.MaxUploadBytesPerS > 0 {
		capLabel = formatSeedBytes(cfg.MaxUploadBytesPerS) + "/s"
	}
	reg := loadSeedRegistry(*home)
	fmt.Printf("[OK] Background seeding enabled (pid=%d, port=%d, max_upload=%s, repos=%d)\n",
		pid, cfg.ListenPort, capLabel, len(reg))
	fmt.Printf("     Every verified `openface pull` will now auto-seed with 0 extra disk space.\n")
	fmt.Printf("     Logs: %s  |  Stop anytime: openface seed off\n", seedLogPath(*home))
	return nil
}

func cmdSeedOff(args []string) error {
	fs := flag.NewFlagSet("seed off", flag.ExitOnError)
	home := fs.String("home", defaultSeedHome(), "State directory for background seeder")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg := loadSeedConfig(*home)
	cfg.Enabled = false
	cfg.Prompted = true
	cfg.Autostart = false
	if err := saveSeedConfig(*home, cfg); err != nil {
		return err
	}

	removeAutostartService()

	if pid, running := isSeedDaemonRunning(*home); running {
		_ = terminateProcess(pid, 3*time.Second)
		_ = os.Remove(seedPIDPath(*home))
		fmt.Printf("[OK] Background seeder stopped (pid=%d). All downloaded models remain intact on disk.\n", pid)
		return nil
	}
	_ = os.Remove(seedPIDPath(*home))
	fmt.Println("[OK] Background seeding disabled (daemon was not running).")
	return nil
}

func cmdSeedStatus(args []string) error {
	fs := flag.NewFlagSet("seed status", flag.ExitOnError)
	home := fs.String("home", defaultSeedHome(), "State directory for background seeder")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg := loadSeedConfig(*home)
	pid, alive := isSeedDaemonRunning(*home)
	reg := loadSeedRegistry(*home)

	state := "OFF"
	if cfg.Enabled {
		state = "ON"
	}
	daemonStr := "stopped"
	if alive {
		daemonStr = fmt.Sprintf("running (pid %d)", pid)
	}
	capLabel := "unlimited"
	if cfg.MaxUploadBytesPerS > 0 {
		capLabel = formatSeedBytes(cfg.MaxUploadBytesPerS) + "/s"
	}

	var totalBytes int64
	for _, it := range reg {
		totalBytes += it.SizeBytes
	}

	fmt.Printf("OpenFace Background Seeder\n")
	fmt.Printf("  Auto-seed on pull : %s\n", state)
	fmt.Printf("  Daemon            : %s\n", daemonStr)
	fmt.Printf("  Peer ID           : %s\n", cfg.PeerID)
	fmt.Printf("  Catalog API       : %s\n", cfg.CatalogAPI)
	fmt.Printf("  Listen port       : %d\n", cfg.ListenPort)
	fmt.Printf("  Max upload rate   : %s\n", capLabel)
	padLabel := "off"
	if cfg.LatencyPad != "" {
		padLabel = cfg.LatencyPad
	}
	fmt.Printf("  Latency padding   : %s\n", padLabel)
	fmt.Printf("  Registered repos  : %d (%s zero-copy)\n", len(reg), formatSeedBytes(totalBytes))
	fmt.Printf("  Log file          : %s\n", seedLogPath(*home))

	if len(reg) > 0 {
		fmt.Println("\nRegistered pulled archives:")
		for _, it := range reg {
			label := it.RepoID
			if it.Subset != "" {
				label += " [" + it.Subset + "]"
			}
			diskState := "ready"
			if _, err := os.Stat(it.SourceDir); err != nil {
				diskState = "missing on disk (will auto-prune)"
			}
			fmt.Printf("  - %-38s  %9s  [%s]  %s\n", label, formatSeedBytes(it.SizeBytes), diskState, it.SourceDir)
		}
	}
	return nil
}

func cmdSeedRemove(args []string) error {
	fs := flag.NewFlagSet("seed rm", flag.ExitOnError)
	home := fs.String("home", defaultSeedHome(), "State directory for background seeder")
	if err := fs.Parse(reorderFlags(args, nil)); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: openface seed rm <repo_id_or_infohash>")
	}
	target := strings.TrimSpace(fs.Arg(0))
	reg := loadSeedRegistry(*home)
	kept := make([]seedRegistryEntry, 0, len(reg))
	removed := 0
	for _, it := range reg {
		if strings.EqualFold(it.RepoID, target) || strings.EqualFold(it.InfoHashV2, target) || strings.EqualFold(it.TorrentName, target) {
			removed++
			continue
		}
		kept = append(kept, it)
	}
	if removed == 0 {
		return fmt.Errorf("no registered seeded repo matched %q", target)
	}
	if err := saveSeedRegistry(*home, kept); err != nil {
		return err
	}
	fmt.Printf("[OK] Removed %d repo(s) matching %q from background seeding (local files untouched).\n", removed, target)
	return nil
}

func ensureSeedDaemonRunning(home, exeOverride string, restartIfRunning bool) (int, error) {
	if pid, running := isSeedDaemonRunning(home); running {
		if !restartIfRunning {
			return pid, nil
		}
		_ = terminateProcess(pid, 3*time.Second)
		_ = os.Remove(seedPIDPath(home))
	}
	if err := os.MkdirAll(home, 0o755); err != nil {
		return 0, err
	}
	exe := strings.TrimSpace(exeOverride)
	if exe == "" {
		var err error
		exe, err = os.Executable()
		if err != nil {
			return 0, fmt.Errorf("locate openface binary: %w", err)
		}
	}
	logFile, err := os.OpenFile(seedLogPath(home), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return 0, fmt.Errorf("open daemon log: %w", err)
	}
	cmd := exec.Command(exe, "seed", "run", "--home", home)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	configureDetachedProc(cmd)
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return 0, fmt.Errorf("start background seeder: %w", err)
	}
	childPID := cmd.Process.Pid
	_ = logFile.Close()
	_ = cmd.Process.Release()

	// Wait up to 3s for the child daemon to initialize its P2P socket and record its PID.
	// Checking daemon.pid (written only after p2p.NewEngine succeeds) avoids Unix zombie false-positives.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if readDaemonPID(home) == childPID && isProcessAlive(childPID) {
			return childPID, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return 0, fmt.Errorf("background seeder did not become ready; inspect %s", seedLogPath(home))
}

func cmdSeedRun(args []string) error {
	fs := flag.NewFlagSet("seed run", flag.ExitOnError)
	home := fs.String("home", defaultSeedHome(), "State directory for background seeder")
	if err := fs.Parse(args); err != nil {
		return err
	}

	lockFile, err := acquireDaemonLock(*home)
	if err != nil {
		existing := readDaemonPID(*home)
		if existing > 0 {
			return fmt.Errorf("background seeder already running (pid=%d)", existing)
		}
		return fmt.Errorf("background seeder already running (%w)", err)
	}
	defer releaseDaemonLock(lockFile)

	if existing := readDaemonPID(*home); existing > 0 && existing != os.Getpid() && isProcessAlive(existing) {
		return fmt.Errorf("background seeder already running (pid=%d)", existing)
	}

	cfg := loadSeedConfig(*home)
	if err := os.MkdirAll(seedTorrentsDir(*home), 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(seedDataDir(*home), 0o755); err != nil {
		return err
	}

	padMin, padMax, _ := p2p.ParseLatencyPad(cfg.LatencyPad)
	listenPort := cfg.ListenPort
	eng, err := p2p.NewEngine(p2p.Config{
		DataDir:              seedDataDir(*home),
		ListenPort:           listenPort,
		Seed:                 true,
		MaxUploadBytesPerSec: cfg.MaxUploadBytesPerS,
		LatencyPadMin:        padMin,
		LatencyPadMax:        padMax,
	})
	if err != nil && listenPort != 0 {
		log.Printf("[openface-seed] port %d unavailable (%v); falling back to ephemeral port", listenPort, err)
		listenPort = 0
		eng, err = p2p.NewEngine(p2p.Config{
			DataDir:              seedDataDir(*home),
			ListenPort:           0,
			Seed:                 true,
			MaxUploadBytesPerSec: cfg.MaxUploadBytesPerS,
			LatencyPadMin:        padMin,
			LatencyPadMax:        padMax,
		})
	}
	if err != nil {
		return fmt.Errorf("start p2p seed engine: %w", err)
	}
	defer eng.Close()

	// Write daemon.pid only AFTER P2P socket initialization succeeds so parent readiness check is exact.
	if err := writeDaemonPID(*home, os.Getpid()); err != nil {
		return err
	}
	defer func() {
		if readDaemonPID(*home) == os.Getpid() {
			_ = os.Remove(seedPIDPath(*home))
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("[openface-seed] daemon started pid=%d peer=%s port=%d max_upload=%d B/s api=%s",
		os.Getpid(), cfg.PeerID, listenPort, cfg.MaxUploadBytesPerS, cfg.CatalogAPI)

	active := make(map[string]seedRegistryEntry) // infohash_v2 -> active entry
	httpClient := &http.Client{Timeout: 20 * time.Second}

	syncRegistry := func() {
		reg := loadSeedRegistry(*home)
		wanted := make(map[string]seedRegistryEntry, len(reg))
		pruned := false
		kept := make([]seedRegistryEntry, 0, len(reg))
		for _, it := range reg {
			ih := strings.ToLower(strings.TrimSpace(it.InfoHashV2))
			if !isValidHex64(ih) || it.SourceDir == "" {
				pruned = true
				continue
			}
			if fi, err := os.Stat(it.SourceDir); err != nil || !fi.IsDir() {
				log.Printf("[openface-seed] source dir removed (%s); unregistering %s", it.SourceDir, it.RepoID)
				pruned = true
				continue
			}
			it.InfoHashV2 = ih
			wanted[ih] = it
			kept = append(kept, it)
		}
		if pruned {
			_ = saveSeedRegistry(*home, kept)
		}

		// Drop removed or deleted entries.
		for ih, prev := range active {
			if _, ok := wanted[ih]; !ok {
				eng.DropArchive(prev.InfoHashV2, prev.InfoHashV1, prev.TorrentName)
				cleanupSeedLinkTree(seedDataDir(*home), prev.TorrentName)
				delete(active, ih)
				log.Printf("[openface-seed] stopped seeding %s", prev.RepoID)
			}
		}

		// Load newly registered entries cleanly via zero-copy symlinks.
		for ih, it := range wanted {
			if prev, ok := active[ih]; ok && prev.SourceDir == it.SourceDir {
				continue
			}
			tPath := filepath.Join(seedTorrentsDir(*home), ih+".torrent")
			tBytes, err := os.ReadFile(tPath)
			if err != nil {
				log.Printf("[openface-seed] missing torrent blob for %s (%v)", it.RepoID, err)
				continue
			}
			v1, v2, err := torrentpack.VerifyTorrentInfoHashes(tBytes)
			if err != nil || !strings.EqualFold(v2, ih) {
				log.Printf("[openface-seed] rejecting tampered torrent blob for %s", it.RepoID)
				continue
			}
			tName, err := p2p.TorrentName(tBytes)
			if err != nil {
				log.Printf("[openface-seed] unsafe torrent name for %s: %v", it.RepoID, err)
				continue
			}
			if err := prepareSeedLinkTree(seedDataDir(*home), tName, it.SourceDir, it.Files); err != nil {
				log.Printf("[openface-seed] symlink prep failed for %s: %v", it.RepoID, err)
				continue
			}
			if _, err := eng.SeedExistingLocal(tBytes); err != nil {
				log.Printf("[openface-seed] p2p attach failed for %s: %v", it.RepoID, err)
				continue
			}
			it.InfoHashV1 = v1
			it.TorrentName = tName
			active[ih] = it
			log.Printf("[openface-seed] verifying & seeding %s (%s zero-copy from %s)",
				it.RepoID, formatSeedBytes(it.SizeBytes), it.SourceDir)
		}
	}

	lastSentSig := ""
	sendHeartbeat := func(force bool) {
		if len(active) == 0 {
			return
		}
		progress := eng.Progress()
		verifiedNames := make(map[string]bool, len(progress))
		verifiedHashes := make(map[string]bool, len(progress))
		for _, tp := range progress {
			if tp.Seeding {
				if tp.Name != "" {
					verifiedNames[tp.Name] = true
				}
				if tp.InfoHash != "" {
					verifiedHashes[strings.ToLower(tp.InfoHash)] = true
				}
			}
		}
		var ready []string
		for ih, it := range active {
			if verifiedNames[it.TorrentName] ||
				(it.InfoHashV1 != "" && verifiedHashes[strings.ToLower(it.InfoHashV1)]) ||
				verifiedHashes[ih] {
				ready = append(ready, ih)
			}
		}
		if len(ready) == 0 {
			return
		}
		sort.Strings(ready)
		sig := strings.Join(ready, ",")
		if !force && sig == lastSentSig {
			return
		}
		payload := map[string]any{
			"peer_id":    cfg.PeerID,
			"region":     cfg.Region,
			"infohashes": ready,
		}
		body, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.CatalogAPI+"/api/v1/swarm/heartbeat", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			log.Printf("[openface-seed] heartbeat warning: %v", err)
			return
		}
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			log.Printf("[openface-seed] heartbeat HTTP %d", resp.StatusCode)
			return
		}
		if sig != lastSentSig {
			lastSentSig = sig
			log.Printf("[openface-seed] heartbeat synced with %s (peer=%s, verified_repos=%d)", cfg.CatalogAPI, cfg.PeerID, len(ready))
		}
	}

	syncRegistry()
	sendHeartbeat(true)

	reloadTicker := time.NewTicker(5 * time.Second)
	defer reloadTicker.Stop()
	hbTicker := time.NewTicker(90 * time.Second)
	defer hbTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[openface-seed] shutting down gracefully")
			return nil
		case <-reloadTicker.C:
			syncRegistry()
			sendHeartbeat(false)
		case <-hbTicker.C:
			sendHeartbeat(true)
		}
	}
}

// maybeRegisterPulledArchive handles opt-in background seeding right after `openface pull` finishes.
// Never silently starts a daemon without consent; never blocks non-TTY scripts/CI.
func maybeRegisterPulledArchive(ctx context.Context, apiBase string, entry *catalog.Entry, downloadDir string, forceSeed, noSeed bool) {
	if noSeed || entry == nil || !entry.HasTorrentBlob {
		return
	}
	ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
	if !isValidHex64(ih) {
		return
	}

	home := defaultSeedHome()
	cfg := loadSeedConfig(home)

	shouldSeed := forceSeed || cfg.Enabled
	if forceSeed && !cfg.Enabled {
		cfg.Enabled = true
		cfg.Prompted = true
		cfg.CatalogAPI = strings.TrimRight(apiBase, "/")
		_ = saveSeedConfig(home, cfg)
	}

	if !shouldSeed && !cfg.Prompted {
		if isInteractiveTerminal() {
			fmt.Printf("\nKeep seeding pulled models in the background (0 extra disk, polite 5 MB/s upload cap; stop anytime: `openface seed off`)? [y/N]: ")
			reader := bufio.NewReader(os.Stdin)
			line, _ := reader.ReadString('\n')
			ans := strings.ToLower(strings.TrimSpace(line))
			cfg.Prompted = true
			if ans == "y" || ans == "yes" {
				cfg.Enabled = true
				cfg.CatalogAPI = strings.TrimRight(apiBase, "/")
				if cfg.MaxUploadBytesPerS == 0 {
					cfg.MaxUploadBytesPerS = defaultPullSeedUploadCap
				}
				shouldSeed = true
			}
			_ = saveSeedConfig(home, cfg)
		} else {
			fmt.Printf("Tip: run `openface seed on --max-upload 5MB` (or pass `--seed`) to automatically seed pulled models with 0 extra disk space.\n")
			printHFCacheSeedHint()
			return
		}
	}

	if !shouldSeed {
		printHFCacheSeedHint()
		return
	}

	if err := registerPulledRepoForSeeding(ctx, home, apiBase, entry, downloadDir); err != nil {
		fmt.Fprintf(os.Stderr, "[openface] background seed handoff skipped: %v\n", err)
		return
	}
	pid, err := ensureSeedDaemonRunning(home, "", false)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[openface] registered for seeding, but could not start background daemon: %v\n", err)
		return
	}
	capNote := "uncapped upload"
	if cfg.MaxUploadBytesPerS > 0 {
		capNote = fmt.Sprintf("upload cap %.1f MB/s", float64(cfg.MaxUploadBytesPerS)/1e6)
	}
	fmt.Printf("[openface] background seeding active for %s (0 extra disk, %s, pid=%d; stop anytime: openface seed off)\n",
		entry.Manifest.RepoID, capNote, pid)
	printHFCacheSeedHint()
}

func printHFCacheSeedHint() {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return
	}
	hubDir := filepath.Join(home, ".cache", "huggingface", "hub")
	if env := strings.TrimSpace(os.Getenv("HF_HUB_CACHE")); env != "" {
		hubDir = env
	} else if env := strings.TrimSpace(os.Getenv("HF_HOME")); env != "" {
		hubDir = filepath.Join(env, "hub")
	}
	entries, err := os.ReadDir(hubDir)
	if err != nil {
		return
	}
	cached := 0
	for _, de := range entries {
		if !de.IsDir() {
			continue
		}
		name := de.Name()
		if strings.HasPrefix(name, "models--") || strings.HasPrefix(name, "datasets--") {
			cached++
		}
	}
	if cached > 0 {
		fmt.Printf("Tip: found %d cached Hugging Face %s in %s — run `openface seed-hf-cache --seed` to seed them with 0 extra disk.\n",
			cached, map[bool]string{true: "repo", false: "repos"}[cached == 1], hubDir)
	}
}

func registerPulledRepoForSeeding(ctx context.Context, home, apiBase string, entry *catalog.Entry, downloadDir string) error {
	ih := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2))
	if !isValidHex64(ih) {
		return fmt.Errorf("invalid infohash_v2")
	}
	absDir, err := filepath.Abs(downloadDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(seedTorrentsDir(home), 0o755); err != nil {
		return err
	}

	// Fetch and cryptographically verify canonical .torrent blob if not already cached.
	tPath := filepath.Join(seedTorrentsDir(home), ih+".torrent")
	tBytes, err := os.ReadFile(tPath)
	if err != nil || len(tBytes) == 0 {
		client := &http.Client{Timeout: 30 * time.Second}
		candidates := mirror.BuildCandidateList(apiBase, nil)
		resp, _, err := mirror.GetWithFailover(ctx, client, candidates, "/api/v1/torrents/"+ih+".torrent")
		if err != nil {
			return err
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return fmt.Errorf("fetch canonical torrent HTTP %d", resp.StatusCode)
		}
		tBytes = raw
	}

	v1, v2, err := torrentpack.VerifyTorrentInfoHashes(tBytes)
	if err != nil || !strings.EqualFold(v2, ih) {
		return fmt.Errorf("torrent infohash mismatch (got=%s want=%s)", v2, ih)
	}
	tName, err := p2p.TorrentName(tBytes)
	if err != nil {
		return err
	}
	if err := os.WriteFile(tPath, tBytes, 0o644); err != nil {
		return err
	}

	// If P2P pull downloaded into <outDir>/<tName>/..., point SourceDir to the actual repo root.
	sourceDir := absDir
	nested := filepath.Join(absDir, tName)
	if fi, statErr := os.Stat(nested); statErr == nil && fi.IsDir() {
		sourceDir = nested
	}

	filePaths := make([]string, 0, len(entry.Manifest.Files))
	for _, f := range entry.Manifest.Files {
		clean := strings.TrimPrefix(filepath.ToSlash(f.Path), "/")
		if clean != "" {
			filePaths = append(filePaths, clean)
		}
	}

	if err := prepareSeedLinkTree(seedDataDir(home), tName, sourceDir, filePaths); err != nil {
		return err
	}

	reg := loadSeedRegistry(home)
	rec := seedRegistryEntry{
		RepoID:      entry.Manifest.RepoID,
		RepoType:    entry.Manifest.RepoType,
		Subset:      entry.Manifest.Subset,
		InfoHashV1:  v1,
		InfoHashV2:  ih,
		TorrentName: tName,
		SourceDir:   sourceDir,
		SizeBytes:   entry.Manifest.TotalSizeBytes,
		Files:       filePaths,
		AddedAt:     time.Now().UTC(),
	}
	replaced := false
	for i := range reg {
		if strings.EqualFold(reg[i].InfoHashV2, ih) {
			reg[i] = rec
			replaced = true
			break
		}
	}
	if !replaced {
		reg = append(reg, rec)
	}
	return saveSeedRegistry(home, reg)
}

func prepareSeedLinkTree(dataDir, torrentName, sourceDir string, manifestFiles []string) error {
	if torrentName == "" || strings.Contains(torrentName, "..") || strings.ContainsAny(torrentName, `/\`) {
		return fmt.Errorf("unsafe torrent name %q", torrentName)
	}
	linkRoot := filepath.Join(dataDir, torrentName)
	if err := os.MkdirAll(linkRoot, 0o755); err != nil {
		return err
	}

	linkFile := func(rel string) error {
		src, err := safeJoinUnder(sourceDir, rel)
		if err != nil {
			return err
		}
		dst, err := safeJoinUnder(linkRoot, rel)
		if err != nil {
			return err
		}
		if _, err := os.Stat(src); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		_ = os.Remove(dst)
		if err := os.Symlink(src, dst); err != nil {
			// Fallback to hardlink (still 0 bytes duplicated) on platforms disallowing symlinks.
			if linkErr := os.Link(src, dst); linkErr != nil {
				return err
			}
		}
		return nil
	}

	if len(manifestFiles) > 0 {
		for _, rel := range manifestFiles {
			if err := linkFile(rel); err != nil {
				return err
			}
		}
		return nil
	}

	return filepath.WalkDir(sourceDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(sourceDir, path)
		if err != nil {
			return err
		}
		return linkFile(filepath.ToSlash(rel))
	})
}

func cleanupSeedLinkTree(dataDir, torrentName string) {
	if torrentName == "" || strings.Contains(torrentName, "..") || strings.ContainsAny(torrentName, `/\`) {
		return
	}
	absRoot, err := filepath.Abs(dataDir)
	if err != nil {
		return
	}
	target, err := filepath.Abs(filepath.Join(absRoot, torrentName))
	if err != nil || target == absRoot || !strings.HasPrefix(target, absRoot+string(filepath.Separator)) {
		return
	}
	_ = os.RemoveAll(target)
}

func isInteractiveTerminal() bool {
	fi, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}

func formatSeedBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	f := float64(n)
	switch {
	case f >= 1e12:
		return fmt.Sprintf("%.2f TB", f/1e12)
	case f >= 1e9:
		return fmt.Sprintf("%.2f GB", f/1e9)
	case f >= 1e6:
		return fmt.Sprintf("%.1f MB", f/1e6)
	case f >= 1e3:
		return fmt.Sprintf("%.1f KB", f/1e3)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func xmlEscape(s string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(s))
	return buf.String()
}

func installAutostartService(home string) (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	userHome, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	switch runtime.GOOS {
	case "darwin":
		plistDir := filepath.Join(userHome, "Library", "LaunchAgents")
		if err := os.MkdirAll(plistDir, 0o755); err != nil {
			return "", err
		}
		plistPath := filepath.Join(plistDir, "co.openface.seed.plist")
		plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>co.openface.seed</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>seed</string>
    <string>run</string>
    <string>--home</string>
    <string>%s</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>%s</string>
  <key>StandardErrorPath</key>
  <string>%s</string>
</dict>
</plist>
`, xmlEscape(exe), xmlEscape(home), xmlEscape(seedLogPath(home)), xmlEscape(seedLogPath(home)))
		if err := os.WriteFile(plistPath, []byte(plist), 0o644); err != nil {
			return "", err
		}
		_ = exec.Command("launchctl", "unload", plistPath).Run()
		_ = exec.Command("launchctl", "load", "-w", plistPath).Run()
		return plistPath, nil

	case "linux":
		unitDir := filepath.Join(userHome, ".config", "systemd", "user")
		if err := os.MkdirAll(unitDir, 0o755); err != nil {
			return "", err
		}
		unitPath := filepath.Join(unitDir, "openface-seed.service")
		unit := fmt.Sprintf(`[Unit]
Description=OpenFace Zero-Copy Background Seeder
After=network-online.target

[Service]
ExecStart=%q seed run --home %q
Restart=on-failure
RestartSec=10

[Install]
WantedBy=default.target
`, exe, home)
		if err := os.WriteFile(unitPath, []byte(unit), 0o644); err != nil {
			return "", err
		}
		_ = exec.Command("systemctl", "--user", "daemon-reload").Run()
		_ = exec.Command("systemctl", "--user", "enable", "--now", "openface-seed.service").Run()
		return unitPath, nil

	default:
		return "", fmt.Errorf("login autostart not supported on %s", runtime.GOOS)
	}
}

func removeAutostartService() {
	userHome, err := os.UserHomeDir()
	if err != nil {
		return
	}
	switch runtime.GOOS {
	case "darwin":
		plistPath := filepath.Join(userHome, "Library", "LaunchAgents", "co.openface.seed.plist")
		if _, err := os.Stat(plistPath); err == nil {
			_ = exec.Command("launchctl", "unload", plistPath).Run()
			_ = os.Remove(plistPath)
		}
	case "linux":
		unitPath := filepath.Join(userHome, ".config", "systemd", "user", "openface-seed.service")
		if _, err := os.Stat(unitPath); err == nil {
			_ = exec.Command("systemctl", "--user", "disable", "--now", "openface-seed.service").Run()
			_ = os.Remove(unitPath)
		}
	}
}
