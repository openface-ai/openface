package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/anacrolix/torrent"

	"github.com/openface-ai/openface/pkg/btclient"
	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/crossseed"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/snapshotcache"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func cmdCrossSeed(args []string) error {
	fs := flag.NewFlagSet("cross-seed", flag.ExitOnError)
	var dirs multiStringFlag
	fs.Var(&dirs, "dir", "Directory containing AI weights to scan (repeatable; positional dirs also accepted)")
	autoDiscover := fs.Bool("auto", false, "Auto-discover existing local AI model caches (HF Hub, ModelScope, LM Studio, Ollama, Strata, PirateFace, llama.cpp, ComfyUI)")
	var apiURL string
	fs.StringVar(&apiURL, "api", "https://openface.co", "OpenFace catalog API URL for verified snapshot & canonical torrents")
	fs.StringVar(&apiURL, "catalog", "https://openface.co", "Alias for --api")
	seedLive := fs.Bool("seed", false, "Start foreground zero-copy P2P seeder + verified swarm heartbeats (Ctrl+C to stop)")
	useDaemon := fs.Bool("daemon", false, "Register matched repos into the persistent background `openface seed` daemon (0 extra disk)")
	seedHome := fs.String("home", defaultSeedHome(), "State directory for `openface seed` background daemon when --daemon is set")
	qbtURL := fs.String("qbt-url", "", "Optional qBittorrent Web UI URL to add matched torrents in paused+recheck mode (e.g. http://127.0.0.1:8080)")
	qbtUser := fs.String("qbt-user", os.Getenv("OPENFACE_QBT_USER"), "Optional qBittorrent Web UI username")
	qbtPass := fs.String("qbt-pass", os.Getenv("OPENFACE_QBT_PASS"), "Optional qBittorrent Web UI password (prefer OPENFACE_QBT_PASS env var)")
	trURL := fs.String("transmission-url", "", "Optional Transmission RPC URL to add matched torrents in paused+verify mode (e.g. http://127.0.0.1:9091)")
	trUser := fs.String("transmission-user", os.Getenv("OPENFACE_TRANSMISSION_USER"), "Optional Transmission RPC username")
	trPass := fs.String("transmission-pass", os.Getenv("OPENFACE_TRANSMISSION_PASS"), "Optional Transmission RPC password (prefer OPENFACE_TRANSMISSION_PASS env var)")
	remoteSaveDir := fs.String("remote-save-dir", "", "Optional save path as seen inside a containerized qBittorrent/Transmission client (defaults to absolute --stage-dir)")
	stageMode := fs.String("stage-mode", "auto", "Link strategy for staging trees: auto (hardlink/relative-symlink when --remote-save-dir is set, else symlink), symlink, relative, or hardlink")
	btCategory := fs.String("bt-category", "openface", "Category/label used when adding torrents to qBittorrent")
	refresh := fs.Bool("refresh", false, "Force refresh the locally cached verified catalog snapshot")
	followSymlinks := fs.Bool("follow-symlinks", false, "Follow symlinks while scanning (off by default for traversal safety)")
	asJSON := fs.Bool("json", false, "Output scan matches as JSON (scan mode only)")
	stageDir := fs.String("stage-dir", filepath.Join(defaultOpenFaceHome(), "cross-seed"), "Directory for zero-copy symlinks & .torrent cache")
	var listenPort int
	fs.IntVar(&listenPort, "listen-port", 6882, "BitTorrent TCP/UDP listen port when --seed is enabled (0 = ephemeral)")
	fs.IntVar(&listenPort, "port", 6882, "Alias for --listen-port")
	maxUpload := fs.String("max-upload", "", "Optional upload rate limit when --seed is enabled (e.g. 5MB, 25MB)")
	latencyPad := fs.String("latency-pad", os.Getenv("LATENCY_PAD_MS"), "Optional P2P/DHT outbound RTT padding (e.g. 50ms-200ms)")
	peerID := fs.String("peer-id", os.Getenv("OPENFACE_PEER_ID"), "Optional seeder node identifier for heartbeats")
	region := fs.String("region", "global", "Geographic region label for heartbeats")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex)")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow unverified catalog entries (unsafe)")
	nf := bindNetworkFlags(fs)
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	netCfg, netErr := nf.resolveNetworkConfig()
	if netErr != nil {
		return netErr
	}
	if *seedLive && *useDaemon {
		return fmt.Errorf("choose either --seed (foreground) or --daemon (background), not both")
	}
	useQBT := strings.TrimSpace(*qbtURL) != ""
	useTR := strings.TrimSpace(*trURL) != ""
	if useQBT && useTR {
		return fmt.Errorf("specify either --qbt-url or --transmission-url, not both")
	}
	if (useQBT || useTR) && (*seedLive || *useDaemon) {
		return fmt.Errorf("external BT client RPC (--qbt-url / --transmission-url) cannot be combined with --seed or --daemon")
	}
	containerMode := strings.TrimSpace(*remoteSaveDir) != ""
	resolvedStageOpts, err := resolveCrossSeedStageOptions(*stageMode, containerMode)
	if err != nil {
		return err
	}
	explicitDirs := append([]string(nil), dirs...)
	for _, positional := range fs.Args() {
		if s := strings.TrimSpace(positional); s != "" {
			dirs = append(dirs, s)
			explicitDirs = append(explicitDirs, s)
		}
	}
	if *autoDiscover {
		found := crossseed.DiscoverDefaultModelDirs()
		if !*asJSON {
			if len(found) == 0 {
				fmt.Println("[openface cross-seed] --auto found no standard AI model cache directories on this host.")
			} else {
				fmt.Printf("[openface cross-seed] --auto discovered %d local AI model cache(s):\n", len(found))
				for _, src := range found {
					fmt.Printf("  - %-18s %s\n", src.Label, src.Path)
				}
			}
		}
		for _, src := range found {
			dirs = append(dirs, src.Path)
		}
		if len(dirs) == 0 {
			if !*asJSON {
				fmt.Println("Tip: pass explicit weight directories, e.g. `openface cross-seed /mnt/nas/models --seed`")
			}
			return nil
		}
	}
	if len(dirs) == 0 {
		return fmt.Errorf("usage: openface cross-seed [--auto | <dir> [dir2 ...]] [--seed | --daemon] [--refresh] [--json]\nExamples:\n  openface cross-seed --auto --daemon\n  openface cross-seed ~/Downloads/pirateface ~/.cache/lm-studio/models /mnt/nas/models --seed")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(strings.TrimSpace(apiURL), "/")
	if !*asJSON {
		fmt.Printf("[openface cross-seed] loading Ed25519-verified catalog snapshot from %s...\n", apiBase)
	}
	var snapClient *http.Client
	if strings.TrimSpace(netCfg.Proxies.Catalog) != "" {
		var scErr error
		snapClient, scErr = netCfg.catalogHTTPClient(60*time.Second, apiBase)
		if scErr != nil {
			return scErr
		}
	}
	entries, info, err := snapshotcache.Load(ctx, snapshotcache.Options{
		APIURL:              apiBase,
		ForceRefresh:        *refresh,
		TrustedWitnessesCSV: *trustedWitnesses,
		AllowUnverified:     *allowUnverified,
		Client:              snapClient,
	})
	if err != nil {
		return err
	}
	idx := snapshotcache.BuildFileIndex(entries)
	if !*asJSON {
		cacheNote := "fresh"
		if info.FromCache {
			cacheNote = "cached"
		}
		fmt.Printf("[openface cross-seed] indexed %d verified archives (%d unique file sizes, %s); scanning %d dir(s)...\n",
			info.VerifiedEntries, len(idx.BySize), cacheNote, len(dirs))
	}

	scanRes, err := crossseed.ScanContext(ctx, idx, crossseed.ScanOptions{
		Dirs:           dirs,
		HashCachePath:  crossseed.DefaultHashCachePath(),
		FollowSymlinks: *followSymlinks,
		OnProgress: func(hashed int, bytesHashed int64, curPath string) {
			if !*asJSON {
				if st, serr := os.Stat(curPath); serr == nil && st.Size() >= 1<<20 {
					fmt.Printf("  [hash #%d] %s (%s)\n", hashed, filepath.Base(curPath), formatSeedBytes(st.Size()))
				}
			}
		},
	})
	if err != nil {
		return err
	}

	if *asJSON && !*seedLive && !*useDaemon && !useQBT && !useTR {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(scanRes)
	}

	fmt.Printf("[openface cross-seed] scanned %d files (%d size-candidates, %d hashed, %d cache hits) -> matched %d verified archive(s) (%s, 0 extra bytes copied)\n",
		scanRes.Stats.FilesVisited, scanRes.Stats.SizeCandidates, scanRes.Stats.FilesHashed, scanRes.Stats.CacheHits,
		scanRes.Stats.MatchedRepos, formatSeedBytes(scanRes.Stats.MatchedBytes))
	if len(scanRes.Matches) == 0 {
		fmt.Println("No files matched verified OpenFace archives. Tip: use --refresh if repos were recently indexed, or --follow-symlinks if your folder uses symlinked weights.")
		return nil
	}

	for i, m := range scanRes.Matches {
		subsetNote := ""
		if m.Subset != "" {
			subsetNote = " [" + m.Subset + "]"
		}
		packNote := ""
		if torrentpack.IsPackingStandardProfile(m.Entry.Manifest.PackingVersion) {
			packNote = " [Packing v" + m.Entry.Manifest.PackingVersion + "]"
		}
		fmt.Printf("  [%d] %s/%s%s%s — %s (%s)\n",
			i+1, m.RepoType, m.RepoID, subsetNote, packNote, crossseed.FormatMatchSummary(m), formatSeedBytes(m.MatchedBytes))
	}

	if !*seedLive && !*useDaemon && !useQBT && !useTR {
		var argParts []string
		if *autoDiscover {
			argParts = append(argParts, "--auto")
		}
		for _, d := range explicitDirs {
			if strings.ContainsAny(d, " \t'\"") {
				argParts = append(argParts, fmt.Sprintf("%q", d))
			} else {
				argParts = append(argParts, d)
			}
		}
		argStr := strings.Join(argParts, " ")
		fmt.Printf("\nNext step (0 extra disk space):\n  Foreground seeder: openface cross-seed %s --seed\n  Background daemon: openface cross-seed %s --daemon\n  qBittorrent RPC:   openface cross-seed %s --qbt-url http://127.0.0.1:8080\n  Transmission RPC:  openface cross-seed %s --transmission-url http://127.0.0.1:9091\n",
			argStr, argStr, argStr, argStr)
		return nil
	}

	httpClient, hcErr := netCfg.catalogHTTPClient(30*time.Second, apiBase)
	if hcErr != nil {
		return hcErr
	}
	apiMirrors := mirror.BuildCandidateList(apiBase, nil)
	fetchVerifiedTorrent := func(ih string) ([]byte, string, error) {
		resp, _, err := mirror.GetWithFailover(ctx, httpClient, apiMirrors, "/api/v1/torrents/"+ih+".torrent")
		if err != nil {
			return nil, "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, "", fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		if err != nil {
			return nil, "", err
		}
		_, gotV2, err := torrentpack.VerifyTorrentInfoHashes(raw)
		if err != nil || !strings.EqualFold(gotV2, ih) {
			return nil, "", fmt.Errorf("infohash mismatch (got=%s want=%s)", gotV2, ih)
		}
		name, err := p2p.TorrentName(raw)
		if err != nil {
			return nil, "", err
		}
		sanitized, serr := p2p.SanitizeTorrentBytes(raw)
		if serr != nil || len(sanitized) == 0 {
			return nil, "", fmt.Errorf("sanitize torrent bytes: %w", serr)
		}
		return sanitized, name, nil
	}

	// Mode 0: Push staged zero-copy torrents straight into external qBittorrent / Transmission RPC (paused + recheck).
	if useQBT || useTR {
		var btc btclient.Client
		if useQBT {
			btc, err = btclient.NewQBittorrent(*qbtURL, *qbtUser, *qbtPass)
		} else {
			btc, err = btclient.NewTransmission(*trURL, *trUser, *trPass)
		}
		if err != nil {
			return err
		}
		absStage, err := filepath.Abs(*stageDir)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(absStage, 0o755); err != nil {
			return err
		}
		if resolvedStage, rerr := filepath.EvalSymlinks(absStage); rerr == nil && resolvedStage != "" {
			absStage = resolvedStage
		}
		savePath := absStage
		if containerMode {
			savePath = strings.TrimSpace(*remoteSaveDir)
		}
		stageOpts := resolvedStageOpts
		printedMountHint := false
		added := 0
		fullEligible := 0
		for _, m := range scanRes.Matches {
			if !m.FullMatch {
				fmt.Fprintf(os.Stderr, "  [%s] skipped partial match %s (external BitTorrent clients require 100%% of archive files to avoid re-downloading missing bytes; use --daemon or --seed for partial slices)\n",
					btc.Name(), m.RepoID)
				continue
			}
			fullEligible++
			tBytes, tName, ferr := fetchVerifiedTorrent(m.InfoHashV2)
			if ferr != nil {
				fmt.Fprintf(os.Stderr, "  [%s] skipped %s: fetch torrent: %v\n", btc.Name(), m.RepoID, ferr)
				continue
			}
			linkRoot, stageStats, serr := crossseed.StageMatchWithOptions(absStage, tName, m.MatchedFiles, stageOpts)
			if serr != nil {
				fmt.Fprintf(os.Stderr, "  [%s] skipped %s: stage links: %v\n", btc.Name(), m.RepoID, serr)
				continue
			}
			if (containerMode || stageOpts.PreferHardlinks) && !printedMountHint && (stageStats.CrossDevice || stageStats.AbsoluteSymlinks > 0) {
				printedMountHint = true
				fmt.Fprintf(os.Stderr, "  [hint] %s: %d file(s) fell back to absolute symlinks (cross-device or filesystem limit). For containerized %s (--remote-save-dir %s), place --stage-dir on the same volume as your weights for zero-copy hardlinks, use --stage-mode relative on a shared parent mount, or bind-mount the source weights path identically inside the container.\n",
					m.RepoID, stageStats.AbsoluteSymlinks, btc.Name(), savePath)
			}
			if perr := crossseed.StagePadFiles(linkRoot, m.Entry.Manifest, m.MatchedFiles); perr != nil {
				fmt.Fprintf(os.Stderr, "  [%s] skipped %s: stage BEP-47 pad files: %v\n", btc.Name(), m.RepoID, perr)
				continue
			}
			if aerr := btc.AddPausedAndRecheck(ctx, btclient.AddRequest{
				TorrentBytes: tBytes,
				FileName:     m.InfoHashV2 + ".torrent",
				SavePath:     savePath,
				InfoHashV1:   m.InfoHashV1,
				InfoHashV2:   m.InfoHashV2,
				Category:     *btCategory,
			}); aerr != nil {
				if errors.Is(aerr, btclient.ErrAuth) {
					return fmt.Errorf("%s authentication failed (aborted immediately to avoid IP lockouts): %w", btc.Name(), aerr)
				}
				fmt.Fprintf(os.Stderr, "  [%s] failed to add %s: %v\n", btc.Name(), m.RepoID, aerr)
				continue
			}
			added++
			fmt.Printf("  [%s] added paused + recheck: %s -> %s\n", btc.Name(), m.RepoID, savePath)
		}
		if fullEligible == 0 {
			return fmt.Errorf("no 100%% complete matched archives available to push to %s (use --daemon or --seed for partial matches)", btc.Name())
		}
		if added == 0 {
			return fmt.Errorf("failed to push any of %d matched archive(s) to %s", fullEligible, btc.Name())
		}
		fmt.Printf("[openface cross-seed] pushed %d/%d verified archive(s) to %s (paused + rechecking local symlinks; start once verification hits 100%%)\n",
			added, fullEligible, btc.Name())
		return nil
	}

	// Mode 1: Hand off matched repos to persistent `openface seed` background daemon.
	if *useDaemon {
		home := *seedHome
		if err := os.MkdirAll(home, 0o700); err != nil {
			return err
		}
		if err := os.MkdirAll(seedTorrentsDir(home), 0o700); err != nil {
			return err
		}
		daemonStageDir := seedDataDir(home)
		if err := os.MkdirAll(daemonStageDir, 0o700); err != nil {
			return err
		}
		if resolved, rerr := filepath.EvalSymlinks(daemonStageDir); rerr == nil && resolved != "" {
			daemonStageDir = resolved
		}
		cfg := loadSeedConfig(home)
		cfg.Enabled = true
		cfg.Prompted = true
		cfg.CatalogAPI = apiBase
		if cfg.MaxUploadBytesPerS == 0 {
			cfg.MaxUploadBytesPerS = defaultPullSeedUploadCap
		}
		if err := applyNetworkFlagsToSeedConfig(&cfg, nf, nf.visitedFlags()); err != nil {
			return err
		}
		if err := saveSeedConfig(home, cfg); err != nil {
			return err
		}

		persistedStageMode := normalizeCrossSeedStageMode(*stageMode)
		type preparedCrossSeed struct {
			match crossseed.RepoMatch
			tName string
		}
		var prepared []preparedCrossSeed
		for _, m := range scanRes.Matches {
			tPath := filepath.Join(seedTorrentsDir(home), m.InfoHashV2+".torrent")
			tBytes, rerr := os.ReadFile(tPath)
			var tName string
			if rerr == nil && len(tBytes) > 0 {
				if _, gotV2, verr := torrentpack.VerifyTorrentInfoHashes(tBytes); verr == nil && strings.EqualFold(gotV2, m.InfoHashV2) {
					tName, _ = p2p.TorrentName(tBytes)
				}
			}
			if tName == "" {
				var ferr error
				tBytes, tName, ferr = fetchVerifiedTorrent(m.InfoHashV2)
				if ferr != nil {
					fmt.Fprintf(os.Stderr, "  [daemon] skipped %s: fetch torrent: %v\n", m.RepoID, ferr)
					continue
				}
				if err := writeFileAtomic(tPath, tBytes, 0o644); err != nil {
					fmt.Fprintf(os.Stderr, "  [daemon] skipped %s: write torrent: %v\n", m.RepoID, err)
					continue
				}
			}
			prepared = append(prepared, preparedCrossSeed{match: m, tName: tName})
		}
		registered := 0
		if err := withSeedRegistryLock(home, func() error {
			reg := loadSeedRegistry(home)
			for _, item := range prepared {
				m := item.match
				tName := item.tName
				rec, ok := mergeAndStageCrossSeedRecord(daemonStageDir, tName, m, reg, persistedStageMode, resolvedStageOpts)
				if !ok {
					continue
				}
				replaced := false
				for i := range reg {
					if strings.EqualFold(reg[i].InfoHashV2, rec.InfoHashV2) {
						reg[i] = rec
						replaced = true
						break
					}
				}
				if !replaced {
					reg = append(reg, rec)
				}
				registered++
			}
			if registered == 0 {
				return nil
			}
			return saveSeedRegistry(home, reg)
		}); err != nil {
			return err
		}
		if registered == 0 {
			return fmt.Errorf("no matched repositories could be staged for daemon seeding")
		}
		pid, err := ensureSeedDaemonRunning(home, "", false)
		if err != nil {
			return fmt.Errorf("registered %d repo(s), but failed to start background daemon: %w", registered, err)
		}
		fmt.Printf("[OK] registered %d cross-seeded archive(s) into background daemon (pid=%d, 0 extra disk; manage via `openface seed status` / `openface seed off`)\n", registered, pid)
		return nil
	}

	// Mode 2: Foreground live P2P seeder with verified heartbeats.
	linksDir := filepath.Join(*stageDir, "links")
	torrentsDir := filepath.Join(*stageDir, "torrents")
	if err := os.MkdirAll(linksDir, 0o755); err != nil {
		return err
	}
	if resolvedLinks, rerr := filepath.EvalSymlinks(linksDir); rerr == nil && resolvedLinks != "" {
		linksDir = resolvedLinks
	}
	if err := os.MkdirAll(torrentsDir, 0o755); err != nil {
		return err
	}

	var maxUp int64
	if strings.TrimSpace(*maxUpload) != "" {
		v, err := parseUploadCap(*maxUpload)
		if err != nil {
			return fmt.Errorf("invalid --max-upload %q: %w", *maxUpload, err)
		}
		maxUp = v
	}
	padMin, padMax, padErr := p2p.ParseLatencyPad(*latencyPad)
	if padErr != nil {
		return padErr
	}

	p2pCfg := p2p.Config{
		DataDir:              linksDir,
		ListenPort:           listenPort,
		Seed:                 true,
		MaxUploadBytesPerSec: maxUp,
		LatencyPadMin:        padMin,
		LatencyPadMax:        padMax,
	}
	netCfg.applyToP2PConfig(&p2pCfg)
	eng, err := p2p.NewEngine(p2pCfg)
	if err != nil {
		return err
	}
	defer eng.Close()

	fullHashes := make(map[string]bool)
	sliceReports := make(map[string][]string)
	activeCount := 0

	for _, m := range scanRes.Matches {
		tCache := filepath.Join(torrentsDir, m.InfoHashV2+".torrent")
		tBytes, rerr := os.ReadFile(tCache)
		var tName string
		if rerr == nil && len(tBytes) > 0 {
			if _, gotV2, verr := torrentpack.VerifyTorrentInfoHashes(tBytes); verr == nil && strings.EqualFold(gotV2, m.InfoHashV2) {
				tName, _ = p2p.TorrentName(tBytes)
			}
		}
		if tName == "" {
			var ferr error
			tBytes, tName, ferr = fetchVerifiedTorrent(m.InfoHashV2)
			if ferr != nil {
				fmt.Fprintf(os.Stderr, "  [cross-seed] skipped %s: fetch torrent: %v\n", m.RepoID, ferr)
				continue
			}
			_ = writeFileAtomic(tCache, tBytes, 0o644)
		}
		linkRoot, _, err := crossseed.StageMatchWithOptions(linksDir, tName, m.MatchedFiles, resolvedStageOpts)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  [cross-seed] skipped %s: stage symlinks: %v\n", m.RepoID, err)
			continue
		}
		if perr := crossseed.StagePadFiles(linkRoot, m.Entry.Manifest, m.MatchedFiles); perr != nil {
			fmt.Fprintf(os.Stderr, "  [cross-seed] skipped %s: stage BEP-47 pad files: %v\n", m.RepoID, perr)
			continue
		}

		tor, err := eng.SeedExistingLocal(tBytes)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  [cross-seed] skipped %s: %v\n", m.RepoID, err)
			continue
		}
		if tor.BytesCompleted() <= 0 {
			fmt.Fprintf(os.Stderr, "  [cross-seed] skipped %s (0 verified bytes on disk)\n", m.RepoID)
			tor.Drop()
			continue
		}
		activeCount++
		recordCrossSeedVerifiedCoverage(tor, m, fullHashes, sliceReports)
		pct := 0.0
		if tor.Length() > 0 {
			pct = float64(tor.BytesCompleted()) * 100 / float64(tor.Length())
		}
		fmt.Printf("[openface cross-seed] seeding %s (%.1f%% verified on disk, %s, 0 extra bytes copied)\n",
			tName, pct, crossseed.FormatMatchSummary(m))
	}

	if activeCount == 0 {
		return fmt.Errorf("no matched archives could be verified for P2P seeding")
	}

	pid := strings.TrimSpace(*peerID)
	if pid == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "local"
		}
		pid = "crossseed-" + host
	}
	sendHB := func() {
		if len(fullHashes) == 0 && len(sliceReports) == 0 {
			return
		}
		hashes := make([]string, 0, len(fullHashes))
		for h := range fullHashes {
			hashes = append(hashes, h)
		}
		var slices []catalog.SliceReport
		for h, ids := range sliceReports {
			if !fullHashes[h] && len(ids) > 0 {
				slices = append(slices, catalog.SliceReport{InfoHash: h, SliceIDs: ids})
			}
		}
		body, _ := json.Marshal(map[string]any{
			"peer_id":    pid,
			"region":     *region,
			"infohashes": hashes,
			"slices":     slices,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/api/v1/swarm/heartbeat", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if resp, err := httpClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}

	sendHB()
	fmt.Printf("[openface cross-seed] live zero-copy seeding %d archive(s) (full=%d, slice=%d) on port %d — press Ctrl+C to stop\n",
		activeCount, len(fullHashes), len(sliceReports), listenPort)

	hbTicker := time.NewTicker(3 * time.Minute)
	defer hbTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n[openface cross-seed] shutting down cleanly...")
			return nil
		case <-hbTicker.C:
			sendHB()
			st := eng.Stats()
			fmt.Printf("[openface cross-seed] active=%d peers=%d uploaded=%.1f MB\n",
				st.ActiveTorrents, st.ConnectedPeers, float64(st.BytesWritten)/1e6)
		}
	}
}

// recordCrossSeedVerifiedCoverage records full or piece-verified slice coverage for
// foreground `openface cross-seed --seed` heartbeats, filtering claimed slices through
// verifiedCoveredSlices so partially verified slices are never falsely advertised.
func recordCrossSeedVerifiedCoverage(tor *torrent.Torrent, m crossseed.RepoMatch, fullHashes map[string]bool, sliceReports map[string][]string) {
	if tor == nil {
		return
	}
	if m.FullMatch && tor.BytesCompleted() >= tor.Length() {
		fullHashes[m.InfoHashV2] = true
	} else if len(m.CoveredSliceIDs) > 0 {
		if verified := verifiedCoveredSlices(tor, m.CoveredSliceIDs); len(verified) > 0 {
			sliceReports[m.InfoHashV2] = verified
		}
	}
}

// normalizeCrossSeedStageMode canonicalizes `--stage-mode` for persistence in registry.json.
func normalizeCrossSeedStageMode(stageMode string) string {
	switch strings.ToLower(strings.TrimSpace(stageMode)) {
	case "hardlink", "hardlinks":
		return "hardlink"
	case "relative", "relative-symlink", "rel-symlink":
		return "relative"
	case "symlink", "symlinks":
		return "symlink"
	default:
		return ""
	}
}

// resolveCrossSeedStageOptions translates `--stage-mode` (`auto|symlink|relative|hardlink`)
// and `--remote-save-dir` presence into zero-copy staging link preferences.
// In `auto` mode, setting `--remote-save-dir` automatically prefers same-filesystem hardlinks
// and relative symlinks so containerized BitTorrent clients never see dangling host-absolute symlinks.
func resolveCrossSeedStageOptions(stageMode string, containerMode bool) (crossseed.StageOptions, error) {
	switch strings.ToLower(strings.TrimSpace(stageMode)) {
	case "", "auto":
		return crossseed.StageOptions{
			PreferHardlinks:        containerMode,
			PreferRelativeSymlinks: containerMode,
		}, nil
	case "hardlink", "hardlinks":
		return crossseed.StageOptions{
			PreferHardlinks:        true,
			PreferRelativeSymlinks: true,
		}, nil
	case "relative", "relative-symlink", "rel-symlink":
		return crossseed.StageOptions{
			PreferHardlinks:        false,
			PreferRelativeSymlinks: true,
		}, nil
	case "symlink", "symlinks":
		return crossseed.StageOptions{
			PreferHardlinks:        false,
			PreferRelativeSymlinks: false,
		}, nil
	default:
		return crossseed.StageOptions{}, fmt.Errorf("invalid --stage-mode %q (expected auto, symlink, relative, or hardlink)", stageMode)
	}
}

// mergeAndStageCrossSeedRecord atomically merges newly cross-seeded files into any existing
// daemon registry entry for the same InfoHashV2 (preserving previously registered quants from
// `openface run --seed`, `openface proxy --seed`, or earlier `openface cross-seed` runs on
// other folders), stages the merged zero-copy link tree + BEP-47 .pad files, and automatically
// promotes the entry to Partial=false once all non-empty manifest files are present on disk.
func mergeAndStageCrossSeedRecord(daemonStageDir, tName string, m crossseed.RepoMatch, reg []seedRegistryEntry, persistedStageMode string, resolvedStageOpts crossseed.StageOptions) (seedRegistryEntry, bool) {
	manifestByNorm := make(map[string]manifest.FileEntry, len(m.Entry.Manifest.Files))
	zeroByteFiles := make(map[string]bool)
	for _, f := range m.Entry.Manifest.Files {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(f.Path)), "/")
		if norm == "" {
			continue
		}
		manifestByNorm[norm] = f
		if f.SizeBytes == 0 {
			zeroByteFiles[norm] = true
		}
	}

	mergedMap := make(map[string]string, len(m.MatchedFiles))
	effectiveStageMode := persistedStageMode
	for i := range reg {
		if !strings.EqualFold(reg[i].InfoHashV2, m.InfoHashV2) {
			continue
		}
		if effectiveStageMode == "" && reg[i].StageMode != "" {
			effectiveStageMode = reg[i].StageMode
		}
		if len(reg[i].FileMap) > 0 {
			for rel, p := range reg[i].FileMap {
				norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(rel)), "/")
				fe, ok := manifestByNorm[norm]
				if !ok {
					continue
				}
				if fe.SizeBytes == 0 && strings.TrimSpace(p) == "" {
					mergedMap[norm] = ""
					continue
				}
				if fi, statErr := os.Stat(p); statErr == nil && fi.Mode().IsRegular() && (fe.SizeBytes < 0 || fi.Size() == fe.SizeBytes) {
					mergedMap[norm] = p
				}
			}
		} else if strings.TrimSpace(reg[i].SourceDir) != "" {
			for _, rel := range reg[i].Files {
				norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(rel)), "/")
				fe, ok := manifestByNorm[norm]
				if !ok {
					continue
				}
				if full, jErr := safeJoinUnder(reg[i].SourceDir, norm); jErr == nil {
					if fi, statErr := os.Stat(full); statErr == nil && fi.Mode().IsRegular() && (fe.SizeBytes < 0 || fi.Size() == fe.SizeBytes) {
						mergedMap[norm] = full
					}
				}
			}
		}
		break
	}

	for _, mf := range m.MatchedFiles {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(mf.ManifestPath)), "/")
		if norm == "" {
			continue
		}
		mergedMap[norm] = mf.LocalPath
	}

	presentPaths := make([]string, 0, len(mergedMap))
	for rel, p := range mergedMap {
		if strings.TrimSpace(p) != "" {
			presentPaths = append(presentPaths, rel)
		}
	}
	nonEmptyMatched, nonEmptyTotal, computedCovered := computeCoveredSlicesForPull(m.Entry.Manifest.Files, presentPaths)
	isFull := m.FullMatch || (nonEmptyTotal > 0 && nonEmptyMatched >= nonEmptyTotal)
	if isFull {
		for zRel := range zeroByteFiles {
			if _, exists := mergedMap[zRel]; !exists {
				mergedMap[zRel] = ""
			}
		}
	}

	sortedPaths := make([]string, 0, len(mergedMap))
	for rel := range mergedMap {
		sortedPaths = append(sortedPaths, rel)
	}
	sort.Strings(sortedPaths)

	mfiles := make([]crossseed.MatchedFile, 0, len(sortedPaths))
	var totalBytes int64
	for _, norm := range sortedPaths {
		full := mergedMap[norm]
		if strings.TrimSpace(full) == "" {
			if zeroByteFiles[norm] {
				mfiles = append(mfiles, crossseed.MatchedFile{
					ManifestPath: norm,
					LocalPath:    "",
					SizeBytes:    0,
				})
			}
			continue
		}
		fi, statErr := os.Stat(full)
		if statErr != nil || !fi.Mode().IsRegular() {
			continue
		}
		mfiles = append(mfiles, crossseed.MatchedFile{
			ManifestPath: norm,
			LocalPath:    full,
			SizeBytes:    fi.Size(),
		})
		totalBytes += fi.Size()
	}
	if len(mfiles) == 0 {
		fmt.Fprintf(os.Stderr, "  [daemon] skipped %s: no valid matched files on disk\n", m.RepoID)
		return seedRegistryEntry{}, false
	}

	effectiveStageOpts := resolvedStageOpts
	if persistedStageMode == "" && effectiveStageMode != "" {
		if parsed, perr := resolveCrossSeedStageOptions(effectiveStageMode, false); perr == nil {
			effectiveStageOpts = parsed
		}
	}
	linkRoot, _, err := crossseed.StageMatchWithOptions(daemonStageDir, tName, mfiles, effectiveStageOpts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "  [daemon] skipped %s: stage symlinks: %v\n", m.RepoID, err)
		return seedRegistryEntry{}, false
	}
	if perr := crossseed.StagePadFiles(linkRoot, m.Entry.Manifest, mfiles); perr != nil {
		fmt.Fprintf(os.Stderr, "  [daemon] skipped %s: stage BEP-47 pad files: %v\n", m.RepoID, perr)
		return seedRegistryEntry{}, false
	}

	covered := computedCovered
	if len(covered) == 0 && len(m.CoveredSliceIDs) > 0 {
		covered = append([]string(nil), m.CoveredSliceIDs...)
	}
	if isFull {
		covered = nil
	}
	return seedRegistryEntry{
		RepoID:        m.RepoID,
		RepoType:      m.RepoType,
		Subset:        m.Subset,
		InfoHashV1:    m.InfoHashV1,
		InfoHashV2:    m.InfoHashV2,
		TorrentName:   tName,
		SizeBytes:     totalBytes,
		FileMap:       mergedMap,
		StageMode:     effectiveStageMode,
		Partial:       !isFull,
		CoveredSlices: covered,
		AddedAt:       time.Now().UTC(),
	}, true
}
