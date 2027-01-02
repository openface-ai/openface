// Command openface is the unified CLI for packing, verifying, fast-pulling,
// streaming-indexing, cache-seeding, running distributed workers, syncing mirrors,
// and serving drop-in HF_ENDPOINT proxies over the OpenFace protocol.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	_ "time/tzdata"
	"unicode"

	sha256simd "github.com/minio/sha256-simd"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/crossseed"
	"github.com/openface-ai/openface/pkg/dhtkeep"
	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/hfproxy"
	"github.com/openface-ai/openface/pkg/hwfit"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/seeder"
	"github.com/openface-ai/openface/pkg/snapshotcache"
	"github.com/openface-ai/openface/pkg/syndicate"
	"github.com/openface-ai/openface/pkg/torrentpack"
	"github.com/openface-ai/openface/pkg/updater"
	"github.com/openface-ai/openface/pkg/worker"
)

var version = "0.5.2"

const exitCodeCatalogNotFound = 44

var errCatalogNotFound = errors.New("catalog entry not found")

type exitCodeError struct {
	code int
	err  error
}

func (e *exitCodeError) Error() string { return e.err.Error() }
func (e *exitCodeError) Unwrap() error { return e.err }

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	var err error
	switch os.Args[1] {
	case "pack":
		err = cmdPack(os.Args[2:])
	case "verify":
		err = cmdVerify(os.Args[2:])
	case "pull":
		err = cmdPull(os.Args[2:])
	case "run":
		err = cmdRun(os.Args[2:])
	case "list":
		err = cmdList(os.Args[2:])
	case "rm":
		err = cmdRemove(os.Args[2:])
	case "archive":
		err = cmdArchive(os.Args[2:])
	case "sync":
		err = cmdSync(os.Args[2:])
	case "seed", "daemon":
		err = cmdSeed(os.Args[2:])
	case "status":
		err = cmdStatus(os.Args[2:])
	case "ui":
		err = cmdUI(os.Args[2:])
	case "update", "upgrade":
		err = cmdUpdate(os.Args[2:])
	case "doctor":
		err = cmdDoctor(os.Args[2:])
	case "completion":
		err = cmdCompletion(os.Args[2:])
	case "index-hf":
		err = cmdIndexHF(os.Args[2:])
	case "seed-hf-cache":
		err = cmdSeedHFCache(os.Args[2:])
	case "cross-seed":
		err = cmdCrossSeed(os.Args[2:])
	case "dedupe":
		err = cmdDedupe(os.Args[2:])
	case "find":
		err = cmdFind(os.Args[2:])
	case "search":
		err = cmdSearch(os.Args[2:])
	case "revisions":
		err = cmdRevisions(os.Args[2:])
	case "resolve":
		err = cmdResolve(os.Args[2:])
	case "dht-backfill":
		err = cmdDHTBackfill(os.Args[2:])
	case "syndicate":
		err = cmdSyndicate(os.Args[2:])
	case "serve", "proxy":
		err = cmdServe(os.Args[2:])
	case "worker":
		err = cmdWorker(os.Args[2:])
	case "mirror-sync":
		err = cmdMirrorSync(os.Args[2:])
	case "build-static":
		err = cmdBuildStatic(os.Args[2:])
	case "trust":
		err = cmdTrust(os.Args[2:])
	case "publish":
		err = cmdPublish(os.Args[2:])
	case "co-sign", "cosign":
		err = cmdCoSign(os.Args[2:])
	case "keygen":
		err = cmdKeygen(os.Args[2:])
	case "version", "-v", "--version":
		fmt.Printf("openface %s (OpenFace Protocol v1 — Hybrid BT v2 + WebSeeds — https://openface.co)\n", version)
		return
	case "help", "-h", "--help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		code := 1
		var exitErr *exitCodeError
		if errors.As(err, &exitErr) && exitErr.code > 0 {
			code = exitErr.code
		}
		os.Exit(code)
	}

	// Non-blocking, 24h-cached update check on interactive CLI commands (opt-out: OPENFACE_NO_UPDATE_CHECK=1).
	if !argsHaveHelpFlag(os.Args[2:]) {
		switch os.Args[1] {
		case "pull", "run", "list", "rm", "archive", "sync", "seed", "daemon", "seed-hf-cache", "cross-seed", "dedupe", "find", "search", "revisions", "resolve", "index-hf", "mirror-sync":
			if !((os.Args[1] == "seed" || os.Args[1] == "daemon") && len(os.Args) > 2 && os.Args[2] == "run") {
				updater.NotifyIfOutdated(version, defaultOpenFaceHome(), os.Stderr)
			}
		}
	}
}

func argsHaveHelpFlag(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if a == "-h" || a == "--help" || a == "-help" {
			return true
		}
	}
	return false
}

func printUsage() {
	fmt.Print(`openface — Decentralized AI Archiver, Verified Puller & Drop-In Hub Proxy (openface.co)

Usage:
  openface <command> [flags]

Everyday:
  pull           Download a verified model/dataset via BitTorrent v2 P2P or 16x WebSeeds (--vram, --quant, --lmstudio, --comfyui, --ollama, --hf-cache)
  run            Pull, Ed25519-verify, and run a local model safely on loopback via llama.cpp, MLX, Ollama, or vLLM (--vram, --quant, --runner)
  list           List local models across OpenFace, HF cache, Ollama, and LM Studio with verified and active-seeding status (--source, --json)
  rm             Safely delete a local model directory or file with active-seed protection and root containment (--force, --dry-run)
  verify         Zero-config SHA-256 verification of any local model file/dir against the verified catalog (or explicit --manifest / --torrent)
  trust          Manage trusted Ed25519 witness keys in ~/.openface/witnesses.json (list | add | rm)
  archive        Submit a Hugging Face model or dataset to OpenFace's archive queue (--type, --revision, --wait, --json)
  sync           Sync the verified OpenFace catalog snapshot via BEP-44 DHT + BitTorrent (--dht, --out)
  ui             Launch interactive local desktop web app at http://127.0.0.1:8787 (discover, GGUF picker, Scan My PC, seeder controls)
  search         Search all verified OpenFace models & datasets from the CLI (offline-capable via verified snapshot cache)
  revisions      List archived immutable revisions and upstream drift classification for a repo (--offline, --json)
  find           Reverse-identify any local .safetensors/.gguf file or SHA-256 against the verified OpenFace catalog
  resolve        Resolve a repo or bootstrap via HTTPS mirrors, BEP-44 DHT (--dht), Nostr (--nostr), DNSSEC TXT (--dns), or IPNS (--ipns)
  dedupe         Find & safely hardlink duplicate identical model blobs in ~/.cache/huggingface/hub (--apply; dry-run by default)
  doctor         Verify gateway/mirror reachability, witness pinning, NAT reachability, disk space, seed daemon health, ollama, and link support
  update         Check for updates and atomically self-upgrade via Ed25519-verified multi-forge releases (alias: upgrade)
  completion     Generate shell completion scripts (bash | zsh | fish | powershell)
  version        Print version info

Seeding:
  seed, daemon   Manage zero-copy background seeding for pulled models (on | off | pause | status | rm; --max-download, --schedule, --pin, --min-free-disk)
  status         Display local upload/download stats (daily/7d/30d/lifetime), NAT reachability, & Tier-0/Rescued impact (--markdown, --json)
  cross-seed     Scan PirateFace, ModelScope, LM Studio, Ollama, ComfyUI, or NAS folders & seed by SHA-256 (--auto, --qbt-url, --transmission-url)
  seed-hf-cache  Scan ~/.cache/huggingface/hub and generate zero-copy canonical torrents for existing downloads

Operator / Witness:
  serve          Start drop-in local HF_ENDPOINT proxy (export HF_ENDPOINT=http://127.0.0.1:8081)
  pack           Deterministically pack a local directory into Hybrid BT v1+v2 .torrent + manifest
  co-sign        Independently re-hash an archived repo (from disk or HF stream) & submit a v2 Ed25519 witness co-signature
  publish        Publish a signed manifest.v1.json and canonical .openface.torrent to an OpenFace catalog API
  index-hf       Zero-disk streaming indexer (supports --include-prefix, --subset, --max-archive-size)
  worker         Run a distributed zero-disk witness indexer worker polling /api/v1/archive/jobs/claim
  mirror-sync    Clone the full OpenFace catalog snapshot (+ optional .torrent blobs) for independent mirroring
  build-static   Export a zero-backend static web UI + verified catalog site for IPFS, Codeberg/Cloudflare Pages, or Tor .onion
  dht-backfill   Sign & upload pre-signed BEP-44 Mainline DHT records using an offline witness key
  syndicate      Syndicate catalog via nostr | catalog-torrent | git-mirror | dns-txt | ipns-bundle | bluesky
  keygen         Generate an Ed25519 witness keypair for signing OpenFace manifests

Run "openface <command> -h" for detailed flags.
`)
}

func resolvePullMode(modeFlag string, p2pFlag, httpFlag, forceDHT, resolvedFromDHT, hasHFToken bool, entry *catalog.Entry) (mode string, useP2P bool, autoSwitched bool, err error) {
	m := strings.ToLower(strings.TrimSpace(modeFlag))
	if m == "" {
		m = "auto"
	}
	if m != "auto" && m != "p2p" && m != "http" {
		return "", false, false, fmt.Errorf("invalid --mode %q (expected auto, p2p, or http)", modeFlag)
	}
	if p2pFlag && httpFlag {
		return "", false, false, fmt.Errorf("--p2p and --http/--no-p2p are mutually exclusive")
	}
	if p2pFlag && m == "http" {
		return "", false, false, fmt.Errorf("--p2p conflicts with --mode http")
	}
	if httpFlag && m == "p2p" {
		return "", false, false, fmt.Errorf("--http/--no-p2p conflicts with --mode p2p")
	}
	eff := m
	if p2pFlag {
		eff = "p2p"
	} else if httpFlag {
		eff = "http"
	}
	if eff == "http" && forceDHT {
		return "", false, false, fmt.Errorf("--http/--no-p2p cannot be combined with --dht")
	}
	if eff == "http" {
		return "http", false, false, nil
	}
	if eff == "p2p" {
		return "p2p", true, false, nil
	}
	// Auto mode: use P2P+WebSeed automatically when DHT resolved or when the entry has
	// a verified torrent AND active seeders, BitTorrent-native / no HTTP WebSeeds, or deleted
	// upstream status (or gated upstream when the caller does not have an HF_TOKEN over HTTP).
	if resolvedFromDHT {
		return "auto", true, true, nil
	}
	if entry != nil && entry.HasTorrentBlob {
		if entry.SeederCount > 0 || entry.UpstreamStatus == catalog.UpstreamDeleted || len(entry.Manifest.WebSeeds) == 0 || catalog.IsBitTorrentNativeEntry(entry) {
			return "auto", true, true, nil
		}
		if entry.UpstreamStatus == catalog.UpstreamGated && !hasHFToken {
			return "auto", true, true, nil
		}
	}
	return "auto", false, false, nil
}

func computeCoveredSlicesForPull(manifestFiles []manifest.FileEntry, pulledRelPaths []string) (nonEmptyMatched, nonEmptyTotal int, covered []string) {
	pulledSet := make(map[string]bool, len(pulledRelPaths))
	for _, p := range pulledRelPaths {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")
		if norm != "" {
			pulledSet[norm] = true
		}
	}
	sorted := make([]manifest.FileEntry, len(manifestFiles))
	copy(sorted, manifestFiles)
	sort.Slice(sorted, func(i, j int) bool {
		a := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(sorted[i].Path)), "/")
		b := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(sorted[j].Path)), "/")
		return torrentpack.CompareCanonicalPaths(a, b) < 0
	})
	for _, f := range sorted {
		if f.SizeBytes <= 0 {
			continue
		}
		nonEmptyTotal++
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(f.Path)), "/")
		if pulledSet[norm] {
			nonEmptyMatched++
		}
	}
	slices, _ := catalog.ComputeSlices(sorted)
	for _, sl := range slices {
		allOK := true
		hasNonEmpty := false
		for idx := sl.FileStart; idx < sl.FileEnd && idx < len(sorted); idx++ {
			if sorted[idx].SizeBytes <= 0 {
				continue
			}
			hasNonEmpty = true
			norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(sorted[idx].Path)), "/")
			if !pulledSet[norm] {
				allOK = false
				break
			}
		}
		if hasNonEmpty && allOK {
			covered = append(covered, sl.SliceID)
		}
	}
	return nonEmptyMatched, nonEmptyTotal, covered
}

// handleFilteredPullSeed handles `--seed` (and active `openface seed on`) when `--include`,
// `--file`, `--quant`, or `--vram` filtered the pull. Because canonical OpenFace torrents
// align every file on BEP-47 piece boundaries, even a single verified quant file can be
// shared back on the P2P swarm with 0 extra disk via zero-copy symlinks + BEP-47 .pad staging.
func handleFilteredPullSeed(ctx context.Context, home, apiBase string, entry *catalog.Entry, finalDir string, pulledRelPaths []string, forceSeed, noSeed bool, warnOut io.Writer) {
	handleFilteredPullSeedWithNetwork(ctx, home, apiBase, entry, finalDir, pulledRelPaths, forceSeed, noSeed, resolvedNetworkConfig{}, warnOut)
}

func handleFilteredPullSeedWithNetwork(ctx context.Context, home, apiBase string, entry *catalog.Entry, finalDir string, pulledRelPaths []string, forceSeed, noSeed bool, netCfg resolvedNetworkConfig, warnOut io.Writer) {
	if noSeed {
		return
	}
	if strings.TrimSpace(home) == "" {
		home = defaultSeedHome()
	}
	cfg := loadSeedConfig(home)
	if !forceSeed && !cfg.Enabled {
		return
	}
	if warnOut == nil {
		warnOut = os.Stderr
	}
	if entry == nil || !entry.HasTorrentBlob || len(entry.Manifest.Files) == 0 {
		if forceSeed {
			fmt.Fprintf(warnOut, "[openface] note: --seed skipped because %s is not indexed with a verified canonical .torrent archive.\n", func() string {
				if entry != nil && entry.Manifest.RepoID != "" {
					return entry.Manifest.RepoID
				}
				return "this repository"
			}())
		}
		return
	}
	if allowed, reason := seedPolicyAllowsEntry(cfg, entry.Manifest.RepoType, entry.Manifest.RepoID, home, seedAvailableDiskBytesFn); !allowed {
		fmt.Fprintf(warnOut, "[openface] note: --seed skipped for %s: %s\n", entry.Manifest.RepoID, reason)
		return
	}
	nonEmptyMatched, nonEmptyTotal, covered := computeCoveredSlicesForPull(entry.Manifest.Files, pulledRelPaths)
	if nonEmptyTotal > 0 && nonEmptyMatched >= nonEmptyTotal {
		maybeRegisterPulledArchiveInHomeWithNetwork(ctx, home, apiBase, entry, finalDir, true, false, netCfg, warnOut)
		return
	}
	if nonEmptyMatched == 0 {
		fmt.Fprintf(warnOut, "[openface] note: --seed skipped for filtered pull (0/%d non-empty files of %s matched).\n",
			nonEmptyTotal, entry.Manifest.RepoID)
		return
	}
	if !cfg.Enabled {
		cfg.Enabled = true
		cfg.Prompted = true
		cfg.CatalogAPI = strings.TrimRight(apiBase, "/")
		if cfg.MaxUploadBytesPerS == 0 {
			cfg.MaxUploadBytesPerS = defaultPullSeedUploadCap
		}
		applyResolvedNetworkToSeedConfigIfUnset(&cfg, netCfg)
		_ = saveSeedConfig(home, cfg)
	}
	if err := registerPartialPulledRepoForSeeding(ctx, home, apiBase, entry, finalDir, pulledRelPaths, covered); err != nil {
		fmt.Fprintf(warnOut, "[openface] note: partial --seed registration skipped: %v\n", err)
		return
	}
	pid, err := ensureSeedDaemonRunning(home, "", false)
	if err != nil {
		fmt.Fprintf(warnOut, "[openface] registered %d verified file(s) for partial seeding, but could not start background daemon: %v\n", nonEmptyMatched, err)
		return
	}
	if len(covered) > 0 {
		fmt.Printf("[openface] background slice seeding active for %s (%d/%d verified file(s), %d complete slice(s): %s, 0 extra disk, pid=%d; stop anytime: openface seed off)\n",
			entry.Manifest.RepoID, nonEmptyMatched, nonEmptyTotal, len(covered), strings.Join(covered, ", "), pid)
	} else {
		fmt.Printf("[openface] background partial seeding active for %s (%d/%d verified file(s), 0 extra disk, pid=%d; stop anytime: openface seed off)\n",
			entry.Manifest.RepoID, nonEmptyMatched, nonEmptyTotal, pid)
	}
}

func cmdPull(args []string) error {
	fs := flag.NewFlagSet("pull", flag.ExitOnError)
	repoID := fs.String("repo", "", "Repository ID (e.g. Qwen/Qwen3-0.6B-FP8)")
	repoType := fs.String("type", "model", "model or dataset")
	subset := fs.String("subset", "", "Optional v0.2 archive subset label (e.g. eng_Latn)")
	var catalogAPI string
	fs.StringVar(&catalogAPI, "catalog", "https://openface.co", "OpenFace catalog API URL")
	fs.StringVar(&catalogAPI, "api", "https://openface.co", "Alias for --catalog")
	outDir := fs.String("out", "", "Destination directory (defaults to ./<repo-name>, or HF_HUB_CACHE when --hf-cache is set)")
	hfCache := fs.Bool("hf-cache", false, "Write SHA-256 verified weights directly into ~/.cache/huggingface/hub so transformers/vllm/diffusers load offline with zero proxy")
	concurrency := fs.Int("concurrency", fastfetch.DefaultConcurrency, "Parallel HTTP range connections per file")
	modeFlag := fs.String("mode", "auto", "Transfer mode: auto (P2P when seeders/rescued, else 16x HTTP), p2p, or http")
	useP2P := fs.Bool("p2p", false, "Use embedded BitTorrent P2P + DHT + WebSeed swarm download (alias for --mode p2p)")
	var forceHTTP bool
	fs.BoolVar(&forceHTTP, "http", false, "Use 16x parallel HTTP WebSeed download without P2P (alias for --mode http)")
	fs.BoolVar(&forceHTTP, "no-p2p", false, "Alias for --http")
	forceDHT := fs.Bool("dht", false, "Resolve strictly via serverless BEP-44 Mainline DHT (zero HTTP/DNS calls to gateways)")
	noDHT := fs.Bool("no-dht", false, "Disable automatic serverless BEP-44 Mainline DHT fallback when HTTP gateways are unreachable")
	forceNostr := fs.Bool("nostr", false, "Resolve via Nostr NIP-35 (kind:2003) relays with dual BIP-340 + Ed25519 witness verification (zero HTTP calls to gateways)")
	nostrRelays := fs.String("nostr-relays", os.Getenv("OPENFACE_NOSTR_RELAYS"), "Comma-separated wss:// Nostr relay URLs (defaults to OpenFace official relays when --nostr is set)")
	nostrPubKey := fs.String("nostr-pubkey", os.Getenv("OPENFACE_NOSTR_PUBKEY"), "Trusted 64-char hex or npub1... Nostr public key (defaults to pinned OpenFace official pubkey when --nostr is set)")
	allowNostrWebSeeds := fs.Bool("allow-nostr-webseeds", false, "Allow un-witnessed third-party WebSeed URLs advertised in Nostr tags (disabled by default)")
	allowInsecureRelay := fs.Bool("allow-insecure-relay", false, "Allow ws:// or loopback Nostr relays (local dev/testing only)")
	var includeGlobs multiStringFlag
	fs.Var(&includeGlobs, "include", "Optional file glob filter (repeatable, e.g. --include \"*Q4_K_M*.gguf\" to pull a single quant)")
	includeCaseSensitive := fs.Bool("include-case-sensitive", false, "Match --include file globs case-sensitively (default false; used by Python snapshot_download hook)")
	var exactFiles multiStringFlag
	fs.Var(&exactFiles, "file", "Exact case-sensitive repo-relative file path to pull (repeatable; no globbing or comma-splitting)")
	catalogOnly := fs.Bool("catalog-only", false, "Fail if repo is not indexed in the OpenFace catalog (disables Hugging Face API fallback)")
	offline := fs.Bool("offline", false, "Resolve catalog metadata strictly from the locally cached verified snapshot (zero catalog API calls)")
	var reqRevision string
	fs.StringVar(&reqRevision, "revision", "", "Optional commit SHA, >=7-char prefix, or infohash_v2 to pull an exact immutable archived revision")
	fs.StringVar(&reqRevision, "rev", "", "Alias for --revision")
	noClobberRef := fs.Bool("no-clobber-ref", false, "When writing to --hf-cache, preserve any existing refs/main pointer")
	latencyPad := fs.String("latency-pad", os.Getenv("LATENCY_PAD_MS"), "Optional P2P/DHT outbound RTT padding to resist timing geolocation (e.g. 50ms-200ms)")
	forceSeed := fs.Bool("seed", false, "Enable and register this pulled repo for zero-copy background seeding")
	noSeed := fs.Bool("no-seed", false, "Skip background seeding and opt-in prompt after pull")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex) overriding built-in OpenFace witness pins")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow pulling a catalog manifest without a verified trusted Ed25519 witness signature (unsafe)")
	verifyHF := fs.Bool("verify-hf", false, "Cross-check manifest revision and LFS SHA-256 checksums directly against huggingface.co before downloading")
	ollamaImport := fs.Bool("ollama", false, "Auto-import the pulled verified .gguf file into local Ollama (generates Modelfile & runs ollama create)")
	ollamaName := fs.String("ollama-name", "", "Optional Ollama model name when using --ollama (defaults to sanitized GGUF filename)")
	vramGB := fs.Int("vram", 0, "Target GPU/unified VRAM in GB to auto-select the best fitting quant via hardware fit")
	quant := fs.String("quant", "", "Optional GGUF/quant label selector (e.g. Q4_K_M, Q8_0)")
	noMMProj := fs.Bool("no-mmproj", false, "Do not auto-include VLM mmproj*.gguf companion when pulling a filtered GGUF")
	noResume := fs.Bool("no-resume", false, "Disable chunk-level resumable .part downloads for parallel HTTP pulls")
	lmstudioExport := fs.Bool("lmstudio", false, "Stage pulled verified GGUF/MLX weights into LM Studio models directory (zero-copy)")
	lmstudioDir := fs.String("lmstudio-dir", "", "Optional LM Studio models directory override (default ~/.lmstudio/models)")
	comfyuiExport := fs.Bool("comfyui", false, "Stage pulled verified .safetensors/.gguf weights into ComfyUI models/<subdir>/ (zero-copy)")
	comfyuiDir := fs.String("comfyui-dir", "", "Optional ComfyUI root directory override (default $COMFYUI_DIR or ~/ComfyUI)")
	token := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token for WebSeed fallback")
	nf := bindNetworkFlags(fs)
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	netCfg, netErr := nf.resolveNetworkConfig()
	if netErr != nil {
		return netErr
	}
	nostrPubKeySet := false
	nostrRelaysSet := false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "nostr-pubkey":
			nostrPubKeySet = true
		case "nostr-relays":
			nostrRelaysSet = true
		}
	})
	if *forceNostr {
		if !nostrPubKeySet && strings.TrimSpace(*nostrPubKey) == "" {
			*nostrPubKey = syndicate.DefaultOfficialNostrPubKeyHex
		}
		if !nostrRelaysSet && strings.TrimSpace(*nostrRelays) == "" {
			*nostrRelays = syndicate.DefaultOfficialNostrRelaysCSV
		}
	}
	validType, typeErr := validateRepoType(*repoType)
	if typeErr != nil {
		return typeErr
	}
	*repoType = validType
	if *vramGB < 0 {
		return fmt.Errorf("invalid --vram %d (must be >= 0)", *vramGB)
	}
	hasHFToken := strings.TrimSpace(*token) != ""
	if *forceNostr && (forceHTTP || strings.EqualFold(strings.TrimSpace(*modeFlag), "http")) {
		return fmt.Errorf("--http/--no-p2p cannot be combined with --nostr")
	}
	if _, _, _, modeErr := resolvePullMode(*modeFlag, *useP2P, forceHTTP, *forceDHT || *forceNostr, false, hasHFToken, nil); modeErr != nil {
		return modeErr
	}
	var expandedGlobs []string
	for _, raw := range includeGlobs {
		for _, part := range strings.Split(raw, ",") {
			if s := strings.TrimSpace(part); s != "" {
				expandedGlobs = append(expandedGlobs, s)
			}
		}
	}
	exactFileSet := make(map[string]bool, len(exactFiles))
	for _, raw := range exactFiles {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(raw)), "/")
		if norm == "" || strings.Contains(norm, "..") || strings.ContainsAny(norm, "\\\x00:") {
			return fmt.Errorf("invalid --file path %q", raw)
		}
		exactFileSet[norm] = true
	}
	if len(exactFileSet) > 0 && len(expandedGlobs) > 0 {
		return fmt.Errorf("--file and --include are mutually exclusive")
	}
	if *vramGB > 0 && (len(exactFileSet) > 0 || len(expandedGlobs) > 0 || strings.TrimSpace(*quant) != "") {
		return fmt.Errorf("--vram cannot be combined with --file, --include, or --quant")
	}
	if strings.TrimSpace(*quant) != "" && (len(exactFileSet) > 0 || len(expandedGlobs) > 0) {
		return fmt.Errorf("--quant cannot be combined with --file or --include")
	}
	if (*vramGB > 0 || strings.TrimSpace(*quant) != "") && (*forceDHT || *forceNostr) {
		return fmt.Errorf("--vram/--quant requires a manifest file list, which is unavailable in compact --dht/--nostr pointers; omit --dht/--nostr, run `openface sync --dht` first, or pass --include \"*Q4_K_M*.gguf\"")
	}
	wantRevision, revErr := validateRevisionRef(reqRevision)
	if revErr != nil {
		return revErr
	}
	autoMMProjSet := make(map[string]bool)
	isFiltered := len(expandedGlobs) > 0 || len(exactFileSet) > 0
	matchesRequestedFile := func(relPath string) bool {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(relPath)), "/")
		if autoMMProjSet[norm] {
			return true
		}
		if len(exactFileSet) > 0 {
			return exactFileSet[norm]
		}
		if len(expandedGlobs) > 0 {
			if *includeCaseSensitive {
				return p2p.MatchFileGlobsCaseSensitive(norm, expandedGlobs)
			}
			return p2p.MatchFileGlobs(norm, expandedGlobs)
		}
		return true
	}
	if *repoID == "" && fs.NArg() > 0 {
		*repoID = fs.Arg(0)
	}
	if *repoID == "" {
		return fmt.Errorf("--repo is required (e.g. openface pull Qwen/Qwen3-0.6B-FP8 or openface pull \"magnet:?xt=...\")")
	}
	if *ollamaImport && strings.TrimSpace(*ollamaName) != "" && !isValidOllamaName(strings.TrimSpace(*ollamaName)) {
		return fmt.Errorf("invalid --ollama-name %q (use letters, digits, '.', '_', ':', '/', '-', no '..')", strings.TrimSpace(*ollamaName))
	}

	if rawTarget, isRaw, rawErr := parseRawPullTarget(*repoID); isRaw {
		if rawErr != nil {
			return rawErr
		}
		if *vramGB > 0 || strings.TrimSpace(*quant) != "" {
			return fmt.Errorf("--vram/--quant requires a manifest file list and cannot be used with a raw magnet/infohash target; pass --include \"*Q4_K_M*.gguf\" instead")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return pullRawMagnetTarget(ctx, rawTarget, rawPullOptions{
			OutDir:               *outDir,
			HFCache:              *hfCache,
			VerifyHF:             *verifyHF,
			TrustedWitnesses:     *trustedWitnesses,
			ForceSeed:            *forceSeed,
			CatalogOnly:          *catalogOnly,
			Revision:             wantRevision,
			IncludeGlobs:         expandedGlobs,
			IncludeCaseSensitive: *includeCaseSensitive,
			ExactFiles:           exactFileSet,
			LatencyPad:           *latencyPad,
			OllamaImport:         *ollamaImport,
			OllamaName:           *ollamaName,
			LMStudioExport:       *lmstudioExport,
			ComfyUIExport:        *comfyuiExport,
			VRAMGB:               *vramGB,
			Quant:                *quant,
			Network:              netCfg,
		})
	}
	*repoID = strings.TrimSpace(*repoID)
	if err := validateRepoID(*repoID); err != nil {
		return err
	}
	hubCacheDir := ""
	downloadDir := *outDir
	if *hfCache {
		hubCacheDir = strings.TrimSpace(*outDir)
		if hubCacheDir == "" {
			hubCacheDir = hfclient.DefaultHFCacheDir()
		}
		if hubCacheDir == "" {
			return fmt.Errorf("cannot determine HF_HUB_CACHE directory (pass --out /path/to/hub)")
		}
		if _, err := hfclient.RepoCacheFolder(*repoType, *repoID); err != nil {
			return err
		}
		stageDir, err := hfclient.StageDirForHFCache(hubCacheDir, *repoType, *repoID)
		if err != nil {
			return err
		}
		defer os.RemoveAll(stageDir)
		downloadDir = stageDir
	} else if downloadDir == "" {
		base := strings.ReplaceAll(*repoID, "/", "--")
		if *subset != "" {
			base += "--" + torrentpack.SanitizeSubsetLabel(*subset)
		}
		downloadDir = filepath.Join(".", base)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(catalogAPI, "/")
	apiMirrors := mirror.BuildCandidateList(apiBase, nil)
	metaClient, metaClientErr := netCfg.catalogHTTPClient(30*time.Second, catalogAPI)
	if metaClientErr != nil {
		return metaClientErr
	}
	escapedRepo := escapeRepoIDPath(*repoID)
	baseEntryPath := fmt.Sprintf("/api/v1/repos/%s/%s", *repoType, escapedRepo)
	if strings.TrimSpace(*subset) != "" {
		baseEntryPath += "?subset=" + url.QueryEscape(strings.TrimSpace(*subset))
	}
	entryPath := baseEntryPath
	if wantRevision != "" {
		entryPath = fmt.Sprintf("/api/v1/repos/%s/%s/revisions/%s", *repoType, escapedRepo, url.PathEscape(wantRevision))
		if strings.TrimSpace(*subset) != "" {
			entryPath += "?subset=" + url.QueryEscape(strings.TrimSpace(*subset))
		}
	}
	var entry *catalog.Entry
	var httpReachable bool
	revNotFoundErr := func() error {
		missErr := fmt.Errorf("%w: revision %q not found in OpenFace catalog for %s (run 'openface revisions %s' to list verified snapshots)",
			errCatalogNotFound, wantRevision, *repoID, *repoID)
		if *catalogOnly {
			return &exitCodeError{code: exitCodeCatalogNotFound, err: missErr}
		}
		return missErr
	}
	if *offline {
		entries, _, lerr := snapshotcache.Load(ctx, snapshotcache.Options{
			APIURL:              apiBase,
			OfflineOnly:         true,
			TrustedWitnessesCSV: *trustedWitnesses,
			AllowUnverified:     *allowUnverified,
		})
		if lerr != nil {
			return fmt.Errorf("offline catalog lookup for %s failed: %w", *repoID, lerr)
		}
		baseEntry, ok := findCatalogEntryInSlice(entries, *repoType, *repoID, *subset)
		if !ok {
			missErr := fmt.Errorf("%w for %s in offline catalog snapshot", errCatalogNotFound, *repoID)
			if *catalogOnly {
				return &exitCodeError{code: exitCodeCatalogNotFound, err: missErr}
			}
			return missErr
		}
		trustedKeys, enforceWitness, werr := resolveEntryWitnessPolicy(apiBase, *trustedWitnesses, *allowUnverified)
		if werr != nil {
			return werr
		}
		if wantRevision != "" {
			revEntry, rerr := resolveVerifiedEntryRevision(baseEntry, wantRevision, trustedKeys, enforceWitness)
			if errors.Is(rerr, catalog.ErrRevisionAmbiguous) {
				return fmt.Errorf("ambiguous --revision prefix %q for %s (provide a longer commit SHA prefix)", wantRevision, *repoID)
			}
			if rerr != nil {
				missErr := fmt.Errorf("%w: revision %s for %s not found in offline catalog snapshot", errCatalogNotFound, wantRevision, *repoID)
				if *catalogOnly {
					return &exitCodeError{code: exitCodeCatalogNotFound, err: missErr}
				}
				return missErr
			}
			entry = revEntry
		} else {
			cp := *baseEntry
			cp.Revisions = filterVerifiedEntryRevisions(baseEntry, trustedKeys, enforceWitness)
			if len(cp.Revisions) > 0 {
				cp.RevisionCount = 1 + len(cp.Revisions)
			} else {
				cp.RevisionCount = 0
			}
			entry = &cp
		}
		if !*allowUnverified && !entry.HasTorrentBlob {
			return fmt.Errorf("SECURITY: rejected offline catalog entry for %s — missing verified archive metadata", *repoID)
		}
	} else if !*forceDHT && !*forceNostr {
		if resp, winner, err := mirror.GetWithFailover(ctx, metaClient, apiMirrors, entryPath); err == nil {
			// Only treat the catalog gateway as reachable when the response is authoritative
			// (not a censorship block / rate limit / 5xx failure returned by the last failed mirror).
			if resp.StatusCode < 500 &&
				resp.StatusCode != http.StatusTooManyRequests &&
				resp.StatusCode != http.StatusUnavailableForLegalReasons &&
				resp.StatusCode != http.StatusForbidden {
				httpReachable = true
			}
			if resp.StatusCode == http.StatusOK {
				var e catalog.Entry
				if json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&e) == nil {
					entry = &e
					if winner != "" && winner != apiBase {
						fmt.Printf("[openface] failover: resolved %s via mirror %s\n", *repoID, winner)
						apiBase = winner
					}
				}
				resp.Body.Close()
			} else if wantRevision != "" && resp.StatusCode == http.StatusConflict {
				errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
				resp.Body.Close()
				if msg := extractAPIErrorMessage(errBody); msg != "" {
					return fmt.Errorf("ambiguous --revision %q for %s: %s", wantRevision, *repoID, msg)
				}
				return fmt.Errorf("ambiguous --revision %q for %s (provide a longer commit SHA prefix)", wantRevision, *repoID)
			} else if wantRevision != "" && resp.StatusCode == http.StatusNotFound {
				errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
				resp.Body.Close()
				// Fail closed when the gateway explicitly indicates a revision miss (the repo is
				// indexed in OpenFace) rather than downgrading to unverified Hugging Face.
				if strings.Contains(strings.ToLower(string(errBody)), "revision") {
					return revNotFoundErr()
				}
				// Backward compatibility with older gateways that do not yet expose /revisions/{rev}:
				// if the 404 did not explicitly indicate a revision lookup miss, check baseEntryPath once.
				if baseResp, baseWinner, berr := mirror.GetWithFailover(ctx, metaClient, apiMirrors, baseEntryPath); berr == nil {
					if baseResp.StatusCode == http.StatusOK {
						var baseEntry catalog.Entry
						decodeErr := json.NewDecoder(io.LimitReader(baseResp.Body, 25<<20)).Decode(&baseEntry)
						baseResp.Body.Close()
						if decodeErr == nil {
							if baseWinner != "" && baseWinner != apiBase {
								fmt.Printf("[openface] failover: resolved %s via mirror %s\n", *repoID, baseWinner)
								apiBase = baseWinner
							}
							trustedKeys, enforceWitness, werr := resolveEntryWitnessPolicy(catalogAPI, *trustedWitnesses, *allowUnverified)
							if werr != nil {
								return werr
							}
							revEntry, rerr := resolveVerifiedEntryRevision(&baseEntry, wantRevision, trustedKeys, enforceWitness)
							if errors.Is(rerr, catalog.ErrRevisionAmbiguous) {
								return fmt.Errorf("ambiguous --revision prefix %q for %s (provide a longer commit SHA prefix)", wantRevision, *repoID)
							}
							if rerr == nil {
								entry = revEntry
							} else {
								return revNotFoundErr()
							}
						}
					} else {
						baseResp.Body.Close()
					}
				}
				// A 64-char hex infohash_v2 is an OpenFace content identifier and can never be
				// resolved safely by falling through to unverified Hugging Face.
				if entry == nil && isHex64(wantRevision) {
					return revNotFoundErr()
				}
			} else {
				resp.Body.Close()
			}
		}
	}

	// When a specific historical revision is requested and HTTP gateways are unreachable,
	// attempt verified local snapshot cache fallback before DHT/Nostr (which only store HEAD).
	if !*offline && !*forceDHT && !*forceNostr && entry == nil && !httpReachable && wantRevision != "" {
		if entries, _, lerr := snapshotcache.Load(ctx, snapshotcache.Options{
			APIURL:              apiBase,
			OfflineOnly:         true,
			TrustedWitnessesCSV: *trustedWitnesses,
			AllowUnverified:     *allowUnverified,
		}); lerr == nil {
			if baseEntry, ok := findCatalogEntryInSlice(entries, *repoType, *repoID, *subset); ok {
				trustedKeys, enforceWitness, werr := resolveEntryWitnessPolicy(apiBase, *trustedWitnesses, *allowUnverified)
				if werr != nil {
					return werr
				}
				if revEntry, rerr := resolveVerifiedEntryRevision(baseEntry, wantRevision, trustedKeys, enforceWitness); rerr == nil {
					if *allowUnverified || revEntry.HasTorrentBlob {
						fmt.Fprintf(os.Stderr, "[openface] HTTP gateways unreachable — resolved %s@%s from verified local catalog snapshot\n",
							*repoID, shortRevSHA(revEntry.Manifest.Revision))
						entry = revEntry
					}
				} else if errors.Is(rerr, catalog.ErrRevisionAmbiguous) {
					return fmt.Errorf("ambiguous --revision prefix %q for %s (provide a longer commit SHA prefix)", wantRevision, *repoID)
				}
			}
		}
	}

	resolvedFromDHT := false
	if !*offline && (*forceDHT || (!*forceNostr && entry == nil && !httpReachable && !*noDHT)) {
		trustedKeys, _ := manifest.ResolveTrustedWitnessKeys(catalogAPI, *trustedWitnesses)
		if len(trustedKeys) == 0 {
			trustedKeys = manifest.DefaultTrustedWitnessSet()
		}
		if *forceDHT {
			fmt.Printf("[openface] resolving %s strictly via serverless BEP-44 Mainline DHT (zero HTTP)...\n", *repoID)
		} else {
			fmt.Fprintf(os.Stderr, "[openface] HTTP gateways unreachable — attempting serverless BEP-44 Mainline DHT resolution for %s...\n", *repoID)
		}
		dhtCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		resolved, derr := resolveViaDHT(dhtCtx, *repoType, *repoID, *subset, trustedKeys)
		cancel()
		if derr == nil && resolved != nil {
			canonName := torrentpack.CanonicalSubsetName(*repoID, *subset, resolved.Payload.Revision)
			signedDate := time.Unix(resolved.Payload.Timestamp, 0).UTC().Format("2006-01-02")
			tag := "DHT FALLBACK"
			if *forceDHT {
				tag = "BEP-44 DHT"
			}
			fmt.Printf("[%s] resolved %s@%s via Mainline DHT (Ed25519 verified: %s, seq=%d, dated %s)\n",
				tag, *repoID, resolved.Payload.Revision[:min(12, len(resolved.Payload.Revision))],
				resolved.WitnessLabel, resolved.Seq, signedDate)
			entry = &catalog.Entry{
				HasTorrentBlob: true,
				Manifest: manifest.Manifest{
					SchemaVersion:  manifest.SchemaVersion,
					RepoID:         *repoID,
					RepoType:       *repoType,
					Subset:         *subset,
					Revision:       resolved.Payload.Revision,
					TotalSizeBytes: resolved.Payload.SizeBytes,
					InfoHashV1:     resolved.Payload.InfoHashV1,
					InfoHashV2:     resolved.Payload.InfoHashV2,
					MagnetURI:      resolved.Payload.MagnetURI(canonName),
					Security: manifest.SecurityAudit{
						HasPickleFiles: resolved.Payload.HasPickleFiles(),
						HasPythonCode:  resolved.Payload.HasPythonCode(),
					},
				},
			}
			resolvedFromDHT = true
		} else if derr != nil {
			if *forceDHT && !*forceNostr {
				return fmt.Errorf("serverless BEP-44 DHT resolution failed for %s: %w", *repoID, derr)
			}
			fmt.Fprintf(os.Stderr, "[openface] BEP-44 DHT fallback did not find a record: %v\n", derr)
		}
	}

	resolvedFromNostr := false
	if !*offline && entry == nil && (*forceNostr || (!httpReachable && !*forceDHT && strings.TrimSpace(*nostrPubKey) != "" && strings.TrimSpace(*nostrRelays) != "")) {
		trustedKeys, _ := manifest.ResolveTrustedWitnessKeys(catalogAPI, *trustedWitnesses)
		if len(trustedKeys) == 0 {
			trustedKeys = manifest.DefaultTrustedWitnessSet()
		}
		if *forceNostr {
			fmt.Printf("[openface] resolving %s via Nostr NIP-35 relays (BIP-340 + Ed25519 dual-verified)...\n", *repoID)
		} else {
			fmt.Fprintf(os.Stderr, "[openface] attempting Nostr NIP-35 relay fallback for %s...\n", *repoID)
		}
		nCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		nres, nerr := resolveViaNostrWithOptions(nCtx, *nostrRelays, *nostrPubKey, *repoType, *repoID, *subset, trustedKeys, nostrResolveOptions{
			RelayOpts: syndicate.RelayClientOptions{
				AllowInsecureRelay: *allowInsecureRelay,
				Timeout:            20 * time.Second,
				Subset:             *subset,
			},
			AllowNostrWebSeeds: *allowNostrWebSeeds,
		})
		cancel()
		if nerr == nil && nres != nil {
			signedDate := time.Unix(nres.Payload.Timestamp, 0).UTC().Format("2006-01-02")
			tag := "NOSTR FALLBACK"
			if *forceNostr {
				tag = "NOSTR NIP-35"
			}
			fmt.Printf("[%s] resolved %s@%s via Nostr (BIP-340 %s + Ed25519 verified: %s, seq=%d, dated %s)\n",
				tag, *repoID, nres.Payload.Revision[:min(12, len(nres.Payload.Revision))],
				nres.NostrPubKey[:12]+"...", nres.WitnessLabel, nres.WitnessRec.Seq, signedDate)
			entry = &catalog.Entry{
				HasTorrentBlob: true,
				Manifest: manifest.Manifest{
					SchemaVersion:  manifest.SchemaVersion,
					RepoID:         *repoID,
					RepoType:       *repoType,
					Subset:         *subset,
					Revision:       nres.Payload.Revision,
					TotalSizeBytes: nres.Payload.SizeBytes,
					InfoHashV1:     nres.Payload.InfoHashV1,
					InfoHashV2:     nres.Payload.InfoHashV2,
					MagnetURI:      nres.MagnetURI,
					Trackers:       nres.Trackers,
					WebSeeds:       nres.WebSeeds,
					Security: manifest.SecurityAudit{
						HasPickleFiles: nres.Payload.HasPickleFiles(),
						HasPythonCode:  nres.Payload.HasPythonCode(),
					},
				},
			}
			resolvedFromNostr = true
		} else if nerr != nil {
			if *forceNostr {
				return fmt.Errorf("nostr NIP-35 resolution failed for %s: %w", *repoID, nerr)
			}
			fmt.Fprintf(os.Stderr, "[openface] Nostr NIP-35 fallback did not find a verified record: %v\n", nerr)
		}
	}
	resolvedFromCompactPointer := resolvedFromDHT || resolvedFromNostr

	if !catalog.IsOfficialOrg(*repoID) {
		fmt.Fprintf(os.Stderr, "[PROVENANCE NOTICE] %s is from a community (non-allowlisted) organization. Verify publisher identity before loading weights.\n", *repoID)
	}

	if entry != nil && !resolvedFromCompactPointer && (wantRevision != "" || *offline || entry.HasTorrentBlob || len(entry.Manifest.Files) > 0 ||
		strings.TrimSpace(entry.Manifest.MagnetURI) != "" ||
		strings.TrimSpace(entry.Manifest.InfoHashV2) != "" ||
		strings.TrimSpace(entry.Manifest.InfoHashV1) != "") {
		if err := verifyEntryWitness(entry, *repoType, *repoID, *subset, catalogAPI, *trustedWitnesses, *allowUnverified, os.Stderr); err != nil {
			return err
		}
		if *verifyHF {
			hfVerifier := hfclient.NewClient(*token)
			if netCfg.Proxies.WebSeed != "" {
				hfClient, hfErr := fastfetch.NewSafeHTTPClientWithProxy(60*time.Second, false, netCfg.Proxies.WebSeed)
				if hfErr != nil {
					return hfErr
				}
				hfVerifier.HTTPClient = hfClient
			}
			fmt.Printf("[openface] cross-checking %s@%s LFS SHA-256 digests directly against huggingface.co...\n",
				*repoID, entry.Manifest.Revision[:min(12, len(entry.Manifest.Revision))])
			if err := verifyManifestAgainstHF(ctx, hfVerifier, *repoType, *repoID, entry.Manifest); err != nil {
				return err
			}
			fmt.Printf("[openface] upstream Hugging Face cross-check passed (%d files verified)\n", len(entry.Manifest.Files))
		}
	}

	if *catalogOnly && (entry == nil || (!entry.HasTorrentBlob && len(entry.Manifest.Files) == 0)) {
		missErr := fmt.Errorf("%w for %s (--catalog-only disables Hugging Face fallback)", errCatalogNotFound, *repoID)
		if httpReachable {
			return &exitCodeError{code: exitCodeCatalogNotFound, err: missErr}
		}
		return missErr
	}
	if wantRevision != "" && entry != nil && !manifestMatchesRevision(&entry.Manifest, wantRevision) {
		revErr := fmt.Errorf("catalog revision %s for %s does not match requested --revision %s", entry.Manifest.Revision, *repoID, wantRevision)
		if *catalogOnly {
			return &exitCodeError{code: exitCodeCatalogNotFound, err: revErr}
		}
		return revErr
	}

	if entry != nil {
		printSecurityWarnings(entry.Manifest.RepoID, manifest.EffectiveSecurity(entry.Manifest), os.Stderr)
		printPullDriftNotice(entry, os.Stderr)
		if (*vramGB > 0 || strings.TrimSpace(*quant) != "") && len(entry.Manifest.Files) == 0 {
			return fmt.Errorf("--vram/--quant requires a manifest file list, which is unavailable in compact --dht/--nostr pointers for %s; omit --dht/--nostr, run `openface sync --dht` first, or pass --include \"*Q4_K_M*.gguf\"", *repoID)
		}
		if len(entry.Manifest.Files) > 0 {
			if *vramGB > 0 {
				rec := hwfit.RecommendForManifestOptions(&entry.Manifest, *vramGB, hwfit.RecommendOptions{NoMMProj: *noMMProj})
				if rec.Best == nil {
					var avail []string
					for _, o := range rec.Options {
						avail = append(avail, fmt.Sprintf("%s (%s est)", o.Label, formatSeedBytes(o.EstMemoryBytes)))
					}
					return fmt.Errorf("no quantization in %s fits within --vram %d GB (available: %s)", *repoID, *vramGB, strings.Join(avail, ", "))
				}
				sel := filesForQuantOption(&entry.Manifest, rec.Best, *vramGB, *noMMProj)
				if !selectionCoversAllManifestFiles(entry.Manifest.Files, sel) {
					for _, p := range sel {
						exactFileSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")] = true
					}
					isFiltered = true
				}
				fmt.Printf("[openface] --vram %d GB selected %s (%d file(s), %s weights, est. %s RAM/VRAM -> %s)\n",
					*vramGB, rec.Best.Label, len(sel), formatSeedBytes(rec.Best.SizeBytes), formatSeedBytes(rec.Best.EstMemoryBytes), strings.ToUpper(string(rec.Best.FitLevel)))
			} else if strings.TrimSpace(*quant) != "" {
				rec := hwfit.RecommendForManifestOptions(&entry.Manifest, 0, hwfit.RecommendOptions{NoMMProj: *noMMProj})
				opt := matchQuantOption(rec.Options, *quant)
				if opt == nil {
					var avail []string
					for _, o := range rec.Options {
						avail = append(avail, o.Label)
					}
					return fmt.Errorf("--quant %q not found in %s (available: %s)", *quant, *repoID, strings.Join(avail, ", "))
				}
				sel := filesForQuantOption(&entry.Manifest, opt, 0, *noMMProj)
				if !selectionCoversAllManifestFiles(entry.Manifest.Files, sel) {
					for _, p := range sel {
						exactFileSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")] = true
					}
					isFiltered = true
				}
				fmt.Printf("[openface] --quant %s selected %d file(s) (%s)\n", opt.Label, len(sel), formatSeedBytes(opt.SizeBytes))
			} else if isFiltered && !*noMMProj {
				var matched []string
				for _, f := range entry.Manifest.Files {
					if matchesRequestedFile(f.Path) {
						matched = append(matched, f.Path)
					}
				}
				if _, added := expandPullVLMCompanions(&entry.Manifest, matched, *vramGB, *noMMProj); len(added) > 0 {
					for _, mp := range added {
						autoMMProjSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(mp)), "/")] = true
					}
					fmt.Printf("[openface] VLM detected: auto-including vision projector %s (pass --no-mmproj to skip)\n", strings.Join(added, ", "))
				}
			}
		}
	}

	// Mode resolution: auto (P2P+WebSeed when seeders > 0 or upstream deleted/gated without HF_TOKEN,
	// else 16x HTTP), explicit p2p (--p2p / --mode p2p), or explicit http (--http / --no-p2p / --mode http).
	effMode, wantP2P, autoSwitched, modeErr := resolvePullMode(*modeFlag, *useP2P, forceHTTP, *forceDHT || *forceNostr, resolvedFromCompactPointer, hasHFToken, entry)
	if modeErr != nil {
		return modeErr
	}
	if autoSwitched && !resolvedFromCompactPointer && entry != nil {
		if entry.UpstreamStatus == catalog.UpstreamDeleted || entry.UpstreamStatus == catalog.UpstreamGated {
			fmt.Printf("[RESCUED] %s is %s upstream — switching automatically to OpenFace BitTorrent P2P swarm...\n",
				*repoID, entry.UpstreamStatus)
		} else if catalog.IsBitTorrentNativeEntry(entry) || len(entry.Manifest.WebSeeds) == 0 {
			fmt.Printf("[openface] auto mode: %s is BitTorrent-native (no HTTP WebSeeds) — using BitTorrent P2P swarm\n",
				*repoID)
		} else if entry.SeederCount > 0 {
			fmt.Printf("[openface] auto mode: %d active seeder(s) found — using P2P + WebSeed swarm (override with --http)\n",
				entry.SeederCount)
		}
	}
	if wantP2P && entry != nil && (entry.HasTorrentBlob || strings.TrimSpace(entry.Manifest.MagnetURI) != "") {
		var tBytes []byte
		if !*offline && !resolvedFromCompactPointer && entry.HasTorrentBlob && strings.TrimSpace(entry.Manifest.InfoHashV2) != "" {
			if r, _, err := mirror.GetWithFailover(ctx, metaClient, apiMirrors, fmt.Sprintf("/api/v1/torrents/%s.torrent", entry.Manifest.InfoHashV2)); err == nil {
				if r.StatusCode == http.StatusOK {
					raw, _ := io.ReadAll(io.LimitReader(r.Body, 32<<20))
					if gotV1, gotV2, verr := torrentpack.VerifyTorrentInfoHashes(raw); verr == nil &&
						strings.EqualFold(gotV2, entry.Manifest.InfoHashV2) &&
						(entry.Manifest.InfoHashV1 == "" || strings.EqualFold(gotV1, entry.Manifest.InfoHashV1)) {
						tBytes = raw
					}
				}
				r.Body.Close()
			}
		}
		isPureV1 := (len(tBytes) > 0 && torrentpack.IsPureV1Torrent(tBytes)) || catalog.IsBitTorrentNativeEntry(entry)
		magnetURI := strings.TrimSpace(entry.Manifest.MagnetURI)
		if magnetURI == "" && (entry.Manifest.InfoHashV1 != "" || entry.Manifest.InfoHashV2 != "") {
			canonName := torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision)
			tr := entry.Manifest.Trackers
			if len(tr) == 0 {
				tr = torrentpack.DefaultTrackers
			}
			ihV2ForMagnet := entry.Manifest.InfoHashV2
			if entry.Manifest.InfoHashV1 != "" && isPureV1 {
				ihV2ForMagnet = ""
			}
			magnetURI = torrentpack.BuildMagnetURI(entry.Manifest.InfoHashV1, ihV2ForMagnet, canonName, tr, nil)
		}
		if len(tBytes) > 0 || magnetURI != "" {
			if len(tBytes) == 0 && !resolvedFromCompactPointer && len(entry.Manifest.Files) == 0 {
				return fmt.Errorf("refusing HTTP BEP-9 magnet fallback for %s without signed manifest file SHA-256 entries (use --dht/--nostr or pass a raw magnet URI explicitly)", *repoID)
			}
			if magnetURI != "" {
				if err := verifyMagnetForManifestWithMode(magnetURI, entry.Manifest, isPureV1); err != nil {
					return fmt.Errorf("refusing P2P magnet for %s: %w", *repoID, err)
				}
			}
			fmt.Printf("[openface] joining P2P swarm for %s (seeders=%d, health=%s)...\n", *repoID, entry.SeederCount, entry.Health)
			if len(tBytes) == 0 && !resolvedFromCompactPointer && magnetURI != "" {
				fmt.Printf("[openface] canonical .torrent fetch unavailable across HTTPS mirrors; falling back to BEP-9 magnet metadata download via P2P swarm...\n")
			}
			padMin, padMax, padErr := p2p.ParseLatencyPad(*latencyPad)
			if padErr != nil {
				return padErr
			}
			p2pCfg := p2p.Config{
				DataDir:       downloadDir,
				Seed:          true,
				LatencyPadMin: padMin,
				LatencyPadMax: padMax,
			}
			netCfg.applyToP2PConfig(&p2pCfg)
			eng, err := p2p.NewEngine(p2pCfg)
			if err != nil {
				return err
			}
			defer eng.Close()

			var p2pMatchFn func(string) bool
			p2pFilterDesc := ""
			if isFiltered {
				p2pMatchFn = matchesRequestedFile
				if len(exactFileSet) > 0 {
					p2pFilterDesc = "--file"
				} else {
					p2pFilterDesc = fmt.Sprintf("--include %v", expandedGlobs)
				}
			}
			prog := newProgressRenderer(os.Stdout, *repoID)
			splitTracker := &p2pSplitTracker{}
			tor, err := eng.DownloadRepoMatching(ctx, tBytes, magnetURI, p2pMatchFn, p2pFilterDesc, func(done, total int64, peers int) {
				var p2pRead, wsRead int64
				connPeers := peers
				for _, tp := range eng.Progress() {
					p2pRead += tp.P2PBytesRead
					wsRead += tp.WebSeedBytesRead
					if tp.ConnectedPeers > connPeers {
						connPeers = tp.ConnectedPeers
					}
				}
				prog.Update(done, total, splitTracker.Update(p2pRead, wsRead, connPeers, time.Now()))
			})
			prog.Finish(false)
			if err != nil {
				return err
			}
			downloadBase := downloadDir
			if joined, jErr := safeJoinUnder(downloadDir, tor.Name()); jErr == nil {
				if _, statErr := os.Stat(joined); statErr == nil {
					downloadBase = joined
				}
			}
			// Defense in depth: verify every downloaded file's exact SHA-256 against the immutable manifest
			// using parallel sha256-simd workers while preserving deterministic error reporting.
			var selectedManifestFiles []manifest.FileEntry
			if len(entry.Manifest.Files) > 0 {
				for _, f := range entry.Manifest.Files {
					if isFiltered && !matchesRequestedFile(f.Path) {
						continue
					}
					selectedManifestFiles = append(selectedManifestFiles, f)
				}
				if vErr := verifyFilesSHA256Parallel(ctx, downloadBase, selectedManifestFiles, verifyFilesSHA256Options{
					SkipEmptySHA:  true,
					ReadErrPrefix: "post-P2P verify read",
					MismatchFmt:   "post-P2P SHA-256 mismatch for %s (got=%s want=%s)",
				}); vErr != nil {
					return vErr
				}
			}
			var pulledRel []string
			if isFiltered {
				if len(selectedManifestFiles) > 0 {
					for _, mf := range selectedManifestFiles {
						if matchesRequestedFile(mf.Path) {
							pulledRel = append(pulledRel, mf.Path)
						}
					}
				} else {
					rootPrefix := strings.Trim(filepath.ToSlash(tor.Name()), "/")
					for _, tf := range tor.Files() {
						dp := strings.TrimPrefix(filepath.ToSlash(tf.DisplayPath()), "/")
						if rootPrefix != "" && strings.HasPrefix(dp, rootPrefix+"/") {
							dp = strings.TrimPrefix(dp, rootPrefix+"/")
						}
						if dp == "" || dp == ".pad" || strings.HasPrefix(dp, ".pad/") || strings.Contains(dp, "/.pad/") {
							continue
						}
						if matchesRequestedFile(dp) {
							pulledRel = append(pulledRel, dp)
						}
					}
				}
			}
			eng.Close()
			finalDir := downloadDir
			if *hfCache {
				written, werr := commitPulledToHFCache(hubCacheDir, *repoType, *repoID, entry.Manifest.Revision, downloadBase, selectedManifestFiles, matchesRequestedFile, isFiltered, *noClobberRef)
				if werr != nil {
					return fmt.Errorf("commit to HF cache: %w", werr)
				}
				finalDir = written.SnapshotPath
				fmt.Printf("[OK] P2P download complete & committed (%d files, %s) to HF cache: %s\n",
					written.FilesWritten, formatSeedBytes(written.TotalBytes), written.SnapshotPath)
				if isValidHex40(written.Revision) {
					fmt.Printf("[openface] hf-cache-revision: %s\n", written.Revision)
				}
				printHFCacheUsageHint(*repoType, *repoID)
			} else {
				fmt.Printf("[OK] P2P download complete & SHA-256 verified into %s\n", downloadDir)
			}
			exportRoot := downloadBase
			if *hfCache {
				exportRoot = finalDir
			}
			if *ollamaImport {
				if oerr := importPulledGGUFToOllama(ctx, exportRoot, *repoID, *ollamaName, pulledRel); oerr != nil {
					return oerr
				}
			}
			if err := runPostPullTargetExports(exportRoot, *repoID, pulledRel, *lmstudioExport, *lmstudioDir, *comfyuiExport, *comfyuiDir); err != nil {
				return err
			}
			if !isFiltered {
				maybeRegisterPulledArchiveWithNetwork(ctx, apiBase, entry, finalDir, *forceSeed, *noSeed, netCfg)
			} else {
				handleFilteredPullSeedWithNetwork(ctx, defaultSeedHome(), apiBase, entry, finalDir, pulledRel, *forceSeed, *noSeed, netCfg, os.Stderr)
			}
			return nil
		}
	}
	if effMode == "p2p" {
		fmt.Printf("[openface] notice: %s is not yet indexed with a verified .torrent on %s; falling back to SHA-256 verified parallel HTTP pull\n", *repoID, apiBase)
	}

	// Mode B: Parallel Multi-Range WebSeed accelerated pull with mandatory SHA-256 verification
	var files []pullFile
	resolvedRev := ""
	hf := hfclient.NewClient(*token)
	if netCfg.Proxies.WebSeed != "" {
		hfHTTPClient, hfErr := fastfetch.NewSafeHTTPClientWithProxy(60*time.Second, false, netCfg.Proxies.WebSeed)
		if hfErr != nil {
			return hfErr
		}
		hf.HTTPClient = hfHTTPClient
	}
	allowLocal, allowedLocalOrigin, allowedLocalHost := catalogAllowsLocalOrigin(catalogAPI)

	if entry != nil && len(entry.Manifest.Files) > 0 {
		resolvedRev = entry.Manifest.Revision
		files = buildManifestPullFilesWithOptions(entry, *repoType, *repoID, hf, allowLocal, allowedLocalOrigin, netCfg.HFMirrors, netCfg.Proxies.WebSeed)
	} else {
		if *offline {
			return fmt.Errorf("offline catalog entry for %s has no manifest files (cannot contact Hugging Face API in --offline mode)", *repoID)
		}
		if isHex64(wantRevision) {
			return revNotFoundErr()
		}
		// Fall back to Hugging Face file tree metadata + parallel range acceleration.
		fmt.Printf("[openface] fetching file tree for %s via Hugging Face metadata...\n", *repoID)
		rev := wantRevision
		if rev == "" {
			meta, err := hf.FetchRepoMeta(ctx, *repoType, *repoID)
			if err != nil {
				return err
			}
			rev = meta.SHA
			if rev == "" {
				rev = "main"
			}
		}
		resolvedRev = rev
		tree, err := hf.FetchRepoTree(ctx, *repoType, *repoID, rev)
		if err != nil {
			return err
		}
		var hfFileEntries []manifest.FileEntry
		for _, te := range tree {
			sha := ""
			if te.LFS != nil {
				sha = te.LFS.OID
			}
			hfFileEntries = append(hfFileEntries, manifest.FileEntry{Path: te.Path, SizeBytes: te.Size, SHA256: sha})
			var fileURLs []string
			if len(netCfg.HFMirrors) > 0 && rev != "" && strings.TrimSpace(sha) != "" {
				fileURLs = append(fileURLs, fastfetch.BuildHFMirrorFileURLs(netCfg.HFMirrors, *repoType, *repoID, rev, te.Path)...)
			}
			fileURLs = append(fileURLs, hf.ResolveFileURL(*repoType, *repoID, rev, te.Path))
			files = append(files, pullFile{
				path:   te.Path,
				size:   te.Size,
				sha256: sha,
				urls:   fileURLs,
			})
		}
		printSecurityWarnings(*repoID, manifest.AuditSecurity(hfFileEntries), os.Stderr)
		tmpManifest := manifest.Manifest{RepoID: *repoID, RepoType: *repoType, Revision: rev, Files: hfFileEntries}
		if *vramGB > 0 {
			rec := hwfit.RecommendForManifestOptions(&tmpManifest, *vramGB, hwfit.RecommendOptions{NoMMProj: *noMMProj})
			if rec.Best == nil {
				return fmt.Errorf("no quantization in %s fits within --vram %d GB", *repoID, *vramGB)
			}
			sel := filesForQuantOption(&tmpManifest, rec.Best, *vramGB, *noMMProj)
			if !selectionCoversAllManifestFiles(tmpManifest.Files, sel) {
				for _, p := range sel {
					exactFileSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")] = true
				}
				isFiltered = true
			}
		} else if strings.TrimSpace(*quant) != "" {
			rec := hwfit.RecommendForManifestOptions(&tmpManifest, 0, hwfit.RecommendOptions{NoMMProj: *noMMProj})
			opt := matchQuantOption(rec.Options, *quant)
			if opt == nil {
				return fmt.Errorf("--quant %q not found in %s", *quant, *repoID)
			}
			sel := filesForQuantOption(&tmpManifest, opt, 0, *noMMProj)
			if !selectionCoversAllManifestFiles(tmpManifest.Files, sel) {
				for _, p := range sel {
					exactFileSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")] = true
				}
				isFiltered = true
			}
		} else if isFiltered && !*noMMProj {
			var matched []string
			for _, f := range hfFileEntries {
				if matchesRequestedFile(f.Path) {
					matched = append(matched, f.Path)
				}
			}
			if _, added := expandPullVLMCompanions(&tmpManifest, matched, *vramGB, *noMMProj); len(added) > 0 {
				for _, mp := range added {
					autoMMProjSet[strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(mp)), "/")] = true
				}
				fmt.Printf("[openface] VLM detected: auto-including vision projector %s (pass --no-mmproj to skip)\n", strings.Join(added, ", "))
			}
		}
	}

	if isFiltered {
		var kept []pullFile
		var sample []string
		for _, pf := range files {
			if matchesRequestedFile(pf.path) {
				kept = append(kept, pf)
			} else if len(sample) < 6 {
				sample = append(sample, pf.path)
			}
		}
		if len(kept) == 0 {
			if len(exactFileSet) > 0 {
				return fmt.Errorf("requested --file path not found in %s (sample files: %s)", *repoID, strings.Join(sample, ", "))
			}
			return fmt.Errorf("no files in %s matched --include %v (sample files: %s)", *repoID, expandedGlobs, strings.Join(sample, ", "))
		}
		files = kept
	}

	destLabel := downloadDir
	var existingBlobsDir string
	if *hfCache {
		folder, _ := hfclient.RepoCacheFolder(*repoType, *repoID)
		existingBlobsDir = filepath.Join(hubCacheDir, folder, "blobs")
		destLabel = filepath.Join(hubCacheDir, folder)
	}

	fmt.Printf("[openface] fast-pulling %d files (%dx parallel range streams) -> %s\n", len(files), *concurrency, destLabel)
	totalStart := time.Now()
	cacheSpecs, totalBytes, err := pullFilesHTTP(ctx, files, pullFilesHTTPOptions{
		DownloadDir:      downloadDir,
		HFCache:          *hfCache,
		ExistingBlobsDir: existingBlobsDir,
		Concurrency:      *concurrency,
		DisableResume:    *noResume,
		AuthToken:        *token,
		AllowLocal:       allowLocal,
		AllowedLocalHost: allowedLocalHost,
		ProxyURL:         netCfg.Proxies.WebSeed,
		HFMirrors:        netCfg.HFMirrors,
		Out:              os.Stdout,
	})
	if err != nil {
		return err
	}
	elapsed := time.Since(totalStart)
	avgMBs := float64(totalBytes) / 1e6 / maxFloat(elapsed.Seconds(), 0.01)
	finalDir := downloadDir
	if *hfCache {
		written, werr := hfclient.WriteToHFCache(hfclient.WriteCacheOptions{
			HubDir:              hubCacheDir,
			RepoType:            *repoType,
			RepoID:              *repoID,
			Revision:            resolvedRev,
			Files:               cacheSpecs,
			MoveSource:          true,
			UpdateRef:           true,
			PreserveExistingRef: *noClobberRef,
		})
		if werr != nil {
			return fmt.Errorf("commit to HF cache: %w", werr)
		}
		finalDir = written.SnapshotPath
		fmt.Printf("[OK] verified & pulled %.1f MB in %s (avg %.1f MB/s) -> HF cache: %s\n",
			float64(totalBytes)/1e6, elapsed.Round(time.Millisecond), avgMBs, written.SnapshotPath)
		if isValidHex40(written.Revision) {
			fmt.Printf("[openface] hf-cache-revision: %s\n", written.Revision)
		}
		printHFCacheUsageHint(*repoType, *repoID)
	} else {
		fmt.Printf("[OK] verified & pulled %.1f MB in %s (avg %.1f MB/s) -> %s\n",
			float64(totalBytes)/1e6, elapsed.Round(time.Millisecond), avgMBs, downloadDir)
	}
	var pulledRel []string
	if isFiltered {
		for _, pf := range files {
			pulledRel = append(pulledRel, pf.path)
		}
	}
	if *ollamaImport {
		if oerr := importPulledGGUFToOllama(ctx, finalDir, *repoID, *ollamaName, pulledRel); oerr != nil {
			return oerr
		}
	}
	if err := runPostPullTargetExports(finalDir, *repoID, pulledRel, *lmstudioExport, *lmstudioDir, *comfyuiExport, *comfyuiDir); err != nil {
		return err
	}
	if !isFiltered {
		maybeRegisterPulledArchiveWithNetwork(ctx, apiBase, entry, finalDir, *forceSeed, *noSeed, netCfg)
	} else {
		handleFilteredPullSeedWithNetwork(ctx, defaultSeedHome(), apiBase, entry, finalDir, pulledRel, *forceSeed, *noSeed, netCfg, os.Stderr)
	}
	return nil
}

func runPostPullTargetExports(sourceDir, repoID string, pulledRel []string, lmstudioExport bool, lmstudioDir string, comfyuiExport bool, comfyuiDir string) error {
	if lmstudioExport {
		res, err := exportPulledToLMStudio(sourceDir, repoID, lmstudioDir, pulledRel)
		if err != nil {
			return err
		}
		fmt.Printf("[OK] LM Studio export: staged %d verified file(s) -> %s\n", len(res.Files), res.TargetDir)
	}
	if comfyuiExport {
		res, err := exportPulledToComfyUI(sourceDir, repoID, comfyuiDir, pulledRel)
		if err != nil {
			return err
		}
		fmt.Printf("[OK] ComfyUI export: staged %d verified file(s) -> %s\n", len(res.Files), res.TargetDir)
		for _, f := range res.Files {
			fmt.Printf("     - %s -> %s (%s)\n", f.RelPath, f.DestPath, f.Mode)
		}
	}
	return nil
}

func commitPulledToHFCache(hubDir, repoType, repoID, revision, downloadBase string, manifestFiles []manifest.FileEntry, matchFn func(string) bool, isFiltered, preserveExistingRef bool) (*hfclient.WrittenSnapshot, error) {
	var specs []hfclient.CacheFileSpec
	if len(manifestFiles) > 0 {
		for _, f := range manifestFiles {
			fp, err := safeJoinUnder(downloadBase, f.Path)
			if err != nil {
				return nil, fmt.Errorf("unsafe manifest file path %q: %w", f.Path, err)
			}
			specs = append(specs, hfclient.CacheFileSpec{
				RelPath:             f.Path,
				LocalPath:           fp,
				ExpectedSHA256:      f.SHA256,
				ExpectedSize:        f.SizeBytes,
				TrustVerifiedSHA256: f.SHA256 != "",
			})
		}
	} else {
		err := filepath.WalkDir(downloadBase, func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() {
				return walkErr
			}
			rel, err := filepath.Rel(downloadBase, path)
			if err != nil {
				return err
			}
			norm := filepath.ToSlash(rel)
			if norm == ".pad" || strings.HasPrefix(norm, ".pad/") || strings.Contains(norm, "/.pad/") {
				return nil
			}
			if !d.Type().IsRegular() {
				return nil
			}
			if isFiltered && matchFn != nil && !matchFn(norm) {
				return nil
			}
			specs = append(specs, hfclient.CacheFileSpec{
				RelPath:   norm,
				LocalPath: path,
			})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return hfclient.WriteToHFCache(hfclient.WriteCacheOptions{
		HubDir:              hubDir,
		RepoType:            repoType,
		RepoID:              repoID,
		Revision:            revision,
		Files:               specs,
		MoveSource:          true,
		UpdateRef:           true,
		PreserveExistingRef: preserveExistingRef,
	})
}

func printHFCacheUsageHint(repoType, repoID string) {
	if repoType == "dataset" {
		fmt.Printf("  Offline Python: load_dataset(%q, download_mode='reuse_cache_if_exists')\n", repoID)
		return
	}
	fmt.Printf("  Offline Python: AutoModel.from_pretrained(%q, local_files_only=True)\n", repoID)
}

func cmdWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	apiURL := fs.String("api", "https://openface.co", "OpenFace catalog API URL")
	webseedGW := fs.String("webseed-gateway", "https://openface.co", "Public BEP-19 WebSeed redirector gateway URL embedded in generated torrents")
	workerID := fs.String("worker-id", "openface-worker", "Worker identifier")
	witnessID := fs.String("witness-id", os.Getenv("OPENFACE_WITNESS_ID"), "Witness identifier used when signing manifests")
	signKeyPath := fs.String("sign-key", os.Getenv("OPENFACE_SIGN_KEY"), "Optional Ed25519 private key file (hex) for manifest attestation")
	publishToken := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer token for worker claim/publish auth")
	hfToken := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token")
	maxRepoSizeStr := fs.String("max-repo-size", "250GB", "Maximum total repo size accepted from the public archive queue (e.g. 250GB)")
	packingVersion := fs.String("packing-version", torrentpack.DefaultPackProfile, "Canonical packing standard version (1.1 default; 1.2 opt-in Packing Standard v1.2; 1.0 legacy)")
	hashingThreads := fs.Int("hashing-threads", defaultHashConcurrency(), "Concurrent multi-file streaming/hashing workers (1-16; defaults to min(4, CPU))")
	checkpointDir := fs.String("checkpoint-dir", "", "Optional directory for resumable per-file hash checkpoints across disconnects")
	pollSec := fs.Int("poll-seconds", 15, "Queue poll interval in seconds")
	once := fs.Bool("once", false, "Process at most one job and exit")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	packProfile, err := torrentpack.NormalizePackProfile(*packingVersion)
	if err != nil {
		return fmt.Errorf("invalid --packing-version: %w", err)
	}

	var maxRepoBytes int64
	if strings.TrimSpace(*maxRepoSizeStr) != "" {
		sz, err := seeder.ParseByteSize(*maxRepoSizeStr)
		if err != nil {
			return fmt.Errorf("invalid --max-repo-size: %w", err)
		}
		maxRepoBytes = sz
	}

	var priv ed25519.PrivateKey
	if *signKeyPath != "" {
		var err error
		priv, err = loadPrivateKeyHex(*signKeyPath)
		if err != nil {
			return err
		}
	}

	w := worker.New(worker.Config{
		CatalogAPI:     *apiURL,
		WebSeedGateway: *webseedGW,
		WorkerID:       *workerID,
		PublishToken:   *publishToken,
		WitnessID:      *witnessID,
		SignKey:        priv,
		HFToken:        *hfToken,
		MaxRepoBytes:   maxRepoBytes,
		PollInterval:   time.Duration(*pollSec) * time.Second,
		PackingVersion: packProfile,
		HashingThreads: *hashingThreads,
		CheckpointDir:  *checkpointDir,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *once {
		processed, err := w.RunOnce(ctx)
		if err != nil {
			return err
		}
		if !processed {
			fmt.Println("[openface-worker] queue empty")
		}
		return nil
	}
	return w.Run(ctx)
}

var (
	mirrorSyncMaxSnapBytes int64 = 512 << 20 // 512 MiB
	mirrorSyncHTTPClient   *http.Client
)

func cmdMirrorSync(args []string) error {
	fs := flag.NewFlagSet("mirror-sync", flag.ExitOnError)
	var upstream string
	fs.StringVar(&upstream, "upstream", "https://openface.co", "Upstream OpenFace API URL to clone")
	fs.StringVar(&upstream, "api", "https://openface.co", "Alias for --upstream")
	dataDir := fs.String("data-dir", "./mirror-data", "Local mirror catalog directory")
	withTorrents := fs.Bool("with-torrents", true, "Also mirror raw .torrent blobs for indexed repositories")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex) overriding built-in OpenFace witness pins")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow importing verified snapshot entries without trusted Ed25519 witness signatures (unsafe)")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}

	base := strings.TrimRight(strings.TrimSpace(upstream), "/")
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return fmt.Errorf("--upstream must use http:// or https:// (got %q)", upstream)
	}
	var trustedKeys map[string]bool
	var enforceWitness bool
	if strings.TrimSpace(*trustedWitnesses) != "" {
		var err error
		trustedKeys, err = manifest.ParseTrustedWitnessKeysStrict(*trustedWitnesses)
		if err != nil {
			return fmt.Errorf("invalid --trusted-witnesses: %w", err)
		}
		enforceWitness = !*allowUnverified
	} else if !*allowUnverified {
		trustedKeys, enforceWitness = manifest.ResolveTrustedWitnessKeys(base, "")
	}
	store, err := catalog.NewStore(*dataDir)
	if err != nil {
		return err
	}

	httpClient := mirrorSyncHTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	candidates := mirror.BuildCandidateList(base, nil)
	fmt.Printf("[openface] fetching catalog snapshot from %s/api/v1/snapshot/catalog.jsonl...\n", base)
	resp, winner, err := mirror.GetWithFailover(context.Background(), httpClient, candidates, "/api/v1/snapshot/catalog.jsonl")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("snapshot HTTP %d", resp.StatusCode)
	}
	if winner != "" && winner != base {
		fmt.Printf("[openface] failover: synced catalog snapshot from %s\n", winner)
		base = winner
	}
	maxSnapBytes := mirrorSyncMaxSnapBytes
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapBytes+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > maxSnapBytes {
		return fmt.Errorf("catalog snapshot from %s exceeds maximum allowed size (%d bytes); refusing truncated import", base, maxSnapBytes)
	}
	n, err := store.ImportSnapshotJSONLVerified(raw, trustedKeys, enforceWitness, true)
	if err != nil {
		return err
	}
	fmt.Printf("[OK] imported %d catalog entries into %s\n", n, *dataDir)

	if *withTorrents {
		missing := store.MissingTorrentInfoHashes()
		downloaded := 0
		for _, ih := range missing {
			tURL := fmt.Sprintf("%s/api/v1/torrents/%s.torrent", base, ih)
			r, err := httpClient.Get(tURL)
			if err != nil || r.StatusCode != http.StatusOK {
				if r != nil {
					r.Body.Close()
				}
				continue
			}
			tb, readErr := io.ReadAll(io.LimitReader(r.Body, 32<<20))
			r.Body.Close()
			if readErr != nil || len(tb) == 0 {
				continue
			}
			if err := store.SaveTorrentBlob(ih, tb); err != nil {
				fmt.Printf("  warning: skipped invalid torrent %s: %v\n", ih[:12], err)
				continue
			}
			downloaded++
		}
		fmt.Printf("[OK] mirrored %d new verified .torrent blobs\n", downloaded)
	}
	fmt.Printf("Run your independent mirror now:\n  openface-api --data-dir %s --upstream-mirror %s --addr :8080\n", *dataDir, base)
	return nil
}

func cmdPack(args []string) error {
	fs := flag.NewFlagSet("pack", flag.ExitOnError)
	dir := fs.String("dir", ".", "Path to model or dataset directory to pack")
	repoID := fs.String("repo", "", "Repository ID (e.g. Qwen/Qwen3-0.6B-FP8)")
	repoType := fs.String("type", "model", "Repository type: model or dataset")
	var rev string
	fs.StringVar(&rev, "rev", "local", "Git commit revision hash")
	fs.StringVar(&rev, "revision", "local", "Alias for --rev")
	lic := fs.String("license", "unknown", "License SPDX identifier (e.g. Apache-2.0, MIT)")
	tier := fs.Int("tier", 1, "Archival tier (0=Noah's Ark Core, 1=High-Value, 2=On-Demand)")
	webseed := fs.String("webseed", "", "Optional BEP-19 HTTP WebSeed base URL")
	outDir := fs.String("out", ".", "Output directory for .torrent and manifest JSON")
	signKey := fs.String("sign-key", os.Getenv("OPENFACE_SIGN_KEY"), "Optional Ed25519 private key file (hex) to attest the manifest")
	witnessID := fs.String("witness-id", envOrDefault("OPENFACE_WITNESS_ID", "local-witness"), "Witness identifier used with --sign-key")
	publishURL := fs.String("publish", "", "Optional OpenFace API URL to publish manifest + .torrent")
	publishToken := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer publish token")
	packingVersion := fs.String("packing-version", torrentpack.DefaultPackProfile, "Canonical packing standard version (1.1 default; 1.2 opt-in Packing Standard v1.2; 1.0 legacy)")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	packProfile, err := torrentpack.NormalizePackProfile(*packingVersion)
	if err != nil {
		return fmt.Errorf("invalid --packing-version: %w", err)
	}
	validType, typeErr := validateRepoType(*repoType)
	if typeErr != nil {
		return typeErr
	}
	*repoType = validType

	if *repoID == "" {
		*repoID = "local/" + filepath.Base(filepath.Clean(*dir))
	}
	var webSeeds []string
	if *webseed != "" {
		webSeeds = append(webSeeds, *webseed)
	}

	canonName := torrentpack.CanonicalRepoName(*repoID, rev)
	fmt.Printf("[openface] packing %s (%s) -> canonical name %s (profile=%s)\n", *dir, *repoID, canonName, packProfile)

	packRes, err := torrentpack.PackDirectory(*dir, torrentpack.PackOptions{
		Name:        canonName,
		Profile:     packProfile,
		WebSeeds:    webSeeds,
		Comment:     fmt.Sprintf("OpenFace canonical archive of %s@%s", *repoID, rev),
		Concurrency: defaultHashConcurrency(),
	})
	if err != nil {
		return err
	}

	files := make([]manifest.FileEntry, 0, len(packRes.Files))
	for _, f := range packRes.Files {
		files = append(files, manifest.FileEntry{
			Path:       f.Path,
			SizeBytes:  f.SizeBytes,
			SHA256:     f.SHA256Hex,
			PiecesRoot: f.PiecesRootHex,
			Format:     manifest.DetectFormat(f.Path),
		})
	}

	manifestPackingVer := ""
	if packProfile != torrentpack.PackProfileV1 {
		manifestPackingVer = packProfile
	}

	m := &manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		PackingVersion: manifestPackingVer,
		RepoID:         *repoID,
		RepoType:       *repoType,
		Revision:       rev,
		License:        *lic,
		Tier:           *tier,
		TotalSizeBytes: packRes.TotalBytes,
		PieceLength:    packRes.PieceLength,
		InfoHashV1:     packRes.InfoHashV1,
		InfoHashV2:     packRes.InfoHashV2,
		MagnetURI:      packRes.MagnetURI,
		WebSeeds:       webSeeds,
		Trackers:       torrentpack.DefaultTrackers,
		Files:          files,
		Security:       manifest.AuditSecurity(files),
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}

	var priv ed25519.PrivateKey
	if *signKey != "" {
		var err error
		priv, err = loadPrivateKeyHex(*signKey)
		if err != nil {
			return err
		}
		if err := m.Sign(*witnessID, priv); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	torrentPath := filepath.Join(*outDir, canonName+".openface.torrent")
	manifestPath := filepath.Join(*outDir, canonName+".manifest.v1.json")

	if err := os.WriteFile(torrentPath, packRes.TorrentBytes, 0o644); err != nil {
		return err
	}
	manifestBytes, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(manifestPath, manifestBytes, 0o644); err != nil {
		return err
	}

	fmt.Printf("  infohash_v2 : %s\n", packRes.InfoHashV2)
	fmt.Printf("  infohash_v1 : %s\n", packRes.InfoHashV1)
	fmt.Printf("  total_bytes : %d (%d files, piece=%d)\n", packRes.TotalBytes, len(packRes.Files), packRes.PieceLength)
	fmt.Printf("  security    : %s\n", m.Security.Status)
	fmt.Printf("  torrent     : %s\n", torrentPath)
	fmt.Printf("  manifest    : %s\n", manifestPath)
	fmt.Printf("  magnet      : %s\n", packRes.MagnetURI)

	if *publishURL != "" {
		if err := publishToCatalogWithDHT(*publishURL, *publishToken, m, packRes.TorrentBytes, priv); err != nil {
			return fmt.Errorf("publish failed: %w", err)
		}
		fmt.Printf("  published   : %s\n", *publishURL)
	}
	return nil
}

func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	torrentFile := fs.String("torrent", "", "Path to .torrent file")
	manifestFile := fs.String("manifest", "", "Optional path to OpenFace manifest JSON")
	dataDir := fs.String("dir", "", "Optional local directory to verify file SHA-256 digests against manifest")
	var apiURL string
	fs.StringVar(&apiURL, "api", "https://openface.co", "OpenFace catalog API URL for zero-config verification")
	fs.StringVar(&apiURL, "catalog", "https://openface.co", "Alias for --api")
	refresh := fs.Bool("refresh", false, "Force refresh local catalog snapshot cache before zero-config verification")
	offline := fs.Bool("offline", false, "Use only the locally cached catalog snapshot without network calls")
	asJSON := fs.Bool("json", false, "Output zero-config verification report as JSON")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex) required to verify manifest")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow verifying an unsigned or untrusted manifest (unsafe)")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}

	var trustedKeys map[string]bool
	if strings.TrimSpace(*trustedWitnesses) != "" {
		var err error
		trustedKeys, err = manifest.ParseTrustedWitnessKeysStrict(*trustedWitnesses)
		if err != nil {
			return fmt.Errorf("invalid --trusted-witnesses: %w", err)
		}
	}

	// Zero-config mode: when --manifest and --torrent are omitted, hash a local file or directory
	// in parallel using sha256-simd and match against the Ed25519-verified OpenFace catalog snapshot!
	if *manifestFile == "" && *torrentFile == "" {
		target := strings.TrimSpace(*dataDir)
		if target == "" && fs.NArg() > 0 {
			target = strings.TrimSpace(fs.Arg(0))
		}
		if target == "" {
			return fmt.Errorf("usage: openface verify <dir-or-file> [--api ...] [--offline] [--json]  OR  openface verify --manifest <file> [--dir <dir>] [--torrent <file>]")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		_, err := verifyLocalTargetAgainstCatalog(ctx, zeroConfigVerifyOptions{
			TargetPath:          target,
			APIURL:              apiURL,
			ForceRefresh:        *refresh,
			OfflineOnly:         *offline,
			TrustedWitnessesCSV: *trustedWitnesses,
			AllowUnverified:     *allowUnverified,
			AsJSON:              *asJSON,
			Out:                 os.Stdout,
		})
		return err
	}

	// Support `openface verify --manifest <file> <dir>` positional syntax seamlessly.
	if *manifestFile != "" && *dataDir == "" && fs.NArg() > 0 {
		*dataDir = strings.TrimSpace(fs.Arg(0))
	}

	var tv1, tv2 string
	if *torrentFile != "" {
		raw, err := os.ReadFile(*torrentFile)
		if err != nil {
			return err
		}
		tv1, tv2, err = torrentpack.VerifyTorrentInfoHashes(raw)
		if err != nil {
			return fmt.Errorf("invalid .torrent file: %w", err)
		}
		fmt.Printf("[OK] torrent parsed: infohash_v2=%s infohash_v1=%s\n", tv2, tv1)
	}

	if *manifestFile != "" {
		raw, err := os.ReadFile(*manifestFile)
		if err != nil {
			return err
		}
		var m manifest.Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return err
		}
		if tv2 != "" && !strings.EqualFold(tv2, m.InfoHashV2) {
			return fmt.Errorf("MISMATCH: torrent infohash_v2=%s != manifest=%s", tv2, m.InfoHashV2)
		}
		if tv1 != "" && m.InfoHashV1 != "" && !strings.EqualFold(tv1, m.InfoHashV1) {
			return fmt.Errorf("MISMATCH: torrent infohash_v1=%s != manifest=%s", tv1, m.InfoHashV1)
		}
		if m.HasInvalidAttestation() && !*allowUnverified {
			return fmt.Errorf("SECURITY: manifest for %s contains an invalid/tampered Ed25519 witness signature (pass --allow-unverified to ignore)", m.RepoID)
		}
		witnesses := m.VerifiedWitnessCount()
		if len(trustedKeys) > 0 {
			if _, ok := m.VerifyTrustedWitness(trustedKeys); !ok && !*allowUnverified {
				return fmt.Errorf("SECURITY: manifest for %s has no valid signature from --trusted-witnesses%s", m.RepoID, formatUntrustedWitnessHint(m))
			}
		} else if witnesses == 0 && !*allowUnverified {
			return fmt.Errorf("SECURITY: manifest for %s has 0 verified Ed25519 witness signatures (pass --allow-unverified to verify an unsigned local manifest)", m.RepoID)
		}
		fmt.Printf("[OK] manifest repo=%s@%s security=%s verified_witnesses=%d/%d\n",
			m.RepoID, m.Revision, m.Security.Status, witnesses, len(m.Attestations))

		if *dataDir != "" {
			if err := verifyFilesSHA256Parallel(context.Background(), *dataDir, m.Files, verifyFilesSHA256Options{
				RequireRegularLstat: true,
				ReadErrPrefix:       "missing or unreadable",
				MismatchFmt:         "CORRUPT FILE %s: got=%s want=%s",
			}); err != nil {
				return err
			}
			fmt.Printf("[OK] verified SHA-256 checksums for all %d files in %s\n", len(m.Files), *dataDir)
		}
	}
	return nil
}

type zeroConfigVerifyOptions struct {
	TargetPath          string
	APIURL              string
	CacheDir            string
	ForceRefresh        bool
	OfflineOnly         bool
	TrustedWitnessesCSV string
	AllowUnverified     bool
	AsJSON              bool
	HTTPClient          *http.Client
	Out                 io.Writer
}

type zeroConfigHashedFile struct {
	RelPath   string
	FullPath  string
	SizeBytes int64
	SHA256    string
}

type zeroConfigVerifyMatch struct {
	RepoID            string   `json:"repo_id"`
	RepoType          string   `json:"repo_type"`
	Subset            string   `json:"subset,omitempty"`
	Revision          string   `json:"revision"`
	InfoHashV2        string   `json:"infohash_v2"`
	OfficialOrg       bool     `json:"official_org"`
	VerifiedWitnesses int      `json:"verified_witnesses"`
	Witnesses         []string `json:"witnesses,omitempty"`
	MatchedFiles      int      `json:"matched_files"`
	TotalManifest     int      `json:"total_manifest_files"`
	MatchedBytes      int64    `json:"matched_bytes"`
	TotalBytes        int64    `json:"total_manifest_bytes"`
	HasPickle         bool     `json:"has_pickle_files,omitempty"`
	HasPython         bool     `json:"has_python_code,omitempty"`
	SecurityStatus    string   `json:"security_status"`
	UpstreamAhead     bool     `json:"upstream_ahead,omitempty"`
	UpstreamCommitSHA string   `json:"upstream_commit_sha,omitempty"`
	Files             []string `json:"files,omitempty"`
}

type zeroConfigVerifyReport struct {
	TargetPath      string                  `json:"target_path"`
	HashedFiles     int                     `json:"hashed_files"`
	HashedBytes     int64                   `json:"hashed_bytes"`
	VerifiedCatalog int                     `json:"verified_catalog"`
	FromCache       bool                    `json:"from_cache"`
	Matches         []zeroConfigVerifyMatch `json:"matches"`
	UnmatchedFiles  []string                `json:"unmatched_files,omitempty"`
	SkippedMetadata []string                `json:"skipped_metadata,omitempty"`
	CrossSeedTip    string                  `json:"cross_seed_tip,omitempty"`
}

func isPathStrictlyWithinDir(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || filepath.IsAbs(rel) {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// verifyHFCacheSiblingBlobsDir returns the canonical <repoRoot>/blobs directory when realRoot
// is a Hugging Face Hub cache snapshot directory (<repoRoot>/snapshots/<rev>).
func verifyHFCacheSiblingBlobsDir(realRoot string) (string, bool) {
	snapshotsDir := filepath.Dir(realRoot)
	if filepath.Base(snapshotsDir) != "snapshots" {
		return "", false
	}
	repoRoot := filepath.Dir(snapshotsDir)
	if repoRoot == "" || repoRoot == snapshotsDir {
		return "", false
	}
	blobsDir := filepath.Join(repoRoot, "blobs")
	lfi, err := os.Lstat(blobsDir)
	if err != nil {
		return "", false
	}
	// Never permit a symlinked blobs directory escaping repoRoot.
	if lfi.Mode()&os.ModeSymlink != 0 {
		realBlobs, err := filepath.EvalSymlinks(blobsDir)
		if err != nil || !isPathStrictlyWithinDir(repoRoot, filepath.Clean(realBlobs)) {
			return "", false
		}
		blobsDir = filepath.Clean(realBlobs)
	}
	fi, err := os.Stat(blobsDir)
	if err != nil || !fi.IsDir() {
		return "", false
	}
	return filepath.Clean(blobsDir), true
}

func isBenignVerifyMetadataFile(norm string) bool {
	sec := manifest.AuditSecurity([]manifest.FileEntry{{Path: norm}})
	if sec.HasPickleFiles || sec.HasPythonCode {
		return false
	}
	lowerBase := strings.ToLower(path.Base(norm))
	trimmedBase := strings.TrimRightFunc(strings.TrimSpace(lowerBase), func(r rune) bool {
		return r == '.' || unicode.IsSpace(r)
	})
	for _, weightExt := range []string{".safetensors", ".gguf", ".npz", ".onnx"} {
		if strings.HasSuffix(lowerBase, weightExt) || strings.HasSuffix(trimmedBase, weightExt) {
			return false
		}
	}
	switch lowerBase {
	case ".ds_store", "thumbs.db", "desktop.ini":
		return true
	}
	if strings.Contains(norm, "/") {
		return false
	}
	if lowerBase == ".openface-verified" ||
		strings.HasSuffix(lowerBase, ".manifest.json") ||
		strings.HasSuffix(lowerBase, ".manifest.v1.json") ||
		strings.HasSuffix(lowerBase, ".openface.torrent") {
		return true
	}
	if lowerBase == "modelfile.openface" {
		return true
	}
	if strings.HasPrefix(lowerBase, "modelfile.openface.") {
		suffix := strings.TrimPrefix(lowerBase, "modelfile.openface.")
		if len(suffix) == 0 {
			return false
		}
		for i := 0; i < len(suffix); i++ {
			if suffix[i] < '0' || suffix[i] > '9' {
				return false
			}
		}
		return true
	}
	return false
}

func parseVerifyPositiveCanonicalInt(s string, maxVal int64) (int64, bool) {
	if len(s) == 0 || len(s) > 10 || s[0] == '0' {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > maxVal {
		return 0, false
	}
	return n, true
}

// isCanonicalVerifyPadFile reports whether norm is a top-level .pad/<name> path whose
// filename strictly matches BEP-47 (<len>) or Packing Standard v1.1 (<n>-<len>) syntax
// AND whose regular file size exactly equals the declared pad length.
func isCanonicalVerifyPadFile(norm string, sizeBytes int64) bool {
	if sizeBytes <= 0 || !strings.HasPrefix(norm, ".pad/") {
		return false
	}
	name := strings.TrimPrefix(norm, ".pad/")
	if name == "" || len(name) > 21 || strings.Contains(name, "/") {
		return false
	}
	maxPadLen := torrentpack.MaxPieceLength - 1
	var expectedLen int64
	if idxStr, lenStr, hasDash := strings.Cut(name, "-"); hasDash {
		if _, ok := parseVerifyPositiveCanonicalInt(idxStr, 1_000_000); !ok {
			return false
		}
		var ok bool
		expectedLen, ok = parseVerifyPositiveCanonicalInt(lenStr, maxPadLen)
		if !ok {
			return false
		}
	} else {
		var ok bool
		expectedLen, ok = parseVerifyPositiveCanonicalInt(name, maxPadLen)
		if !ok {
			return false
		}
	}
	return sizeBytes == expectedLen
}

const verifyZeroChunkSize = 256 << 10

var verifyZeroChunkRef [verifyZeroChunkSize]byte

// isAllZeroStream reads r in 256 KiB chunks and returns true iff r yields exactly expectedSize
// bytes, every byte equals 0x00, and EOF follows immediately. Uses bytes.Equal against a static
// 256 KiB zero reference buffer so sparse zero pad files verify in milliseconds directly from
// kernel zero pages with zero FUSE/delalloc bypass risk.
func isAllZeroStream(r io.Reader, expectedSize int64) bool {
	if expectedSize <= 0 {
		return false
	}
	buf := make([]byte, verifyZeroChunkSize)
	var total int64
	for {
		n, err := r.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > expectedSize {
				return false
			}
			if !bytes.Equal(buf[:n], verifyZeroChunkRef[:n]) {
				return false
			}
		}
		if errors.Is(err, io.EOF) {
			return total == expectedSize
		}
		if err != nil {
			return false
		}
	}
}

func hashLocalTargetParallel(ctx context.Context, targetPath string) ([]zeroConfigHashedFile, []string, bool, error) {
	absTarget, err := filepath.Abs(strings.TrimSpace(targetPath))
	if err != nil {
		return nil, nil, false, fmt.Errorf("resolve %s: %w", targetPath, err)
	}
	lfi, err := os.Lstat(absTarget)
	if err != nil {
		return nil, nil, false, fmt.Errorf("stat %s: %w", targetPath, err)
	}
	if lfi.Mode()&os.ModeSymlink != 0 {
		return nil, nil, false, fmt.Errorf("SECURITY: refusing symlink target %s (pass the real file or directory path)", targetPath)
	}
	fi, err := os.Stat(absTarget)
	if err != nil {
		return nil, nil, false, fmt.Errorf("stat %s: %w", targetPath, err)
	}
	var jobs []zeroConfigHashedFile
	var skippedMetadata []string
	isDir := false
	if fi.Mode().IsRegular() {
		jobs = append(jobs, zeroConfigHashedFile{
			RelPath:   filepath.Base(absTarget),
			FullPath:  absTarget,
			SizeBytes: fi.Size(),
		})
	} else if fi.IsDir() {
		isDir = true
		realRoot, err := filepath.EvalSymlinks(absTarget)
		if err != nil {
			return nil, nil, true, fmt.Errorf("resolve directory %s: %w", targetPath, err)
		}
		realRoot = filepath.Clean(realRoot)
		hfBlobsDir, hasHFBlobs := verifyHFCacheSiblingBlobsDir(realRoot)

		err = filepath.WalkDir(realRoot, func(p string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if p == realRoot {
				return nil
			}
			if d.IsDir() {
				if d.Name() == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			rel, rErr := filepath.Rel(realRoot, p)
			if rErr != nil {
				return rErr
			}
			norm := filepath.ToSlash(rel)

			entryLFI, lErr := os.Lstat(p)
			if lErr != nil {
				return lErr
			}
			fullToHash := p
			var sizeBytes int64
			if entryLFI.Mode()&os.ModeSymlink != 0 {
				resolved, rErr := filepath.EvalSymlinks(p)
				if rErr != nil {
					return fmt.Errorf("SECURITY: refusing unresolvable symlink %q in %s: %w", norm, targetPath, rErr)
				}
				resolved = filepath.Clean(resolved)
				inRoot := isPathStrictlyWithinDir(realRoot, resolved)
				inBlobs := !inRoot && hasHFBlobs && isPathStrictlyWithinDir(hfBlobsDir, resolved)
				if !inRoot && !inBlobs {
					return fmt.Errorf("SECURITY: refusing symlink %q escaping %s", norm, targetPath)
				}
				info, sErr := os.Stat(resolved)
				if sErr != nil {
					return sErr
				}
				if !info.Mode().IsRegular() {
					return fmt.Errorf("SECURITY: refusing symlink %q to non-regular entry in %s", norm, targetPath)
				}
				fullToHash = resolved
				sizeBytes = info.Size()
			} else if entryLFI.Mode().IsRegular() {
				if isCanonicalVerifyPadFile(norm, entryLFI.Size()) && isAllZeroRegularFile(p, entryLFI) {
					return nil
				}
				if isBenignVerifyMetadataFile(norm) {
					skippedMetadata = append(skippedMetadata, norm)
					return nil
				}
				sizeBytes = entryLFI.Size()
			} else {
				return fmt.Errorf("SECURITY: refusing non-regular file %q in %s", norm, targetPath)
			}

			jobs = append(jobs, zeroConfigHashedFile{
				RelPath:   norm,
				FullPath:  fullToHash,
				SizeBytes: sizeBytes,
			})
			return nil
		})
		if err != nil {
			return nil, nil, true, fmt.Errorf("scan %s: %w", targetPath, err)
		}
		sort.Slice(jobs, func(i, j int) bool { return jobs[i].RelPath < jobs[j].RelPath })
		sort.Strings(skippedMetadata)
	} else {
		return nil, nil, false, fmt.Errorf("%s is neither a regular file nor a directory", targetPath)
	}
	if len(jobs) == 0 {
		return nil, skippedMetadata, isDir, fmt.Errorf("no regular files found at %s", targetPath)
	}

	workers := defaultHashConcurrency()
	if len(jobs) < workers {
		workers = len(jobs)
	}
	errs := make([]error, len(jobs))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			bp := sha256BufPool.Get().(*[]byte)
			defer sha256BufPool.Put(bp)
			buf := *bp
			for {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(jobs) {
					return
				}
				h, hErr := sha256FileAbortable(ctx, jobs[idx].FullPath, buf, nil)
				if hErr != nil {
					errs[idx] = fmt.Errorf("hash %s: %w", jobs[idx].RelPath, hErr)
					continue
				}
				jobs[idx].SHA256 = strings.ToLower(h)
			}
		}()
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return nil, skippedMetadata, isDir, e
		}
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, skippedMetadata, isDir, ctx.Err()
	}
	return jobs, skippedMetadata, isDir, nil
}

func verifiedWitnessLabelsForVerify(m manifest.Manifest, parsedTrusted map[[32]byte]string, enforceTrusted bool) []string {
	if len(m.Attestations) == 0 {
		return nil
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return nil
	}
	limit := len(m.Attestations)
	if limit > manifest.MaxAttestations {
		limit = manifest.MaxAttestations
	}
	seenPK := make(map[[32]byte]bool, limit)
	var labels []string
	for _, att := range m.Attestations[:limit] {
		pk, valid := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !valid || seenPK[pk] {
			continue
		}
		if enforceTrusted && len(parsedTrusted) > 0 {
			if _, ok := parsedTrusted[pk]; !ok {
				continue
			}
		}
		if !manifest.VerifyAttestationWithDigest(att, digest) {
			continue
		}
		seenPK[pk] = true
		labels = append(labels, manifest.DisplayWitnessLabel(att))
	}
	return labels
}

func isVerifyWeightOrDataFile(relPath string) bool {
	ext := strings.ToLower(path.Ext(strings.TrimSpace(relPath)))
	switch ext {
	case ".safetensors", ".gguf", ".bin", ".pt", ".pth", ".ckpt", ".onnx",
		".parquet", ".arrow", ".ipc", ".feather", ".h5", ".hdf5", ".npz", ".npy",
		".msgpack", ".mlmodel", ".mlpackage", ".tar", ".tgz", ".gz", ".zst", ".zip",
		".jsonl", ".tsv", ".csv", ".wav", ".mp3", ".flac", ".ogg", ".mp4", ".webm":
		return true
	default:
		return false
	}
}

func verifyLocalTargetAgainstCatalog(ctx context.Context, opts zeroConfigVerifyOptions) (*zeroConfigVerifyReport, error) {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	hashed, skippedMetadata, isDir, err := hashLocalTargetParallel(ctx, opts.TargetPath)
	if err != nil {
		return nil, err
	}
	var totalHashedBytes int64
	for _, hf := range hashed {
		totalHashedBytes += hf.SizeBytes
	}

	entries, info, err := snapshotcache.Load(ctx, snapshotcache.Options{
		APIURL:              opts.APIURL,
		CacheDir:            opts.CacheDir,
		ForceRefresh:        opts.ForceRefresh,
		OfflineOnly:         opts.OfflineOnly,
		TrustedWitnessesCSV: opts.TrustedWitnessesCSV,
		AllowUnverified:     opts.AllowUnverified,
		Client:              opts.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	trustedKeys, enforceWitness := manifest.ResolveTrustedWitnessKeys(opts.APIURL, opts.TrustedWitnessesCSV)
	if opts.AllowUnverified {
		enforceWitness = false
	}
	parsedTrusted := manifest.PreparseTrustedKeys(trustedKeys)
	idx := snapshotcache.BuildFileIndex(entries)

	type aggMatch struct {
		entry        *catalog.Entry
		matchedSeen  map[string]bool // deduplicated strictly by manifest slot ref.File.Path
		coveredLocal map[string]bool // local hf.RelPath files covered by this manifest
		matchedList  []string
		matchedB     int64
	}
	byKey := make(map[string]*aggMatch)
	var unmatched []string

	const emptyFileSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	normalizeSlot := func(p string) string {
		slotKey := path.Clean(strings.TrimPrefix(strings.ReplaceAll(strings.TrimSpace(p), "\\", "/"), "/"))
		return strings.TrimPrefix(slotKey, "./")
	}
	ensureAgg := func(e *catalog.Entry) *aggMatch {
		key := strings.ToLower(strings.TrimSpace(e.Manifest.InfoHashV2))
		if key == "" {
			key = strings.ToLower(e.Manifest.RepoType + ":" + e.Manifest.RepoID + ":" + e.Manifest.Subset)
		}
		agg, ok := byKey[key]
		if !ok {
			agg = &aggMatch{
				entry:        e,
				matchedSeen:  make(map[string]bool),
				coveredLocal: make(map[string]bool),
			}
			byKey[key] = agg
		}
		return agg
	}

	var emptyLocal []zeroConfigHashedFile
	for _, hf := range hashed {
		if hf.SizeBytes == 0 && hf.SHA256 == emptyFileSHA256 {
			emptyLocal = append(emptyLocal, hf)
			continue
		}
		refs := idx.BySHA256[hf.SHA256]
		if len(refs) == 0 {
			unmatched = append(unmatched, hf.RelPath)
			continue
		}
		for _, ref := range refs {
			if ref.Entry == nil {
				continue
			}
			slotKey := normalizeSlot(ref.File.Path)
			// In directory mode, bind each local file to its exact normalized manifest relative path
			// so swapping e.g. LICENSE over model.safetensors cannot pass verification or inflate
			// partial match counts/bytes.
			// Single-file targets keep pure SHA-256 content lookup regardless of local filename.
			if isDir && hf.RelPath != slotKey {
				continue
			}
			agg := ensureAgg(ref.Entry)
			agg.coveredLocal[hf.RelPath] = true
			// Deduplicate matched manifest slots strictly by ref.File.Path so duplicate local copies
			// (e.g. 10 copies of LICENSE) can never inflate matched file counts or bytes.
			if !agg.matchedSeen[slotKey] {
				agg.matchedSeen[slotKey] = true
				agg.matchedList = append(agg.matchedList, ref.File.Path)
				agg.matchedB += hf.SizeBytes
			}
		}
	}

	// Match 0-byte local files (omitted from snapshotcache.FileIndex) strictly by exact normalized
	// manifest path in directory mode so verified repos with legitimate 0-byte files (e.g. __init__.py)
	// verify cleanly without falsely failing as unmatched.
	if len(emptyLocal) > 0 {
		hasNonEmptyCandidates := len(byKey) > 0
		for _, hf := range emptyLocal {
			matchedZero := false
			if isDir {
				if hasNonEmptyCandidates {
					for _, agg := range byKey {
						for _, mf := range agg.entry.Manifest.Files {
							if mf.SizeBytes != 0 {
								continue
							}
							if mf.SHA256 != "" && !strings.EqualFold(strings.TrimSpace(mf.SHA256), emptyFileSHA256) {
								continue
							}
							slotKey := normalizeSlot(mf.Path)
							if hf.RelPath != slotKey {
								continue
							}
							matchedZero = true
							agg.coveredLocal[hf.RelPath] = true
							if !agg.matchedSeen[slotKey] {
								agg.matchedSeen[slotKey] = true
								agg.matchedList = append(agg.matchedList, mf.Path)
							}
						}
					}
				} else {
					for i := range idx.Entries {
						e := &idx.Entries[i]
						if !e.HasTorrentBlob || len(e.Manifest.Files) == 0 {
							continue
						}
						for _, mf := range e.Manifest.Files {
							if mf.SizeBytes != 0 {
								continue
							}
							if mf.SHA256 != "" && !strings.EqualFold(strings.TrimSpace(mf.SHA256), emptyFileSHA256) {
								continue
							}
							slotKey := normalizeSlot(mf.Path)
							if hf.RelPath != slotKey {
								continue
							}
							matchedZero = true
							agg := ensureAgg(e)
							agg.coveredLocal[hf.RelPath] = true
							if !agg.matchedSeen[slotKey] {
								agg.matchedSeen[slotKey] = true
								agg.matchedList = append(agg.matchedList, mf.Path)
							}
						}
					}
				}
			}
			if !matchedZero {
				unmatched = append(unmatched, hf.RelPath)
			}
		}
		sort.Strings(unmatched)
	}

	type rankedMatch struct {
		match          zeroConfigVerifyMatch
		coversAllLocal bool
		hasWeightMatch bool
	}
	hasCompleteDirCover := false
	hasAnyWeightMatch := false
	ranked := make([]rankedMatch, 0, len(byKey))
	for _, agg := range byKey {
		e := agg.entry
		m := e.Manifest
		sec := manifest.EffectiveSecurity(m)
		witnesses := verifiedWitnessLabelsForVerify(m, parsedTrusted, enforceWitness)
		coversAll := isDir && len(agg.coveredLocal) == len(hashed)
		if coversAll {
			hasCompleteDirCover = true
		}
		hasWeight := false
		for _, fp := range agg.matchedList {
			if isVerifyWeightOrDataFile(fp) {
				hasWeight = true
				hasAnyWeightMatch = true
				break
			}
		}
		secStatus := "SafeTensors / Clean"
		if sec.HasPickleFiles && sec.HasPythonCode {
			secStatus = "WARNING: Pickle + Custom .py"
		} else if sec.HasPickleFiles {
			secStatus = "WARNING: Pickle weights"
		} else if sec.HasPythonCode {
			secStatus = "WARNING: Custom .py code"
		}
		upSHA := strings.TrimSpace(e.UpstreamCommitSHA)
		if upSHA == "" {
			upSHA = strings.TrimSpace(e.UpstreamLatestRev)
		}
		sort.Strings(agg.matchedList)
		ranked = append(ranked, rankedMatch{
			coversAllLocal: coversAll,
			hasWeightMatch: hasWeight,
			match: zeroConfigVerifyMatch{
				RepoID:            m.RepoID,
				RepoType:          m.RepoType,
				Subset:            m.Subset,
				Revision:          m.Revision,
				InfoHashV2:        m.InfoHashV2,
				OfficialOrg:       catalog.IsOfficialOrg(m.RepoID),
				VerifiedWitnesses: len(witnesses),
				Witnesses:         witnesses,
				MatchedFiles:      len(agg.matchedList),
				TotalManifest:     len(m.Files),
				MatchedBytes:      agg.matchedB,
				TotalBytes:        m.TotalSizeBytes,
				HasPickle:         sec.HasPickleFiles,
				HasPython:         sec.HasPythonCode,
				SecurityStatus:    secStatus,
				UpstreamAhead:     e.UpstreamAhead,
				UpstreamCommitSHA: upSHA,
				Files:             agg.matchedList,
			},
		})
	}

	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].coversAllLocal != ranked[j].coversAllLocal {
			return ranked[i].coversAllLocal
		}
		if ranked[i].hasWeightMatch != ranked[j].hasWeightMatch {
			return ranked[i].hasWeightMatch
		}
		if ranked[i].match.MatchedBytes != ranked[j].match.MatchedBytes {
			return ranked[i].match.MatchedBytes > ranked[j].match.MatchedBytes
		}
		if ranked[i].match.MatchedFiles != ranked[j].match.MatchedFiles {
			return ranked[i].match.MatchedFiles > ranked[j].match.MatchedFiles
		}
		return ranked[i].match.RepoID < ranked[j].match.RepoID
	})

	omittedSharedMatches := 0
	matches := make([]zeroConfigVerifyMatch, 0, len(ranked))
	for _, rm := range ranked {
		if isDir {
			if hasCompleteDirCover && !rm.coversAllLocal {
				omittedSharedMatches++
				continue
			}
			if !hasCompleteDirCover && hasAnyWeightMatch && !rm.hasWeightMatch {
				omittedSharedMatches++
				continue
			}
		}
		matches = append(matches, rm.match)
	}

	crossSeedPath := opts.TargetPath
	if !isDir {
		crossSeedPath = filepath.Dir(opts.TargetPath)
	}
	crossSeedTip := fmt.Sprintf("openface cross-seed %s", crossSeedPath)

	rep := &zeroConfigVerifyReport{
		TargetPath:      opts.TargetPath,
		HashedFiles:     len(hashed),
		HashedBytes:     totalHashedBytes,
		VerifiedCatalog: info.VerifiedEntries,
		FromCache:       info.FromCache,
		Matches:         matches,
		UnmatchedFiles:  unmatched,
		SkippedMetadata: skippedMetadata,
		CrossSeedTip:    crossSeedTip,
	}

	dirIncomplete := isDir && (len(unmatched) > 0 || !hasCompleteDirCover)

	if opts.AsJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
		if len(matches) == 0 {
			return rep, fmt.Errorf("verification failed: 0 of %d file(s) at %s matched the verified OpenFace catalog", len(hashed), opts.TargetPath)
		}
		if dirIncomplete {
			if len(unmatched) == 0 {
				return rep, fmt.Errorf("verification failed (partial/mismatched directory): no single verified catalog manifest covers all %d local file(s) at expected paths in %s (directory mixes files from multiple archives or has swapped/renamed paths)", len(hashed), opts.TargetPath)
			}
			return rep, fmt.Errorf("verification failed (partial/tampered directory): %d unmatched file(s) out of %d local file(s) at %s", len(unmatched), len(hashed), opts.TargetPath)
		}
		return rep, nil
	}

	cacheTag := "live"
	if info.FromCache {
		cacheTag = "cached"
		if info.StaleFallback {
			cacheTag = "offline-stale-cache"
		}
	}
	fmt.Fprintf(out, "OpenFace Zero-Config Verification (%d file(s), %s hashed via sha256-simd; %d verified catalog archives, %s)\n",
		len(hashed), formatSeedBytes(totalHashedBytes), info.VerifiedEntries, cacheTag)
	if len(skippedMetadata) > 0 {
		preview := skippedMetadata
		extra := ""
		if len(preview) > 5 {
			extra = fmt.Sprintf(" (+%d more)", len(preview)-5)
			preview = preview[:5]
		}
		fmt.Fprintf(out, "[INFO] Skipped %d benign metadata file(s): %s%s\n", len(skippedMetadata), strings.Join(preview, ", "), extra)
	}
	if len(matches) == 0 {
		fmt.Fprintf(out, "[FAIL] 0 local files matched any cryptographically verified OpenFace catalog entry.\n")
		return rep, fmt.Errorf("verification failed: 0 of %d file(s) at %s matched the verified OpenFace catalog", len(hashed), opts.TargetPath)
	}
	const maxTerminalVerifyMatches = 10
	displayMatches := matches
	cappedTerminalMatches := 0
	if len(displayMatches) > maxTerminalVerifyMatches {
		cappedTerminalMatches = len(displayMatches) - maxTerminalVerifyMatches
		displayMatches = displayMatches[:maxTerminalVerifyMatches]
	}
	for i, m := range displayMatches {
		orgBadge := "Community Org"
		if m.OfficialOrg {
			orgBadge = "Official Org"
		}
		revShort := m.Revision
		if len(revShort) > 12 {
			revShort = revShort[:12]
		}
		subsetNote := ""
		if m.Subset != "" {
			subsetNote = " [subset=" + m.Subset + "]"
		}
		tag := fmt.Sprintf("[OK %d]", i+1)
		if dirIncomplete {
			tag = fmt.Sprintf("[PARTIAL %d]", i+1)
		}
		fmt.Fprintf(out, "\n%s %s/%s%s @ %s [%s]\n", tag, m.RepoType, m.RepoID, subsetNote, revShort, orgBadge)
		witnessDesc := fmt.Sprintf("%d Ed25519 verified", m.VerifiedWitnesses)
		if len(m.Witnesses) > 0 {
			witnessDesc += " (" + strings.Join(m.Witnesses, ", ") + ")"
		}
		fmt.Fprintf(out, "    Witnesses : %s\n", witnessDesc)
		fmt.Fprintf(out, "    Matched   : %d/%d manifest file(s) (%s / %s)\n",
			m.MatchedFiles, m.TotalManifest, formatSeedBytes(m.MatchedBytes), formatSeedBytes(m.TotalBytes))
		fmt.Fprintf(out, "    Security  : %s\n", m.SecurityStatus)
		if m.UpstreamAhead {
			aheadSHA := m.UpstreamCommitSHA
			if len(aheadSHA) > 12 {
				aheadSHA = aheadSHA[:12]
			}
			if aheadSHA != "" {
				fmt.Fprintf(out, "    Upstream  : NOTICE — upstream repo has newer commit %s beyond archived revision %s\n", aheadSHA, revShort)
			} else {
				fmt.Fprintf(out, "    Upstream  : NOTICE — upstream repo has newer commits beyond archived revision %s\n", revShort)
			}
		}
	}
	if cappedTerminalMatches > 0 {
		fmt.Fprintf(out, "\n... and %d more match(es) omitted (pass --json for full list)\n", cappedTerminalMatches)
	}
	if omittedSharedMatches > 0 {
		fmt.Fprintf(out, "\n[INFO] Omitted %d partial shared-file match(es) (e.g. identical .gitattributes / tokenizer files).\n", omittedSharedMatches)
	}
	if len(unmatched) > 0 {
		preview := unmatched
		extra := ""
		if len(preview) > 5 {
			extra = fmt.Sprintf(" (+%d more)", len(preview)-5)
			preview = preview[:5]
		}
		fmt.Fprintf(out, "\n[FAIL] %d local file(s) failed verification / not matched in catalog: %s%s\n", len(unmatched), strings.Join(preview, ", "), extra)
	}
	if dirIncomplete {
		if len(unmatched) == 0 {
			fmt.Fprintf(out, "\n[FAIL] [PARTIAL] no single verified catalog manifest covers all %d local file(s) in %s.\n", len(hashed), opts.TargetPath)
			return rep, fmt.Errorf("verification failed (partial directory): no single verified catalog manifest covers all %d local file(s) in %s", len(hashed), opts.TargetPath)
		}
		return rep, fmt.Errorf("verification failed (partial/tampered directory): %d of %d local file(s) in %s did not match the verified OpenFace catalog", len(unmatched), len(hashed), opts.TargetPath)
	}
	fmt.Fprintf(out, "\nTip: seed these verified weights back to the community with 0 extra disk:\n  %s\n", crossSeedTip)
	return rep, nil
}

func cmdIndexHF(args []string) error {
	fs := flag.NewFlagSet("index-hf", flag.ExitOnError)
	repoID := fs.String("repo", "", "Hugging Face repo ID (e.g. Qwen/Qwen3-0.6B-FP8 or HuggingFaceFW/fineweb-2)")
	repoType := fs.String("type", "model", "model or dataset")
	var rev string
	fs.StringVar(&rev, "rev", "main", "Branch or exact commit SHA")
	fs.StringVar(&rev, "revision", "main", "Alias for --rev")
	tier := fs.Int("tier", 1, "Archival tier (0, 1, or 2)")
	includePrefix := fs.String("include-prefix", "", "Optional comma-separated repo path prefixes (e.g. data/eng_Latn/)")
	subset := fs.String("subset", "", "Optional logical subset label (e.g. eng_Latn)")
	maxArchiveSizeStr := fs.String("max-archive-size", "", "Optional max size per sub-archive (e.g. 250GB) to split multi-TB datasets")
	partNum := fs.Int("part", 0, "Optional 1-based partition index to index alone when using --max-archive-size (for parallel workers)")
	outDir := fs.String("out", "./indexed", "Output directory for .torrent and manifest JSON")
	publishURL := fs.String("publish", "", "Optional OpenFace API URL to publish results")
	publishToken := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer publish token")
	webseedGW := fs.String("webseed-gateway", "https://openface.co", "BEP-19 302 WebSeed redirector gateway URL")
	token := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token")
	signKey := fs.String("sign-key", os.Getenv("OPENFACE_SIGN_KEY"), "Optional Ed25519 witness key file")
	witnessID := fs.String("witness-id", envOrDefault("OPENFACE_WITNESS_ID", "openface-worker"), "Witness ID")
	packingVersion := fs.String("packing-version", torrentpack.DefaultPackProfile, "Canonical packing standard version (1.1 default; 1.2 opt-in Packing Standard v1.2; 1.0 legacy)")
	hashingThreads := fs.Int("hashing-threads", defaultHashConcurrency(), "Concurrent multi-file streaming/hashing workers (1-16; defaults to min(4, CPU))")
	checkpointDir := fs.String("checkpoint-dir", "", "Optional directory for resumable per-file hash checkpoints across disconnects")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	packProfile, err := torrentpack.NormalizePackProfile(*packingVersion)
	if err != nil {
		return fmt.Errorf("invalid --packing-version: %w", err)
	}
	validType, typeErr := validateRepoType(*repoType)
	if typeErr != nil {
		return typeErr
	}
	*repoType = validType
	if *repoID == "" && fs.NArg() > 0 {
		*repoID = fs.Arg(0)
	}
	if *repoID == "" {
		return fmt.Errorf("--repo is required (e.g. --repo Qwen/Qwen3-0.6B-FP8)")
	}

	var maxArchiveBytes int64
	if strings.TrimSpace(*maxArchiveSizeStr) != "" {
		sz, err := seeder.ParseByteSize(*maxArchiveSizeStr)
		if err != nil {
			return fmt.Errorf("invalid --max-archive-size: %w", err)
		}
		maxArchiveBytes = sz
	}

	var priv ed25519.PrivateKey
	if *signKey != "" {
		var err error
		priv, err = loadPrivateKeyHex(*signKey)
		if err != nil {
			return err
		}
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}

	var prefixes []string
	if strings.TrimSpace(*includePrefix) != "" {
		prefixes = append(prefixes, *includePrefix)
	}

	client := hfclient.NewClient(*token)
	scopeDesc := fmt.Sprintf("%s@%s", *repoType, rev)
	if len(prefixes) > 0 {
		scopeDesc += fmt.Sprintf(" prefixes=%s", *includePrefix)
	}
	if maxArchiveBytes > 0 {
		scopeDesc += fmt.Sprintf(" max-archive=%s", *maxArchiveSizeStr)
	}
	fmt.Printf("[openface] zero-disk streaming index of %s (%s)...\n", *repoID, scopeDesc)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var indexLogMu sync.Mutex
	_, err = client.StreamIndexPartitions(ctx, hfclient.IndexOptions{
		RepoType:        *repoType,
		RepoID:          *repoID,
		Revision:        rev,
		Tier:            *tier,
		IncludePrefixes: prefixes,
		Subset:          *subset,
		MaxArchiveSize:  maxArchiveBytes,
		PartNumber:      *partNum,
		WebSeedGateway:  *webseedGW,
		PackingVersion:  packProfile,
		HashingThreads:  *hashingThreads,
		CheckpointDir:   *checkpointDir,
		OnPartitionStart: func(partIdx, partTotal int, subsetName string, fileCount int, totalBytes int64) {
			if partTotal > 1 || subsetName != "" {
				indexLogMu.Lock()
				fmt.Printf("[openface] archive partition %d/%d subset=%q (%d files, %.2f GB)\n",
					partIdx, partTotal, subsetName, fileCount, float64(totalBytes)/1e9)
				indexLogMu.Unlock()
			}
		},
		OnFileStart: func(path string, size int64, index, total int) {
			indexLogMu.Lock()
			fmt.Printf("  [%d/%d] streaming %s (%.2f MB)...\n", index, total, path, float64(size)/1e6)
			indexLogMu.Unlock()
		},
		OnFileProgress: func(path string, done, total int64, bps float64) {
			indexLogMu.Lock()
			defer indexLogMu.Unlock()
			pct := float64(done) * 100 / maxFloat(float64(total), 1)
			if *hashingThreads > 1 {
				if done >= total {
					fmt.Printf("        %s: %.1f%% (%.1f / %.1f MB) @ %.1f MB/s\n", path, pct, float64(done)/1e6, float64(total)/1e6, bps/1e6)
				}
				return
			}
			fmt.Printf("\r        %s: %.1f%% (%.1f / %.1f MB) @ %.1f MB/s   ", path, pct, float64(done)/1e6, float64(total)/1e6, bps/1e6)
			if done >= total {
				fmt.Println()
			}
		},
		OnPartitionComplete: func(res *hfclient.IndexResult) error {
			if len(priv) > 0 {
				if err := res.Manifest.Sign(*witnessID, priv); err != nil {
					return err
				}
			}
			tPath := filepath.Join(*outDir, res.Pack.Name+".openface.torrent")
			mPath := filepath.Join(*outDir, res.Pack.Name+".manifest.v1.json")
			if err := os.WriteFile(tPath, res.Pack.TorrentBytes, 0o644); err != nil {
				return err
			}
			mBytes, _ := json.MarshalIndent(res.Manifest, "", "  ")
			if err := os.WriteFile(mPath, mBytes, 0o644); err != nil {
				return err
			}
			label := res.Manifest.RepoID
			if res.Manifest.Subset != "" {
				label += " [" + res.Manifest.Subset + "]"
			}
			fmt.Printf("[OK] indexed %s@%s -> infohash_v2=%s\n", label, res.Manifest.Revision, res.Pack.InfoHashV2)
			fmt.Printf("     torrent  : %s\n", tPath)
			fmt.Printf("     manifest : %s\n", mPath)
			fmt.Printf("     magnet   : %s\n", res.Pack.MagnetURI)
			if *publishURL != "" {
				if err := publishToCatalogWithDHT(*publishURL, *publishToken, res.Manifest, res.Pack.TorrentBytes, priv); err != nil {
					return err
				}
				fmt.Printf("     published to %s\n", *publishURL)
			}
			return nil
		},
	})
	return err
}

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	if s := strings.TrimSpace(v); s != "" {
		*m = append(*m, s)
	}
	return nil
}

func cmdSeedHFCache(args []string) error {
	fs := flag.NewFlagSet("seed-hf-cache", flag.ExitOnError)
	var cacheDirs multiStringFlag
	fs.Var(&cacheDirs, "cache-dir", "Hugging Face hub cache path (repeatable or comma-separated for multiple disks; defaults to HF_HUB_CACHE / ~/.cache/huggingface/hub)")
	fs.Var(&cacheDirs, "dir", "Alias for --cache-dir")
	outDir := fs.String("out", "./openface-cache-torrents", "Output directory for generated .torrent files and zero-copy symlink tree")
	apiURL := fs.String("api", "https://openface.co", "OpenFace catalog API URL for swarm matching, auto-submission, and heartbeats")
	webseedGW := fs.String("webseed-gateway", "https://openface.co", "BEP-19 WebSeed redirector gateway URL")
	seedLive := fs.Bool("seed", false, "Start zero-copy embedded BitTorrent/DHT seeder + live swarm heartbeats (Ctrl+C to stop)")
	// Off by default: the local HF cache may hold private repos, and auto-submit publishes
	// repo IDs and revisions onto the public catalog archive queue.
	autoSubmit := fs.Bool("auto-submit", false, "Enqueue unindexed local HF repos to the public catalog archive queue (publishes their repo IDs; only use when your cache holds public repos)")
	syncInterval := fs.Duration("sync-interval", 90*time.Second, "Re-check interval for newly witness-indexed repos when --seed is active")
	includeUnverified := fs.Bool("include-unverified", false, "Also seed local snapshots that do not match a verified openface.co archive (off by default)")
	var listenPort int
	fs.IntVar(&listenPort, "listen-port", 6881, "BitTorrent TCP/UDP listen port when --seed is enabled (0 = ephemeral)")
	fs.IntVar(&listenPort, "port", 6881, "Alias for --listen-port")
	latencyPad := fs.String("latency-pad", os.Getenv("LATENCY_PAD_MS"), "Optional P2P/DHT outbound RTT padding to resist timing geolocation (e.g. 50ms-200ms)")
	peerID := fs.String("peer-id", os.Getenv("OPENFACE_PEER_ID"), "Optional seeder node identifier for heartbeats")
	region := fs.String("region", "global", "Geographic region label for heartbeats (e.g. us-east, eu-central)")
	publishURL := fs.String("publish", "", "Optional OpenFace API URL to publish manifests + torrents")
	publishToken := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer publish token")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex) overriding built-in OpenFace witness pins")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow matching catalog manifests without a verified trusted Ed25519 witness signature (unsafe)")
	signKey := fs.String("sign-key", os.Getenv("OPENFACE_SIGN_KEY"), "Optional Ed25519 witness key file when using --publish")
	witnessID := fs.String("witness-id", envOrDefault("OPENFACE_WITNESS_ID", "hf-cache-witness"), "Witness ID when using --sign-key")
	dryRun := fs.Bool("dry-run", false, "Only list discovered cached repos without hashing")
	hashCacheDir := fs.String("hash-cache", "", "Directory of saved per-file hashes; files unchanged since an earlier run (same path, inode, size, mtime, ctime) are not read again (default <out>/hash-cache)")
	noHashCache := fs.Bool("no-hash-cache", false, "Hash and verify everything from scratch: ignore the hash cache and recorded piece completion")
	packingVersion := fs.String("packing-version", torrentpack.DefaultPackProfile, "Canonical packing standard version (1.1 default; 1.2 opt-in Packing Standard v1.2; 1.0 legacy)")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	packingVersionExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "packing-version" {
			packingVersionExplicit = true
		}
	})
	packProfile, err := torrentpack.NormalizePackProfile(*packingVersion)
	if err != nil {
		return fmt.Errorf("invalid --packing-version: %w", err)
	}
	if strings.TrimSpace(*trustedWitnesses) != "" {
		if _, err := manifest.ParseTrustedWitnessKeysStrict(*trustedWitnesses); err != nil {
			return fmt.Errorf("invalid --trusted-witnesses: %w", err)
		}
	}

	resolvedDirs := hfclient.ExpandCacheDirs(cacheDirs)
	snaps, err := hfclient.ScanLocalCaches(resolvedDirs)
	if err != nil {
		return err
	}
	if len(snaps) == 0 {
		fmt.Printf("[openface] no cached Hugging Face snapshots found in %s\n", strings.Join(resolvedDirs, ", "))
		return nil
	}

	fmt.Printf("[openface] discovered %d cached Hugging Face snapshots across %d cache dir(s) (%s)\n",
		len(snaps), len(resolvedDirs), strings.Join(resolvedDirs, ", "))
	if *dryRun {
		for _, s := range snaps {
			fmt.Printf("  - [%s] %s @ %s (%s)\n", s.RepoType, s.RepoID, s.Revision, s.SnapshotPath)
		}
		return nil
	}

	var priv ed25519.PrivateKey
	if *signKey != "" {
		priv, err = loadPrivateKeyHex(*signKey)
		if err != nil {
			return err
		}
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}

	var hashCache torrentpack.HashCache
	if !*noHashCache {
		dir := strings.TrimSpace(*hashCacheDir)
		if dir == "" {
			dir = filepath.Join(*outDir, "hash-cache")
		}
		hc, err := torrentpack.NewDirHashCache(dir)
		if err != nil {
			return fmt.Errorf("hash cache: %w", err)
		}
		hashCache = hc
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(strings.TrimSpace(*apiURL), "/")
	gwBase := strings.TrimRight(strings.TrimSpace(*webseedGW), "/")
	httpClient := &http.Client{Timeout: 20 * time.Second}
	hf := hfclient.NewClient("")

	var ready []*cacheSeedCandidate
	readyByInfoHash := make(map[string]int) // canonical infohash_v2 -> index in ready
	var pending []pendingCacheSnapshot
	submittedRepos := make(map[string]bool)
	submittedCount := 0
	const maxAutoSubmitsPerRun = 5
	corruptedCount := 0

	for i, s := range snaps {
		fmt.Printf("[%d/%d] hashing cached %s@%s (zero-copy dereferenced)...\n", i+1, len(snaps), s.RepoID, s.Revision)
		packRes, usedProfile, webSeeds, cand, unindexed, corruptedMsg, err := packAndEvaluateCachedSnapshot(ctx, s, cacheSnapshotPackOptions{
			APIURL:                 apiBase,
			WebSeedGateway:         gwBase,
			DefaultProfile:         packProfile,
			PackingVersionExplicit: packingVersionExplicit,
			HashCache:              hashCache,
			TrustedWitnessesCSV:    *trustedWitnesses,
			AllowUnverified:        *allowUnverified,
			HTTPClient:             httpClient,
			HFClient:               hf,
		})
		if err != nil {
			if packRes == nil {
				fmt.Printf("  skipped (%v)\n", err)
			} else {
				fmt.Printf("  warning (%s): %v\n", s.RepoID, err)
			}
			continue
		}
		if packRes != nil && packRes.ReusedFiles > 0 {
			fmt.Printf("  reused saved hashes for %d/%d unchanged files (%.1f GB not re-read)\n",
				packRes.ReusedFiles, len(packRes.Files), float64(packRes.ReusedBytes)/1e9)
		}
		if corruptedMsg != "" {
			corruptedCount++
			fmt.Printf("  [%s — SKIPPED] refusing to seed or export corrupted/tampered cache for %s\n", corruptedMsg, s.RepoID)
			continue
		}

		if unindexed && apiBase != "" {
			repoKey := strings.ToLower(s.RepoType + ":" + s.RepoID)
			if *autoSubmit && !submittedRepos[repoKey] && submittedCount < maxAutoSubmitsPerRun {
				jobID, statusMsg := submitArchiveJobToCatalog(ctx, httpClient, apiBase, s.RepoType, s.RepoID, s.Revision)
				if jobID != "" {
					submittedCount++
					submittedRepos[repoKey] = true
					cand.statusLabel = fmt.Sprintf("QUEUED FOR WITNESS INDEXING (#%s)", jobID)
					pending = append(pending, pendingCacheSnapshot{snap: s, pack: packRes, profile: usedProfile, webSeeds: webSeeds, submitted: true})
				} else if statusMsg != "" {
					cand.statusLabel = statusMsg
					pending = append(pending, pendingCacheSnapshot{snap: s, pack: packRes, profile: usedProfile, webSeeds: webSeeds, submitted: false})
				}
			} else if *autoSubmit {
				cand.statusLabel = "UNINDEXED LOCAL (queued next cycle — batch cap 5)"
				pending = append(pending, pendingCacheSnapshot{snap: s, pack: packRes, profile: usedProfile, webSeeds: webSeeds, submitted: false})
			}
		}

		// Deduplicate across multiple cache directories or revisions matching the same canonical torrent,
		// preferring whichever local copy covers more verified bytes.
		if prevIdx, exists := readyByInfoHash[cand.infoHashV2]; exists {
			if cand.matchedBytes <= ready[prevIdx].matchedBytes {
				fmt.Printf("  [DUPLICATE ACROSS CACHES — SKIPPED] canonical infohash_v2=%s already staged\n", cand.infoHashV2[:16]+"...")
				continue
			}
			ready[prevIdx] = cand
		} else {
			readyByInfoHash[cand.infoHashV2] = len(ready)
			ready = append(ready, cand)
		}

		tPath := filepath.Join(*outDir, cand.torrentName+".openface.torrent")
		if err := os.WriteFile(tPath, cand.torrentBytes, 0o644); err != nil {
			return err
		}
		fmt.Printf("  -> %s [%s] (%.1f MB verified, infohash_v2=%s)\n",
			tPath, cand.statusLabel, float64(cand.matchedBytes)/1e6, cand.infoHashV2[:16]+"...")

		if *publishURL != "" {
			files := make([]manifest.FileEntry, 0, len(packRes.Files))
			for _, f := range packRes.Files {
				files = append(files, manifest.FileEntry{
					Path:       f.Path,
					SizeBytes:  f.SizeBytes,
					SHA256:     f.SHA256Hex,
					PiecesRoot: f.PiecesRootHex,
					Format:     manifest.DetectFormat(f.Path),
				})
			}
			manifestPackingVer := ""
			if usedProfile != torrentpack.PackProfileV1 {
				manifestPackingVer = usedProfile
			}
			m := &manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				PackingVersion: manifestPackingVer,
				RepoID:         s.RepoID,
				RepoType:       s.RepoType,
				Revision:       s.Revision,
				Tier:           2,
				TotalSizeBytes: packRes.TotalBytes,
				PieceLength:    packRes.PieceLength,
				InfoHashV1:     packRes.InfoHashV1,
				InfoHashV2:     packRes.InfoHashV2,
				MagnetURI:      packRes.MagnetURI,
				WebSeeds:       webSeeds,
				Trackers:       torrentpack.DefaultTrackers,
				Files:          files,
				Security:       manifest.AuditSecurity(files),
				CreatedAt:      time.Now().UTC().Truncate(time.Second),
			}
			if len(priv) > 0 {
				if err := m.Sign(*witnessID, priv); err != nil {
					return err
				}
			}
			if err := publishToCatalogWithDHT(*publishURL, *publishToken, m, packRes.TorrentBytes, priv); err != nil {
				fmt.Printf("  publish warning: %v\n", err)
			}
		}
	}
	fmt.Printf("[OK] wrote %d canonical torrents to %s (queued=%d, skipped corrupted=%d)\n",
		len(ready), *outDir, submittedCount, corruptedCount)

	if !*seedLive {
		if len(ready) > 0 {
			fmt.Printf("Tip: re-run with --seed to actively seed verified cached repos with 0 extra disk bytes:\n  openface seed-hf-cache --out %s --seed\n", *outDir)
		}
		return nil
	}

	var toSeed []*cacheSeedCandidate
	for _, item := range ready {
		if item.matchedSwarm || *includeUnverified || apiBase == "" {
			toSeed = append(toSeed, item)
		}
	}
	if len(toSeed) == 0 && len(pending) == 0 {
		fmt.Printf("[openface-hf-seeder] 0 local snapshots matched verified archives on %s (pass --include-unverified to seed unindexed local caches anyway)\n", apiBase)
		return nil
	}

	// Stage zero-copy symlink tree under <outDir>/seed-links/<CanonicalTorrentName>/ so
	// ~/.cache/huggingface/hub is NEVER modified and zero weight bytes are duplicated.
	seedRoot := filepath.Join(*outDir, "seed-links")
	if err := os.MkdirAll(seedRoot, 0o755); err != nil {
		return err
	}

	padMin, padMax, padErr := p2p.ParseLatencyPad(*latencyPad)
	if padErr != nil {
		return padErr
	}
	eng, err := p2p.NewEngine(p2p.Config{
		DataDir:       seedRoot,
		ListenPort:    listenPort,
		Seed:          true,
		LatencyPadMin: padMin,
		LatencyPadMax: padMax,
	})
	if err != nil {
		return err
	}
	defer eng.Close()

	activeInfoHashes := make(map[string]bool)
	fullHashes := make(map[string]bool)
	sliceReports := make(map[string][]string)
	activeCount := 0

	activateCandidate := func(item *cacheSeedCandidate) bool {
		if activeInfoHashes[item.infoHashV2] {
			return false
		}
		if _, err := stageCacheSeedCandidate(seedRoot, item); err != nil {
			fmt.Printf("  [seed] skipped %s (stage error: %v)\n", item.snap.RepoID, err)
			return false
		}
		// Every staged file was (re)hashed by this run's pack, through the hash cache, so pieces
		// verified by an earlier run are still valid; self-packed torrents need no check at all.
		// --no-hash-cache is the from-scratch escape hatch: verify every piece again.
		t, err := eng.SeedExistingLocalWith(item.torrentBytes, p2p.SeedLocalOptions{
			TrustRecordedCompletion: !*noHashCache,
			Prehashed:               item.prehashed && !*noHashCache,
		})
		if err != nil {
			fmt.Printf("  [seed] skipped %s: %v\n", item.snap.RepoID, err)
			return false
		}
		if t.BytesCompleted() <= 0 {
			fmt.Printf("  [seed] skipped %s (0 verified bytes on disk)\n", item.snap.RepoID)
			t.Drop()
			return false
		}
		activeInfoHashes[item.infoHashV2] = true
		activeCount++
		pct := 0.0
		if t.Length() > 0 {
			pct = float64(t.BytesCompleted()) * 100 / float64(t.Length())
		}
		modeNote := "full swarm"
		if item.matchedSwarm {
			if item.fullMatch && t.BytesCompleted() >= t.Length() {
				fullHashes[item.infoHashV2] = true
			} else if len(item.coveredSliceIDs) > 0 {
				sliceReports[item.infoHashV2] = item.coveredSliceIDs
				modeNote = fmt.Sprintf("partial slice match: %d slice(s)", len(item.coveredSliceIDs))
			} else {
				modeNote = "partial verified pieces (seeding to swarm; <1 complete slice)"
			}
		} else {
			modeNote = "local unverified"
		}
		fmt.Printf("[openface-hf-seeder] seeding %s (%.1f%% verified on disk, %s, 0 extra bytes copied)\n",
			item.torrentName, pct, modeNote)
		return true
	}

	for _, item := range toSeed {
		activateCandidate(item)
	}
	if activeCount == 0 && len(pending) == 0 {
		return fmt.Errorf("no cached snapshots could be verified for seeding")
	}

	pid := strings.TrimSpace(*peerID)
	if pid == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "local"
		}
		pid = "hfcache-" + host
	}
	sendHB := func() {
		if apiBase == "" || (len(fullHashes) == 0 && len(sliceReports) == 0) {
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
		resp, err := httpClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}

	sendHB()
	if activeCount > 0 {
		fmt.Printf("[openface-hf-seeder] live zero-copy seeding %d cached repo(s) (full=%d, slice=%d, pending_index=%d on %s) on port %d — press Ctrl+C to stop\n",
			activeCount, len(fullHashes), len(sliceReports), len(pending), apiBase, listenPort)
	} else {
		fmt.Printf("[openface-hf-seeder] waiting for witness workers to finish indexing %d submitted repo(s) on %s (checking every %s — press Ctrl+C to stop)...\n",
			len(pending), apiBase, (*syncInterval).String())
	}

	hbTicker := time.NewTicker(3 * time.Minute)
	defer hbTicker.Stop()
	syncDur := *syncInterval
	if syncDur < 10*time.Second {
		syncDur = 10 * time.Second
	}
	syncTicker := time.NewTicker(syncDur)
	defer syncTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n[openface-hf-seeder] shutting down cleanly...")
			return nil
		case <-syncTicker.C:
			if apiBase == "" || len(pending) == 0 {
				continue
			}
			var stillPending []pendingCacheSnapshot
			promoted := 0
			batchSubmits := 0
			for _, p := range pending {
				cand, unindexed, corruptedMsg, evalErr := evaluateCachedSnapshotWithAlignment(
					ctx, httpClient, apiBase, p.snap, p.pack, p.profile, p.webSeeds,
					!packingVersionExplicit, hashCache, *trustedWitnesses, *allowUnverified,
				)
				if evalErr != nil {
					stillPending = append(stillPending, p)
					continue
				}
				if unindexed {
					if !p.submitted && *autoSubmit && batchSubmits < maxAutoSubmitsPerRun {
						if jobID, _ := submitArchiveJobToCatalog(ctx, httpClient, apiBase, p.snap.RepoType, p.snap.RepoID, p.snap.Revision); jobID != "" {
							p.submitted = true
							batchSubmits++
							fmt.Printf("[openface-hf-seeder] queued unindexed %s@%s for witness indexing (#%s)\n",
								p.snap.RepoID, p.snap.Revision[:min(12, len(p.snap.Revision))], jobID)
						}
					}
					stillPending = append(stillPending, p)
					continue
				}
				if corruptedMsg != "" {
					fmt.Printf("[openface-hf-seeder] skipping %s after witness index: %s\n", p.snap.RepoID, corruptedMsg)
					continue
				}
				if cand.matchedSwarm {
					tPath := filepath.Join(*outDir, cand.torrentName+".openface.torrent")
					_ = os.WriteFile(tPath, cand.torrentBytes, 0o644)
					if activateCandidate(cand) {
						promoted++
					}
				}
			}
			pending = stillPending
			if promoted > 0 {
				fmt.Printf("[openface-hf-seeder] auto-promoted %d newly witness-indexed repo(s) into live zero-copy seeding!\n", promoted)
				sendHB()
			}
		case <-hbTicker.C:
			sendHB()
			st := eng.Stats()
			fmt.Printf("[openface-hf-seeder] active=%d peers=%d uploaded=%.1f MB pending_index=%d\n",
				st.ActiveTorrents, st.ConnectedPeers, float64(st.BytesWritten)/1e6, len(pending))
		}
	}
}

type cacheSeedCandidate struct {
	snap            hfclient.CachedSnapshot
	infoHashV2      string
	torrentName     string
	torrentBytes    []byte
	stageFiles      []torrentpack.PackedFile
	matchedBytes    int64
	matchedSwarm    bool
	fullMatch       bool
	coveredSliceIDs []string
	statusLabel     string
	// prehashed: torrentBytes has the same infohash as this run's own pack of the snapshot,
	// so its piece hashes were computed from exactly the staged files and need no re-check.
	prehashed bool
}

type pendingCacheSnapshot struct {
	snap      hfclient.CachedSnapshot
	pack      *torrentpack.PackResult
	profile   string
	webSeeds  []string
	submitted bool
}

type cacheSnapshotPackOptions struct {
	APIURL                 string
	WebSeedGateway         string
	DefaultProfile         string
	PackingVersionExplicit bool
	HashCache              torrentpack.HashCache
	TrustedWitnessesCSV    string
	AllowUnverified        bool
	HTTPClient             *http.Client
	HFClient               *hfclient.Client
}

func defaultCacheSeedCandidate(s hfclient.CachedSnapshot, packRes *torrentpack.PackResult) *cacheSeedCandidate {
	return &cacheSeedCandidate{
		snap:         s,
		infoHashV2:   packRes.InfoHashV2,
		torrentName:  packRes.Name,
		torrentBytes: packRes.TorrentBytes,
		stageFiles:   packRes.Files,
		matchedBytes: packRes.TotalBytes,
		matchedSwarm: false,
		statusLabel:  "UNINDEXED LOCAL",
		prehashed:    true,
	}
}

func catalogCanonicalPackProfile(entry *catalog.Entry, fallbackProfile string) string {
	if entry == nil || !torrentpack.IsCanonicalManifestPackingVersion(entry.Manifest.PackingVersion) {
		return fallbackProfile
	}
	p, err := torrentpack.NormalizePackProfile(entry.Manifest.PackingVersion)
	if err != nil {
		return fallbackProfile
	}
	return p
}

func fetchCatalogEntryForCache(
	ctx context.Context,
	httpClient *http.Client,
	apiBase string,
	s hfclient.CachedSnapshot,
	trustedWitnessCSV string,
	allowUnverified bool,
) (*catalog.Entry, bool, error) {
	if apiBase == "" {
		return nil, false, nil
	}
	lookupURL := fmt.Sprintf("%s/api/v1/repos/%s/%s", apiBase, s.RepoType, s.RepoID)
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, lookupURL, nil)
	if reqErr != nil {
		return nil, true, nil
	}
	resp, doErr := httpClient.Do(req)
	if doErr != nil {
		return nil, true, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, true, nil
	}
	var entry catalog.Entry
	if decErr := json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&entry); decErr != nil || !entry.HasTorrentBlob {
		return nil, true, nil
	}
	if wErr := verifyEntryWitness(&entry, s.RepoType, s.RepoID, "", apiBase, trustedWitnessCSV, allowUnverified, nil); wErr != nil {
		return nil, false, wErr
	}
	return &entry, false, nil
}

// packAndEvaluateCachedSnapshot packs a cached Hugging Face snapshot and matches it against
// the live OpenFace catalog. When --packing-version was not explicitly overridden by the user
// and the repo already has a verified live catalog entry, it automatically aligns the packing
// profile to the catalog entry's canonical profile (v1.0, v1.1 or v1.2) so legacy v1.0 swarms
// (including .gitattributes) achieve an exact FullMatch + prehashed fast path while unindexed
// repos default to DefaultPackProfile (Packing Standard v1.1).
func packAndEvaluateCachedSnapshot(
	ctx context.Context,
	s hfclient.CachedSnapshot,
	opts cacheSnapshotPackOptions,
) (packRes *torrentpack.PackResult, usedProfile string, webSeeds []string, cand *cacheSeedCandidate, unindexed bool, corruptedMsg string, err error) {
	apiBase := strings.TrimRight(strings.TrimSpace(opts.APIURL), "/")
	gwBase := strings.TrimRight(strings.TrimSpace(opts.WebSeedGateway), "/")
	hf := opts.HFClient
	if hf == nil {
		hf = hfclient.NewClient("")
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 20 * time.Second}
	}
	if gwBase != "" {
		webSeeds = append(webSeeds, fmt.Sprintf("%s/ws/%s/%s/%s/", gwBase, s.RepoType, s.RepoID, s.Revision))
	}
	webSeeds = append(webSeeds, hf.ResolveBaseURL(s.RepoType, s.RepoID, s.Revision))

	usedProfile = opts.DefaultProfile
	if usedProfile == "" {
		usedProfile = torrentpack.DefaultPackProfile
	}
	var prefetchedEntry *catalog.Entry
	prefetchedChecked := false
	prefetchedUnindexed := false
	if !opts.PackingVersionExplicit && apiBase != "" {
		entry, entryUnindexed, fetchErr := fetchCatalogEntryForCache(ctx, httpClient, apiBase, s, opts.TrustedWitnessesCSV, opts.AllowUnverified)
		if fetchErr != nil {
			return nil, usedProfile, webSeeds, nil, false, "", fetchErr
		}
		prefetchedEntry = entry
		prefetchedChecked = true
		prefetchedUnindexed = entryUnindexed
		if entry != nil {
			usedProfile = catalogCanonicalPackProfile(entry, usedProfile)
		}
	}

	packRes, err = torrentpack.PackDirectory(s.SnapshotPath, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalRepoName(s.RepoID, s.Revision),
		Profile:     usedProfile,
		WebSeeds:    webSeeds,
		HashCache:   opts.HashCache,
		Concurrency: defaultHashConcurrency(),
	})
	if err != nil {
		return nil, usedProfile, webSeeds, nil, false, "", err
	}

	// Defense Layer 1 (Offline): verify every HF LFS blob's SHA-256 matches its content-addressed blob filename.
	if blobProblems := hfclient.VerifySnapshotBlobIntegrity(s.SnapshotPath, packRes.Files); len(blobProblems) > 0 {
		return packRes, usedProfile, webSeeds, nil, false, "CORRUPTED BLOB DETECTED (" + strings.Join(blobProblems, "; ") + ")", nil
	}

	if prefetchedChecked {
		if prefetchedEntry == nil {
			return packRes, usedProfile, webSeeds, defaultCacheSeedCandidate(s, packRes), prefetchedUnindexed, "", nil
		}
		cand, corruptedMsg = evaluateCachedSnapshotAgainstEntry(ctx, httpClient, apiBase, s, packRes, prefetchedEntry)
		return packRes, usedProfile, webSeeds, cand, false, corruptedMsg, nil
	}

	cand, unindexed, corruptedMsg, err = evaluateCachedSnapshot(ctx, httpClient, apiBase, s, packRes, opts.TrustedWitnessesCSV, opts.AllowUnverified)
	return packRes, usedProfile, webSeeds, cand, unindexed, corruptedMsg, err
}

func stageCacheSeedCandidate(seedRoot string, item *cacheSeedCandidate) (string, error) {
	targetRoot := filepath.Join(seedRoot, item.torrentName)
	if err := stageZeroCopySymlinkTree(item.snap.SnapshotPath, targetRoot, item.stageFiles); err != nil {
		return "", err
	}
	if len(item.torrentBytes) > 0 {
		if err := crossseed.StagePadFilesFromTorrent(targetRoot, item.torrentBytes); err != nil {
			return "", err
		}
	}
	return targetRoot, nil
}

type canonicalCacheMatch struct {
	MatchedFiles       []torrentpack.PackedFile
	MatchedBytes       int64
	TotalManifestFiles int
	FullMatch          bool
	CoveredSliceIDs    []string
	CorruptedFiles     []string
	DifferentRevision  bool
}

// matchSnapshotToCanonicalManifest compares every local cached file by exact (path, size, SHA-256)
// against a verified OpenFace canonical manifest. Supports:
//   - Full exact matches (snapshot_download)
//   - Partial `from_pretrained()` caches missing README.md / .gitattributes
//   - Newer-README revisions whose weight shards are byte-identical
//   - Strict same-revision corruption detection (rejects any modified/tampered local shard)
func matchSnapshotToCanonicalManifest(localRev string, localFiles []torrentpack.PackedFile, verified manifest.Manifest) canonicalCacheMatch {
	sameRev := verified.Revision == "" || localRev == "" || strings.EqualFold(localRev, verified.Revision)
	localByPath := make(map[string]torrentpack.PackedFile, len(localFiles))
	for _, lf := range localFiles {
		localByPath[strings.TrimPrefix(filepath.ToSlash(lf.Path), "/")] = lf
	}

	res := canonicalCacheMatch{
		TotalManifestFiles: len(verified.Files),
		DifferentRevision:  !sameRev,
	}
	matchedPaths := make(map[string]bool, len(verified.Files))

	for _, mf := range verified.Files {
		normPath := strings.TrimPrefix(filepath.ToSlash(mf.Path), "/")
		lf, ok := localByPath[normPath]
		if !ok {
			continue
		}
		sizeOK := lf.SizeBytes == mf.SizeBytes
		shaOK := (mf.SHA256 != "" && strings.EqualFold(lf.SHA256Hex, mf.SHA256)) ||
			(mf.SHA256 == "" && mf.SizeBytes == 0 && lf.SizeBytes == 0)
		if sizeOK && shaOK {
			res.MatchedFiles = append(res.MatchedFiles, lf)
			res.MatchedBytes += lf.SizeBytes
			matchedPaths[normPath] = true
		} else if sameRev {
			res.CorruptedFiles = append(res.CorruptedFiles, mf.Path)
		}
	}

	if len(res.CorruptedFiles) > 0 {
		return res
	}
	if len(verified.Files) > 0 && len(res.MatchedFiles) == len(verified.Files) {
		res.FullMatch = true
	}
	if len(res.MatchedFiles) > 0 && len(verified.Files) > 0 {
		slices, _ := catalog.ComputeSlices(verified.Files)
		for _, sl := range slices {
			allCovered := true
			for idx := sl.FileStart; idx < sl.FileEnd && idx < len(verified.Files); idx++ {
				p := strings.TrimPrefix(filepath.ToSlash(verified.Files[idx].Path), "/")
				if !matchedPaths[p] {
					allCovered = false
					break
				}
			}
			if allCovered {
				res.CoveredSliceIDs = append(res.CoveredSliceIDs, sl.SliceID)
			}
		}
	}
	return res
}

func evaluateCachedSnapshot(
	ctx context.Context,
	httpClient *http.Client,
	apiBase string,
	s hfclient.CachedSnapshot,
	packRes *torrentpack.PackResult,
	trustedWitnessCSV string,
	allowUnverified bool,
) (cand *cacheSeedCandidate, unindexed bool, corruptedMsg string, err error) {
	return evaluateCachedSnapshotWithAlignment(ctx, httpClient, apiBase, s, packRes, "", nil, false, nil, trustedWitnessCSV, allowUnverified)
}

func evaluateCachedSnapshotWithAlignment(
	ctx context.Context,
	httpClient *http.Client,
	apiBase string,
	s hfclient.CachedSnapshot,
	packRes *torrentpack.PackResult,
	packedProfile string,
	webSeeds []string,
	allowProfileAlign bool,
	hashCache torrentpack.HashCache,
	trustedWitnessCSV string,
	allowUnverified bool,
) (cand *cacheSeedCandidate, unindexed bool, corruptedMsg string, err error) {
	defaultCand := defaultCacheSeedCandidate(s, packRes)
	if apiBase == "" {
		return defaultCand, false, "", nil
	}

	entry, isUnindexed, fetchErr := fetchCatalogEntryForCache(ctx, httpClient, apiBase, s, trustedWitnessCSV, allowUnverified)
	if fetchErr != nil {
		return nil, false, "", fetchErr
	}
	if entry == nil {
		return defaultCand, isUnindexed, "", nil
	}

	if allowProfileAlign {
		catProfile := catalogCanonicalPackProfile(entry, packedProfile)
		if catProfile != "" && catProfile != packedProfile {
			repacked, repErr := torrentpack.PackDirectory(s.SnapshotPath, torrentpack.PackOptions{
				Name:        torrentpack.CanonicalRepoName(s.RepoID, s.Revision),
				Profile:     catProfile,
				WebSeeds:    webSeeds,
				HashCache:   hashCache,
				Concurrency: defaultHashConcurrency(),
			})
			if repErr == nil {
				if blobProblems := hfclient.VerifySnapshotBlobIntegrity(s.SnapshotPath, repacked.Files); len(blobProblems) > 0 {
					return nil, false, "CORRUPTED BLOB DETECTED (" + strings.Join(blobProblems, "; ") + ")", nil
				}
				packRes = repacked
			}
		}
	}

	cand, corruptedMsg = evaluateCachedSnapshotAgainstEntry(ctx, httpClient, apiBase, s, packRes, entry)
	return cand, false, corruptedMsg, nil
}

func evaluateCachedSnapshotAgainstEntry(
	ctx context.Context,
	httpClient *http.Client,
	apiBase string,
	s hfclient.CachedSnapshot,
	packRes *torrentpack.PackResult,
	entry *catalog.Entry,
) (cand *cacheSeedCandidate, corruptedMsg string) {
	defaultCand := defaultCacheSeedCandidate(s, packRes)

	// Fast path: 100% bit-identical full archive infohash_v2 match!
	if strings.EqualFold(entry.Manifest.InfoHashV2, packRes.InfoHashV2) {
		tBytes := packRes.TorrentBytes
		tName := packRes.Name
		if canonBytes, canonName, fetchErr := fetchVerifiedCanonicalTorrent(ctx, httpClient, apiBase, entry.Manifest.InfoHashV2); fetchErr == nil {
			tBytes = canonBytes
			tName = canonName
		}
		return &cacheSeedCandidate{
			snap:         s,
			infoHashV2:   strings.ToLower(entry.Manifest.InfoHashV2),
			torrentName:  tName,
			torrentBytes: tBytes,
			stageFiles:   packRes.Files,
			matchedBytes: packRes.TotalBytes,
			matchedSwarm: true,
			fullMatch:    true,
			statusLabel:  "SWARM MATCH (100% FULL)",
			// Same infohash_v2 as our pack: identical info dictionary, identical piece hashes.
			prehashed: true,
		}, ""
	}

	// Smart path: per-file cryptographic match (handles partial from_pretrained() caches and newer README commits).
	cm := matchSnapshotToCanonicalManifest(s.Revision, packRes.Files, entry.Manifest)
	if len(cm.CorruptedFiles) > 0 {
		return nil, fmt.Sprintf("CORRUPTED / MODIFIED FILE (%s)", strings.Join(cm.CorruptedFiles[:min(3, len(cm.CorruptedFiles))], ", "))
	}
	if len(cm.MatchedFiles) == 0 {
		if cm.DifferentRevision {
			defaultCand.statusLabel = fmt.Sprintf("DIFFERENT REVISION (local=%s vs verified=%s, 0 shared files)",
				s.Revision[:min(12, len(s.Revision))], entry.Manifest.Revision[:min(12, len(entry.Manifest.Revision))])
		} else {
			defaultCand.statusLabel = "HASH MISMATCH (0 matching files)"
		}
		return defaultCand, ""
	}

	canonBytes, canonName, fetchErr := fetchVerifiedCanonicalTorrent(ctx, httpClient, apiBase, entry.Manifest.InfoHashV2)
	if fetchErr != nil {
		defaultCand.statusLabel = fmt.Sprintf("PARTIAL MATCH (%d/%d files) — failed fetching canonical torrent: %v",
			len(cm.MatchedFiles), cm.TotalManifestFiles, fetchErr)
		return defaultCand, ""
	}

	label := fmt.Sprintf("PARTIAL SWARM MATCH (%d/%d files, %d slice(s))", len(cm.MatchedFiles), cm.TotalManifestFiles, len(cm.CoveredSliceIDs))
	if cm.FullMatch {
		label = fmt.Sprintf("SWARM MATCH (100%% of %d canonical files)", cm.TotalManifestFiles)
	} else if cm.DifferentRevision {
		label = fmt.Sprintf("CROSS-REV SWARM MATCH (%d/%d shared files, %d slice(s))", len(cm.MatchedFiles), cm.TotalManifestFiles, len(cm.CoveredSliceIDs))
	}
	return &cacheSeedCandidate{
		snap:            s,
		infoHashV2:      strings.ToLower(entry.Manifest.InfoHashV2),
		torrentName:     canonName,
		torrentBytes:    canonBytes,
		stageFiles:      cm.MatchedFiles,
		matchedBytes:    cm.MatchedBytes,
		matchedSwarm:    true,
		fullMatch:       cm.FullMatch,
		coveredSliceIDs: cm.CoveredSliceIDs,
		statusLabel:     label,
	}, ""
}

func fetchVerifiedCanonicalTorrent(ctx context.Context, httpClient *http.Client, apiBase, expectedInfoHashV2 string) ([]byte, string, error) {
	want := strings.ToLower(strings.TrimSpace(expectedInfoHashV2))
	u := fmt.Sprintf("%s/api/v1/torrents/%s.torrent", apiBase, want)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := httpClient.Do(req)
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
	if err != nil {
		return nil, "", err
	}
	if !strings.EqualFold(gotV2, want) {
		return nil, "", fmt.Errorf("canonical torrent infohash_v2 mismatch: got %s want %s", gotV2, want)
	}
	name, err := p2p.TorrentName(raw)
	if err != nil {
		return nil, "", err
	}
	sanitized, err := p2p.SanitizeTorrentBytes(raw)
	if err != nil {
		return nil, "", fmt.Errorf("sanitize canonical torrent: %w", err)
	}
	if len(sanitized) == 0 {
		return nil, "", errors.New("sanitize canonical torrent: empty output")
	}
	return sanitized, name, nil
}

func submitArchiveJobToCatalog(ctx context.Context, httpClient *http.Client, apiBase, repoType, repoID, revision string) (jobID string, statusMsg string) {
	body, _ := json.Marshal(map[string]string{
		"repo_type":    repoType,
		"repo_id":      repoID,
		"revision":     revision,
		"submitted_by": "hf-cache-seeder",
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/api/v1/archive/jobs", bytes.NewReader(body))
	if err != nil {
		return "", ""
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", ""
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
		var job catalog.ArchiveJob
		if json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&job) == nil && job.ID != "" {
			return job.ID, ""
		}
		return "queued", ""
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return "", "UNINDEXED LOCAL (archive queue rate-limited — retrying next run)"
	}
	var errResp struct {
		Error string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 8<<10)).Decode(&errResp) == nil && errResp.Error != "" {
		return "", "UNINDEXED LOCAL (" + errResp.Error + ")"
	}
	return "", ""
}

// stageZeroCopySymlinkTree constructs <targetRoot>/<file> symlinks pointing directly to each
// resolved file inside snapshotDir so BitTorrent reads existing HF cache blobs with zero disk copy
// and never writes metadata or .pad files inside ~/.cache/huggingface/hub.
// Any symlink inside snapshotDir must resolve to a regular file strictly inside the snapshot's own
// Hugging Face repo cache root (e.g. models--org--repo/blobs/<sha256>) to prevent exfiltrating
// arbitrary host files via planted symlinks.
func stageZeroCopySymlinkTree(snapshotDir, targetRoot string, files []torrentpack.PackedFile) error {
	cleanRoot := filepath.Clean(targetRoot)
	if cleanRoot == "" || cleanRoot == "." || cleanRoot == string(filepath.Separator) {
		return fmt.Errorf("unsafe symlink staging root %q", targetRoot)
	}
	absSnap, err := filepath.Abs(snapshotDir)
	if err != nil {
		return err
	}
	realSnap, err := filepath.EvalSymlinks(absSnap)
	if err != nil {
		realSnap = absSnap
	}
	allowedSourceRoot := realSnap
	if filepath.Base(filepath.Dir(realSnap)) == "snapshots" {
		// Allow standard Hugging Face cache symlinks from snapshots/<rev>/file -> ../../blobs/<sha256>
		// while keeping every resolved target confined to this repo's cache directory.
		allowedSourceRoot = filepath.Dir(filepath.Dir(realSnap))
	}
	// Clear any stale symlinks from prior partial/different runs inside our staging subdir only.
	if err := os.RemoveAll(cleanRoot); err != nil {
		return err
	}
	if err := os.MkdirAll(cleanRoot, 0o755); err != nil {
		return err
	}
	seenSources := make(map[string]bool, len(files))
	for _, f := range files {
		src, err := safeJoinUnder(absSnap, f.Path)
		if err != nil {
			return fmt.Errorf("unsafe source path %q: %w", f.Path, err)
		}
		realSrc, err := filepath.EvalSymlinks(src)
		if err != nil {
			return fmt.Errorf("resolve source file %q: %w", f.Path, err)
		}
		if realSrc != allowedSourceRoot && !strings.HasPrefix(realSrc, allowedSourceRoot+string(filepath.Separator)) {
			return fmt.Errorf("SECURITY: refusing symlink outside HF cache root for %q", f.Path)
		}
		fi, statErr := os.Stat(realSrc)
		if statErr != nil || !fi.Mode().IsRegular() {
			return fmt.Errorf("refusing non-regular source file for %q", f.Path)
		}
		dst, err := safeJoinUnder(cleanRoot, f.Path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove existing destination %s: %w", dst, err)
		}
		if seenSources[realSrc] {
			// Two manifest paths reference the identical underlying blob; materialize an
			// independent copy so every staged torrent file has a distinct inode.
			if err := copyFileIndependent(realSrc, dst); err != nil {
				return fmt.Errorf("copy duplicate blob %s -> %s: %w", realSrc, dst, err)
			}
			continue
		}
		seenSources[realSrc] = true
		if err := os.Symlink(realSrc, dst); err != nil {
			// Windows non-admin users without Developer Mode disallow symlinks;
			// fall back to a zero-copy same-volume hardlink automatically.
			if linkErr := os.Link(realSrc, dst); linkErr != nil {
				return fmt.Errorf("link %s -> %s: symlink failed (%v) and hardlink failed (%v); on Windows enable Developer Mode or keep HF cache and OpenFace seed home on the same drive", dst, realSrc, err, linkErr)
			}
		}
	}
	return nil
}

func copyFileIndependent(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}

func isValidHex40(s string) bool {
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

func defaultProxyCacheDir() string {
	if cacheBase, err := os.UserCacheDir(); err == nil && strings.TrimSpace(cacheBase) != "" {
		return filepath.Join(cacheBase, "openface", "proxy-cache")
	}
	return filepath.Join(defaultOpenFaceHome(), "proxy-cache")
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8081", "Listen address for local HF_ENDPOINT proxy")
	var catalogAPI string
	fs.StringVar(&catalogAPI, "catalog", "https://openface.co", "OpenFace catalog API URL")
	fs.StringVar(&catalogAPI, "api", "https://openface.co", "Alias for --catalog")
	cacheDir := fs.String("cache-dir", defaultProxyCacheDir(), "Verified local cache directory (0700 private user cache by default)")
	concurrency := fs.Int("concurrency", fastfetch.DefaultConcurrency, "Parallel multi-range HTTP connections per file")
	enableP2P := fs.Bool("p2p", false, "Enable embedded BitTorrent P2P + DHT selective file engine alongside parallel WebSeeds")
	latencyPad := fs.String("latency-pad", os.Getenv("LATENCY_PAD_MS"), "Optional P2P/DHT outbound RTT padding to resist timing geolocation (e.g. 50ms-200ms)")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness public keys (hex) overriding built-in OpenFace witness pins")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow serving catalog manifests without a verified trusted Ed25519 witness signature (unsafe)")
	hfToken := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token (sent strictly to huggingface.co only)")
	forceSeed := fs.Bool("seed", false, "Automatically share verified files downloaded through this proxy back on the P2P swarm with 0 extra disk")
	noSeed := fs.Bool("no-seed", false, "Disable automatic background seeding even when `openface seed on` is enabled")
	seedHome := fs.String("seed-home", defaultSeedHome(), "State directory for background `openface seed` daemon when --seed is active")
	nf := bindNetworkFlags(fs)
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	if *forceSeed && *noSeed {
		return fmt.Errorf("--seed and --no-seed are mutually exclusive")
	}
	netCfg, netErr := nf.resolveNetworkConfig()
	if netErr != nil {
		return netErr
	}

	var trustedMap map[string]bool
	if strings.TrimSpace(*trustedWitnesses) != "" {
		parsedKeys, parseErr := manifest.ParseTrustedWitnessKeysStrict(*trustedWitnesses)
		if parseErr != nil {
			return fmt.Errorf("invalid --trusted-witnesses: %w", parseErr)
		}
		trustedMap = parsedKeys
	}
	srv, err := hfproxy.NewServerWithConfig(hfproxy.Config{
		CatalogAPI:       catalogAPI,
		CacheDir:         *cacheDir,
		AuthToken:        *hfToken,
		Concurrency:      *concurrency,
		TrustedWitnesses: trustedMap,
		AllowUnverified:  *allowUnverified,
		HFMirrors:        netCfg.HFMirrors,
		WebSeedProxyURL:  netCfg.Proxies.WebSeed,
		CatalogProxyURL:  netCfg.Proxies.Catalog,
	})
	if err != nil {
		return err
	}

	if *enableP2P {
		padMin, padMax, padErr := p2p.ParseLatencyPad(*latencyPad)
		if padErr != nil {
			return padErr
		}
		p2pCfg := p2p.Config{
			DataDir:       filepath.Join(*cacheDir, "p2p-swarm"),
			Seed:          true,
			LatencyPadMin: padMin,
			LatencyPadMax: padMax,
		}
		netCfg.applyToP2PConfig(&p2pCfg)
		eng, err := p2p.NewEngine(p2pCfg)
		if err != nil {
			return err
		}
		defer eng.Close()
		srv.P2P = eng
		fmt.Printf("[openface] embedded BitTorrent P2P + Mainline DHT engine active (automatic anti-shutdown failover enabled)\n")
	}
	if proxySummary := netCfg.redactedProxySummary(); proxySummary != "" {
		fmt.Printf("[openface] proxy routing active: %s\n", proxySummary)
	}
	if len(netCfg.HFMirrors) > 0 {
		fmt.Printf("[openface] Hugging Face mirrors active: %s\n", strings.Join(netCfg.HFMirrors, ", "))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Optional zero-copy auto-seeding of every verified file fetched via HF_ENDPOINT
	// (lets raw `strata launch`, `vllm`, `sglang`, `llama-cli -hf`, `transformers`, etc.
	// automatically share verified weights back onto the P2P swarm with 0 extra disk).
	effSeedHome := strings.TrimSpace(*seedHome)
	if effSeedHome == "" {
		effSeedHome = defaultSeedHome()
	}
	seedCfg := loadSeedConfig(effSeedHome)
	proxyAutoSeed := !*noSeed && !*allowUnverified && (*forceSeed || seedCfg.Enabled)
	if proxyAutoSeed {
		if *forceSeed && !seedCfg.Enabled {
			seedCfg.Enabled = true
			seedCfg.Prompted = true
			seedCfg.CatalogAPI = strings.TrimRight(catalogAPI, "/")
			if seedCfg.MaxUploadBytesPerS == 0 {
				seedCfg.MaxUploadBytesPerS = defaultPullSeedUploadCap
			}
			_ = saveSeedConfig(effSeedHome, seedCfg)
		}
		type proxySeedJob struct {
			entry     *catalog.Entry
			relPath   string
			cachePath string
		}
		seedJobs := make(chan proxySeedJob, 256)
		var dedupeMu sync.Mutex
		registered := make(map[string]bool)
		srv.OnVerifiedFile = func(entry *catalog.Entry, relPath, cachePath string) {
			if entry == nil || !entry.HasTorrentBlob || strings.TrimSpace(relPath) == "" || strings.TrimSpace(cachePath) == "" {
				return
			}
			key := strings.ToLower(strings.TrimSpace(entry.Manifest.InfoHashV2)) + "|" + relPath
			dedupeMu.Lock()
			if registered[key] {
				dedupeMu.Unlock()
				return
			}
			registered[key] = true
			dedupeMu.Unlock()
			select {
			case seedJobs <- proxySeedJob{entry: entry, relPath: relPath, cachePath: cachePath}:
			default:
				dedupeMu.Lock()
				delete(registered, key)
				dedupeMu.Unlock()
			}
		}
		go func() {
			daemonStarted := false
			for {
				select {
				case <-ctx.Done():
					return
				case job := <-seedJobs:
					regCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
					regErr := registerPartialPulledFileMapForSeeding(
						regCtx,
						effSeedHome,
						catalogAPI,
						job.entry,
						"",
						map[string]string{job.relPath: job.cachePath},
						nil,
					)
					cancel()
					if regErr != nil {
						key := strings.ToLower(strings.TrimSpace(job.entry.Manifest.InfoHashV2)) + "|" + job.relPath
						dedupeMu.Lock()
						delete(registered, key)
						dedupeMu.Unlock()
						fmt.Fprintf(os.Stderr, "[openface-proxy] auto-seed skipped for %s/%s: %v\n", job.entry.Manifest.RepoID, job.relPath, regErr)
						continue
					}
					if !daemonStarted {
						if pid, dErr := ensureSeedDaemonRunning(effSeedHome, "", false); dErr == nil {
							daemonStarted = true
							fmt.Printf("[openface-proxy] auto-seeding active (0 extra disk, pid=%d; stop anytime: openface seed off)\n", pid)
						} else {
							fmt.Fprintf(os.Stderr, "[openface-proxy] registered %s/%s for seeding, daemon start warning: %v\n", job.entry.Manifest.RepoID, job.relPath, dErr)
						}
					} else {
						fmt.Printf("[openface-proxy] sharing verified file on P2P swarm: %s/%s (0 extra disk)\n", job.entry.Manifest.RepoID, job.relPath)
					}
				}
			}
		}()
		fmt.Printf("[openface] proxy auto-seeding enabled (verified files shared on P2P swarm with 0 extra disk)\n")
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	fmt.Printf("[openface] drop-in HF_ENDPOINT proxy listening on http://%s (concurrency=%dx)\n", *addr, *concurrency)
	fmt.Printf("           export HF_ENDPOINT=http://%s\n", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func cmdPublish(args []string) error {
	fs := flag.NewFlagSet("publish", flag.ExitOnError)
	manifestFile := fs.String("manifest", "", "Path to signed manifest.v1.json")
	torrentFile := fs.String("torrent", "", "Path to canonical .openface.torrent")
	apiURL := fs.String("api", "http://127.0.0.1:8080", "OpenFace catalog API URL")
	token := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer publish token")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	if *manifestFile == "" || *torrentFile == "" {
		return fmt.Errorf("--manifest and --torrent are required")
	}
	mRaw, err := os.ReadFile(*manifestFile)
	if err != nil {
		return err
	}
	var m manifest.Manifest
	if err := json.Unmarshal(mRaw, &m); err != nil {
		return err
	}
	tRaw, err := os.ReadFile(*torrentFile)
	if err != nil {
		return err
	}
	if err := publishToCatalog(*apiURL, *token, &m, tRaw); err != nil {
		return err
	}
	fmt.Printf("[OK] published %s@%s (%d verified witnesses) -> %s\n", m.RepoID, m.Revision[:min(12, len(m.Revision))], m.VerifiedWitnessCount(), *apiURL)
	return nil
}

func cmdKeygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	out := fs.String("out", "openface-witness.key", "Path to write hex-encoded Ed25519 private key")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}
	pub, priv, err := manifest.GenerateKeypair()
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, []byte(hex.EncodeToString(priv)+"\n"), 0o600); err != nil {
		return err
	}
	fmt.Printf("Private key saved to %s (keep secret!)\n", *out)
	fmt.Printf("Public witness key : %s\n", hex.EncodeToString(pub))
	return nil
}

func loadPrivateKeyHex(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		return nil, err
	}
	return ed25519.PrivateKey(b), nil
}

const (
	smallFilePullThreshold int64 = 64 << 20 // 64 MiB: smaller files download concurrently in a bounded pool
	maxSmallFileWorkers          = 4
)

type pullFile struct {
	path   string
	size   int64
	sha256 string
	urls   []string
}

type pullFilesHTTPOptions struct {
	DownloadDir      string
	HFCache          bool
	ExistingBlobsDir string
	Concurrency      int
	DisableResume    bool
	AuthToken        string
	AllowLocal       bool         // Explicit opt-in ONLY when --catalog/--api targets loopback/private space
	AllowedLocalHost string       // Optional single catalog host permitted by SafeDialContext when AllowLocal is true
	ProxyURL         string       // Optional explicit WebSeed/HF proxy URL (http/https/socks5/socks5h)
	HFMirrors        []string     // Optional Hugging Face mirror base URLs appended for HF candidates
	HTTPClient       *http.Client // Optional override (tests); defaults to fastfetch.NewSafeClient(...)
	Out              io.Writer
}

func defaultHashConcurrency() int {
	n := runtime.NumCPU()
	if n > 4 {
		n = 4
	}
	if n < 1 {
		n = 1
	}
	return n
}

// validateRepoID enforces strict repo_id formatting (one or two non-empty segments matching
// [A-Za-z0-9._-]+, supporting canonical single-segment HF repos like "gpt2" or "squad" as well
// as "org/name", while rejecting '.', '..', '/', '\', ':', null/control chars) before building
// download directories or catalog API paths.
func validateRepoID(repoID string) error {
	if repoID == "" {
		return fmt.Errorf("invalid repo_id %q: expected repo or org/name", repoID)
	}
	for i := 0; i < len(repoID); i++ {
		c := repoID[i]
		if c < 0x20 || c == 0x7f || c == '\\' || c == ':' {
			return fmt.Errorf("invalid repo_id %q: contains forbidden character", repoID)
		}
	}
	parts := strings.Split(repoID, "/")
	if len(parts) != 1 && len(parts) != 2 {
		return fmt.Errorf("invalid repo_id %q: must be repo or org/name", repoID)
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, "..") {
			return fmt.Errorf("invalid repo_id %q: unsafe path segment %q", repoID, seg)
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
			if !ok {
				return fmt.Errorf("invalid repo_id %q: invalid character %q in segment %q", repoID, c, seg)
			}
		}
	}
	return nil
}

func isLocalOrPrivateURLHost(host string) bool {
	h := strings.TrimRight(strings.ToLower(strings.TrimSpace(strings.Trim(host, "[]"))), ".")
	if h == "" || strings.Contains(h, "%") || fastfetch.IsNonCanonicalIPv4Literal(h) ||
		h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		h == "local" || strings.HasSuffix(h, ".local") ||
		h == "internal" || strings.HasSuffix(h, ".internal") ||
		h == "home.arpa" || strings.HasSuffix(h, ".home.arpa") {
		return true
	}
	if ip := fastfetch.ParseHostIP(h); ip != nil {
		return fastfetch.IsBlockedIP(ip, false)
	}
	if strings.Contains(h, ":") {
		// Unparseable or non-canonical IPv6 literal (e.g. [::ffff:0169.0254.0169.0254]): fail closed.
		return true
	}
	return false
}

func normalizedURLOrigin(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(strings.Trim(u.Hostname(), "[]"))
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		return scheme + "://" + host + ":" + port
	}
	return scheme + "://" + host
}

// catalogAllowsLocalOrigin reports whether the user-configured --catalog/--api URL
// explicitly targets a loopback/private host (excluding link-local/cloud metadata IPs)
// and returns its normalized origin and hostname for allowlisting matching WebSeeds.
func catalogAllowsLocalOrigin(catalogURL string) (allowLocal bool, catalogOrigin string, catalogHost string) {
	u, err := url.Parse(strings.TrimSpace(catalogURL))
	if err != nil || u.Host == "" {
		return false, "", ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false, "", ""
	}
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(strings.Trim(u.Hostname(), "[]"))), ".")
	if host == "" || strings.Contains(host, "%") || fastfetch.IsNonCanonicalIPv4Literal(host) || !isLocalOrPrivateURLHost(host) {
		return false, "", ""
	}
	ip := fastfetch.ParseHostIP(host)
	if strings.Contains(host, ":") && ip == nil {
		return false, "", ""
	}
	if ip != nil && fastfetch.IsBlockedIP(ip, true) {
		return false, "", ""
	}
	return true, normalizedURLOrigin(u), host
}

func isValidOnionWebSeedHost(h string) bool {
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

func hasSOCKS5HProxyEnv() bool {
	for _, key := range []string{"ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"} {
		raw := strings.TrimSpace(os.Getenv(key))
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err == nil && strings.EqualFold(u.Scheme, "socks5h") && strings.TrimSpace(u.Hostname()) != "" {
			return true
		}
	}
	return false
}

func isOnionBypassedByNoProxy(host string) bool {
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		raw := strings.TrimSpace(os.Getenv(key))
		if raw == "" {
			continue
		}
		for _, entry := range strings.Split(raw, ",") {
			e := strings.TrimRight(strings.ToLower(strings.TrimSpace(entry)), ".")
			if e == "" {
				continue
			}
			if e == "*" || e == "onion" || e == ".onion" || e == host {
				return true
			}
			if strings.HasPrefix(e, ".") && strings.HasSuffix(host, e) {
				return true
			}
			if strings.HasSuffix(host, "."+e) {
				return true
			}
		}
	}
	return false
}

// isAllowedManifestWebSeed permits strictly public HTTPS WebSeed URLs (blocking loopback,
// private, CGNAT, link-local/IMDS metadata, .local/.internal/.home.arpa, and cleartext http://),
// except when allowLocal is explicitly true and the WebSeed matches the user's catalog origin,
// or when a valid Tor .onion WebSeed is used with a configured socks5h:// proxy.
func isAllowedManifestWebSeed(rawURL string, allowLocal bool, allowedLocalOrigin string) bool {
	return isAllowedManifestWebSeedWithProxy(rawURL, allowLocal, allowedLocalOrigin, "")
}

func isAllowedManifestWebSeedWithProxy(rawURL string, allowLocal bool, allowedLocalOrigin, explicitProxyURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(strings.Trim(u.Hostname(), "[]"))), ".")
	if host == "" || strings.Contains(host, "%") {
		return false
	}
	if allowLocal && allowedLocalOrigin != "" && normalizedURLOrigin(u) == allowedLocalOrigin {
		return scheme == "http" || scheme == "https"
	}
	if host == "onion" || strings.HasSuffix(host, ".onion") {
		if !isValidOnionWebSeedHost(host) || (scheme != "http" && scheme != "https") {
			return false
		}
		if isExplicitSOCKS5HProxy(explicitProxyURL) {
			return true
		}
		return hasSOCKS5HProxyEnv() && !isOnionBypassedByNoProxy(host)
	}
	if scheme != "https" {
		return false
	}
	return !isLocalOrPrivateURLHost(host)
}

func buildManifestPullFiles(entry *catalog.Entry, repoType, repoID string, hf *hfclient.Client, allowLocal bool, allowedLocalOrigin string) []pullFile {
	return buildManifestPullFilesWithOptions(entry, repoType, repoID, hf, allowLocal, allowedLocalOrigin, nil, "")
}

func buildManifestPullFilesWithOptions(entry *catalog.Entry, repoType, repoID string, hf *hfclient.Client, allowLocal bool, allowedLocalOrigin string, hfMirrors []string, webSeedProxyURL string) []pullFile {
	if entry == nil || len(entry.Manifest.Files) == 0 {
		return nil
	}
	canonRoot := torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision)
	var safeWebSeeds []string
	for _, ws := range entry.Manifest.WebSeeds {
		if isAllowedManifestWebSeedWithProxy(ws, allowLocal, allowedLocalOrigin, webSeedProxyURL) {
			safeWebSeeds = append(safeWebSeeds, strings.TrimRight(strings.TrimSpace(ws), "/"))
		}
	}
	rev := strings.TrimSpace(entry.Manifest.Revision)
	files := make([]pullFile, 0, len(entry.Manifest.Files))
	for _, f := range entry.Manifest.Files {
		urls := make([]string, 0, len(safeWebSeeds)+1+len(hfMirrors))
		seen := make(map[string]struct{}, len(safeWebSeeds)+1+len(hfMirrors))
		addURL := func(u string) {
			u = strings.TrimSpace(u)
			if u == "" {
				return
			}
			if _, dup := seen[u]; dup {
				return
			}
			seen[u] = struct{}{}
			urls = append(urls, u)
		}
		if len(hfMirrors) > 0 && rev != "" && strings.TrimSpace(f.SHA256) != "" {
			for _, mURL := range fastfetch.BuildHFMirrorFileURLs(hfMirrors, repoType, repoID, rev, f.Path) {
				addURL(mURL)
			}
		}
		for _, base := range safeWebSeeds {
			if strings.Contains(base, "/ws/") {
				addURL(base + "/" + canonRoot + "/" + f.Path)
			} else {
				addURL(base + "/" + f.Path)
			}
		}
		addURL(hf.ResolveFileURL(repoType, repoID, entry.Manifest.Revision, f.Path))
		files = append(files, pullFile{path: f.Path, size: f.SizeBytes, sha256: f.SHA256, urls: urls})
	}
	return files
}

func pullFilesHTTP(ctx context.Context, files []pullFile, opts pullFilesHTTPOptions) ([]hfclient.CacheFileSpec, int64, error) {
	if len(files) == 0 {
		return nil, 0, nil
	}
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	conc := opts.Concurrency
	if conc <= 0 {
		conc = fastfetch.DefaultConcurrency
	}

	dests := make([]string, len(files))
	smallIdxs := make([]int, 0, len(files))
	largeIdxs := make([]int, 0, len(files))
	for i, pf := range files {
		dest, err := safeJoinUnder(opts.DownloadDir, pf.path)
		if err != nil {
			return nil, 0, fmt.Errorf("unsafe remote file path %q: %w", pf.path, err)
		}
		dests[i] = dest
		if pf.size >= 0 && pf.size < smallFilePullThreshold {
			smallIdxs = append(smallIdxs, i)
		} else {
			largeIdxs = append(largeIdxs, i)
		}
	}

	sharedHTTP := opts.HTTPClient
	if sharedHTTP == nil {
		if strings.TrimSpace(opts.ProxyURL) != "" {
			var allowedHosts []string
			if opts.AllowLocal && strings.TrimSpace(opts.AllowedLocalHost) != "" {
				allowedHosts = []string{opts.AllowedLocalHost}
			}
			allowAllLocal := opts.AllowLocal && len(allowedHosts) == 0
			tr, trErr := fastfetch.NewSafeTransportWithProxyOptions(allowAllLocal, conc, opts.ProxyURL, allowedHosts...)
			if trErr != nil {
				return nil, 0, trErr
			}
			sharedHTTP = &http.Client{
				Transport:     tr,
				Timeout:       0,
				CheckRedirect: fastfetch.SafeCheckRedirect,
			}
		} else if opts.AllowLocal && strings.TrimSpace(opts.AllowedLocalHost) != "" {
			sharedHTTP = fastfetch.NewSafeClient(false, conc, opts.AllowedLocalHost)
		} else {
			sharedHTTP = fastfetch.NewSafeClient(opts.AllowLocal, conc)
		}
		defer sharedHTTP.CloseIdleConnections()
	}

	cacheSpecs := make([]hfclient.CacheFileSpec, len(files))
	var totalBytes atomic.Int64
	var outMu sync.Mutex
	completed := 0
	totalFiles := len(files)

	// tryReuseCached checks HF cache blobs (when --hf-cache) or existing local destination files.
	tryReuseCached := func(i int) (bool, error) {
		pf := files[i]
		dest := dests[i]
		if opts.HFCache && pf.sha256 != "" && opts.ExistingBlobsDir != "" {
			sha := strings.ToLower(strings.TrimSpace(pf.sha256))
			if isValidHex64(sha) {
				blobPath := filepath.Join(opts.ExistingBlobsDir, sha)
				if fi, statErr := os.Stat(blobPath); statErr == nil && fi.Mode().IsRegular() && (pf.size <= 0 || fi.Size() == pf.size) {
					if gotSHA, hashErr := sha256File(blobPath); hashErr == nil && strings.EqualFold(gotSHA, sha) {
						totalBytes.Add(fi.Size())
						cacheSpecs[i] = hfclient.CacheFileSpec{
							RelPath:             pf.path,
							LocalPath:           blobPath,
							ExpectedSHA256:      sha,
							ExpectedSize:        pf.size,
							TrustVerifiedSHA256: true,
						}
						outMu.Lock()
						completed++
						fmt.Fprintf(out, "  [%d/%d] %-45s %8.1f MB  (hf-cache hit & verified)\n",
							completed, totalFiles, pf.path, float64(fi.Size())/1e6)
						outMu.Unlock()
						return true, nil
					}
				}
			}
		}
		if pf.sha256 != "" {
			if fi, statErr := os.Stat(dest); statErr == nil && fi.Mode().IsRegular() && (pf.size <= 0 || fi.Size() == pf.size) {
				if gotSHA, hashErr := sha256File(dest); hashErr == nil && strings.EqualFold(gotSHA, pf.sha256) {
					totalBytes.Add(fi.Size())
					cacheSpecs[i] = hfclient.CacheFileSpec{
						RelPath:             pf.path,
						LocalPath:           dest,
						ExpectedSHA256:      pf.sha256,
						ExpectedSize:        pf.size,
						TrustVerifiedSHA256: true,
					}
					outMu.Lock()
					completed++
					fmt.Fprintf(out, "  [%d/%d] %-45s %8.1f MB  (cached & verified)\n",
						completed, totalFiles, pf.path, float64(fi.Size())/1e6)
					outMu.Unlock()
					return true, nil
				}
			}
		}
		return false, nil
	}

	downloadOneSequential := func(i int) error {
		if reused, err := tryReuseCached(i); reused || err != nil {
			return err
		}
		pf := files[i]
		dest := dests[i]
		outMu.Lock()
		seqNum := completed + 1
		outMu.Unlock()
		fileLabel := fmt.Sprintf("[%d/%d] %s", seqNum, totalFiles, filepath.Base(pf.path))
		prog := newProgressRenderer(out, fileLabel)
		httpMode := formatHTTPModeLabel(conc)
		var fileMirrors []string
		if strings.TrimSpace(pf.sha256) != "" {
			fileMirrors = opts.HFMirrors
		}
		res, err := fastfetch.Download(ctx, fastfetch.Options{
			URLs:            pf.urls,
			DestPath:        dest,
			ExpectedSHA256:  pf.sha256,
			ExpectedSize:    pf.size,
			HasExpectedSize: pf.size >= 0 && pf.sha256 != "",
			Concurrency:     conc,
			Resume:          !opts.DisableResume,
			DisableResume:   opts.DisableResume,
			AuthToken:       opts.AuthToken,
			ProxyURL:        opts.ProxyURL,
			HFMirrors:       fileMirrors,
			HTTPClient:      sharedHTTP,
			OnProgress: func(up fastfetch.ProgressUpdate) {
				tot := up.TotalBytes
				if tot <= 0 {
					tot = pf.size
				}
				prog.Update(up.BytesDone, tot, httpMode)
			},
		})
		prog.Finish(true)
		if err != nil {
			return fmt.Errorf("download %s: %w", pf.path, err)
		}
		totalBytes.Add(res.BytesWritten)
		cacheSpecs[i] = hfclient.CacheFileSpec{
			RelPath:             pf.path,
			LocalPath:           dest,
			ExpectedSHA256:      pf.sha256,
			ExpectedSize:        pf.size,
			TrustVerifiedSHA256: pf.sha256 != "",
		}
		resumeNote := ""
		if res.ResumedBytes > 0 {
			resumeNote = fmt.Sprintf(", resumed %s (%d chunks)", formatSeedBytes(res.ResumedBytes), res.ResumedChunks)
		}
		outMu.Lock()
		completed++
		fmt.Fprintf(out, "  [%d/%d] %-45s %8.1f MB  (%6.1f MB/s, %d chunks%s)\n",
			completed, totalFiles, pf.path, float64(res.BytesWritten)/1e6, res.BytesPerSec/1e6, res.ParallelChunks, resumeNote)
		outMu.Unlock()
		return nil
	}

	// Download multiple small files (< 64 MiB) concurrently using a bounded worker pool
	// sharing sharedHTTP and synchronized line output (no garbled concurrent TTY bars).
	if len(smallIdxs) > 1 {
		workers := maxSmallFileWorkers
		if len(smallIdxs) < workers {
			workers = len(smallIdxs)
		}
		smallConc := (conc + workers - 1) / workers
		if smallConc < 1 {
			smallConc = 1
		}
		if smallConc > conc {
			smallConc = conc
		}

		poolCtx, poolCancel := context.WithCancel(ctx)
		defer poolCancel()

		var firstErr error
		var firstErrOnce sync.Once
		recordErr := func(err error) {
			if err == nil {
				return
			}
			firstErrOnce.Do(func() {
				firstErr = err
			})
			poolCancel()
		}

		var next atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					if poolCtx.Err() != nil {
						return
					}
					pos := int(next.Add(1) - 1)
					if pos >= len(smallIdxs) {
						return
					}
					idx := smallIdxs[pos]
					if reused, err := tryReuseCached(idx); reused {
						continue
					} else if err != nil {
						recordErr(err)
						return
					}
					pf := files[idx]
					dest := dests[idx]
					var fileMirrors []string
					if strings.TrimSpace(pf.sha256) != "" {
						fileMirrors = opts.HFMirrors
					}
					res, err := fastfetch.Download(poolCtx, fastfetch.Options{
						URLs:            pf.urls,
						DestPath:        dest,
						ExpectedSHA256:  pf.sha256,
						ExpectedSize:    pf.size,
						HasExpectedSize: pf.size >= 0 && pf.sha256 != "",
						Concurrency:     smallConc,
						Resume:          !opts.DisableResume,
						DisableResume:   opts.DisableResume,
						AuthToken:       opts.AuthToken,
						ProxyURL:        opts.ProxyURL,
						HFMirrors:       fileMirrors,
						HTTPClient:      sharedHTTP,
					})
					if err != nil {
						recordErr(fmt.Errorf("download %s: %w", pf.path, err))
						return
					}
					totalBytes.Add(res.BytesWritten)
					cacheSpecs[idx] = hfclient.CacheFileSpec{
						RelPath:             pf.path,
						LocalPath:           dest,
						ExpectedSHA256:      pf.sha256,
						ExpectedSize:        pf.size,
						TrustVerifiedSHA256: pf.sha256 != "",
					}
					resumeNote := ""
					if res.ResumedBytes > 0 {
						resumeNote = fmt.Sprintf(", resumed %s (%d chunks)", formatSeedBytes(res.ResumedBytes), res.ResumedChunks)
					}
					outMu.Lock()
					completed++
					fmt.Fprintf(out, "  [%d/%d] %-45s %8.1f MB  (%6.1f MB/s, %d chunks%s)\n",
						completed, totalFiles, pf.path, float64(res.BytesWritten)/1e6, res.BytesPerSec/1e6, res.ParallelChunks, resumeNote)
					outMu.Unlock()
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, totalBytes.Load(), firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, totalBytes.Load(), err
		}
	} else if len(smallIdxs) == 1 {
		if err := downloadOneSequential(smallIdxs[0]); err != nil {
			return nil, totalBytes.Load(), err
		}
	}

	// Download large files (>= 64 MiB) one at a time with full fastfetch parallel range concurrency
	// and a dedicated live progress bar.
	for _, idx := range largeIdxs {
		if err := downloadOneSequential(idx); err != nil {
			return nil, totalBytes.Load(), err
		}
	}
	return cacheSpecs, totalBytes.Load(), nil
}

type verifyFilesSHA256Options struct {
	RequireRegularLstat bool
	SkipEmptySHA        bool
	ReadErrPrefix       string
	MismatchFmt         string
}

var sha256BufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 1<<20) // 1 MiB reusable buffer
		return &b
	},
}

func sha256FileWithBuf(path string, buf []byte) (string, error) {
	f, err := openRegularFileNonBlock(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256simd.New()
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sha256FileAbortable(ctx context.Context, path string, buf []byte, shouldAbort func() bool) (string, error) {
	f, err := openRegularFileNoFollow(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256simd.New()
	for {
		if ctx != nil && ctx.Err() != nil {
			return "", ctx.Err()
		}
		if shouldAbort != nil && shouldAbort() {
			return "", context.Canceled
		}
		n, rErr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				break
			}
			return "", rErr
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sha256File(path string) (string, error) {
	bp := sha256BufPool.Get().(*[]byte)
	defer sha256BufPool.Put(bp)
	return sha256FileWithBuf(path, *bp)
}

// verifyFilesSHA256Parallel hashes manifest files across min(4, runtime.NumCPU()) workers using
// sha256-simd and 1 MiB reusable buffers while preserving 100% deterministic lowest-index error reporting.
func verifyFilesSHA256Parallel(ctx context.Context, baseDir string, files []manifest.FileEntry, opts verifyFilesSHA256Options) error {
	if len(files) == 0 {
		return nil
	}
	type verifyJob struct {
		entry manifest.FileEntry
		full  string
	}
	jobs := make([]verifyJob, 0, len(files))
	for _, f := range files {
		if opts.SkipEmptySHA && f.SHA256 == "" {
			continue
		}
		full, jErr := safeJoinUnder(baseDir, f.Path)
		if jErr != nil {
			return fmt.Errorf("unsafe manifest file path %q: %w", f.Path, jErr)
		}
		jobs = append(jobs, verifyJob{entry: f, full: full})
	}
	if len(jobs) == 0 {
		return nil
	}

	workers := defaultHashConcurrency()
	if len(jobs) < workers {
		workers = len(jobs)
	}

	readPrefix := opts.ReadErrPrefix
	if readPrefix == "" {
		readPrefix = "missing or unreadable"
	}
	mismatchFmt := opts.MismatchFmt
	if mismatchFmt == "" {
		mismatchFmt = "CORRUPT FILE %s: got=%s want=%s"
	}

	errs := make([]error, len(jobs))
	var next atomic.Int64
	var firstErrIdx atomic.Int64
	firstErrIdx.Store(math.MaxInt64)

	recordErr := func(idx int, err error) {
		errs[idx] = err
		for {
			cur := firstErrIdx.Load()
			if int64(idx) >= cur {
				return
			}
			if firstErrIdx.CompareAndSwap(cur, int64(idx)) {
				return
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			bp := sha256BufPool.Get().(*[]byte)
			defer sha256BufPool.Put(bp)
			buf := *bp
			for {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(jobs) || int64(idx) > firstErrIdx.Load() {
					return
				}
				job := jobs[idx]
				if opts.RequireRegularLstat {
					fi, statErr := os.Lstat(job.full)
					if statErr != nil {
						recordErr(idx, fmt.Errorf("%s %s: %w", readPrefix, job.entry.Path, statErr))
						continue
					}
					if !fi.Mode().IsRegular() {
						recordErr(idx, fmt.Errorf("SECURITY: refusing non-regular file/symlink at %s", job.entry.Path))
						continue
					}
				}
				got, hErr := sha256FileAbortable(ctx, job.full, buf, func() bool {
					return int64(idx) > firstErrIdx.Load()
				})
				if hErr != nil {
					if int64(idx) > firstErrIdx.Load() && errors.Is(hErr, context.Canceled) {
						continue
					}
					if ctx != nil && ctx.Err() != nil {
						return
					}
					recordErr(idx, fmt.Errorf("%s %s: %w", readPrefix, job.entry.Path, hErr))
					continue
				}
				if !strings.EqualFold(got, job.entry.SHA256) {
					recordErr(idx, fmt.Errorf(mismatchFmt, job.entry.Path, got, job.entry.SHA256))
					continue
				}
			}
		}()
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func publishToCatalog(apiBase, publishToken string, m *manifest.Manifest, torrentBytes []byte) error {
	return publishToCatalogWithDHT(apiBase, publishToken, m, torrentBytes, nil)
}

func publishToCatalogWithDHT(apiBase, publishToken string, m *manifest.Manifest, torrentBytes []byte, priv ed25519.PrivateKey) error {
	payload := map[string]any{
		"manifest":       m,
		"torrent_base64": base64.StdEncoding.EncodeToString(torrentBytes),
	}
	if len(priv) > 0 && m != nil {
		if rec, err := dhtkeep.SignManifest(*m, priv, 0); err == nil {
			payload["dht_record"] = rec
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	u := strings.TrimRight(apiBase, "/") + "/api/v1/repos"
	req, err := http.NewRequest(http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if publishToken != "" {
		req.Header.Set("Authorization", "Bearer "+publishToken)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("POST %s returned %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func validateRepoType(raw string) (string, error) {
	rt := strings.ToLower(strings.TrimSpace(raw))
	if rt == "" {
		return "model", nil
	}
	if rt != "model" && rt != "dataset" {
		return "", fmt.Errorf("invalid --type %q (expected model or dataset)", raw)
	}
	return rt, nil
}

func selectionCoversAllManifestFiles(manifestFiles []manifest.FileEntry, selected []string) bool {
	if len(manifestFiles) == 0 {
		return false
	}
	selSet := make(map[string]bool, len(selected))
	for _, s := range selected {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(s)), "/")
		if norm != "" {
			selSet[norm] = true
		}
	}
	for _, f := range manifestFiles {
		norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(f.Path)), "/")
		if norm != "" && !selSet[norm] {
			return false
		}
	}
	return true
}

func safeJoinUnder(baseDir, relPath string) (string, error) {
	if relPath == "" || strings.HasPrefix(relPath, "/") || strings.ContainsAny(relPath, "\\\x00:") {
		return "", fmt.Errorf("invalid relative path")
	}
	if strings.TrimSpace(relPath) != relPath {
		return "", fmt.Errorf("invalid relative path: leading or trailing whitespace not allowed")
	}
	for _, r := range relPath {
		if r <= 0x1f || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == '\u2028' || r == '\u2029' {
			return "", fmt.Errorf("invalid relative path: control character not allowed")
		}
	}
	segs := strings.Split(relPath, "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid relative path segment %q", seg)
		}
		if strings.TrimSpace(seg) != seg {
			return "", fmt.Errorf("invalid relative path segment %q: leading or trailing whitespace not allowed", seg)
		}
		if strings.HasSuffix(seg, ".") {
			return "", fmt.Errorf("invalid relative path segment %q: trailing dot not allowed", seg)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		realBase = absBase
	}
	parts := append([]string{absBase}, segs...)
	target := filepath.Join(parts...)
	if !strings.HasPrefix(target, absBase+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes destination directory")
	}
	// Verify no existing intermediate directory is a symlink escaping realBase.
	cur := absBase
	for _, seg := range segs[:len(segs)-1] {
		cur = filepath.Join(cur, seg)
		if fi, statErr := os.Lstat(cur); statErr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				resolved, rErr := filepath.EvalSymlinks(cur)
				if rErr != nil || (resolved != realBase && !strings.HasPrefix(resolved, realBase+string(filepath.Separator))) {
					return "", fmt.Errorf("symlink escapes destination directory")
				}
			}
		} else {
			break
		}
	}
	return target, nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// parseFlagsFlexible inspects fs.VisitAll to auto-detect boolean flags (via IsBoolFlag())
// and reorders positional arguments after flags before parsing, so flags and positional args
// may appear in any order across every OpenFace subcommand without maintaining manual bool maps.
func parseFlagsFlexible(fs *flag.FlagSet, args []string) error {
	boolFlags := map[string]bool{
		"h":    true,
		"help": true,
	}
	fs.VisitAll(func(f *flag.Flag) {
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			boolFlags[f.Name] = true
		}
	})
	return fs.Parse(reorderFlags(args, boolFlags))
}

// reorderFlags moves positional arguments after flags so commands like
// `openface pull Qwen/Qwen3-0.6B-FP8 --out ./q --p2p` parse identically to
// `openface pull --repo Qwen/Qwen3-0.6B-FP8 --out ./q --p2p`.
func reorderFlags(args []string, boolFlags map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(a, "-") && len(a) > 1 {
			flags = append(flags, a)
			name := strings.TrimLeft(a, "-")
			if strings.Contains(name, "=") || boolFlags[name] {
				continue
			}
			if i+1 < len(args) {
				flags = append(flags, args[i+1])
				i++
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

func printSecurityWarnings(repoID string, sec manifest.SecurityAudit, out io.Writer) {
	if out == nil {
		return
	}
	if sec.HasPickleFiles {
		if strings.TrimSpace(sec.Status) != "" {
			fmt.Fprintf(out, "[SECURITY WARNING] %s contains Python pickle weight files (%s). Inspect before loading with PyTorch or prefer .safetensors/.gguf.\n",
				repoID, sec.Status)
		} else {
			fmt.Fprintf(out, "[SECURITY WARNING] %s contains Python pickle weight files. Inspect before loading with PyTorch or prefer .safetensors/.gguf.\n",
				repoID)
		}
	}
	if sec.HasPythonCode {
		if len(sec.PythonFiles) == 0 {
			fmt.Fprintf(out, "[SECURITY WARNING] %s contains custom Python (.py) file(s) used by trust_remote_code=True. Audit all .py files before executing.\n",
				repoID)
		} else {
			preview := sec.PythonFiles
			extra := ""
			if len(preview) > 5 {
				extra = fmt.Sprintf(" (+%d more)", len(preview)-5)
				preview = preview[:5]
			}
			fmt.Fprintf(out, "[SECURITY WARNING] %s contains %d custom Python file(s) (%s%s) used by trust_remote_code=True. Audit all .py files before executing.\n",
				repoID, len(sec.PythonFiles), strings.Join(preview, ", "), extra)
		}
	}
}

func verifyEntryWitness(entry *catalog.Entry, wantType, wantRepoID, wantSubset, catalogAPI, trustedCSV string, allowUnverified bool, warnOut io.Writer) error {
	if entry == nil {
		return nil
	}
	// Cryptographically bind signed manifest identity to the exact repo requested (defeats mirror repo-swap attacks).
	gotType := strings.ToLower(strings.TrimSpace(entry.Manifest.RepoType))
	if gotType == "" {
		gotType = "model"
	}
	expType := strings.ToLower(strings.TrimSpace(wantType))
	if expType == "" {
		expType = "model"
	}
	if wantRepoID != "" && (!strings.EqualFold(strings.Trim(entry.Manifest.RepoID, "/"), strings.Trim(wantRepoID, "/")) || gotType != expType) {
		return fmt.Errorf("SECURITY: rejected substituted manifest — requested %s:%s but gateway returned %s:%s",
			expType, wantRepoID, gotType, entry.Manifest.RepoID)
	}
	if (wantRepoID != "" || strings.TrimSpace(wantSubset) != "") && !strings.EqualFold(strings.TrimSpace(entry.Manifest.Subset), strings.TrimSpace(wantSubset)) {
		return fmt.Errorf("SECURITY: rejected substituted subset — requested %q but gateway returned %q",
			wantSubset, entry.Manifest.Subset)
	}

	var trustedKeys map[string]bool
	var enforce bool
	if strings.TrimSpace(trustedCSV) != "" {
		var parseErr error
		trustedKeys, parseErr = manifest.ParseTrustedWitnessKeysStrict(trustedCSV)
		if parseErr != nil {
			return fmt.Errorf("invalid --trusted-witnesses: %w", parseErr)
		}
		enforce = true
	} else {
		trustedKeys, enforce = manifest.ResolveTrustedWitnessKeys(catalogAPI, "")
	}
	if enforce {
		witnessID, ok := entry.Manifest.VerifyTrustedWitness(trustedKeys)
		if ok {
			if warnOut != nil {
				fmt.Fprintf(warnOut, "[openface] Ed25519 witness verified (%s) for %s\n", witnessID, entry.Manifest.RepoID)
			}
			return nil
		}
		if allowUnverified {
			if warnOut != nil {
				fmt.Fprintf(warnOut, "[SECURITY WARNING] proceeding without trusted Ed25519 witness signature for %s (--allow-unverified)\n", entry.Manifest.RepoID)
			}
			return nil
		}
		if entry.Manifest.HasInvalidAttestation() {
			return fmt.Errorf("SECURITY: rejected manifest for %s — invalid/tampered Ed25519 witness signature detected (pass --allow-unverified to override)", entry.Manifest.RepoID)
		}
		return fmt.Errorf("SECURITY: rejected manifest for %s — no valid Ed25519 signature from a trusted witness%s", entry.Manifest.RepoID, formatUntrustedWitnessHint(entry.Manifest))
	}
	if !allowUnverified && entry.Manifest.HasInvalidAttestation() {
		return fmt.Errorf("SECURITY: rejected manifest for %s — invalid/tampered Ed25519 witness signature detected (pass --allow-unverified to override)", entry.Manifest.RepoID)
	}
	return nil
}

// formatUntrustedWitnessHint inspects the manifest's cryptographically valid (but unpinned)
// Ed25519 witness keys and formats an actionable hint so operators know what key(s) to pass
// to --trusted-witnesses.
func formatUntrustedWitnessHint(m manifest.Manifest) string {
	digest, err := m.CanonicalDigest()
	if err != nil || len(m.Attestations) == 0 {
		return " (manifest is unsigned; override with --trusted-witnesses or --allow-unverified)"
	}
	limit := len(m.Attestations)
	if limit > manifest.MaxAttestations {
		limit = manifest.MaxAttestations
	}
	seen := make(map[string]bool)
	var keys []string
	var labeled []string
	for _, att := range m.Attestations[:limit] {
		pk, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !ok || !manifest.VerifyAttestationWithDigest(att, digest) {
			continue
		}
		k := hex.EncodeToString(pk[:])
		if seen[k] {
			continue
		}
		seen[k] = true
		keys = append(keys, k)
		lbl := manifest.DisplayWitnessLabel(att)
		if lbl != "" {
			labeled = append(labeled, fmt.Sprintf("%s (%s)", k, lbl))
		} else {
			labeled = append(labeled, k)
		}
	}
	if len(keys) == 0 {
		return " (manifest has 0 valid witness keys; override with --trusted-witnesses or --allow-unverified)"
	}
	sort.Strings(keys)
	sort.Strings(labeled)
	return fmt.Sprintf(" (manifest signed by witness key(s): %s; pin with --trusted-witnesses %s or override with --allow-unverified)",
		strings.Join(labeled, ", "), strings.Join(keys, ","))
}

func verifyManifestAgainstHF(ctx context.Context, hf *hfclient.Client, repoType, repoID string, m manifest.Manifest) error {
	if strings.TrimSpace(m.Revision) == "" {
		return fmt.Errorf("SECURITY: cannot cross-check %s against Hugging Face — manifest revision is empty", repoID)
	}
	upstream := make(map[string]hfclient.TreeEntry)
	if len(m.IncludePrefixes) > 0 {
		for _, pref := range m.IncludePrefixes {
			partTree, err := hf.FetchRepoTreePrefix(ctx, repoType, repoID, m.Revision, pref)
			if err != nil {
				return fmt.Errorf("SECURITY: upstream Hugging Face cross-check failed for %s@%s (%s): %w", repoID, m.Revision, pref, err)
			}
			for _, te := range partTree {
				upstream[strings.TrimPrefix(te.Path, "/")] = te
			}
		}
	} else {
		tree, err := hf.FetchRepoTree(ctx, repoType, repoID, m.Revision)
		if err != nil {
			return fmt.Errorf("SECURITY: upstream Hugging Face cross-check failed for %s@%s: %w", repoID, m.Revision, err)
		}
		for _, te := range tree {
			upstream[strings.TrimPrefix(te.Path, "/")] = te
		}
	}
	for _, f := range m.Files {
		rel := strings.TrimPrefix(f.Path, "/")
		te, ok := upstream[rel]
		if !ok {
			return fmt.Errorf("SECURITY: upstream Hugging Face cross-check mismatch — file %q not found in %s@%s", rel, repoID, m.Revision)
		}
		upSize := hfclient.EntrySize(te)
		if upSize != f.SizeBytes {
			return fmt.Errorf("SECURITY: upstream Hugging Face size mismatch for %s (manifest=%d upstream=%d)", rel, f.SizeBytes, upSize)
		}
		if te.LFS != nil && te.LFS.OID != "" {
			if f.SHA256 == "" || !strings.EqualFold(te.LFS.OID, f.SHA256) {
				return fmt.Errorf("SECURITY: upstream Hugging Face LFS SHA-256 mismatch for %s (manifest=%s upstream=%s)", rel, f.SHA256, te.LFS.OID)
			}
		}
	}
	return nil
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
