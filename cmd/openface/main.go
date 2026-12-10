// Command openface is the unified CLI for packing, verifying, fast-pulling,
// streaming-indexing, cache-seeding, running distributed workers, syncing mirrors,
// and serving drop-in HF_ENDPOINT proxies over the OpenFace protocol.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/fastfetch"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/hfproxy"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/seeder"
	"github.com/openface-ai/openface/pkg/torrentpack"
	"github.com/openface-ai/openface/pkg/worker"
)

const version = "0.2.3"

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
	case "index-hf":
		err = cmdIndexHF(os.Args[2:])
	case "seed-hf-cache":
		err = cmdSeedHFCache(os.Args[2:])
	case "serve":
		err = cmdServe(os.Args[2:])
	case "worker":
		err = cmdWorker(os.Args[2:])
	case "mirror-sync":
		err = cmdMirrorSync(os.Args[2:])
	case "publish":
		err = cmdPublish(os.Args[2:])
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
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`openface — Decentralized AI Archiver, Verified Puller & Drop-In Hub Proxy (openface.co)

Usage:
  openface <command> [flags]

Commands:
  pull           Download a verified model/dataset via BitTorrent v2 P2P or parallel WebSeeds
  serve          Start drop-in local HF_ENDPOINT proxy (export HF_ENDPOINT=http://127.0.0.1:8081)
  pack           Deterministically pack a local directory into Hybrid BT v1+v2 .torrent + manifest
  verify         Verify .torrent infohashes, Ed25519 witness signatures, and file SHA-256 checksums
  index-hf       Zero-disk streaming indexer (supports --include-prefix, --subset, --max-archive-size)
  seed-hf-cache  Scan ~/.cache/huggingface/hub and generate zero-copy canonical torrents for existing downloads
  worker         Run a distributed zero-disk witness indexer worker polling /api/v1/archive/jobs/claim
  mirror-sync    Clone the full OpenFace catalog snapshot (+ optional .torrent blobs) for independent mirroring
  keygen         Generate an Ed25519 witness keypair for signing OpenFace manifests
  version        Print version info

Run "openface <command> -h" for detailed flags.
`)
}

func cmdPull(args []string) error {
	fs := flag.NewFlagSet("pull", flag.ExitOnError)
	repoID := fs.String("repo", "", "Repository ID (e.g. Qwen/Qwen3-0.6B-FP8)")
	repoType := fs.String("type", "model", "model or dataset")
	subset := fs.String("subset", "", "Optional v0.2 archive subset label (e.g. eng_Latn)")
	catalogAPI := fs.String("catalog", "https://openface.co", "OpenFace catalog API URL")
	outDir := fs.String("out", "", "Destination directory (defaults to ./<repo-name>)")
	concurrency := fs.Int("concurrency", fastfetch.DefaultConcurrency, "Parallel HTTP range connections per file")
	useP2P := fs.Bool("p2p", false, "Use embedded BitTorrent P2P + DHT + WebSeed swarm download")
	token := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token for WebSeed fallback")
	if err := fs.Parse(reorderFlags(args, map[string]bool{"p2p": true, "h": true, "help": true})); err != nil {
		return err
	}
	if *repoID == "" && fs.NArg() > 0 {
		*repoID = fs.Arg(0)
	}
	if *repoID == "" {
		return fmt.Errorf("--repo is required (e.g. openface pull Qwen/Qwen3-0.6B-FP8)")
	}
	if *outDir == "" {
		base := strings.ReplaceAll(*repoID, "/", "--")
		if *subset != "" {
			base += "--" + torrentpack.SanitizeSubsetLabel(*subset)
		}
		*outDir = filepath.Join(".", base)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(*catalogAPI, "/")
	metaClient := &http.Client{Timeout: 30 * time.Second}
	entryURL := fmt.Sprintf("%s/api/v1/repos/%s/%s", apiBase, *repoType, *repoID)
	if strings.TrimSpace(*subset) != "" {
		entryURL += "?subset=" + url.QueryEscape(strings.TrimSpace(*subset))
	}
	var entry *catalog.Entry
	if req, err := http.NewRequestWithContext(ctx, http.MethodGet, entryURL, nil); err == nil {
		if resp, err := metaClient.Do(req); err == nil {
			if resp.StatusCode == http.StatusOK {
				var e catalog.Entry
				if json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&e) == nil {
					entry = &e
				}
			}
			resp.Body.Close()
		}
	}

	if entry != nil && entry.Manifest.Security.HasPickleFiles {
		fmt.Fprintf(os.Stderr, "[SECURITY WARNING] %s contains Python pickle weight files (%s). Inspect before loading with PyTorch or prefer safetensors.\n",
			entry.Manifest.RepoID, entry.Manifest.Security.Status)
	}

	// Mode A: Native embedded BitTorrent P2P + WebSeed swarm pull
	if *useP2P && entry != nil && entry.HasTorrentBlob {
		fmt.Printf("[openface] joining P2P swarm for %s (seeders=%d, health=%s)...\n", *repoID, entry.SeederCount, entry.Health)
		var tBytes []byte
		if tReq, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/v1/torrents/%s.torrent", apiBase, entry.Manifest.InfoHashV2), nil); err == nil {
			if r, err := metaClient.Do(tReq); err == nil {
				if r.StatusCode == http.StatusOK {
					raw, _ := io.ReadAll(io.LimitReader(r.Body, 32<<20))
					if _, gotV2, verr := torrentpack.VerifyTorrentInfoHashes(raw); verr == nil && strings.EqualFold(gotV2, entry.Manifest.InfoHashV2) {
						tBytes = raw
					}
				}
				r.Body.Close()
			}
		}
		eng, err := p2p.NewEngine(p2p.Config{DataDir: *outDir, Seed: true})
		if err != nil {
			return err
		}
		defer eng.Close()

		t0 := time.Now()
		tor, err := eng.DownloadRepo(ctx, tBytes, entry.Manifest.MagnetURI, func(done, total int64, peers int) {
			pct := 0.0
			if total > 0 {
				pct = float64(done) * 100 / float64(total)
			}
			mbps := float64(done) / 1e6 / maxFloat(time.Since(t0).Seconds(), 0.1)
			fmt.Printf("\r  [p2p] %.1f%% (%d / %d MB) | %.1f MB/s | %d peers   ", pct, done/1e6, total/1e6, mbps, peers)
		})
		fmt.Println()
		if err != nil {
			return err
		}
		// Defense in depth: verify every downloaded file's exact SHA-256 against the immutable manifest.
		if len(entry.Manifest.Files) > 0 {
			downloadBase := filepath.Join(*outDir, tor.Name())
			if _, statErr := os.Stat(downloadBase); statErr != nil {
				downloadBase = *outDir
			}
			for _, f := range entry.Manifest.Files {
				if f.SHA256 == "" {
					continue
				}
				fp, jErr := safeJoinUnder(downloadBase, f.Path)
				if jErr != nil {
					return fmt.Errorf("unsafe manifest file path %q: %w", f.Path, jErr)
				}
				got, hErr := sha256File(fp)
				if hErr != nil {
					return fmt.Errorf("post-P2P verify read %s: %w", f.Path, hErr)
				}
				if !strings.EqualFold(got, f.SHA256) {
					return fmt.Errorf("post-P2P SHA-256 mismatch for %s (got=%s want=%s)", f.Path, got, f.SHA256)
				}
			}
		}
		fmt.Printf("[OK] P2P download complete & SHA-256 verified into %s\n", *outDir)
		return nil
	}
	if *useP2P {
		fmt.Printf("[openface] notice: %s is not yet indexed with a verified .torrent on %s; falling back to SHA-256 verified parallel HTTP pull\n", *repoID, apiBase)
	}

	// Mode B: Parallel Multi-Range WebSeed accelerated pull with mandatory SHA-256 verification
	type pullFile struct {
		path   string
		size   int64
		sha256 string
		urls   []string
	}
	var files []pullFile
	hf := hfclient.NewClient(*token)

	if entry != nil && len(entry.Manifest.Files) > 0 {
		canonRoot := torrentpack.CanonicalSubsetName(entry.Manifest.RepoID, entry.Manifest.Subset, entry.Manifest.Revision)
		for _, f := range entry.Manifest.Files {
			var urls []string
			for _, ws := range entry.Manifest.WebSeeds {
				base := strings.TrimRight(ws, "/")
				if strings.Contains(base, "/ws/") {
					urls = append(urls, base+"/"+canonRoot+"/"+f.Path)
				} else {
					urls = append(urls, base+"/"+f.Path)
				}
			}
			urls = append(urls, hf.ResolveFileURL(*repoType, *repoID, entry.Manifest.Revision, f.Path))
			files = append(files, pullFile{path: f.Path, size: f.SizeBytes, sha256: f.SHA256, urls: urls})
		}
	} else {
		// Fall back to Hugging Face file tree metadata + parallel range acceleration.
		fmt.Printf("[openface] fetching file tree for %s via Hugging Face metadata...\n", *repoID)
		meta, err := hf.FetchRepoMeta(ctx, *repoType, *repoID)
		if err != nil {
			return err
		}
		rev := meta.SHA
		if rev == "" {
			rev = "main"
		}
		tree, err := hf.FetchRepoTree(ctx, *repoType, *repoID, rev)
		if err != nil {
			return err
		}
		for _, te := range tree {
			sha := ""
			if te.LFS != nil {
				sha = te.LFS.OID
			}
			files = append(files, pullFile{
				path:   te.Path,
				size:   te.Size,
				sha256: sha,
				urls:   []string{hf.ResolveFileURL(*repoType, *repoID, rev, te.Path)},
			})
		}
	}

	fmt.Printf("[openface] fast-pulling %d files (%dx parallel range streams) -> %s\n", len(files), *concurrency, *outDir)
	totalStart := time.Now()
	var totalBytes int64
	for i, pf := range files {
		dest, err := safeJoinUnder(*outDir, pf.path)
		if err != nil {
			return fmt.Errorf("unsafe remote file path %q: %w", pf.path, err)
		}
		// Resume / idempotency: skip already-present files whose size & SHA-256 verify intact.
		if pf.sha256 != "" {
			if fi, statErr := os.Stat(dest); statErr == nil && fi.Mode().IsRegular() && (pf.size <= 0 || fi.Size() == pf.size) {
				if gotSHA, hashErr := sha256File(dest); hashErr == nil && strings.EqualFold(gotSHA, pf.sha256) {
					totalBytes += fi.Size()
					fmt.Printf("  [%d/%d] %-45s %8.1f MB  (cached & verified)\n",
						i+1, len(files), pf.path, float64(fi.Size())/1e6)
					continue
				}
			}
		}
		res, err := fastfetch.Download(ctx, fastfetch.Options{
			URLs:           pf.urls,
			DestPath:       dest,
			ExpectedSHA256: pf.sha256,
			Concurrency:    *concurrency,
			AuthToken:      *token,
		})
		if err != nil {
			return fmt.Errorf("download %s: %w", pf.path, err)
		}
		totalBytes += res.BytesWritten
		fmt.Printf("  [%d/%d] %-45s %8.1f MB  (%6.1f MB/s, %d chunks)\n",
			i+1, len(files), pf.path, float64(res.BytesWritten)/1e6, res.BytesPerSec/1e6, res.ParallelChunks)
	}
	elapsed := time.Since(totalStart)
	avgMBs := float64(totalBytes) / 1e6 / maxFloat(elapsed.Seconds(), 0.01)
	fmt.Printf("[OK] verified & pulled %.1f MB in %s (avg %.1f MB/s) -> %s\n",
		float64(totalBytes)/1e6, elapsed.Round(time.Millisecond), avgMBs, *outDir)
	return nil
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
	pollSec := fs.Int("poll-seconds", 15, "Queue poll interval in seconds")
	once := fs.Bool("once", false, "Process at most one job and exit")
	if err := fs.Parse(args); err != nil {
		return err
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

func cmdMirrorSync(args []string) error {
	fs := flag.NewFlagSet("mirror-sync", flag.ExitOnError)
	upstream := fs.String("upstream", "https://openface.co", "Upstream OpenFace API URL to clone")
	dataDir := fs.String("data-dir", "./mirror-data", "Local mirror catalog directory")
	withTorrents := fs.Bool("with-torrents", true, "Also mirror raw .torrent blobs for indexed repositories")
	if err := fs.Parse(args); err != nil {
		return err
	}

	base := strings.TrimRight(strings.TrimSpace(*upstream), "/")
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return fmt.Errorf("--upstream must use http:// or https:// (got %q)", *upstream)
	}
	store, err := catalog.NewStore(*dataDir)
	if err != nil {
		return err
	}

	httpClient := &http.Client{Timeout: 60 * time.Second}
	fmt.Printf("[openface] fetching catalog snapshot from %s/api/v1/snapshot/catalog.jsonl...\n", base)
	resp, err := httpClient.Get(base + "/api/v1/snapshot/catalog.jsonl")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("snapshot HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 100<<20))
	if err != nil {
		return err
	}
	n, err := store.ImportSnapshotJSONL(raw)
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
	rev := fs.String("rev", "local", "Git commit revision hash")
	lic := fs.String("license", "unknown", "License SPDX identifier (e.g. Apache-2.0, MIT)")
	tier := fs.Int("tier", 1, "Archival tier (0=Noah's Ark Core, 1=High-Value, 2=On-Demand)")
	webseed := fs.String("webseed", "", "Optional BEP-19 HTTP WebSeed base URL")
	outDir := fs.String("out", ".", "Output directory for .torrent and manifest JSON")
	signKey := fs.String("sign-key", "", "Optional Ed25519 private key file (hex) to attest the manifest")
	witnessID := fs.String("witness-id", "local-witness", "Witness identifier used with --sign-key")
	publishURL := fs.String("publish", "", "Optional OpenFace API URL to publish manifest + .torrent")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *repoID == "" {
		*repoID = "local/" + filepath.Base(filepath.Clean(*dir))
	}
	var webSeeds []string
	if *webseed != "" {
		webSeeds = append(webSeeds, *webseed)
	}

	canonName := torrentpack.CanonicalRepoName(*repoID, *rev)
	fmt.Printf("[openface] packing %s (%s) -> canonical name %s\n", *dir, *repoID, canonName)

	packRes, err := torrentpack.PackDirectory(*dir, torrentpack.PackOptions{
		Name:     canonName,
		WebSeeds: webSeeds,
		Comment:  fmt.Sprintf("OpenFace canonical archive of %s@%s", *repoID, *rev),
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

	m := &manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         *repoID,
		RepoType:       *repoType,
		Revision:       *rev,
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

	if *signKey != "" {
		priv, err := loadPrivateKeyHex(*signKey)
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
		if err := publishToCatalog(*publishURL, os.Getenv("OPENFACE_PUBLISH_TOKEN"), m, packRes.TorrentBytes); err != nil {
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
	if err := fs.Parse(args); err != nil {
		return err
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
		if tv2 != "" && tv2 != m.InfoHashV2 {
			return fmt.Errorf("MISMATCH: torrent infohash_v2=%s != manifest=%s", tv2, m.InfoHashV2)
		}
		if tv1 != "" && m.InfoHashV1 != "" && tv1 != m.InfoHashV1 {
			return fmt.Errorf("MISMATCH: torrent infohash_v1=%s != manifest=%s", tv1, m.InfoHashV1)
		}
		witnesses := m.VerifiedWitnessCount()
		fmt.Printf("[OK] manifest repo=%s@%s security=%s verified_witnesses=%d/%d\n",
			m.RepoID, m.Revision, m.Security.Status, witnesses, len(m.Attestations))

		if *dataDir != "" {
			for _, f := range m.Files {
				full := filepath.Join(*dataDir, filepath.FromSlash(f.Path))
				got, err := sha256File(full)
				if err != nil {
					return fmt.Errorf("missing or unreadable %s: %w", f.Path, err)
				}
				if got != f.SHA256 {
					return fmt.Errorf("CORRUPT FILE %s: got=%s want=%s", f.Path, got, f.SHA256)
				}
			}
			fmt.Printf("[OK] verified SHA-256 checksums for all %d files in %s\n", len(m.Files), *dataDir)
		}
	}
	return nil
}

func cmdIndexHF(args []string) error {
	fs := flag.NewFlagSet("index-hf", flag.ExitOnError)
	repoID := fs.String("repo", "", "Hugging Face repo ID (e.g. Qwen/Qwen3-0.6B-FP8 or HuggingFaceFW/fineweb-2)")
	repoType := fs.String("type", "model", "model or dataset")
	rev := fs.String("rev", "main", "Branch or exact commit SHA")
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
	signKey := fs.String("sign-key", "", "Optional Ed25519 witness key file")
	witnessID := fs.String("witness-id", "openface-worker", "Witness ID")
	if err := fs.Parse(args); err != nil {
		return err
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
	scopeDesc := fmt.Sprintf("%s@%s", *repoType, *rev)
	if len(prefixes) > 0 {
		scopeDesc += fmt.Sprintf(" prefixes=%s", *includePrefix)
	}
	if maxArchiveBytes > 0 {
		scopeDesc += fmt.Sprintf(" max-archive=%s", *maxArchiveSizeStr)
	}
	fmt.Printf("[openface] zero-disk streaming index of %s (%s)...\n", *repoID, scopeDesc)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	_, err := client.StreamIndexPartitions(ctx, hfclient.IndexOptions{
		RepoType:        *repoType,
		RepoID:          *repoID,
		Revision:        *rev,
		Tier:            *tier,
		IncludePrefixes: prefixes,
		Subset:          *subset,
		MaxArchiveSize:  maxArchiveBytes,
		PartNumber:      *partNum,
		WebSeedGateway:  *webseedGW,
		OnPartitionStart: func(partIdx, partTotal int, subsetName string, fileCount int, totalBytes int64) {
			if partTotal > 1 || subsetName != "" {
				fmt.Printf("[openface] archive partition %d/%d subset=%q (%d files, %.2f GB)\n",
					partIdx, partTotal, subsetName, fileCount, float64(totalBytes)/1e9)
			}
		},
		OnFileStart: func(path string, size int64, index, total int) {
			fmt.Printf("  [%d/%d] streaming %s (%.2f MB)...\n", index, total, path, float64(size)/1e6)
		},
		OnFileProgress: func(path string, done, total int64, bps float64) {
			pct := float64(done) * 100 / maxFloat(float64(total), 1)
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
				if err := publishToCatalog(*publishURL, *publishToken, res.Manifest, res.Pack.TorrentBytes); err != nil {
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
	outDir := fs.String("out", "./openface-cache-torrents", "Output directory for generated .torrent files and zero-copy symlink tree")
	apiURL := fs.String("api", "https://openface.co", "OpenFace catalog API URL for swarm matching and heartbeats")
	webseedGW := fs.String("webseed-gateway", "https://openface.co", "BEP-19 WebSeed redirector gateway URL")
	seedLive := fs.Bool("seed", false, "Start zero-copy embedded BitTorrent/DHT seeder + live swarm heartbeats (Ctrl+C to stop)")
	includeUnverified := fs.Bool("include-unverified", false, "Also seed local snapshots that do not match a verified openface.co archive (off by default to prevent seeding partial/unindexed copies)")
	listenPort := fs.Int("listen-port", 6881, "BitTorrent TCP/UDP listen port when --seed is enabled (0 = ephemeral)")
	peerID := fs.String("peer-id", os.Getenv("OPENFACE_PEER_ID"), "Optional seeder node identifier for heartbeats")
	region := fs.String("region", "global", "Geographic region label for heartbeats (e.g. us-east, eu-central)")
	publishURL := fs.String("publish", "", "Optional OpenFace API URL to publish manifests + torrents")
	publishToken := fs.String("publish-token", os.Getenv("OPENFACE_PUBLISH_TOKEN"), "Optional Bearer publish token")
	signKey := fs.String("sign-key", "", "Optional Ed25519 witness key file when using --publish")
	witnessID := fs.String("witness-id", "hf-cache-witness", "Witness ID when using --sign-key")
	dryRun := fs.Bool("dry-run", false, "Only list discovered cached repos without hashing")
	if err := fs.Parse(args); err != nil {
		return err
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(strings.TrimSpace(*apiURL), "/")
	gwBase := strings.TrimRight(strings.TrimSpace(*webseedGW), "/")
	httpClient := &http.Client{Timeout: 15 * time.Second}
	hf := hfclient.NewClient("")

	type packedCacheItem struct {
		snap         hfclient.CachedSnapshot
		pack         *torrentpack.PackResult
		matchedSwarm bool
	}
	var ready []packedCacheItem
	seenHashes := make(map[string]bool)
	corruptedCount := 0

	for i, s := range snaps {
		fmt.Printf("[%d/%d] packing cached %s@%s (zero-copy dereferenced)...\n", i+1, len(snaps), s.RepoID, s.Revision)
		var webSeeds []string
		if gwBase != "" {
			webSeeds = append(webSeeds, fmt.Sprintf("%s/ws/%s/%s/%s/", gwBase, s.RepoType, s.RepoID, s.Revision))
		}
		webSeeds = append(webSeeds, hf.ResolveBaseURL(s.RepoType, s.RepoID, s.Revision))

		packRes, err := torrentpack.PackDirectory(s.SnapshotPath, torrentpack.PackOptions{
			Name:     torrentpack.CanonicalRepoName(s.RepoID, s.Revision),
			WebSeeds: webSeeds,
		})
		if err != nil {
			fmt.Printf("  skipped (%v)\n", err)
			continue
		}

		// Offline corruption check: verify every LFS blob's SHA-256 matches its HF content-addressed blob filename!
		if blobProblems := hfclient.VerifySnapshotBlobIntegrity(s.SnapshotPath, packRes.Files); len(blobProblems) > 0 {
			corruptedCount++
			fmt.Printf("  [CORRUPTED BLOB DETECTED — SKIPPED] %s has damaged/tampered local shards: %s\n",
				s.RepoID, strings.Join(blobProblems, "; "))
			continue
		}

		if seenHashes[packRes.InfoHashV2] {
			fmt.Printf("  [DUPLICATE ACROSS CACHES — SKIPPED] identical infohash_v2=%s already staged\n", packRes.InfoHashV2[:16]+"...")
			continue
		}

		// Cross-check against OpenFace catalog to verify bit-identical swarm match vs partial/mismatched cache.
		matched := false
		statusLabel := "UNINDEXED LOCAL"
		corruptedAgainstCatalog := false
		if apiBase != "" {
			lookupURL := fmt.Sprintf("%s/api/v1/repos/%s/%s", apiBase, s.RepoType, s.RepoID)
			if req, err := http.NewRequestWithContext(ctx, http.MethodGet, lookupURL, nil); err == nil {
				if resp, err := httpClient.Do(req); err == nil {
					if resp.StatusCode == http.StatusOK {
						var e catalog.Entry
						if json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&e) == nil && e.HasTorrentBlob {
							if strings.EqualFold(e.Manifest.InfoHashV2, packRes.InfoHashV2) {
								matched = true
								statusLabel = "SWARM MATCH"
							} else {
								statusLabel, corruptedAgainstCatalog = diagnoseCacheMismatch(s.Revision, packRes.Files, e.Manifest)
							}
						}
					}
					resp.Body.Close()
				}
			}
		}
		if corruptedAgainstCatalog {
			corruptedCount++
			fmt.Printf("  [%s — SKIPPED] refusing to seed or export corrupted/tampered cache for %s\n", statusLabel, s.RepoID)
			continue
		}

		seenHashes[packRes.InfoHashV2] = true
		tPath := filepath.Join(*outDir, packRes.Name+".openface.torrent")
		if err := os.WriteFile(tPath, packRes.TorrentBytes, 0o644); err != nil {
			return err
		}
		fmt.Printf("  -> %s [%s] (%.1f MB, infohash_v2=%s)\n", tPath, statusLabel, float64(packRes.TotalBytes)/1e6, packRes.InfoHashV2[:16]+"...")
		ready = append(ready, packedCacheItem{snap: s, pack: packRes, matchedSwarm: matched})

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
			m := &manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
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
			if err := publishToCatalog(*publishURL, *publishToken, m, packRes.TorrentBytes); err != nil {
				fmt.Printf("  publish warning: %v\n", err)
			}
		}
	}
	fmt.Printf("[OK] wrote %d canonical torrents to %s (skipped corrupted=%d)\n", len(ready), *outDir, corruptedCount)

	if !*seedLive {
		if len(ready) > 0 {
			fmt.Printf("Tip: re-run with --seed to actively seed verified cached repos with 0 extra disk bytes:\n  openface seed-hf-cache --out %s --seed\n", *outDir)
		}
		return nil
	}

	// By default when connected to a catalog API, seed ONLY cryptographically matched OpenFace
	// archives so partial/unindexed local caches never waste upload bandwidth or pollute DHT.
	var toSeed []packedCacheItem
	for _, item := range ready {
		if item.matchedSwarm || *includeUnverified || apiBase == "" {
			toSeed = append(toSeed, item)
		}
	}
	if len(toSeed) == 0 {
		fmt.Printf("[openface-hf-seeder] 0 local snapshots matched verified archives on %s (pass --include-unverified to seed unindexed local caches anyway)\n", apiBase)
		return nil
	}

	// Stage zero-copy symlink tree under <outDir>/seed-links/<CanonicalRepoName>/ so
	// ~/.cache/huggingface/hub is NEVER modified and zero weight bytes are duplicated.
	seedRoot := filepath.Join(*outDir, "seed-links")
	if err := os.MkdirAll(seedRoot, 0o755); err != nil {
		return err
	}
	for _, item := range toSeed {
		if err := stageZeroCopySymlinkTree(item.snap.SnapshotPath, filepath.Join(seedRoot, item.pack.Name), item.pack.Files); err != nil {
			return fmt.Errorf("stage zero-copy tree for %s: %w", item.snap.RepoID, err)
		}
	}

	eng, err := p2p.NewEngine(p2p.Config{
		DataDir:    seedRoot,
		ListenPort: *listenPort,
		Seed:       true,
	})
	if err != nil {
		return err
	}
	defer eng.Close()

	var matchedHashes []string
	activeCount := 0
	for _, item := range toSeed {
		t, err := eng.SeedExistingLocal(item.pack.TorrentBytes)
		if err != nil {
			fmt.Printf("  [seed] skipped %s: %v\n", item.snap.RepoID, err)
			continue
		}
		activeCount++
		pct := 0.0
		if t.Length() > 0 {
			pct = float64(t.BytesCompleted()) * 100 / float64(t.Length())
		}
		fmt.Printf("[openface-hf-seeder] seeding %s (%.1f%% verified on disk, 0 extra bytes copied)\n", item.pack.Name, pct)
		if item.matchedSwarm {
			matchedHashes = append(matchedHashes, item.pack.InfoHashV2)
		}
	}
	if activeCount == 0 {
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
		if apiBase == "" || len(matchedHashes) == 0 {
			return
		}
		body, _ := json.Marshal(map[string]any{
			"peer_id":    pid,
			"region":     *region,
			"infohashes": matchedHashes,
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
	fmt.Printf("[openface-hf-seeder] live zero-copy seeding %d cached repos (%d verified swarm matches on %s) on port %d — press Ctrl+C to stop\n",
		activeCount, len(matchedHashes), apiBase, *listenPort)

	ticker := time.NewTicker(3 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n[openface-hf-seeder] shutting down cleanly...")
			return nil
		case <-ticker.C:
			sendHB()
			st := eng.Stats()
			fmt.Printf("[openface-hf-seeder] active=%d peers=%d uploaded=%.1f MB\n",
				st.ActiveTorrents, st.ConnectedPeers, float64(st.BytesWritten)/1e6)
		}
	}
}

func diagnoseCacheMismatch(localRev string, localFiles []torrentpack.PackedFile, verified manifest.Manifest) (string, bool) {
	if verified.Revision != "" && localRev != "" && !strings.EqualFold(localRev, verified.Revision) {
		return fmt.Sprintf("DIFFERENT REVISION (local=%s vs verified=%s)", localRev[:min(12, len(localRev))], verified.Revision[:min(12, len(verified.Revision))]), false
	}
	wantByPath := make(map[string]string, len(verified.Files))
	for _, f := range verified.Files {
		wantByPath[f.Path] = strings.ToLower(f.SHA256)
	}
	var badFiles []string
	for _, lf := range localFiles {
		if wantSHA, ok := wantByPath[lf.Path]; ok && wantSHA != "" && !strings.EqualFold(lf.SHA256Hex, wantSHA) {
			badFiles = append(badFiles, lf.Path)
		}
	}
	if len(badFiles) > 0 {
		return fmt.Sprintf("CORRUPTED / MODIFIED FILE (%s)", strings.Join(badFiles[:min(3, len(badFiles))], ", ")), true
	}
	if len(localFiles) != len(verified.Files) {
		return fmt.Sprintf("INCOMPLETE CACHE (%d/%d files)", len(localFiles), len(verified.Files)), false
	}
	return "HASH MISMATCH", false
}

// stageZeroCopySymlinkTree constructs <targetRoot>/<file> symlinks pointing directly to each
// resolved file inside snapshotDir so BitTorrent reads existing HF cache blobs with zero disk copy
// and never writes metadata or .pad files inside ~/.cache/huggingface/hub.
func stageZeroCopySymlinkTree(snapshotDir, targetRoot string, files []torrentpack.PackedFile) error {
	absSnap, err := filepath.Abs(snapshotDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(targetRoot, 0o755); err != nil {
		return err
	}
	for _, f := range files {
		src := filepath.Join(absSnap, filepath.FromSlash(f.Path))
		realSrc, err := filepath.EvalSymlinks(src)
		if err != nil {
			realSrc = src
		}
		dst, err := safeJoinUnder(targetRoot, f.Path)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		_ = os.Remove(dst)
		if err := os.Symlink(realSrc, dst); err != nil {
			return err
		}
	}
	return nil
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8081", "Listen address for local HF_ENDPOINT proxy")
	catalogAPI := fs.String("catalog", "https://openface.co", "OpenFace catalog API URL")
	cacheDir := fs.String("cache-dir", filepath.Join(os.TempDir(), "openface-proxy-cache"), "Verified local cache directory")
	concurrency := fs.Int("concurrency", fastfetch.DefaultConcurrency, "Parallel multi-range HTTP connections per file")
	enableP2P := fs.Bool("p2p", false, "Enable embedded BitTorrent P2P + DHT selective file engine alongside parallel WebSeeds")
	hfToken := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token (sent strictly to huggingface.co only)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	srv, err := hfproxy.NewServer(*catalogAPI, *cacheDir, nil)
	if err != nil {
		return err
	}
	srv.Concurrency = *concurrency
	srv.AuthToken = *hfToken

	if *enableP2P {
		eng, err := p2p.NewEngine(p2p.Config{
			DataDir: filepath.Join(*cacheDir, "p2p-swarm"),
			Seed:    true,
		})
		if err != nil {
			return err
		}
		defer eng.Close()
		srv.P2P = eng
		fmt.Printf("[openface] embedded BitTorrent P2P + Mainline DHT engine active (automatic anti-shutdown failover enabled)\n")
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
	if err := fs.Parse(args); err != nil {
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
	if err := fs.Parse(args); err != nil {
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

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func publishToCatalog(apiBase, publishToken string, m *manifest.Manifest, torrentBytes []byte) error {
	payload := map[string]any{
		"manifest":       m,
		"torrent_base64": base64.StdEncoding.EncodeToString(torrentBytes),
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

func safeJoinUnder(baseDir, relPath string) (string, error) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	cleaned := filepath.Clean(filepath.FromSlash("/" + relPath))
	cleaned = strings.TrimPrefix(cleaned, string(filepath.Separator))
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("invalid relative path")
	}
	target := filepath.Join(absBase, cleaned)
	if !strings.HasPrefix(target, absBase+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes destination directory")
	}
	return target, nil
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

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
