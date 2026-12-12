// Command openface-api runs the lightweight openface.co Catalog, Swarm Health,
// BEP-19 302 WebSeed Redirector, Distributed Worker Queue, Live BEP-15 Tracker Scraper,
// Trusted Witness Enforcement, Mirror Sync, and Web Gateway server.
// Zero model weights ever transit or reside on this server.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/torrentpack"
	"github.com/openface-ai/openface/pkg/tracker"
)

type apiConfig struct {
	trustedWitnesses  map[string]bool
	publishToken      string
	adminToken        string
	readOnly          bool
	trustProxy        bool
	trustedProxyCIDRs []*net.IPNet
	trustCloudflare   bool
	upstreamHF        string
}

func main() {
	addr := flag.String("addr", envOr("OPENFACE_ADDR", ":8080"), "HTTP listen address")
	dataDir := flag.String("data-dir", envOr("OPENFACE_DATA_DIR", "./data"), "Catalog persistence directory")
	seedFile := flag.String("seed-file", envOr("OPENFACE_SEED_FILE", "./spec/seed_tier0_noahs_ark.json"), "Initial Tier-0 Noah's Ark seed JSON")
	webDir := flag.String("web-dir", envOr("OPENFACE_WEB_DIR", "./web"), "Static frontend directory for openface.co")
	upstreamMirror := flag.String("upstream-mirror", envOr("OPENFACE_UPSTREAM_MIRROR", ""), "Optional upstream OpenFace URL to continuously mirror")
	scrapeTrackers := flag.Bool("scrape-trackers", envOr("OPENFACE_SCRAPE_TRACKERS", "false") == "true", "Periodically scrape public BEP-15 UDP trackers for live global seeder counts")
	trustedCSV := flag.String("trusted-witnesses", envOr("OPENFACE_TRUSTED_WITNESSES", ""), "Comma-separated Ed25519 public keys (hex) authorized to publish verified manifests")
	publishToken := flag.String("publish-token", envOr("OPENFACE_PUBLISH_TOKEN", ""), "Optional Bearer token authorizing trusted workers to claim jobs and publish manifests")
	adminToken := flag.String("admin-token", envOr("OPENFACE_ADMIN_TOKEN", ""), "Optional separate Bearer token for admin PATCH/DELETE (falls back to --publish-token if unset)")
	readOnly := flag.Bool("read-only", envOr("OPENFACE_READ_ONLY", "false") == "true", "Disable write endpoints (auto-enabled when --upstream-mirror is set)")
	insecureDev := flag.Bool("insecure-dev-mode", envOr("OPENFACE_INSECURE_DEV_MODE", "false") == "true", "Allow unauthenticated publish/worker endpoints for local development only")
	trustProxy := flag.Bool("trust-proxy", envOr("OPENFACE_TRUST_PROXY", "false") == "true", "Trust reverse-proxy forwarded IP headers from Caddy/nginx (enable behind reverse proxy)")
	trustedProxyCSV := flag.String("trusted-proxy-cidrs", envOr("OPENFACE_TRUSTED_PROXY_CIDRS", "127.0.0.0/8,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"), "Comma-separated CIDRs permitted to supply X-Real-IP/X-Forwarded-For when --trust-proxy is enabled")
	trustCloudflare := flag.Bool("trust-cloudflare", envOr("OPENFACE_TRUST_CLOUDFLARE", "false") == "true", "Trust CF-Connecting-IP header (enable ONLY when behind Cloudflare orange-cloud proxy)")
	flag.Parse()

	store, err := catalog.NewStore(*dataDir)
	if err != nil {
		log.Fatalf("failed to open catalog store: %v", err)
	}
	defer func() {
		if err := store.Flush(); err != nil {
			log.Printf("[openface-api] flush warning on shutdown: %v", err)
		}
	}()
	if *seedFile != "" {
		if n, err := store.SeedFromFile(*seedFile); err != nil {
			log.Printf("[openface-api] seed notice (%s): %v", *seedFile, err)
		} else if n > 0 {
			log.Printf("[openface-api] seeded %d Tier-0 Noah's Ark entries from %s", n, *seedFile)
		}
	}

	parsedWitnesses, keyErr := manifest.ParseTrustedWitnessKeysStrict(*trustedCSV)
	if keyErr != nil {
		log.Fatalf("invalid --trusted-witnesses configuration: %v", keyErr)
	}
	isMirror := strings.TrimSpace(*upstreamMirror) != ""
	effectiveReadOnly := *readOnly || isMirror
	if !effectiveReadOnly && strings.TrimSpace(*publishToken) == "" && !*insecureDev {
		// Fail closed by default: never treat a replayable public manifest attestation as sole publish
		// authorization. Require --publish-token (optionally paired with --trusted-witnesses) or --insecure-dev-mode.
		effectiveReadOnly = true
		log.Printf("[openface-api] no --publish-token configured: failing closed in READ-ONLY mode (set OPENFACE_PUBLISH_TOKEN or pass --insecure-dev-mode for local dev)")
	}
	var proxyCIDRs []*net.IPNet
	if *trustProxy {
		proxyCIDRs = parseCIDRs(strings.Split(*trustedProxyCSV, ","))
	}

	cfg := apiConfig{
		trustedWitnesses:  parsedWitnesses,
		publishToken:      strings.TrimSpace(*publishToken),
		adminToken:        strings.TrimSpace(*adminToken),
		readOnly:          effectiveReadOnly,
		trustProxy:        *trustProxy,
		trustedProxyCIDRs: proxyCIDRs,
		trustCloudflare:   *trustCloudflare,
		upstreamHF:        "https://huggingface.co",
	}
	if len(cfg.trustedWitnesses) > 0 || cfg.publishToken != "" || cfg.readOnly {
		log.Printf("[openface-api] publish protection ACTIVE (trusted_witnesses=%d token_set=%v admin_split=%v read_only=%v)",
			len(cfg.trustedWitnesses), cfg.publishToken != "", cfg.adminToken != "", cfg.readOnly)
	} else {
		log.Printf("[openface-api] WARNING: running in --insecure-dev-mode (unauthenticated publish/worker endpoints enabled)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var bgWG sync.WaitGroup
	if isMirror {
		mirrorWitnesses := cfg.trustedWitnesses
		enforceMirrorWitness := len(mirrorWitnesses) > 0
		if !enforceMirrorWitness && manifest.IsOfficialGatewayURL(*upstreamMirror) {
			mirrorWitnesses = manifest.DefaultTrustedWitnessSet()
			enforceMirrorWitness = true
		}
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			runMirrorSyncLoop(ctx, store, strings.TrimRight(*upstreamMirror, "/"), mirrorWitnesses, enforceMirrorWitness)
		}()
	}
	if *scrapeTrackers {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			runTrackerScrapeLoop(ctx, store)
		}()
	}

	handler := buildRouter(store, *webDir, cfg)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1 MiB
	}

	go func() {
		<-ctx.Done()
		log.Printf("[openface-api] shutting down gracefully...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	displayAddr := *addr
	if strings.HasPrefix(displayAddr, ":") {
		displayAddr = "127.0.0.1" + displayAddr
	}
	log.Printf("[openface-api] openface.co gateway + catalog API listening on http://%s (data=%s web=%s)",
		displayAddr, *dataDir, *webDir)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
	stop()
	bgWG.Wait()
}

func buildRouter(store *catalog.Store, webDir string, cfg apiConfig) http.Handler {
	mux := http.NewServeMux()
	jobsLimiter := newRateLimiter(5, time.Minute)
	hbLimiter := newRateLimiter(60, time.Minute)
	pubLimiter := newRateLimiter(60, time.Minute)
	snapshotLimiter := newRateLimiter(30, time.Minute)
	torrentLimiter := newRateLimiter(180, time.Minute)
	padLimiter := newRateLimiter(600, time.Minute)

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":               "ok",
			"service":              "openface-api",
			"version":              "0.3.5",
			"publish_auth_enabled": cfg.readOnly || len(cfg.trustedWitnesses) > 0 || cfg.publishToken != "",
			"read_only":            cfg.readOnly,
			"time":                 time.Now().UTC(),
		})
	})

	mux.HandleFunc("/api/v1/mirrors", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=60")
		mirrors := mirror.ListMirrors(os.Getenv("OPENFACE_EXTRA_MIRRORS"))
		writeJSON(w, http.StatusOK, map[string]any{
			"count":    len(mirrors),
			"trackers": torrentpack.DefaultTrackers,
			"items":    mirrors,
		})
	})

	// BEP-19 Multi-File WebSeed 302 Redirector (0 bytes proxied through openface.co!).
	// Standard BitTorrent clients (qBittorrent, Transmission, anacrolix/torrent) request:
	//   GET /ws/{model|dataset}/{org}/{repo}/{rev}/{canonical_torrent_root}/{file_path...}
	// Only redirects actively verified catalog entries (returning 404 for unindexed or delisted repos).
	mux.HandleFunc("/ws/", func(w http.ResponseWriter, r *http.Request) {
		handleWebSeedRedirect(w, r, store, cfg, padLimiter)
	})

	mux.HandleFunc("/api/v1/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=10")
		writeJSON(w, http.StatusOK, store.Stats())
	})

	mux.HandleFunc("/api/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		st := store.Stats()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "openface_total_repos %d\n", st.TotalRepos)
		fmt.Fprintf(w, "openface_total_models %d\n", st.TotalModels)
		fmt.Fprintf(w, "openface_total_datasets %d\n", st.TotalDatasets)
		fmt.Fprintf(w, "openface_total_bytes %d\n", st.TotalBytes)
		fmt.Fprintf(w, "openface_endangered_repos %d\n", st.EndangeredCount)
		fmt.Fprintf(w, "openface_vulnerable_repos %d\n", st.VulnerableCount)
		fmt.Fprintf(w, "openface_immortal_repos %d\n", st.ImmortalCount)
		fmt.Fprintf(w, "openface_active_seed_nodes %d\n", st.ActiveSeedNodes)
		fmt.Fprintf(w, "openface_max_swarm_seeders %d\n", st.MaxSwarmSeeders)
		fmt.Fprintf(w, "openface_active_swarm_seeders %d\n", st.ActiveSwarmSeeders)
		fmt.Fprintf(w, "openface_active_swarm_leechers %d\n", st.ActiveSwarmLeechers)
		fmt.Fprintf(w, "openface_queued_jobs %d\n", st.QueuedJobs)
		fmt.Fprintf(w, "openface_tier0_coverage_pct %d\n", st.Tier0CoveragePct)
	})

	mux.HandleFunc("/api/v1/witnesses", func(w http.ResponseWriter, r *http.Request) {
		list := store.ListWitnesses()
		writeJSON(w, http.StatusOK, map[string]any{
			"count": len(list),
			"items": list,
		})
	})

	mux.HandleFunc("/api/v1/repos", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			q := r.URL.Query()
			tier := -1
			if ts := q.Get("tier"); ts != "" {
				if v, err := strconv.Atoi(ts); err == nil {
					tier = v
				}
			}
			limit := 100
			if ls := q.Get("limit"); ls != "" {
				if v, err := strconv.Atoi(ls); err == nil && v > 0 && v <= 500 {
					limit = v
				}
			}
			offset := 0
			if osStr := q.Get("offset"); osStr != "" {
				if v, err := strconv.Atoi(osStr); err == nil && v >= 0 {
					offset = v
				}
			} else if ps := q.Get("page"); ps != "" {
				if v, err := strconv.Atoi(ps); err == nil && v >= 1 {
					offset = (v - 1) * limit
				}
			}
			status := q.Get("status")
			if status == "" && (q.Get("verified") == "true" || q.Get("verified") == "1") {
				status = "verified"
			}
			var minBytes, maxBytes int64
			switch strings.ToLower(strings.TrimSpace(q.Get("size"))) {
			case "lt10g":
				maxBytes = 10_000_000_000
			case "10g-50g":
				minBytes = 10_000_000_000
				maxBytes = 50_000_000_000
			case "50g-250g":
				minBytes = 50_000_000_000
				maxBytes = 250_000_000_000
			case "gt250g":
				minBytes = 250_000_000_000
			}
			if v, err := strconv.ParseInt(q.Get("min_bytes"), 10, 64); err == nil && v > 0 {
				minBytes = v
			}
			if v, err := strconv.ParseInt(q.Get("max_bytes"), 10, 64); err == nil && v > 0 {
				maxBytes = v
			}
			slim := q.Get("slim") == "1" || strings.EqualFold(q.Get("slim"), "true")
			includeSlices := q.Get("include_slices") == "1" || strings.EqualFold(q.Get("include_slices"), "true")
			officialOnly := q.Get("official") == "1" || strings.EqualFold(q.Get("official"), "true")
			dedupe := q.Get("dedupe") == "1" || strings.EqualFold(q.Get("dedupe"), "true")
			pageRes := store.SearchPaginated(catalog.QueryFilters{
				Query:         q.Get("q"),
				RepoType:      q.Get("type"),
				Status:        status,
				Health:        q.Get("health"),
				Tier:          tier,
				License:       q.Get("license"),
				Tag:           q.Get("tag"),
				Org:           q.Get("org"),
				Format:        q.Get("format"),
				MinBytes:      minBytes,
				MaxBytes:      maxBytes,
				OfficialOnly:  officialOnly,
				DedupeRepos:   dedupe,
				Slim:          slim,
				IncludeSlices: includeSlices,
				SortBy:        q.Get("sort"),
				Limit:         limit,
				Offset:        offset,
			})
			w.Header().Set("Cache-Control", "public, max-age=10")
			writeJSON(w, http.StatusOK, pageRes)

		case http.MethodPost:
			if cfg.readOnly {
				writeError(w, http.StatusForbidden, "gateway is running in read-only mirror mode")
				return
			}
			if !pubLimiter.allow(clientIP(r, cfg)) {
				writeError(w, http.StatusTooManyRequests, "rate limit exceeded for publishing")
				return
			}
			// Fast pre-decode auth rejection whenever write auth is configured (prevents 25 MiB pre-auth
			// JSON DoS and blocks unauthenticated replay of public witnessed manifests before parsing).
			if (cfg.publishToken != "" || len(cfg.trustedWitnesses) > 0) && !checkBearerToken(r, cfg.publishToken) {
				writeError(w, http.StatusForbidden, "publish requires valid Bearer publish token")
				return
			}
			var req struct {
				Manifest      manifest.Manifest `json:"manifest"`
				TorrentBase64 string            `json:"torrent_base64"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 25<<20)).Decode(&req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid JSON payload: "+err.Error())
				return
			}
			if len(req.Manifest.Attestations) > manifest.MaxAttestations {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("manifest exceeds maximum %d attestations", manifest.MaxAttestations))
				return
			}
			if req.Manifest.HasInvalidAttestation() {
				writeError(w, http.StatusBadRequest, "manifest contains an invalid, tampered, or non-canonical/small-order Ed25519 attestation")
				return
			}
			if !authorizePublish(r, &req.Manifest, cfg) {
				writeError(w, http.StatusForbidden, "publish requires valid Bearer publish token and trusted Ed25519 witness signature")
				return
			}
			var tBytes []byte
			if req.TorrentBase64 != "" {
				var err error
				tBytes, err = base64.StdEncoding.DecodeString(req.TorrentBase64)
				if err != nil {
					writeError(w, http.StatusBadRequest, "invalid torrent_base64: "+err.Error())
					return
				}
			}
			entry, err := store.UpsertManifest(req.Manifest, tBytes)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusCreated, entry)

		default:
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/api/v1/repos/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/repos/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 || parts[1] == "" {
			writeError(w, http.StatusBadRequest, "expected /api/v1/repos/{model|dataset}/{org/repo}")
			return
		}
		repoType, repoID := parts[0], parts[1]
		subset := strings.TrimSpace(r.URL.Query().Get("subset"))

		switch r.Method {
		case http.MethodGet:
			entry, ok := store.GetSubset(repoType, repoID, subset)
			if !ok {
				writeError(w, http.StatusNotFound, "repository not found in OpenFace catalog")
				return
			}
			writeJSON(w, http.StatusOK, entry)

		case http.MethodPatch:
			if cfg.readOnly {
				writeError(w, http.StatusForbidden, "gateway is running in read-only mirror mode")
				return
			}
			if !pubLimiter.allow(clientIP(r, cfg)) {
				writeError(w, http.StatusTooManyRequests, "admin rate limit exceeded")
				return
			}
			// Fail closed: PATCH requires configured OPENFACE_ADMIN_TOKEN (or OPENFACE_PUBLISH_TOKEN if unset).
			if !checkAdminToken(r, cfg) {
				writeError(w, http.StatusForbidden, "PATCH requires valid Bearer admin token")
				return
			}
			var req struct {
				Tier    *int    `json:"tier"`
				Summary *string `json:"summary"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid JSON payload")
				return
			}
			if req.Tier == nil && req.Summary == nil {
				writeError(w, http.StatusBadRequest, "provide at least one of tier or summary")
				return
			}
			entry, err := store.UpdateMetadata(repoType, repoID, subset, req.Tier, req.Summary)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			if entry == nil {
				writeError(w, http.StatusNotFound, "repository not found in OpenFace catalog")
				return
			}
			writeJSON(w, http.StatusOK, entry)

		case http.MethodDelete:
			if cfg.readOnly {
				writeError(w, http.StatusForbidden, "gateway is running in read-only mirror mode")
				return
			}
			if !pubLimiter.allow(clientIP(r, cfg)) {
				writeError(w, http.StatusTooManyRequests, "admin rate limit exceeded")
				return
			}
			// Fail closed: DELETE requires configured OPENFACE_ADMIN_TOKEN (or OPENFACE_PUBLISH_TOKEN if unset).
			if !checkAdminToken(r, cfg) {
				writeError(w, http.StatusForbidden, "DELETE requires valid Bearer admin token")
				return
			}
			deleted, err := store.Delete(repoType, repoID, subset)
			if err != nil {
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
			if !deleted {
				writeError(w, http.StatusNotFound, "repository not found in OpenFace catalog")
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"status":    "delisted",
				"repo_type": repoType,
				"repo_id":   repoID,
				"subset":    subset,
				"note":      "Removed from this gateway's editorial index and WebSeed redirector only; independent P2P swarms and volunteer disks are unaffected.",
			})

		default:
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/api/v1/torrents/", func(w http.ResponseWriter, r *http.Request) {
		if !torrentLimiter.allow(clientIP(r, cfg)) {
			writeError(w, http.StatusTooManyRequests, "torrent download rate limit exceeded")
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/api/v1/torrents/")
		hash := strings.ToLower(strings.TrimSuffix(name, ".torrent"))
		if !isHex64(hash) {
			writeError(w, http.StatusBadRequest, "invalid infohash_v2 (expected 64 lowercase hex characters)")
			return
		}
		data, err := store.ReadTorrentBytes(hash)
		if err != nil {
			writeError(w, http.StatusNotFound, "torrent blob not yet uploaded for this infohash")
			return
		}
		w.Header().Set("Content-Type", "application/x-bittorrent")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.torrent"`, hash))
		w.Header().Set("Cache-Control", "public, max-age=86400, immutable")
		w.Header().Set("ETag", fmt.Sprintf(`"%s"`, hash))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
	})

	mux.HandleFunc("/api/v1/swarm/endangered", func(w http.ResponseWriter, r *http.Request) {
		limit := 50
		if ls := r.URL.Query().Get("limit"); ls != "" {
			if v, err := strconv.Atoi(ls); err == nil && v > 0 && v <= 500 {
				limit = v
			}
		}
		verifiedOnly := r.URL.Query().Get("verified") == "true" || r.URL.Query().Get("verified") == "1"
		items := store.Search(catalog.QueryFilters{
			Tier:         -1,
			VerifiedOnly: verifiedOnly,
			SortBy:       "endangered",
			Limit:        limit,
		})
		writeJSON(w, http.StatusOK, map[string]any{
			"strategy": "endangered-first",
			"count":    len(items),
			"items":    items,
		})
	})

	mux.HandleFunc("/api/v1/swarm/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		srcIP := clientIP(r, cfg)
		if !hbLimiter.allow(srcIP) {
			writeError(w, http.StatusTooManyRequests, "heartbeat rate limit exceeded")
			return
		}
		var req struct {
			PeerID            string                `json:"peer_id"`
			Region            string                `json:"region"`
			InfoHashes        []string              `json:"infohashes"`
			Slices            []catalog.SliceReport `json:"slices,omitempty"`
			SyncingInfoHashes []string              `json:"syncing_infohashes,omitempty"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid heartbeat payload")
			return
		}
		updated := store.RecordHeartbeatV3(req.PeerID, req.Region, srcIP, req.InfoHashes, req.Slices, req.SyncingInfoHashes)
		writeJSON(w, http.StatusOK, map[string]any{
			"status":          "recorded",
			"peer_id":         req.PeerID,
			"matched_entries": updated,
		})
	})

	mux.HandleFunc("/api/v1/archive/jobs/claim", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if cfg.readOnly {
			writeError(w, http.StatusForbidden, "gateway is running in read-only mirror mode")
			return
		}
		if !pubLimiter.allow(clientIP(r, cfg)) {
			writeError(w, http.StatusTooManyRequests, "worker rate limit exceeded")
			return
		}
		if !authorizeWorker(r, cfg) {
			writeError(w, http.StatusForbidden, "worker claim requires valid Bearer publish token")
			return
		}
		var req struct {
			WorkerID string `json:"worker_id"`
		}
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req)
		if req.WorkerID == "" {
			req.WorkerID = "anonymous-worker"
		}
		job, ok := store.ClaimNextArchiveJob(req.WorkerID)
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeJSON(w, http.StatusOK, job)
	})

	mux.HandleFunc("/api/v1/archive/jobs/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		if cfg.readOnly {
			writeError(w, http.StatusForbidden, "gateway is running in read-only mirror mode")
			return
		}
		if !pubLimiter.allow(clientIP(r, cfg)) {
			writeError(w, http.StatusTooManyRequests, "worker rate limit exceeded")
			return
		}
		if !authorizeWorker(r, cfg) {
			writeError(w, http.StatusForbidden, "worker completion requires valid Bearer publish token")
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/archive/jobs/")
		if !strings.HasSuffix(rest, "/complete") {
			writeError(w, http.StatusNotFound, "expected /api/v1/archive/jobs/{id}/complete")
			return
		}
		jobID := strings.TrimSuffix(rest, "/complete")
		var req struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON")
			return
		}
		job, err := store.CompleteArchiveJob(jobID, req.Status, req.Error)
		if err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, job)
	})

	mux.HandleFunc("/api/v1/archive/jobs", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			jobs := store.ListArchiveJobs(50)
			writeJSON(w, http.StatusOK, map[string]any{
				"count": len(jobs),
				"items": jobs,
			})
		case http.MethodPost:
			if cfg.readOnly {
				writeError(w, http.StatusForbidden, "archive submissions are disabled on read-only mirrors")
				return
			}
			srcIP := clientIP(r, cfg)
			if !jobsLimiter.allow(srcIP) {
				writeError(w, http.StatusTooManyRequests, "archive submission rate limit exceeded; please retry in a minute")
				return
			}
			var req struct {
				RepoURL     string `json:"repo_url"`
				RepoID      string `json:"repo_id"`
				RepoType    string `json:"repo_type"`
				Revision    string `json:"revision"`
				SubmittedBy string `json:"submitted_by"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
				writeError(w, http.StatusBadRequest, "invalid JSON")
				return
			}
			repoType, repoID := normalizeHFInput(req.RepoType, req.RepoID, req.RepoURL)
			job, err := store.SubmitArchiveJobFromSource(repoType, repoID, req.Revision, req.SubmittedBy, srcIP)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusCreated, job)
		default:
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})

	mux.HandleFunc("/api/v1/snapshot/catalog.jsonl", func(w http.ResponseWriter, r *http.Request) {
		if !snapshotLimiter.allow(clientIP(r, cfg)) {
			writeError(w, http.StatusTooManyRequests, "snapshot export rate limit exceeded; retry shortly")
			return
		}
		data, err := store.ExportSnapshotJSONL()
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="openface-catalog-snapshot.jsonl"`)
		w.Header().Set("Cache-Control", "public, max-age=60")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
	})

	if webDir != "" {
		if fi, err := os.Stat(webDir); err == nil && fi.IsDir() {
			mux.Handle("/", serveStaticBuffered(webDir))
		}
	}

	return withSecurityHeaders(withCORS(withLogging(mux)))
}

// handleWebSeedRedirect translates standard BEP-19 multi-file WebSeed requests:
//   GET /ws/{type}/{org}/{repo}/{rev}/{torrent_root}/{file_path...}
// into a zero-bandwidth HTTP 302 redirect directly to Hugging Face's CDN resolve URL,
// strictly gated on active verified catalog entries (prevents open redirects and honors takedowns).
// For legacy BitTorrent v1 clients (e.g. Ubuntu 24.04 transmission-cli 4.0.5) that request
// BEP-47 alignment padding files (.pad/<len>) over HTTP WebSeed, it synthetically streams
// zero bytes with full RFC 7233 Range / 206 Partial Content support so boundary pieces succeed.
func handleWebSeedRedirect(w http.ResponseWriter, r *http.Request, store *catalog.Store, cfg apiConfig, padLimiter *rateLimiter) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/ws/")
	parts := strings.SplitN(trimmed, "/", 6)
	if len(parts) < 6 {
		http.Error(w, "expected /ws/{model|dataset}/{org}/{repo}/{rev}/{torrent_root}/{file_path}", http.StatusBadRequest)
		return
	}
	repoType, org, repo, rev, _, filePath := parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]
	if repoType != "model" && repoType != "dataset" {
		http.Error(w, "invalid repo type", http.StatusBadRequest)
		return
	}
	if !isSafeSegment(org) || !isSafeSegment(repo) || !isSafeSegment(rev) {
		http.Error(w, "invalid repository identifier", http.StatusBadRequest)
		return
	}
	if strings.Contains(filePath, "..") || strings.ContainsAny(filePath, "\\\r\n?#") || filePath == "" {
		http.Error(w, "invalid file path", http.StatusBadRequest)
		return
	}

	// Only serve or redirect repositories currently active and verified in this gateway's catalog.
	maxPadLen := maxBEP47PadBytes
	if store != nil {
		repoMaxPad, ok := store.MaxPadLengthForRepo(repoType, org+"/"+repo, rev)
		if !ok {
			http.NotFound(w, r)
			return
		}
		if repoMaxPad > 0 && repoMaxPad < maxPadLen {
			maxPadLen = repoMaxPad
		}
	}

	// Synthesize BEP-47/BEP-52 zero-byte alignment padding files (.pad/<len>) with RFC 7233 Range
	// support so v1-only WebSeed clients (such as Ubuntu 24.04 transmission-cli 4.0.5) pass piece
	// verification on file boundaries without hitting 404.
	if strings.HasPrefix(filePath, ".pad/") {
		padLen, ok := parsePadLength(strings.TrimPrefix(filePath, ".pad/"))
		if !ok || padLen > maxPadLen {
			http.NotFound(w, r)
			return
		}
		if padLimiter != nil && !padLimiter.allow(clientIP(r, cfg)) {
			http.Error(w, "pad webseed rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "public, max-age=86400, immutable")
		w.Header().Set("X-OpenFace-WebSeed", "bep47-pad-zeros")
		http.ServeContent(w, r, "pad", time.Time{}, &zeroReadSeeker{size: padLen})
		return
	}

	base := strings.TrimRight(cfg.upstreamHF, "/")
	var target string
	if repoType == "dataset" {
		target = fmt.Sprintf("%s/datasets/%s/%s/resolve/%s/%s", base, url.PathEscape(org), url.PathEscape(repo), url.PathEscape(rev), escapePathSegments(filePath))
	} else {
		target = fmt.Sprintf("%s/%s/%s/resolve/%s/%s", base, url.PathEscape(org), url.PathEscape(repo), url.PathEscape(rev), escapePathSegments(filePath))
	}

	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.Header().Set("X-OpenFace-WebSeed", "bep19-redirect")
	http.Redirect(w, r, target, http.StatusFound)
}

const maxBEP47PadBytes int64 = 32 << 20 // 32 MiB upper bound (canonical piece length max is 32 MiB)

func parsePadLength(raw string) (int64, bool) {
	if raw == "" || len(raw) > 10 {
		return 0, false
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || n > maxBEP47PadBytes {
		return 0, false
	}
	return n, true
}

// zeroReadSeeker is an allocation-free io.ReadSeeker yielding N zero bytes (0x00)
// for RFC 7233 Range / 206 Partial Content synthesis of BEP-47 .pad/<len> files.
type zeroReadSeeker struct {
	size int64
	off  int64
}

func (z *zeroReadSeeker) Read(p []byte) (int, error) {
	if z.off >= z.size {
		return 0, io.EOF
	}
	rem := z.size - z.off
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	clear(p)
	z.off += int64(len(p))
	return len(p), nil
}

func (z *zeroReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = z.off + offset
	case io.SeekEnd:
		next = z.size + offset
	default:
		return 0, fmt.Errorf("invalid whence %d", whence)
	}
	if next < 0 {
		return 0, fmt.Errorf("negative seek offset %d", next)
	}
	z.off = next
	return next, nil
}

func isSafeSegment(s string) bool {
	if s == "" || len(s) > 200 || strings.Contains(s, "..") {
		return false
	}
	return !strings.ContainsAny(s, "/\\?#@\r\n\t ")
}

func escapePathSegments(p string) string {
	segs := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

func authorizePublish(r *http.Request, m *manifest.Manifest, cfg apiConfig) bool {
	if cfg.readOnly {
		return false
	}
	if len(cfg.trustedWitnesses) == 0 && cfg.publishToken == "" {
		return true
	}
	// Never treat a replayable public manifest attestation as sole publish authorization:
	// ALWAYS require a valid Bearer publish token whenever publish auth is configured.
	if !checkBearerToken(r, cfg.publishToken) {
		return false
	}
	// When trustedWitnesses is configured, ALSO require a valid canonical Ed25519 signature
	// from a trusted witness and reject manifests containing any invalid/tampered attestation.
	if len(cfg.trustedWitnesses) > 0 {
		if m == nil || m.HasInvalidAttestation() {
			return false
		}
		_, ok := m.VerifyTrustedWitness(cfg.trustedWitnesses)
		return ok
	}
	return true
}

func checkAdminToken(r *http.Request, cfg apiConfig) bool {
	secret := cfg.adminToken
	if secret == "" {
		secret = cfg.publishToken
	}
	return checkBearerToken(r, secret)
}

func authorizeWorker(r *http.Request, cfg apiConfig) bool {
	if cfg.readOnly {
		return false
	}
	if len(cfg.trustedWitnesses) == 0 && cfg.publishToken == "" {
		return true
	}
	return checkBearerToken(r, cfg.publishToken)
}

func checkBearerToken(r *http.Request, secret string) bool {
	if secret == "" {
		return false
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(auth, "Bearer ") {
		return false
	}
	provided := strings.TrimPrefix(auth, "Bearer ")
	return subtle.ConstantTimeCompare([]byte(provided), []byte(secret)) == 1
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

func parseKeySet(csv string) map[string]bool {
	out := make(map[string]bool)
	for _, raw := range strings.Split(csv, ",") {
		k := strings.ToLower(strings.TrimSpace(raw))
		if len(k) == 64 {
			out[k] = true
		}
	}
	return out
}

// Simple fixed-window per-IP rate limiter (zero external deps).
type rateLimiter struct {
	mu      sync.Mutex
	limit   int
	window  time.Duration
	buckets map[string]*ipBucket
}

type ipBucket struct {
	count int
	reset time.Time
}

func newRateLimiter(limit int, window time.Duration) *rateLimiter {
	return &rateLimiter{
		limit:   limit,
		window:  window,
		buckets: make(map[string]*ipBucket),
	}
}

func rateLimitKey(ipStr string) string {
	ipStr = strings.TrimSpace(ipStr)
	if host, _, err := net.SplitHostPort(ipStr); err == nil {
		ipStr = host
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return ipStr
	}
	if ip4 := ip.To4(); ip4 != nil {
		return ip4.String()
	}
	// Group IPv6 addresses by /64 prefix so a single IPv6 host cannot rotate addresses to bypass limits.
	ip16 := ip.To16()
	if ip16 != nil {
		masked := make(net.IP, net.IPv6len)
		copy(masked[:8], ip16[:8])
		return masked.String() + "/64"
	}
	return ipStr
}

func (rl *rateLimiter) allow(ip string) bool {
	key := rateLimitKey(ip)
	rl.mu.Lock()
	defer rl.mu.Unlock()
	now := time.Now()
	// Prevent unbounded map growth without wiping active attacker counters.
	if len(rl.buckets) > 10000 {
		for k, v := range rl.buckets {
			if now.After(v.reset) {
				delete(rl.buckets, k)
			}
		}
		if len(rl.buckets) > 20000 {
			// Evict oldest-resetting ~25% of buckets rather than resetting the whole table.
			evict := len(rl.buckets) - 15000
			for k := range rl.buckets {
				if k == key {
					continue
				}
				delete(rl.buckets, k)
				evict--
				if evict <= 0 {
					break
				}
			}
		}
	}
	b, ok := rl.buckets[key]
	if !ok || now.After(b.reset) {
		rl.buckets[key] = &ipBucket{count: 1, reset: now.Add(rl.window)}
		return true
	}
	if b.count >= rl.limit {
		return false
	}
	b.count++
	return true
}

// Official Cloudflare edge IPv4 & IPv6 CIDR ranges (https://www.cloudflare.com/ips/).
// When OPENFACE_TRUST_CLOUDFLARE=true, CF-Connecting-IP is ONLY honored if the direct peer
// connecting to our reverse proxy belongs to Cloudflare's IP space, preventing origin-bypass
// IP spoofing (e.g. direct requests to the VPS IP with forged CF-Connecting-IP headers).
var cloudflareCIDRs = parseCIDRs([]string{
	"173.245.48.0/20", "103.21.244.0/22", "103.22.200.0/22", "103.31.4.0/22",
	"141.101.64.0/18", "108.162.192.0/18", "190.93.240.0/20", "188.114.96.0/20",
	"197.234.240.0/22", "198.41.128.0/17", "162.158.0.0/15", "104.16.0.0/13",
	"104.24.0.0/14", "172.64.0.0/13", "131.0.72.0/22",
	"2400:cb00::/32", "2606:4700::/32", "2803:f800::/32", "2405:b500::/32",
	"2405:8100::/32", "2a06:98c0::/29", "2c0f:f248::/32",
})

func parseCIDRs(cidrs []string) []*net.IPNet {
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		if _, ipNet, err := net.ParseCIDR(c); err == nil {
			out = append(out, ipNet)
		}
	}
	return out
}

func isCloudflareIP(ipStr string) bool {
	ipStr = strings.TrimSpace(ipStr)
	if host, _, err := net.SplitHostPort(ipStr); err == nil {
		ipStr = host
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, n := range cloudflareCIDRs {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

func isIPInCIDRs(ipStr string, cidrs []*net.IPNet) bool {
	if len(cidrs) == 0 {
		return true
	}
	ipStr = strings.TrimSpace(ipStr)
	if host, _, err := net.SplitHostPort(ipStr); err == nil {
		ipStr = host
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, n := range cidrs {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

func clientIP(r *http.Request, cfg apiConfig) string {
	remoteHost := strings.TrimSpace(r.RemoteAddr)
	if host, _, err := net.SplitHostPort(remoteHost); err == nil {
		remoteHost = host
	}
	directPeer := ""
	if cfg.trustProxy && isIPInCIDRs(remoteHost, cfg.trustedProxyCIDRs) {
		// Prefer X-Real-IP set directly by Caddy (`header_up X-Real-IP {remote_host}`),
		// falling back to the RIGHTMOST valid X-Forwarded-For IP appended by the trusted proxy.
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" && net.ParseIP(xri) != nil {
			directPeer = xri
		} else if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			parts := strings.Split(xff, ",")
			for i := len(parts) - 1; i >= 0; i-- {
				if ip := strings.TrimSpace(parts[i]); ip != "" && net.ParseIP(ip) != nil {
					directPeer = ip
					break
				}
			}
		}
	}
	if directPeer == "" {
		directPeer = remoteHost
	}
	if cfg.trustCloudflare && isCloudflareIP(directPeer) {
		if cf := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); cf != "" && net.ParseIP(cf) != nil {
			return cf
		}
	}
	return directPeer
}

func serveStaticBuffered(webDir string) http.Handler {
	absRoot, _ := filepath.Abs(webDir)
	rootPrefix := absRoot + string(filepath.Separator)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		rel := strings.TrimPrefix(filepath.Clean("/"+r.URL.Path), "/")
		if rel == "" {
			rel = "index.html"
		}
		// Never expose hidden dotfiles (.env, .DS_Store, .git) via static handler.
		for _, seg := range strings.Split(rel, "/") {
			if strings.HasPrefix(seg, ".") {
				http.NotFound(w, r)
				return
			}
		}
		target := filepath.Join(absRoot, filepath.FromSlash(rel))
		if !strings.HasPrefix(target, rootPrefix) {
			http.NotFound(w, r)
			return
		}
		// Reject symlinks so static serving can never escape webDir.
		fi, err := os.Lstat(target)
		if err != nil || !fi.Mode().IsRegular() {
			http.NotFound(w, r)
			return
		}
		data, err := os.ReadFile(target)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		switch strings.ToLower(filepath.Ext(target)) {
		case ".html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
		case ".css":
			w.Header().Set("Content-Type", "text/css; charset=utf-8")
		case ".js":
			w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
		case ".json":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
		case ".svg":
			w.Header().Set("Content-Type", "image/svg+xml")
		case ".png":
			w.Header().Set("Content-Type", "image/png")
		case ".sh", ".txt":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		default:
			w.Header().Set("Content-Type", http.DetectContentType(data))
		}
		sum := sha256.Sum256(data)
		etag := `W/"` + hex.EncodeToString(sum[:8]) + `"`
		w.Header().Set("ETag", etag)
		if strings.ToLower(filepath.Ext(target)) == ".html" {
			w.Header().Set("Cache-Control", "no-cache")
		} else {
			w.Header().Set("Cache-Control", "public, max-age=300")
		}
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
	})
}

func syncMirrorOnce(ctx context.Context, client *http.Client, store *catalog.Store, upstream string) (int, int, error) {
	return syncMirrorOnceVerified(ctx, client, store, upstream, nil, false, false)
}

func syncMirrorOnceVerified(ctx context.Context, client *http.Client, store *catalog.Store, upstream string, trustedWitnesses map[string]bool, enforceWitness bool, reconcileRemovals bool) (int, int, error) {
	base := strings.TrimRight(strings.TrimSpace(upstream), "/")
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return 0, 0, fmt.Errorf("invalid upstream mirror URL %q (must use http or https)", upstream)
	}
	hostLower := strings.ToLower(u.Hostname())
	isLocal := hostLower == "localhost" || hostLower == "127.0.0.1" || hostLower == "::1" || strings.HasSuffix(hostLower, ".test")
	if u.Scheme == "http" && !isLocal && !strings.HasSuffix(hostLower, ".onion") {
		return 0, 0, fmt.Errorf("refusing cleartext http:// upstream mirror %q (use https://)", upstream)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/snapshot/catalog.jsonl", nil)
	if err != nil {
		return 0, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return 0, 0, fmt.Errorf("snapshot HTTP %d", resp.StatusCode)
	}
	const maxSnapBytes = 100 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapBytes+1))
	resp.Body.Close()
	if err != nil {
		return 0, 0, err
	}
	if len(raw) > maxSnapBytes {
		return 0, 0, fmt.Errorf("upstream snapshot exceeded %d byte safety limit", maxSnapBytes)
	}
	imported, err := store.ImportSnapshotJSONLVerified(raw, trustedWitnesses, enforceWitness, reconcileRemovals)
	if err != nil {
		return 0, 0, err
	}

	// Fetch and cryptographically verify any missing .torrent blobs so this mirror can
	// serve /api/v1/torrents/{hash}.torrent and seeders independently of upstream.
	missing := store.MissingTorrentInfoHashes()
	mirroredTorrents := 0
	for _, ih := range missing {
		tReq, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/api/v1/torrents/%s.torrent", base, ih), nil)
		if err != nil {
			continue
		}
		tResp, err := client.Do(tReq)
		if err != nil {
			continue
		}
		if tResp.StatusCode != http.StatusOK {
			tResp.Body.Close()
			continue
		}
		const maxTorBytes = 32 << 20
		tb, readErr := io.ReadAll(io.LimitReader(tResp.Body, maxTorBytes+1))
		tResp.Body.Close()
		if readErr != nil || len(tb) == 0 || len(tb) > maxTorBytes {
			continue
		}
		if err := store.SaveTorrentBlob(ih, tb); err != nil {
			log.Printf("[mirror-sync] rejected tampered/invalid torrent %s from %s: %v", ih[:12], base, err)
			continue
		}
		mirroredTorrents++
	}
	return imported, mirroredTorrents, nil
}

func runMirrorSyncLoop(ctx context.Context, store *catalog.Store, upstream string, trustedWitnesses map[string]bool, enforceWitness bool) {
	client := &http.Client{
		Timeout: 60 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			if req.URL.Scheme != "https" {
				return fmt.Errorf("refusing non-HTTPS redirect to %s", req.URL.Scheme)
			}
			h := strings.ToLower(req.URL.Hostname())
			if h == "localhost" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".internal") {
				return fmt.Errorf("refusing redirect to local host %q", h)
			}
			if ip := net.ParseIP(h); ip != nil && (ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()) {
				return fmt.Errorf("refusing redirect to private IP %q", h)
			}
			return nil
		},
	}
	syncOnce := func() {
		n, tCount, err := syncMirrorOnceVerified(ctx, client, store, upstream, trustedWitnesses, enforceWitness, true)
		if err != nil {
			log.Printf("[mirror-sync] sync from %s failed: %v", upstream, err)
			return
		}
		log.Printf("[mirror-sync] synced %d catalog entries (%d new verified .torrent blobs, witness_enforced=%v) from %s",
			n, tCount, enforceWitness, upstream)
	}

	syncOnce()
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncOnce()
		}
	}
}

func runTrackerScrapeLoop(ctx context.Context, store *catalog.Store) {
	var udpTrackers []string
	for _, tr := range torrentpack.DefaultTrackers {
		if strings.HasPrefix(tr, "udp://") {
			udpTrackers = append(udpTrackers, tr)
		}
	}
	if len(udpTrackers) == 0 {
		return
	}

	scrape := func() {
		hashes := store.ListInfoHashesV1()
		if len(hashes) == 0 {
			return
		}
		merged := make(map[string]catalog.TrackerCounts, len(hashes))
		respondedTrackers := make(map[string]bool, len(udpTrackers))

		for i := 0; i < len(hashes); i += 50 {
			end := i + 50
			if end > len(hashes) {
				end = len(hashes)
			}
			batch := hashes[i:end]

			// Query ALL configured UDP trackers in parallel and take max(seeders) / max(leechers)
			// per infohash so peers announcing to any public tracker are never missed.
			var wg sync.WaitGroup
			var mu sync.Mutex
			batchSuccess := false
			for _, tr := range udpTrackers {
				wg.Add(1)
				go func(trackerURL string) {
					defer wg.Done()
					sctx, cancel := context.WithTimeout(ctx, 8*time.Second)
					defer cancel()
					results, err := tracker.ScrapeUDP(sctx, trackerURL, batch)
					if err != nil {
						return
					}
					mu.Lock()
					defer mu.Unlock()
					batchSuccess = true
					respondedTrackers[trackerURL] = true
					for _, res := range results {
						h := strings.ToLower(strings.TrimSpace(res.InfoHashV1))
						cur := merged[h]
						if res.Seeders > cur.Seeders {
							cur.Seeders = res.Seeders
						}
						if res.Leechers > cur.Leechers {
							cur.Leechers = res.Leechers
						}
						merged[h] = cur
					}
				}(tr)
			}
			wg.Wait()
			if !batchSuccess {
				continue
			}
		}

		if len(merged) == 0 {
			log.Printf("[tracker-scrape] warning: 0/%d UDP trackers responded for %d verified swarms", len(udpTrackers), len(hashes))
			return
		}
		store.UpdateTrackerScrapeBatch(merged)

		maxSeeders := 0
		totSeeders := 0
		totLeechers := 0
		for _, tc := range merged {
			if tc.Seeders > maxSeeders {
				maxSeeders = tc.Seeders
			}
			totSeeders += tc.Seeders
			totLeechers += tc.Leechers
		}
		log.Printf("[tracker-scrape] scraped %d verified swarms across %d/%d UDP trackers (max_seeders=%d, total_seeders=%d, active_downloads=%d)",
			len(merged), len(respondedTrackers), len(udpTrackers), maxSeeders, totSeeders, totLeechers)
	}

	// Scrape immediately shortly after startup so live BitTorrent swarm counts appear within seconds.
	select {
	case <-ctx.Done():
		return
	case <-time.After(3 * time.Second):
		scrape()
	}

	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			scrape()
		}
	}
}

func normalizeHFInput(repoType, repoID, repoURL string) (string, string) {
	raw := strings.TrimSpace(repoID)
	if raw == "" {
		raw = strings.TrimSpace(repoURL)
	}
	raw = strings.TrimPrefix(raw, "https://huggingface.co/")
	raw = strings.TrimPrefix(raw, "http://huggingface.co/")
	raw = strings.TrimPrefix(raw, "huggingface.co/")
	if strings.HasPrefix(raw, "datasets/") {
		repoType = "dataset"
		raw = strings.TrimPrefix(raw, "datasets/")
	}
	parts := strings.Split(strings.Trim(raw, "/"), "/")
	if len(parts) >= 2 {
		raw = parts[0] + "/" + parts[1]
	}
	if repoType != "dataset" {
		repoType = "model"
	}
	return repoType, raw
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
		next.ServeHTTP(w, r)
	})
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/ws/") {
			log.Printf("[api] %s %q (%s)", r.Method, r.URL.Path, time.Since(start).Round(time.Millisecond))
		}
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
