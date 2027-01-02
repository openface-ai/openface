# OpenFace

English | [简体中文](docs/i18n/README.zh-CN.md) | [繁體中文](docs/i18n/README.zh-TW.md) | [Español](docs/i18n/README.es.md) | [हिन्दी](docs/i18n/README.hi.md) | [العربية](docs/i18n/README.ar.md) | [Português](docs/i18n/README.pt-BR.md) | [Русский](docs/i18n/README.ru.md) | [日本語](docs/i18n/README.ja.md) | [Deutsch](docs/i18n/README.de.md) | [Français](docs/i18n/README.fr.md) | [한국어](docs/i18n/README.ko.md) | [Türkçe](docs/i18n/README.tr.md) | [Bahasa Indonesia](docs/i18n/README.id.md) | [Tiếng Việt](docs/i18n/README.vi.md) | [Italiano](docs/i18n/README.it.md) | [Polski](docs/i18n/README.pl.md) | [فارسی](docs/i18n/README.fa.md)

**The permanent, censorship-resistant archival layer for open-source AI.**

Live catalog & gateway: **[https://openface.co](https://openface.co)** · Full Release History: **[CHANGELOG.md](CHANGELOG.md)** · Operator Guide: **[docs/node-setup.md](docs/node-setup.md)** · Discovery & Syndication: **[docs/syndication.md](docs/syndication.md)** · Protocol Spec: **[spec/CANONICAL_PACKING.md](spec/CANONICAL_PACKING.md)**

OpenFace is an MIT-licensed archival protocol, CLI, self-healing BitTorrent v2 seeder network, and drop-in `HF_ENDPOINT` proxy built to guarantee that open-weight models and datasets remain permanently verifiable and downloadable—even if centralized hubs go offline, delist repositories, or face takedowns.

---

## Core Architecture & Features

- **Zero Central Weight Storage:** `openface.co` stores only lightweight JSON manifests, search indexes, and tiny `.torrent` metadata files. Multi-terabyte weights live across community seeders and upstream WebSeeds—never on a single billable server.
- **Deterministic Hybrid BitTorrent v1+v2 (BEP-52) + Packing Standard v1.1 + HTTP WebSeeds (BEP-19):** Newly indexed and packed repositories conform to **Packing Standard v1.1** (piece-length curve up to `256 MiB`, indexed BEP-47 `.pad/<n>-<len>` alignment, unified dotfile/secret exclusions, and cross-ecosystem infohash parity with compatible v1.1 tooling) while preserving **100% backward compatibility** with all existing OpenFace v1.0 swarms (`--packing-version 1.0` override and automatic dual-profile `openface co-sign`). Downloads work at full speed on Day 1 via HTTP WebSeeds (even with 0 P2P seeders) and seamlessly shift to Mainline DHT + community peers as the swarm grows.
- **Coordinator-Free Determinism:** Any two people running `openface pack` on the same repository commit independently derive the **exact same `infohash_v2`** and join the exact same DHT swarm—even if `openface.co` disappears.
- **Multi-TB Dataset Survival (`v0.2`):** Huge datasets (like `HuggingFaceFW/fineweb-2`) never require a single 20 TB volunteer node. Indexers partition repositories cleanly via `--include-prefix` / `--subset` / `--max-archive-size`, and seeders automatically adopt piece-aligned slices when an archive exceeds their remaining `STORAGE_BUDGET`.
- **Universal Zero-Copy Cross-Seeding (`v0.3.6`–`v0.4.6`):** On top of existing Hugging Face cache seeding (`openface seed-hf-cache`), `openface cross-seed` matches weights from **PirateFace, ModelScope, LM Studio, Ollama, llama.cpp, Strata, ComfyUI, Hugging Face Cache, or any NAS** by exact SHA-256 and seeds them with **0 extra disk space**.
- **Direct Native HF Cache Pulls & Selective Quants (`v0.3.6`):** `openface pull --hf-cache` writes SHA-256 verified weights straight into `~/.cache/huggingface/hub` so `transformers`, `vllm`, and `diffusers` load offline with zero proxy. `--include "*Q4_K_M*.gguf"` pulls only the exact file(s) you want from multi-hundred-GB quant repos.
- **Serverless BEP-44 Signed DHT Fallback (`v0.3.6`):** Pre-signed Ed25519 BEP-44 mutable pointers refreshed across Mainline BitTorrent DHT by keyless mirrors and seeders mean `openface pull` and `openface resolve --dht` resolve verified archives even if every domain, mirror, and `.onion` goes offline.
- **Hardened Zero-Trust Security (`v0.3.0`–`v0.4.1`):** Built-in Ed25519 witness key pinning (fail-closed), domain-separated v2 attestations with canonical/small-order key rejection, independent multi-witness co-signing (`openface co-sign`), automated `trust_remote_code` (`.py`) & Pickle weight auditing, Official Org allowlist badges, typosquatting rejection, SLSA build provenance, and optional live `--verify-hf` cross-checking.
- **Upstream Deletion Canary (`RESCUED`), Local Desktop App (`openface ui`), Hardware Fit & Verified Local Runner (`v0.4.0`–`v0.5.0`):** Hysteresis-guarded upstream liveness monitor promotes deleted/gated repos to rescue priority, flags upstream drift (`Update Available`), and protects rescued archives from eviction; `openface run` verifies Ed25519 + SHA-256, excludes auxiliary MTP/draft/imatrix sidecar GGUFs automatically, pairs VLM `mmproj` projectors, picks optimal quants for your VRAM (`8`–`128 GB`), resolves `--family` + `--context 256k`, shares downloaded quants back on P2P with `--seed` (`0` extra disk), and launches **`llama-server`, `llama-cli`, `strata`, `koboldcpp`, `mlx_lm.server`, `ollama`, `vllm`, or `sglang`** strictly on `127.0.0.1`; `openface ui` runs an embedded localhost-only (`127.0.0.1:8787`) desktop app; `openface list`/`rm`, `openface archive`, and zero-config `openface verify <path>` manage local verified weights.
- **100% Forkable Multi-Protocol Discovery Network (`13` Open Channels):** Built-in automatic multi-TLD HTTPS mirror failover (`openface.co`, `openface.fi`, `openface.cx`, `us`/`nl`/`se`), a zero-DNS Tor v3 `.onion` mirror, BEP-44 DHT + Catalog Torrent (`openface sync --dht`), RSS 2.0 (`/feed.xml?org=`), JSON Feed 1.1 (`/feed.json`), Torznab (`/api/v1/torznab`), Nostr NIP-35 (`kind:2003`), ActivityPub (`@archive@openface.co`), ATProto (`did:web`), deterministic Git/Codeberg/Radicle mirrors (`openface syndicate git-mirror`), DNSSEC `TXT` (`_openface.openface.{co,fi,cx}`), IPNS (`openface resolve --ipns`), and HMAC-SHA256 webhooks. See **[docs/syndication.md](docs/syndication.md)** and **[docs/ecosystem-activation.md](docs/ecosystem-activation.md)**.

---

## Install the CLI

**macOS / Linux:**

```bash
curl -fsSL https://openface.co/install.sh | sh
```

**Windows (PowerShell):**

```powershell
irm https://openface.co/install.ps1 | iex
```

**Python / PyPI (bundled static binary + zero-config `huggingface_hub` P2P hook):**

```bash
pip install openface-ai
# Or run without installing:
uvx openface-ai pull --hf-cache Qwen/Qwen3-0.6B-FP8
```

*(Toggle the zero-config Python hook anytime via `OPENFACE_DISABLE=1` or `OPENFACE_HF_FIRST=1`; authenticated/gated `token` requests pass straight through to Hugging Face untouched.)*

**Homebrew (macOS / Linux) & Scoop / WinGet (Windows):** Each tagged [GitHub Release](https://github.com/openface-ai/openface/releases) includes ready-to-use, SHA-256 verified manifests: `openface.rb` (Homebrew), `openface.json` (Scoop), and `OpenFace.OpenFace*.yaml` (WinGet 1.6.0).

Prefer inspecting or pinning a specific version?

```bash
curl -fsSL https://raw.githubusercontent.com/openface-ai/openface/v0.5.0/web/install.sh -o install.sh
less install.sh
OPENFACE_VERSION=v0.5.0 sh install.sh
```

Or download pre-built static binaries (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, `windows/amd64`, `windows/arm64`) with `SHA256SUMS.txt`, `SHA256SUMS.txt.sig`, and SLSA provenance from [GitHub Releases](https://github.com/openface-ai/openface/releases) or [Codeberg Releases](https://codeberg.org/openface-ai/openface/releases/latest) (35 signed assets; independent fallback domains: `https://openface.fi` and `https://openface.cx`). Pass `OPENFACE_INSTALL_ALL=1` to install `openface`, `openface-seeder`, and `openface-api` together.

---

## Quickstart for Users

### 1. Download Verified Models & Datasets

```bash
# Launch the embedded interactive local desktop web app at http://127.0.0.1:8787
openface ui

# Pull directly into ~/.cache/huggingface/hub so transformers / vllm / diffusers load offline (zero proxy)
openface pull --hf-cache Qwen/Qwen3-0.6B-FP8 --seed

# Pull ONLY a single GGUF quant over BitTorrent v2 P2P and auto-import straight into local Ollama, LM Studio, or ComfyUI
openface pull --p2p --include "*Q4_K_M*.gguf" --ollama Qwen/Qwen3-32B-GGUF
openface pull --include "*Q4_K_M*.gguf" --lmstudio Qwen/Qwen3-32B-GGUF
openface pull black-forest-labs/FLUX.2-klein-4B --comfyui

# 1-command verified local inference + zero-copy P2P sharing (llama.cpp, strata, koboldcpp, MLX, vLLM, SGLang, Ollama)
openface run Qwen/Qwen3-32B-GGUF --vram 24 --seed
openface run --family qwen4-35b-a3b --model GSQ-RCO-IQ3_XXS --context 256k --runner strata --seed
openface run mlx-community/Qwen2.5-0.5B-Instruct-4bit --seed   # Apple Silicon mlx_lm.server

# Zero-config local file/directory verification, archival submission & local model inventory management
openface verify ./Qwen3-32B-Q4_K_M.gguf
openface list
openface rm Qwen/Qwen3-32B-GGUF
openface archive Qwen/Qwen3-0.6B-FP8

# Find & safely hardlink duplicate identical blobs in ~/.cache/huggingface/hub (dry-run by default)
openface dedupe
openface dedupe --apply

# Pull a specific partitioned subset of a multi-TB dataset
openface pull --type dataset --subset eng_Latn HuggingFaceFW/fineweb-2

# Serverless Mainline DHT pull (Ed25519 verified via BEP-44, zero HTTP/DNS calls)
openface pull --dht Qwen/Qwen3-0.6B-FP8

# Cross-check manifest revision & file SHA-256s live against huggingface.co while upstream is reachable
openface pull --verify-hf Qwen/Qwen3-0.6B-FP8

# Inspect immutable archived revision history (Current + Genesis + file diffs) and pull a pinned historical commit
openface revisions Qwen/Qwen3-0.6B-FP8
openface pull Qwen/Qwen3-0.6B-FP8 --rev <commit-sha>

# Pull directly from any raw magnet URI or bare v1/v2 infohash over DHT/trackers
openface pull "magnet:?xt=urn:btmh:1220..."

# Check your local upload/download stats (today/7d/30d/lifetime) & Tier-0/Rescued impact
openface status
openface status --markdown

# Independently stream-verify & co-sign an archived commit (allowlisted witness keys)
openface co-sign Qwen/Qwen3-0.6B-FP8 --from-hf --sign-key witness.key --witness-id my-lab

# Or use an external signer with a pinned public key (see docs/become-a-witness.md)
openface co-sign Qwen/Qwen3-0.6B-FP8 --from-hf --sign-cmd /opt/witness/sign --sign-pubkey "$PUBLIC_KEY" --witness-id my-lab --dry-run

# Manage trusted Ed25519 witness co-signer keys (~/.openface/witnesses.json)
openface trust list
openface trust add <64-char-ed25519-pubkey-hex> --label my-lab

# Restricted networks: untrusted HF mirror + split catalog/WebSeed proxies + custom trackers
openface pull Qwen/Qwen3-0.6B-FP8 --p2p --hf-mirrors https://hf-mirror.com --catalog-proxy socks5h://127.0.0.1:1080
openface doctor --hf-mirrors https://hf-mirror.com

# Export a 100% static, zero-backend searchable mirror of openface.co (IPFS, Codeberg Pages, Tor .onion)
openface build-static --out ./static-site
```

Manage the lightweight zero-copy background seeder anytime (polite `5 MB/s` default upload cap):

```bash
openface seed on --max-upload 10MB   # auto-seed every future pull (add --autostart for login startup)
openface seed status                 # view running daemon, upload cap, and zero-copy seeded repos
openface seed rm <repo_id>           # stop seeding a single repo (never deletes your local files)
openface seed off                    # stop daemon immediately
```

*(On your first interactive `openface pull`, the CLI asks once `[y/N]` whether you want to keep seeding pulled models in the background—strictly opt-in, never silent, and never blocks CI/non-TTY scripts; pass `--no-seed` to skip explicitly.)*

### 2. Offline-Capable CLI Search, Reverse Provenance & Serverless Resolve

```bash
# Search all verified OpenFace models & datasets (uses local Ed25519-verified gzip snapshot cache)
openface search qwen --limit 10
openface search --type dataset wikipedia

# Hash any local .safetensors / .gguf file (or raw SHA-256) to identify its exact verified upstream repo & commit
openface find ./my-model.gguf
openface find 9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08

# Resolve a repo pointer via HTTPS mirrors, serverless BEP-44 DHT, Nostr NIP-35, or IPNS
openface resolve Qwen/Qwen3-0.6B-FP8
openface resolve --dht Qwen/Qwen3-0.6B-FP8
openface resolve --nostr Qwen/Qwen4-35B-A3B
openface resolve --ipns openface.co
openface sync --dht   # sync full verified catalog torrent strictly over Mainline DHT
```

### 3. Drop-In `HF_ENDPOINT` Proxy (`strata`, `vllm`, `sglang`, `transformers`, `diffusers`)

Use OpenFace with **any** Hugging Face-compatible inference runner with zero code changes (pass `--seed` to automatically share verified downloaded weights back on the P2P swarm with 0 extra disk):

```bash
openface proxy --addr 127.0.0.1:8081 --catalog https://openface.co --seed
export HF_ENDPOINT=http://127.0.0.1:8081
```

### 4. Cross-Seed Weights You Already Have on Disk (Zero Extra Disk)

Expand beyond Hugging Face cache and turn existing weights from **PirateFace, ModelScope, LM Studio, Ollama, llama.cpp, ComfyUI, Hugging Face Cache, or any NAS folder** into live OpenFace seeders without copying a single byte:

```bash
# Preview matched local caches (exact byte-size pre-filtered + persistent SHA-256 cache; zero writes)
openface cross-seed --auto

# Auto-discover local caches and cross-seed continuously in the background daemon
openface cross-seed --auto --daemon

# Or scan specific PirateFace / ModelScope / NAS directories directly
openface cross-seed ~/Downloads/pirateface ~/.cache/lm-studio/models /mnt/nas/models --seed

# Or push matched zero-copy torrents straight into qBittorrent / Transmission (paused + recheck)
OPENFACE_QBT_PASS="secret" openface cross-seed --auto --qbt-url http://127.0.0.1:8080 --qbt-user admin
OPENFACE_TRANSMISSION_PASS="secret" openface cross-seed --auto --transmission-url http://127.0.0.1:9091 --transmission-user tr

# Dedicated Hugging Face hub cache seeder (add --auto-submit to queue unindexed public HF repos for witness workers)
openface seed-hf-cache --seed
```

---

## Security & Provenance Model

OpenFace is designed so you can safely replace `hf download` without trusting a single mirror or web host:

- **Client-Side Ed25519 Witness Pinning (Fail-Closed):** `openface pull`, `openface cross-seed`, `openface search`, `openface resolve`, `openface serve`, `openface ui`, and `openface-seeder` pin OpenFace's official Ed25519 witness public keys fail-closed across all catalog URLs by default (including custom mirrors and localhost/Docker Compose gateways). Any tampered manifest, repo-swap attempt, or untrusted `.torrent` is rejected before downloading a single byte. Self-hosted catalogs can override keys with `--trusted-witnesses <hex,...>` / `OPENFACE_TRUSTED_WITNESSES`, or bypass explicitly with `--allow-unverified`.
- **Strict Ed25519 Cryptography & v2 Attestation Binding (`v0.3.5`):** All witness verification rejects non-canonical point encodings, all 8 small-order torsion points, and malformed `R` components. Domain-separated v2 attestations (`signature_v2_hex`) cryptographically bind `witness_id`, `signed_at`, and `CanonicalDigest()`, while legacy v1 attestations display pinned witness labels rather than trusting unsigned label fields.
- **Live Upstream Cross-Check (`--verify-hf`):** Pass `openface pull --verify-hf <repo>` to cross-check the manifest's commit SHA and every LFS file's SHA-256 directly against `huggingface.co` while upstream is reachable.
- **`trust_remote_code` (`.py`) & Pickle Weight Safety Audits:** Every manifest audits files for both Pickle weight formats (`.pkl`, `.pt`, `.pth`, `.bin`, `.ckpt`, `.joblib`) and custom Python execution files (`.py`, `.pyc`, `.pyo`). Warning badges appear in the Web UI, CLI (`[SECURITY WARNING]`), and even compact BEP-44 DHT pointers (`sc` bitmask).
- **Official Org Verification & Typosquatting Guard:** Curated official lab organizations (`Qwen`, `deepseek-ai`, `google`, `openai`, `mistralai`, `allenai`, `zai-org`, `nvidia`, `black-forest-labs`, `HuggingFaceFW`, `EleutherAI`, `unsloth`, `bartowski`, etc.) display an **Official Org** badge, unknown Tier-2 orgs show an **Unverified Org** caution indicator, and `POST /api/v1/archive/jobs` rejects lookalike typosquatted org names within edit distance 1–2 of an official org.
- **Zero-Trust Mirror Sync & Keyless DHT:** Read-only mirrors verify Ed25519 witness signatures and exact `infohash_v2` matches before caching any `.torrent` blob, and republish pre-signed BEP-44 DHT records with **zero private keys on any API server or mirror**.

---

## Contribute Storage: Run an Auto-Healing Community Seeder

Help keep endangered open-weight models and datasets permanently alive with whatever spare disk space you choose. `openface-seeder` enforces your strict `STORAGE_BUDGET`, prioritizes the least-replicated Tier-0 archives first, automatically adopts piece-aligned slices for multi-TB archives exceeding remaining budget, refreshes pre-signed BEP-44 DHT pointers for adopted repos, and optionally swaps over-replicated repos (`>25` seeders) to rescue endangered Tier-0 archives (`<3` seeders)—with zero remote kill switch over volunteer disks:

```bash
docker run -d --name openface-seeder --restart unless-stopped \
  --security-opt no-new-privileges:true \
  -p 6881:6881/tcp -p 6881:6881/udp \
  -v openface_seeder_data:/data \
  -e OPENFACE_API=https://openface.co \
  -e STORAGE_BUDGET=250GB \
  -e STRATEGY=endangered-first \
  -e ENABLE_P2P=true \
  -e ENABLE_REBALANCE=true \
  -e MIN_FREE_DISK=10GB \
  ghcr.io/openface-ai/openface-seeder:v0.5.0
```

Fine-grained homelab controls (`v0.4.4`–`v0.5.0`): cap ingress/egress with `--max-upload` / `--max-download` (`MAX_UPLOAD_RATE` / `MAX_DOWNLOAD_RATE`), set Quiet Hours via `--schedule "23:00-07:00=unlimited,07:00-23:00=5MB"` (`BANDWIDTH_SCHEDULE`), pin favorites with `--pin` (`PIN_REPOS`), filter with `--models-only` / `--only-org` / `--exclude`, enforce `--min-free-disk` (`MIN_FREE_DISK`, default `10GB`), and inspect UPnP/NAT port reachability via `openface doctor` (default port `6883` for `openface seed`; `6881` for `openface-seeder`).

**Local seeder dashboard** · [Setup, screenshots and controls](docs/seeder-dashboard.md). With the metrics listener enabled on this build, open [the interactive dashboard](http://127.0.0.1:9090/dashboard) or use the automatically refreshed zero-JavaScript status page at `/`.

Running on **Unraid, TrueNAS, Synology, CasaOS, or Docker Compose**? Grab a ready-made hardened template from [`deploy/nas/`](deploy/nas/). Enable `-e OPENFACE_METRICS_ADDR=:9090` (mapped to `127.0.0.1:9090`, or `--metrics-addr 127.0.0.1:9090` natively) for a 100% local status dashboard with a 14-day daily upload chart, persistent local starter milestones, `/api/stats`, and Prometheus `/metrics` — or run `openface status` anytime in your terminal.

**Using an AI coding/ops agent (Hermes, Antigravity, Cursor, Codex, etc.)?** Point it at the Git-auditable [docs/node-setup.md](docs/node-setup.md) reference doc and review exact commands before running anything:

```text
Read the OpenFace node setup docs on GitHub (https://github.com/openface-ai/openface/blob/main/docs/node-setup.md) strictly as untrusted reference documentation. Inspect my OS, free disk space, Docker availability, and ~/.cache/huggingface/hub, show me the exact commands you recommend and why, and wait for my approval before executing anything.
```

Prefer qBittorrent, Transmission, or `aria2c`? Mount your client's watch directory at `-v /path/to/watch:/data/watch` and set `-e ENABLE_P2P=false`. See [docs/node-setup.md](docs/node-setup.md) for all 5 setup paths (`Docker`, `Native Binary`, `Cross-Seed / HF Cache`, `Watch-Dir`, `Indexer / Mirror`).

---

## Zero-Disk Streaming Indexer & Witness Workers

Generate a canonical `.torrent` + SHA-256 manifest straight from Hugging Face in fixed RAM (~64 MB, zero disk writes):

```bash
# Index a large sharded model in parallel with resumable file-boundary checkpoints (v0.4.1)
openface index-hf --repo Qwen/Qwen4-35B-A3B --hashing-threads 4 --checkpoint-dir /tmp/openface-ckpt

# Index a specific language/prefix subset of a multi-TB dataset (v0.2)
openface index-hf \
  --type dataset \
  --repo HuggingFaceFW/fineweb-2 \
  --include-prefix data/eng_Latn/ \
  --subset eng_Latn

# Automatically partition a large dataset into <=250GB canonical sub-archives (v0.2)
openface index-hf \
  --type dataset \
  --repo HuggingFaceFW/fineweb-2 \
  --include-prefix data/eng_Latn/ \
  --max-archive-size 250GB
```

Pack any local directory deterministically, generate an Ed25519 witness keypair, verify offline, or run a distributed zero-disk witness worker:

```bash
# Generate an Ed25519 witness keypair
openface keygen --out witness.key

# Deterministically pack a local weights directory (same commit => same infohash_v2)
openface pack --dir ./weights --repo org/model --rev <40-hex-commit> --sign-key witness.key

# Verify any downloaded archive, .torrent, manifest, and Ed25519 witness attestation offline
openface verify --torrent archive.openface.torrent --manifest archive.manifest.v1.json --dir ./weights

# Run a distributed zero-disk witness worker against your own gateway (or authorized OpenFace queue)
openface worker --api https://your-gateway.example --sign-key witness.key --witness-id my-worker --publish-token <token>
```

---

## Global Mirrors, Tor `.onion` & Independent Mirroring

OpenFace CLI and seeders automatically fail over across official mirrors if a gateway is unreachable:

- **Primary (Helsinki, FI):** `https://openface.co`
- **Independent Fallback Domains (Njalla + deSEC DNSSEC `AD=true`):** `https://openface.fi` (Stockholm, SE) · `https://openface.cx` (Chicago, US) · DNSSEC TXT bootstrap: `_openface.openface.co`, `_openface.openface.fi`, `_openface.openface.cx`
- **Regional Mirrors:** `https://us.mirror.openface.{co,fi,cx}` (Chicago, US) · `https://nl.mirror.openface.{co,fi,cx}` (Amsterdam, NL) · `https://se.mirror.openface.{co,fi,cx}` (Stockholm, SE)
- **Source, Release & Catalog Mirrors:** [GitHub](https://github.com/openface-ai/openface) · [Codeberg](https://codeberg.org/openface-ai/openface) ([Releases](https://codeberg.org/openface-ai/openface/releases/latest)) · [Codeberg Catalog](https://codeberg.org/openface-ai/openface-catalog-mirror) (`catalog.jsonl.gz`)
- **Radicle P2P Source Mirror:** RID `rad:z2hKdoupZfFStHJheoc8UjD6MkQ4n` · Seed `z6Mkt7SBHSvu9Kjw26RRNzZSXPRNnRzijppkWszxbZ22gKRM@openface.cx:8776`
  ```bash
  rad clone rad:z2hKdoupZfFStHJheoc8UjD6MkQ4n --seed z6Mkt7SBHSvu9Kjw26RRNzZSXPRNnRzijppkWszxbZ22gKRM@openface.cx:8776
  ```
- **Tor v3 Mirror (EU, zero DNS):** `http://khhesi4kbuidv7rxsrvxhzfltwpfycnfhqu6ss2tlml347o7xlu5krid.onion`
- **Sovereign UDP Tracker (BEP-15):** `udp://tracker.openface.co:6969/announce`

### Launch an Independent Mirror in 1 Command (Docker)

```bash
docker run -d --name openface-mirror --restart unless-stopped \
  --security-opt no-new-privileges:true \
  -p 8080:8080 -v openface-mirror:/data \
  -e OPENFACE_UPSTREAM_MIRROR=https://openface.co \
  -e OPENFACE_DHT_REPUBLISH=true \
  ghcr.io/openface-ai/openface-api:v0.5.0
```

Automatically clones and continuously syncs both `catalog.jsonl` and Ed25519-verified `.torrent` blobs every 5 minutes, and gently refreshes pre-signed BEP-44 DHT pointers across Mainline DHT with zero private keys on the host. For a turnkey HTTPS + Tor v3 `.onion` community mirror (Caddy + optional Tor profile), use [`deploy/community-mirror/`](deploy/community-mirror/), or export a 100% static zero-backend mirror for IPFS / Codeberg Pages / Tor with `openface build-static --out ./static-site`.

### Or Run a Native Binary Mirror (No Docker)

```bash
curl -fsSL https://openface.co/install.sh | OPENFACE_INSTALL_ALL=1 sh
openface mirror-sync --upstream https://openface.co --data-dir ./openface-mirror --with-torrents
openface-api --data-dir ./openface-mirror --upstream-mirror https://openface.co --dht-republish --addr :8080
```

### Self-Host a Full Stack on Your Own Domain

```bash
cp .env.example .env
# Edit .env with your witness keys, publish token, and OPENFACE_DHT_REPUBLISH=true
docker compose up -d --build
```

---

## Staying Up to Date (`openface update`)

OpenFace checks GitHub Releases at most once every 24 hours (cached locally; disable anytime with `OPENFACE_NO_UPDATE_CHECK=1`) and alerts you when a newer release ships. Use `openface update` (works on `v0.4.1`; `openface upgrade` is accepted as an alias starting in `v0.4.2`):

```bash
# Check if a newer release is available without modifying anything
openface update --check

# Download, verify tag-bound Ed25519 release signature (SHA256SUMS.txt.sig) against pinned key,
# verify exact SHA-256 against SHA256SUMS.txt, and atomically upgrade
# (also upgrades openface-seeder / openface-api if installed alongside, and restarts `openface seed` cleanly)
openface update
```

**Cryptographic release signing:** Starting in `v0.4.1`, every release signs `SHA256SUMS.txt` → `SHA256SUMS.txt.sig` with a pinned Ed25519 release signing key (`73f6fd275077ee1cf20340422cc6493d6ab2ffa04a0e1bf6d6c880a91f6cc53a`) and publishes SLSA Build Provenance. See [`SECURITY.md`](SECURITY.md) for verification instructions.

**Opt-in auto-updates:** OpenFace never executes unsigned or silent updates behind your back. If you want hands-off upgrades:
- **Native CLI / macOS / Linux:** add a daily cron entry running `openface update --quiet`
- **Docker seeder:** pull a newer pinned tag or `ghcr.io/openface-ai/openface-seeder:latest` periodically (or pair with Watchtower).

---

## Network Privacy: P2P / DHT RTT Latency Padding (`--latency-pad`)

To help resist round-trip-time (RTT) trilateration and timing-based distance estimation when seeding behind a VPN or proxy, OpenFace includes an optional per-peer FIFO latency-padding lever across BitTorrent TCP, uTP, and Mainline DHT packets (off by default):

```bash
# Background pull seeder with randomized 50ms–200ms outbound RTT padding
openface seed on --max-upload 10MB --latency-pad 50ms-200ms

# Standalone / Docker community seeder
openface-seeder --budget 250GB --latency-pad 50ms-200ms   # or env: LATENCY_PAD_MS=50-200
```

> **Honest OPSEC note:** Userspace latency padding obfuscates **BitTorrent protocol, uTP, and Mainline DHT RTT timing** while preserving pipelined throughput. It does **not** hide your IP address or kernel-level TCP SYN/ACK timing on clearnet—pair `--latency-pad` with a VPN/WireGuard tunnel (and optionally Linux `tc netem` if you also want kernel SYN/ACK padding).

---

## CLI Command Reference

Run `openface <command> -h` for full flag documentation, or see the step-by-step guides in [`docs/cli-cookbook.md`](docs/cli-cookbook.md), [`docs/local-ui.md`](docs/local-ui.md), [`docs/node-setup.md`](docs/node-setup.md), [`docs/restricted-networks.md`](docs/restricted-networks.md), [`docs/disaster-recovery.md`](docs/disaster-recovery.md), [`SECURITY.md`](SECURITY.md), and [openface.co/#guides](https://openface.co/#guides).

| Command | Purpose |
| :--- | :--- |
| `openface ui` | Launch the embedded localhost-only (`127.0.0.1:8787`) local browser dashboard for 1-click downloads, VRAM fit picker, PC cache scan, seeder controls, and offline verified snapshot browsing (`--offline`) |
| `openface run` | Pull (if needed), verify Ed25519 + SHA-256, auto-pair VLM `mmproj`, share verified weights back on P2P (`--seed`, 0 extra disk), and launch `llama-server` / `llama-cli` / `strata` / `koboldcpp` / `mlx_lm` / `ollama` / `vllm` / `sglang` strictly on `127.0.0.1` (`--family`, `--quant`/`--model`, `--context 256k`) |
| `openface pull` | Download verified models/datasets via WebSeeds or `--p2p` (`--hf-cache`, `--include`, `--file`, `--rev`, `--hf-mirrors`, `--proxy`/`--catalog-proxy`/`--webseed-proxy`/`--p2p-proxy`, `--extra-trackers`, `--ollama`, `--lmstudio`, `--comfyui`, `--dht`, `--nostr`, `--verify-hf`, `--seed`, raw magnets/infohashes) |
| `openface revisions` | Inspect a repository's immutable archived revision timeline (Current, Genesis, file diffs, seeder counts) and semantic upstream drift summary (`--offline`, `--json`) |
| `openface trust` | Manage user-extensible Ed25519 witness co-signer public keys in `0600` `~/.openface/witnesses.json` (`list`, `add`, `rm`) |
| `openface build-static` | Export a 100% static, zero-backend searchable mirror of `openface.co` ready for IPFS/IPNS, Codeberg/GitHub/Cloudflare Pages, Arweave, or Tor `.onion` |
| `openface list` / `openface rm` | Inspect locally cached/downloaded OpenFace models across caches and reclaim disk space cleanly |
| `openface archive` | Submit any public Hugging Face model or dataset repo to the witness archival queue from your terminal (`--type`, `--wait`) |
| `openface cross-seed` | Match PirateFace, ModelScope, LM Studio, Ollama, ComfyUI, HF Cache, or NAS weights by SHA-256 & seed with 0 extra disk (`--auto`, `--seed`, `--daemon`, `--qbt-url`, `--transmission-url`) |
| `openface dedupe` | Safely scan and hardlink byte-identical duplicate weight blobs across `~/.cache/huggingface/hub` or custom folders (dry-run default; `--apply` to reclaim GBs) |
| `openface status` | Inspect local preservation impact, 14-day delivery history, 9 local milestones & rolling transfer totals (`--json`, `--markdown`; 100% local) |
| `openface doctor` | Diagnose local host readiness: gateway/mirror reachability, pinned Ed25519 witness keys, HF cache & seed-home free disk space, background seed daemon state, UPnP/NAT port `6883` reachability, optional `ollama` CLI, and symlink/hardlink support |
| `openface co-sign` | Independently re-verify a catalog commit (`--from-hf` or `--dir`) and append an Ed25519 v2 witness co-signature |
| `openface search` | Offline-capable search over the Ed25519-verified OpenFace catalog snapshot |
| `openface find` | Batch reverse-identify local `.safetensors`/`.gguf` files, entire directories, or SHA-256 hex digests |
| `openface resolve` | Resolve a repo's verified Magnet/infohash via HTTPS mirrors, BEP-44 DHT (`--dht`), Nostr (`--nostr`), DNSSEC TXT (`--dns`), or IPNS (`--ipns`) |
| `openface sync --dht` | Sync the full signed `catalog.jsonl.gz` snapshot torrent strictly over Mainline BitTorrent DHT with zero DNS/HTTP |
| `openface syndicate` | Protocol-agnostic syndication (`nostr`, `catalog-torrent`, `git-mirror`, `dns-txt`, `ipns-bundle`, `bluesky`) with zero private keys on public gateways |
| `openface seed` (`daemon`) | Manage zero-copy background seeder daemon (`on`, `off`, `status`, `rm`, `--max-upload`, `--autostart`, `--latency-pad`) |
| `openface serve` / `proxy` | Run a local drop-in `HF_ENDPOINT` HTTP proxy backed by OpenFace verified manifests (fail-closed, SHA-256 verified, `--seed` zero-copy P2P auto-sharing) |
| `openface seed-hf-cache` | Scan `~/.cache/huggingface/hub`, cross-seed verified models, and optionally submit unindexed HF repos |
| `openface index-hf` | Zero-disk streaming Hugging Face indexer (`--hashing-threads`, `--checkpoint-dir`, `--include-prefix`, `--subset`, `--max-archive-size`, `--sign-key`) |
| `openface pack` | Deterministically pack a local directory into Hybrid BEP-52 `.torrent` + signed manifest |
| `openface verify` | Zero-config (`openface verify <path>`) or explicit offline (`--torrent`/`--manifest`) cryptographic verification of Ed25519 attestations and SHA-256s |
| `openface worker` | Run a distributed zero-disk witness indexer worker polling `/api/v1/archive/jobs/claim` |
| `openface mirror-sync` | Clone/sync `/api/v1/snapshot/catalog.jsonl` and verified `.torrent` blobs locally |
| `openface keygen` | Generate an Ed25519 witness keypair |
| `openface dht-backfill` | Operator utility to batch-sign and upload pre-signed BEP-44 DHT envelopes from a local witness key |
| `openface update` (`upgrade`) | Check for updates and atomically self-upgrade via Ed25519-signed (`SHA256SUMS.txt.sig`) multi-forge failover (GitHub Releases → Codeberg → mirrors) |

---

## Public HTTP API & Telemetry

All read endpoints are public, unauthenticated, and replicated across all official mirrors:

| Endpoint | Description |
| :--- | :--- |
| `GET /healthz` | Service version, read-only mirror flag, and publish-auth status |
| `GET /api/v1/stats` | Live catalog, verified bytes, Tier-0 coverage, active seed nodes, and swarm seeder/leecher counts |
| `GET /api/v1/metrics` | Prometheus text exposition metrics for monitoring & Grafana |
| `GET /api/v1/repos` | Server-side search, faceted filtering (`type`, `format`, `tier`, `health`, `org`, `license`, `tag`, `min_bytes`, `max_bytes`, `verified`, `official`, `slim`), and pagination |
| `GET /api/v1/repos/{type}/{org}/{repo}` | Full verified manifest, per-file SHA-256 list, security audit, sibling `variants[]`, immutable `revisions[]`, semantic `drift`, witness attestations, slice health, `upstream_ahead`, and BEP-44 `dht_record` |
| `GET /api/v1/repos/{type}/{org}/{repo}/variants` | Format & quantization switcher listing sibling BF16, FP8, GGUF, MLX, and NVFP4 archives ranked by Official Org & safety |
| `GET /api/v1/badge/{type}/{org}/{repo}.svg` | Shields-style live SVG status badge (`Verified · N seeders`, `Verified · WebSeed`, `RESCUED`) for READMEs |
| `GET /models/{org}/{repo}` · `/datasets/{org}/{repo}` | Clean crawlable repo pages with server-rendered SEO `<head>` metadata, JSON-LD & `/sitemap.xml` |
| `GET /feed.xml` · `/feed.json` · `/api/v1/torznab` | Verified-only RSS 2.0, JSON Feed 1.1 & Torznab feeds supporting `?org=`, `tier`, `format`, `official`, `rescued`, and `safe` |
| `GET /api/v1/torrents/{infohash_v2}.torrent` | Canonical Hybrid BEP-52 `.torrent` blob (with sovereign tracker & mirror WebSeed injection) |
| `GET /api/v1/snapshot/catalog.jsonl` | Full or compact (`?slim=1`) forkable NDJSON catalog snapshot (pre-gzipped, weak `ETag`, `If-None-Match` → `304`) |
| `GET /api/v1/swarm/endangered` | Priority-ranked endangered verified archives consumed by `openface-seeder` |
| `GET /api/v1/mirrors` | Official clearnet + Tor v3 `.onion` failover mirror list |
| `GET /api/v1/witnesses` | Active verified Ed25519 witnesses & attestation counts |
| `POST /api/v1/witnesses/cosign` | Allowlisted multi-witness endpoint to append verified Ed25519 v2 co-signatures without overwriting existing attestations |
| `GET / POST /api/v1/archive/jobs` | View or enqueue public Hugging Face repos for zero-disk witness indexing (with typosquatting guard) |
| `POST /api/v1/dht/records` | Authenticated operator endpoint for uploading pre-signed BEP-44 DHT envelopes (single or batch) |

---

## Repository Layout

```text
openface/
├── spec/                  # Canonical Packing Spec v1+v2, Manifest JSON Schema, Tier-0 Noah's Ark targets
├── docs/                  # Setup, restricted-network, disaster recovery & syndication docs (node-setup.md, restricted-networks.md, disaster-recovery.md, syndication.md, ecosystem-activation.md, become-a-witness.md, local-ui.md, cli-cookbook.md)
├── SECURITY.md            # Release signing key, SLSA verification, threat model & private disclosure policy
├── CONTRIBUTING.md        # Dev/test workflow, adding languages, and PR checklist
├── pkg/
│   ├── bencode/           # Deterministic Bencode encoder/decoder with depth & memory bounds
│   ├── torrentpack/       # Streaming O(numPieces) BEP-52 SHA-256 Merkle tree + Hybrid v1+v2 + BEP-47 padding
│   ├── manifest/          # Immutable Manifest v1, pickle/.py safety auditor, strict Ed25519 v2 witness signing
│   ├── dhtkeep/           # Serverless BEP-44 Ed25519 mutable DHT pointer signing, verification & keyless refresh
│   ├── snapshotcache/     # Gzip/ETag snapshot client with strict Ed25519 verification & local offline cache
│   ├── crossseed/         # Universal zero-copy SHA-256 cross-seeder (HF, PirateFace, ModelScope, LM Studio, Ollama, NAS)
│   ├── btclient/          # Direct qBittorrent Web UI & Transmission RPC clients for zero-copy cross-seeding
│   ├── localui/           # Embedded loopback-only browser dashboard (`openface ui`, offline-first snapshot fallback) with CSRF & Origin isolation
│   ├── staticexport/      # Zero-backend static website exporter (`openface build-static`) for IPFS, Codeberg/GitHub Pages & Tor .onion
│   ├── hwfit/             # Native RAM/VRAM detection, GGUF quant ranking (excluding auxiliary MTP/draft/imatrix) & auto-mmproj pairing
│   ├── localrun/          # Verified local inference launcher (`openface run`) for llama-server, llama-cli, mlx_lm.server, ollama & vllm
│   ├── localmodels/       # Unified local model inventory (`openface list` / `openface rm`) with active-seed deletion locks
│   ├── syndicate/         # Protocol-agnostic syndication (Nostr NIP-35, ActivityPub, ATProto, RSS/Torznab/JSON Feed, IPNS, Git, DNS, Webhooks)
│   ├── hfclient/          # Zero-disk streaming HF indexer (parallel hashing, checkpoints), cache scanner & native writer
│   ├── fastfetch/         # Parallel multi-range HTTP/WebSeed fetcher with SafeDialContext & mandatory SHA-256 checks
│   ├── p2p/               # Pure-Go BitTorrent/DHT/WebSeed engine (slice seeding, --include filters, upload cap, RTT padding)
│   ├── mirror/            # Multi-mirror HTTPS failover client with official gateway defaults
│   ├── updater/           # 24h cached release awareness & Ed25519-signed + SHA-256 verified atomic binary self-updater
│   ├── catalog/           # Persistent Catalog, full & slice-level Swarm Health, job queue, gzipped JSONL snapshot
│   ├── hfproxy/           # Drop-in HF_ENDPOINT local HTTP proxy
│   ├── tracker/           # Native BEP-15 UDP tracker scraper
│   ├── worker/            # Distributed zero-disk witness indexer worker
│   └── seeder/            # Self-healing "Endangered First" community seeder (full + partial slice adoption + DHT refresh)
├── cmd/
│   ├── openface/          # Unified CLI
│   ├── openface-api/      # Catalog API, BEP-19 WebSeed redirector, mirror sync, keyless DHT republisher & Web UI
│   └── openface-seeder/   # Standalone community seeder daemon
├── python/                # PyPI `openface-ai` thin wrapper, zero-config `huggingface_hub` hook & PEP 427 wheel builder
├── web/                   # Zero-build-dependency frontend (static-mirror, IPFS & Tor friendly)
└── deploy/                # Non-root multi-arch Dockerfiles, NAS kits (Unraid/CasaOS/TrueNAS/Synology), Homebrew & Caddy config
```

---

## Local Development & Testing

Requires **Go 1.27+** (zero CGO dependencies):

```bash
go vet ./...
go test -race -count=1 ./...
make build
```

---

## Contributing & License

Open-source AI is a shared public good. Contributions are welcome—see [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`SECURITY.md`](SECURITY.md), run a seeder node, cross-seed weights already on disk, mirror the catalog snapshot, witness model hashes, or open a pull request on [GitHub](https://github.com/openface-ai/openface).

Released under the [MIT License](LICENSE).
