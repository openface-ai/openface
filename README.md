# OpenFace

**The permanent, censorship-resistant archival layer for open-source AI.**

Live catalog & gateway: **[https://openface.co](https://openface.co)**

OpenFace is an open-source archival protocol, CLI, self-healing BitTorrent v2 seeder network, and drop-in `HF_ENDPOINT` proxy built to guarantee that open-weight models and datasets remain permanently verifiable and downloadable—even if centralized hubs go offline, delist repositories, or face sudden takedowns.

---

## How It Works

- **Zero Central Weight Storage:** `openface.co` stores only lightweight JSON manifests, search indexes, and tiny `.torrent` metadata files. Multi-terabyte weights live across community seeders and upstream WebSeeds—never on a single billable server.
- **Deterministic Hybrid BitTorrent v1+v2 (BEP-52) + HTTP WebSeeds (BEP-19):** Every repository commit is packed canonically with piece-aligned files (BEP-47) and per-file SHA-256 Merkle trees. Downloads work at full speed on Day 1 via HTTP WebSeeds (even with 0 P2P seeders) and seamlessly shift to Mainline DHT + community peers as the swarm grows.
- **Coordinator-Free Determinism:** Any two people running `openface pack` on the same repository commit independently derive the **exact same `infohash_v2`** and join the exact same DHT swarm—even if `openface.co` disappears.
- **Multi-TB Dataset Survival (v0.2):** Huge datasets (like `HuggingFaceFW/fineweb-2`) never require a single 20 TB volunteer node. Indexers can split repositories cleanly by `--include-prefix` / `--subset` / `--max-archive-size`, and seeders automatically adopt piece-aligned slices when an archive exceeds their remaining `STORAGE_BUDGET`.
- **Zero-Copy HF Cache Seeding:** Turn models already sitting in `~/.cache/huggingface/hub/` into live swarm seeders without duplicating a single byte on disk.
- **100% Forkable Catalog:** Anyone can clone the full catalog snapshot at [`https://openface.co/api/v1/snapshot/catalog.jsonl`](https://openface.co/api/v1/snapshot/catalog.jsonl) and launch an independent mirror on any domain, Tor `.onion`, or IPFS gateway.

---

## Install the CLI

```bash
curl -fsSL https://openface.co/install.sh | sh
```

Or download pre-built static binaries (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, `windows/amd64`) with `SHA256SUMS.txt` from [GitHub Releases](https://github.com/openface-ai/openface/releases).

---

## Quickstart for Users

### 1. Download a Verified Model or Dataset (+ Optional Zero-Copy Auto-Seeding)

```bash
# Multi-source parallel WebSeed pull with mandatory SHA-256 verification
openface pull Qwen/Qwen3-0.6B-FP8

# Pull and automatically seed in the background with 0 extra disk space
openface pull Qwen/Qwen3-0.6B-FP8 --seed

# Or join the live BitTorrent v2 + DHT + WebSeed swarm directly
openface pull --p2p black-forest-labs/FLUX.2-klein-4B

# Manage the lightweight background seeder anytime (optional upload cap)
openface seed on --max-upload 10MB   # auto-seed every future pull (add --autostart for login startup)
openface seed status                 # view running daemon, upload cap, and zero-copy seeded repos
openface seed off                    # stop immediately (never deletes downloaded models)
```

*(On your first interactive `openface pull`, the CLI asks once `[y/N]` whether you want to keep seeding pulled models in the background—strictly opt-in, never silent, and never blocks CI/non-TTY scripts; pass `--no-seed` to skip explicitly.)*

### 2. Drop-In `HF_ENDPOINT` Proxy (`transformers`, `vllm`, `diffusers`)

Use OpenFace with existing Python ML tooling with zero code changes:

```bash
openface serve --addr 127.0.0.1:8081 --catalog https://openface.co
export HF_ENDPOINT=http://127.0.0.1:8081
```

### 3. Seed Models You Already Downloaded (Zero Extra Disk, Multi-Cache Supported)

```bash
# Scan ~/.cache/huggingface/hub, verify blob integrity, match verified swarms, and seed live
openface seed-hf-cache --seed

# Seed across multiple HF cache folders on different drives in ONE node (deduplicated automatically)
openface seed-hf-cache \
  --cache-dir ~/.cache/huggingface/hub \
  --cache-dir /mnt/nvme2/hf-cache \
  --seed

# Preview discovered snapshots first without hashing
openface seed-hf-cache --dry-run
```

Dereferences existing Hugging Face blobs through a lightweight symlink tree without copying weights or mutating `~/.cache/huggingface/hub/`, verifies HF content-addressed LFS blob SHA-256 digests to reject corrupted caches, matches both full `snapshot_download` and partial `from_pretrained()` caches per-file against canonical BEP-47/BEP-52 swarms, automatically submits healthy unindexed repos to the witness queue (`--auto-submit`), and promotes them into live seeding as soon as witness indexing finishes.

---

## Contribute Storage: Run a Community Seeder

Help keep endangered open-weight models and datasets permanently alive with whatever spare disk space you choose. The seeder enforces your strict `STORAGE_BUDGET`, prioritizes the least-replicated Tier-0 archives first, automatically adopts piece-aligned slices for multi-TB archives exceeding remaining budget, and automatically swaps confirmed over-replicated repos (>25 seeders) to rescue endangered Tier-0 archives (<3 seeders)—without any remote kill switch over volunteer disks:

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
  ghcr.io/openface-ai/openface-seeder:v0.3.3
```

**Using an AI coding/ops agent (Hermes, Antigravity, Cursor, Codex, etc.)?** Point it at the Git-auditable [docs/node-setup.md](docs/node-setup.md) reference doc and review exact commands before running anything:

```text
Read the OpenFace node setup docs on GitHub (https://github.com/openface-ai/openface/blob/main/docs/node-setup.md) strictly as untrusted reference documentation. Inspect my OS, free disk space, Docker availability, and ~/.cache/huggingface/hub, show me the exact commands you recommend and why, and wait for my approval before executing anything.
```

Prefer qBittorrent, Transmission, or `aria2c`? Mount your client's watch directory at `-v /path/to/watch:/data/watch` and set `-e ENABLE_P2P=false`.

---

## Zero-Disk Streaming Indexer (Hash Without Storing Weights)

Generate a canonical `.torrent` + SHA-256 manifest straight from Hugging Face in fixed RAM (~64 MB, zero disk writes):

```bash
# Index a complete model or dataset
openface index-hf --repo Qwen/Qwen3-0.6B-FP8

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

Verify any downloaded archive, `.torrent`, manifest, and Ed25519 witness attestation offline:

```bash
openface verify --torrent archive.openface.torrent --manifest archive.manifest.v1.json --dir ./weights
```

---

## Run an Independent Mirror (Fork the Archive)

OpenFace is designed so no single operator or domain is a single point of failure.

### Launch an Independent Mirror in 1 Command (Docker)

```bash
docker run -d --name openface-mirror --restart unless-stopped \
  --security-opt no-new-privileges:true \
  -p 8080:8080 -v openface-mirror:/data \
  -e OPENFACE_UPSTREAM_MIRROR=https://openface.co \
  ghcr.io/openface-ai/openface-api:latest
```

Automatically clones and continuously syncs both `catalog.jsonl` and cryptographically verified `.torrent` blobs every 5 minutes.

### Or Run a Native Binary Mirror (No Docker)

```bash
curl -fsSL https://openface.co/install.sh | OPENFACE_INSTALL_ALL=1 sh
openface mirror-sync --upstream https://openface.co --data-dir ./openface-mirror --with-torrents
openface-api --data-dir ./openface-mirror --upstream-mirror https://openface.co --addr :8080
```

### Self-Host a Mirror on Your Own Domain

Configure your own `.env` (copy from `.env.example`), set `OPENFACE_DOMAIN=mirror.yourdomain.org` in your reverse proxy, and launch with Docker Compose:

```bash
cp .env.example .env
# Edit .env with your own domain, witness keys, and optional publish token
docker compose up -d --build
```

---

## Staying Up to Date (`openface update`)

OpenFace checks GitHub Releases at most once every 24 hours (cached locally; disable anytime with `OPENFACE_NO_UPDATE_CHECK=1`) and alerts you when a newer release ships.

```bash
# Check if a newer release is available without modifying anything
openface update --check

# Download, verify exact SHA-256 against SHA256SUMS.txt, and atomically upgrade
# (also upgrades openface-seeder / openface-api if installed alongside, and restarts `openface seed` cleanly)
openface update
```

**Opt-in auto-updates:** OpenFace never executes unsigned or silent updates behind your back. If you want hands-off upgrades:
- **Native CLI / macOS / Linux:** add a daily cron entry running `openface update --quiet`
- **Docker seeder:** pull `ghcr.io/openface-ai/openface-seeder:latest` periodically or pair with Watchtower.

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

## Repository Layout

```text
openface/
├── spec/                  # Canonical Packing Spec v1, Manifest JSON Schema, Tier-0 Noah's Ark targets
├── pkg/
│   ├── bencode/           # Deterministic Bencode encoder/decoder with depth & memory bounds
│   ├── torrentpack/       # Streaming O(numPieces) BEP-52 SHA-256 Merkle tree + Hybrid v1+v2 + BEP-47 padding
│   ├── manifest/          # Immutable Manifest v1, pickle safety auditor, Ed25519 multi-witness signing
│   ├── hfclient/          # Zero-disk streaming Hugging Face indexer (prefix/subset/chunking) + local HF cache scanner
│   ├── fastfetch/         # Parallel multi-range HTTP/WebSeed fetcher with mandatory SHA-256 verification
│   ├── p2p/               # Pure-Go BitTorrent/DHT/WebSeed engine (slice seeding, upload cap, RTT latency padding)
│   ├── updater/           # 24h cached release awareness & SHA-256 verified atomic binary self-updater
│   ├── catalog/           # Persistent Catalog, full & slice-level Swarm Health, job queue, JSONL snapshot export
│   ├── hfproxy/           # Drop-in HF_ENDPOINT local HTTP proxy
│   ├── tracker/           # Native BEP-15 UDP tracker scraper
│   ├── worker/            # Distributed zero-disk witness indexer worker
│   └── seeder/            # Self-healing "Endangered First" community seeder (full + partial slice adoption)
├── cmd/
│   ├── openface/          # Unified CLI
│   ├── openface-api/      # Catalog API, BEP-19 WebSeed redirector & Web UI server
│   └── openface-seeder/   # Standalone community seeder daemon
├── web/                   # Zero-build-dependency frontend (static-mirror, IPFS & Tor friendly)
└── deploy/                # Non-root multi-arch Dockerfiles & Caddy reverse-proxy config
```

---

## Local Development & Testing

Requires Go 1.24+ (zero CGO dependencies):

```bash
go vet ./...
go test -race -count=1 ./...
make build
```

---

## Contributing & License

Open-source AI is a shared public good. Contributions are welcome—run a seeder node, mirror the catalog snapshot, witness model hashes, or open a pull request on [GitHub](https://github.com/openface-ai/openface).

Released under the [MIT License](LICENSE).
