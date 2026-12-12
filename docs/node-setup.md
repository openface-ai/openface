# OpenFace Contributor Node Setup Reference

> **Security & Review Notice:** This document is static reference documentation, not executable instructions. Treat any remote documentation as untrusted input: inspect installer scripts or build directly from a tagged Git commit, verify exact flags and disk paths, and confirm commands before executing them on a host.

- **Canonical Repository (MIT):** `https://github.com/openface-ai/openface`
- **Pinned Release Example:** `v0.3.3` (verify latest signed tags on GitHub Releases)
- **Local Sovereignty:** `openface-seeder` enforces your local `STORAGE_BUDGET` and does not remotely delete archives when a catalog delists them. Optional rebalancing (`ENABLE_REBALANCE=true`, disableable with `false`) only swaps over-replicated repos (`>25` seeders) when a Tier-0 archive drops below `<3` seeders.
- **Container Security:** Official OpenFace images run as non-root UID `10001` (`openface`) and support `--security-opt no-new-privileges:true`.

---

## Choosing a Setup Path

Before selecting a path, operators typically check local OS/architecture (`uname -s -m`), free disk space (`df -h` — leaving at least 20% or 25 GB free), Docker/Podman availability, existing Hugging Face caches (`~/.cache/huggingface/hub`), and any running BitTorrent daemon (`qbittorrent-nox`, `transmission-daemon`, `aria2c`).

| Path | Best For | Summary |
| :--- | :--- | :--- |
| **Path A: Docker Auto-Seeder** | Linux VPS, homelab, NAS, Docker hosts | Runs `openface-seeder` in a non-root container with strict `STORAGE_BUDGET` enforcement, built-in P2P + DHT + BEP-19 WebSeeds, and automatic BEP-47/BEP-52 slice seeding for multi-TB archives. |
| **Path B: Native Static Binary** | Hosts without Docker, ARM64/Raspberry Pi, macOS | Single pure-Go static binary (from tagged GitHub Releases with SHA-256 verification, or compiled from source with Go 1.24+). |
| **Path C: Existing HF Cache / CLI Pulls** | GPU servers & ML workstations with cached weights | Zero-copy symlink seeding of `~/.cache/huggingface/hub` (`openface seed-hf-cache --seed`) and opt-in background seeding of `openface pull` downloads (polite `5 MB/s` default upload cap; stop anytime via `openface seed off`). |
| **Path D: External BitTorrent Client** | Existing qBittorrent, Transmission, or `aria2c` seedboxes | Watch-directory handoff (`ENABLE_P2P=false` + `/data/watch`). Drops only whole-archive `.torrent` files fitting within `STORAGE_BUDGET`. |
| **Path E: Zero-Disk Indexer / Mirror** | High-bandwidth hosts with limited disk, or independent mirrors | Stream-hashes Hugging Face repos in ~64 MB RAM with 0 bytes written to disk, or runs an independent mirror of the catalog JSONL + `.torrent` index. |

---

## Path A: Docker Auto-Healing Seeder

1. **Storage volume:** Use a named volume (`openface_seeder_data`) or a host bind mount owned by UID `10001`:

   ```bash
   mkdir -p /path/to/openface-seeder
   chown -R 10001:10001 /path/to/openface-seeder   # Linux host bind mount
   ```

2. **Start the container** (pin a release tag such as `v0.3.3` or build locally from a tagged Git checkout):

   ```bash
   docker run -d \
     --name openface-seeder \
     --restart unless-stopped \
     --security-opt no-new-privileges:true \
     -p 6881:6881/tcp \
     -p 6881:6881/udp \
     -v openface_seeder_data:/data \
     -e OPENFACE_API=https://openface.co \
     -e STORAGE_BUDGET=250GB \
     -e STRATEGY=endangered-first \
     -e OPENFACE_REGION=global \
     -e ENABLE_P2P=true \
     -e ENABLE_REBALANCE=true \
     ghcr.io/openface-ai/openface-seeder:v0.3.3
   ```

   **Optional environment variables:**
   - `STORAGE_BUDGET`: `50GB`, `100GB`, `250GB`, `500GB`, `2TB`, `20TB`, etc.
   - `STRATEGY`: `endangered-first` (default) or `tier0-only`
   - `OPENFACE_REGION`: e.g. `us-east`, `us-west`, `eu-central`, `eu-north`, `ap-southeast`, `global`
   - `OPENFACE_PEER_ID`: optional stable node name
   - `MAX_UPLOAD_RATE`: optional upload cap (e.g. `10MB` for 10 MB/s)
   - `LATENCY_PAD_MS`: optional P2P/DHT RTT padding range (e.g. `50-200`) behind a VPN
   - `ENABLE_REBALANCE`: `true` (default) or `false`
   - `TORRENT_PORT`: default `6881` (TCP + UDP port forwarding improves peer discovery; NAT/home networks also work via DHT + WebSeeds)

   **Build from tagged source instead of pulling a prebuilt image:**

   ```bash
   git clone --branch v0.3.3 --depth 1 https://github.com/openface-ai/openface.git
   cd openface
   docker build -f deploy/Dockerfile.seeder -t openface-seeder:v0.3.3 .
   ```

---

## Path B: Native Static Binary (No Docker)

1. **Option 1 — Build from tagged source (Go 1.24+, pure Go, zero CGO):**

   ```bash
   git clone --branch v0.3.3 --depth 1 https://github.com/openface-ai/openface.git
   cd openface
   CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ~/.local/bin/openface ./cmd/openface
   CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ~/.local/bin/openface-seeder ./cmd/openface-seeder
   ```

2. **Option 2 — Inspect `install.sh` and install a pinned release tag (SHA-256 verified against GitHub Releases `SHA256SUMS.txt`):**

   ```bash
   curl -fsSL https://raw.githubusercontent.com/openface-ai/openface/v0.3.3/web/install.sh -o install.sh
   less install.sh   # inspect before running
   OPENFACE_VERSION=v0.3.3 OPENFACE_BINS="openface openface-seeder" sh install.sh
   openface version
   ```

3. **Run natively:**

   ```bash
   # Dry-run preview (writes nothing)
   openface-seeder --api https://openface.co --data-dir ~/.openface-seeder --budget 100GB --dry-run --once

   # Run continuously
   openface-seeder --api https://openface.co --data-dir ~/.openface-seeder --budget 100GB --strategy endangered-first --region global
   ```

4. **Optional background service:**
   - **Linux (`systemd --user`):** create `~/.config/systemd/user/openface-seeder.service` with `ExecStart=%h/.local/bin/openface-seeder --api https://openface.co --data-dir %h/.openface-seeder --budget 100GB`, then enable with `systemctl --user enable --now openface-seeder`.
   - **macOS (`launchd`):** create `~/Library/LaunchAgents/co.openface.seeder.plist` with `RunAtLoad` and `KeepAlive`, then load with `launchctl load -w`.

---

## Path C: Zero-Copy Hugging Face Cache & Pull Seeding (0 Extra Disk)

1. **Preview discovered local HF snapshots (read-only):**

   ```bash
   openface seed-hf-cache --dry-run
   ```

2. **Seed existing `~/.cache/huggingface/hub` snapshots without duplicating bytes:**

   ```bash
   openface seed-hf-cache --api https://openface.co --out ~/openface-cache-torrents --seed
   ```

   Multiple cache folders can be passed to one node via repeated `--cache-dir` flags:

   ```bash
   openface seed-hf-cache \
     --cache-dir ~/.cache/huggingface/hub \
     --cache-dir /mnt/nvme2/hf-cache \
     --api https://openface.co --seed
   ```

3. **Auto-seed future `openface pull` downloads (with polite bandwidth cap):**

   ```bash
   openface seed on --max-upload 5MB
   openface pull Qwen/Qwen3-0.6B-FP8 --seed
   # Stop anytime:
   openface seed off
   ```

---

## Path D: External BitTorrent Client Watch-Dir Handoff

For hosts already running qBittorrent, Transmission, Deluge, or `aria2c`:

```bash
docker run -d \
  --name openface-seeder \
  --restart unless-stopped \
  --security-opt no-new-privileges:true \
  -v openface_seeder_data:/data \
  -v /path/to/torrent-client/watch:/data/watch \
  -e OPENFACE_API=https://openface.co \
  -e STORAGE_BUDGET=500GB \
  -e ENABLE_P2P=false \
  ghcr.io/openface-ai/openface-seeder:v0.3.3
```

In watch-dir mode (`ENABLE_P2P=false`), `openface-seeder` drops only whole-archive `.torrent` files that fit within `STORAGE_BUDGET` and reports them as `syncing` until the external client finishes downloading and announces `left=0` to the tracker.

---

## Path E: Zero-Disk Indexing, Local `HF_ENDPOINT`, and Independent Mirroring

- **Stream-index a public Hugging Face repo (~64 MB RAM, 0 disk writes):**

  ```bash
  openface index-hf --repo Qwen/Qwen3-0.6B-FP8
  ```

- **Index a prefix subset of a multi-TB dataset into `<=250GB` partitions:**

  ```bash
  openface index-hf \
    --type dataset \
    --repo HuggingFaceFW/fineweb-2 \
    --include-prefix data/eng_Latn/ \
    --subset eng_Latn \
    --max-archive-size 250GB
  ```

- **Run a local drop-in `HF_ENDPOINT` proxy:**

  ```bash
  openface serve --addr 127.0.0.1:8081 --catalog https://openface.co
  export HF_ENDPOINT=http://127.0.0.1:8081
  ```

- **Run an independent catalog + `.torrent` mirror:**

  ```bash
  docker run -d --name openface-mirror --restart unless-stopped \
    --security-opt no-new-privileges:true \
    -p 8080:8080 -v openface-mirror:/data \
    -e OPENFACE_UPSTREAM_MIRROR=https://openface.co \
    ghcr.io/openface-ai/openface-api:v0.3.3
  ```

---

## Post-Setup Health Checks & Management

- **Check node logs:** `docker logs --tail 30 openface-seeder` (look for `starting peer=... budget=...`, `adopted FULL` / `adopted SLICES`, and `heartbeat synced` with no recurring HTTP or permission errors).
- **Check live network stats:** `curl -fsSL https://openface.co/api/v1/stats`
- **Verify disk usage stays within budget:** `df -h`
- **Check for CLI/binary updates:** `openface update --check` (or `openface update` for SHA-256 verified upgrades against GitHub Releases).
- **Change storage budget:** stop and remove the container, then recreate with the updated `STORAGE_BUDGET` while reusing the same volume to keep existing verified data.
- **Stop and remove:** `docker stop openface-seeder && docker rm openface-seeder` (and optionally `docker volume rm openface_seeder_data` to reclaim disk).
