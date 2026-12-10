# OpenFace (`openface.co`) — The Unstoppable Archive for Open-Source AI

OpenFace is an open-source, decentralized archival protocol, CLI, self-healing P2P seeder network, and forkable web gateway designed to guarantee the permanent survival of open-weight AI models and datasets.

## Why OpenFace Cannot Be Shut Down or Bankrupted

1. **Zero Central Model Storage:** `openface.co` hosts **only** lightweight JSON manifests, search indexes, and ~50 KB `.torrent` metadata files (~$50–$105/month fixed infra). Multi-terabyte weights never touch our servers.
2. **Canonical BitTorrent v2 (BEP-52) + HTTP WebSeeds (BEP-19):** Every repository commit is packed deterministically into a Hybrid BitTorrent v1+v2 `.torrent` with per-file SHA-256 Merkle trees and HTTP WebSeeds. Downloads work at full speed on Day 1 (even with 0 community seeders) and automatically survive if upstream hubs go offline.
3. **Coordinator-Free Determinism:** Any two strangers independently running `openface pack` on the same model commit derive the **exact same `infohash_v2`** and join the same Mainline DHT swarm—even if `openface.co` is offline.
4. **Zero-Copy HF Cache Seeding:** Developers can run `openface seed-hf-cache` to seed models already sitting in `~/.cache/huggingface/hub/` without duplicating a single byte on disk.
5. **Drop-In `HF_ENDPOINT` Compatibility:** Run `openface serve` and set `export HF_ENDPOINT=http://127.0.0.1:8081` so `transformers`, `vllm`, `diffusers`, and `huggingface_hub` pull SHA-256-verified models via OpenFace with zero code changes.
6. **100% Forkable Catalog:** Export the entire OpenFace catalog anytime via `/api/v1/snapshot/catalog.jsonl` and launch an independent mirror on any domain, Tor `.onion`, or IPFS.

---

## Repository Structure

```text
openface/
├── spec/                  # OpenFace Canonical Packing Spec v1, Manifest JSON Schema, Tier-0 Noah's Ark seed list
├── pkg/
│   ├── bencode/           # Deterministic RFC-compliant Bencode encoder/decoder (zero dependencies)
│   ├── torrentpack/       # Streaming O(numPieces) BEP-52 SHA-256 Merkle tree + Hybrid v1+v2 + BEP-19 WebSeeds
│   ├── manifest/          # Immutable Manifest v1, pickle safety auditor, Ed25519 multi-witness signing
│   ├── hfclient/          # Zero-disk streaming Hugging Face indexer + ~/.cache/huggingface/hub scanner
│   ├── catalog/           # Persistent Catalog, Swarm Health classification, Archive queue, JSONL snapshot export
│   ├── hfproxy/           # Drop-in HF_ENDPOINT local compatibility HTTP proxy
│   └── seeder/            # Self-healing "Endangered First" community seeder engine
├── cmd/
│   ├── openface/          # Unified CLI (pack, verify, index-hf, seed-hf-cache, serve, keygen)
│   ├── openface-api/      # openface.co Catalog API + Web Gateway server
│   └── openface-seeder/   # Standalone Docker community seeder daemon
├── web/                   # Zero-build-dependency openface.co frontend (IPFS & Tor mirror ready)
└── deploy/                # Dockerfiles + zero-config Caddy HTTPS config for openface.co
```

---

## Quickstart (Local Development)

### 1. Build & Run All Tests (Zero External Go Dependencies)

```bash
make test
make build
```

### 2. Launch `openface.co` Locally (Catalog API + Web Portal)

```bash
make run-api
# Open http://localhost:8080 in your browser!
```

### 3. Pack Any Local Model Directory into a Canonical Hybrid BT v2 Archive

```bash
./bin/openface keygen --out witness.key
./bin/openface pack \
  --dir ./my-model \
  --repo myorg/my-open-model \
  --rev abc1234 \
  --license Apache-2.0 \
  --sign-key witness.key \
  --witness-id founder-node \
  --publish http://127.0.0.1:8080
```

### 4. Zero-Disk Streaming Index Directly from Hugging Face

Hashes a remote Hugging Face model in fixed RAM (0 bytes stored on disk!), verifies LFS SHA-256 digests, emits `.torrent` + manifest, and publishes directly to OpenFace:

```bash
./bin/openface index-hf \
  --repo Qwen/Qwen2.5-0.5B-Instruct \
  --publish http://127.0.0.1:8080
```

### 5. Use Drop-In `HF_ENDPOINT` Proxy

```bash
./bin/openface serve --addr 127.0.0.1:8081 --catalog http://127.0.0.1:8080
export HF_ENDPOINT=http://127.0.0.1:8081
```

### 6. Deploy `openface.co` to Production (Single $25/mo VPS)

Point `openface.co` DNS `A` record to your VPS and run:

```bash
docker compose --profile prod up -d --build
```

Caddy automatically provisions Let's Encrypt TLS certificates for `openface.co`.

---

## Contributing & Mission

Open-source AI is a shared civilizational resource. Run a seeder node, mirror the catalog snapshot, witness model hashes, or submit pull requests. Licensed under MIT.
