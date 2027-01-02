# OpenFace Canonical Packing Specification (v1.2, v1.1 & Legacy v1.0)

**Status:** Packing Standard v1.2 (cross-ecosystem alignment with Issue #12 / `pirateface/pirateface_cli#417` and `#598`; frozen v1.1 swarms preserved), with full backward-compatible preservation of OpenFace Spec v1.0 legacy swarms.  
**Purpose:** Guarantee that any two independent nodes — across OpenFace and compatible Packing Standard v1.2 implementations — packing the same open-source AI repository snapshot (`repo_id@revision`) produce the **exact same BitTorrent `infohash_v1` and `infohash_v2`**, enabling trustless, coordinator-free peer discovery over Mainline DHT even if `openface.co` is offline.

---

## 1. Core Invariant & Versioned Profiles

Given identical repository contents at a Git commit (`revision`), identical `name`, and the same packing profile (`packing_version`):

```text
openface pack(node_A, repo@rev, profile) == openface pack(node_B, repo@rev, profile)
  => identical bencoded `info` dictionary
  => identical `infohash_v2` (SHA-256 of bencoded `info`)
  => identical `infohash_v1` (SHA-1 of bencoded `info`)
```

Non-deterministic fields (`creation date`, `created by`, `comment`, `announce`, `announce-list`, `url-list`) live **strictly outside** the `info` dictionary and therefore never change the infohash.

- **`packing_version: "1.2"` (Opt-in with `--packing-version 1.2`; planned default in a later release):** Implements Packing Standard v1.2 (piece-length curve up to `256 MiB`, numbered `.pad/<n>-<pad_length>` on multi-file torrents including the final non-empty file where `<n>` counts emitted pad entries, no `.pad` on single-file torrents, and unified dotfile/secret exclusions). Identical to v1.1 except for how `<n>` is chosen (Section 4.2).
- **`packing_version: "1.1"` (Current default for newly indexed & packed repos):** Packing Standard v1.1 as first shipped, with `<n>` = index of the real file. Preserved **bit-for-bit** for existing v1.1 archives and witness attestations. It stays the default until mirrors and witnesses run a release that accepts `"1.2"` (older releases reject `"1.2"` manifests as non-canonical). It gives the same torrent as v1.2 unless a 0-byte or piece-aligned file comes before a padded file.
- **`packing_version` omitted or `"1.0"` (Legacy v1.0 swarms):** Preserved **bit-for-bit** for all existing OpenFace v1 archives and Ed25519 witness attestations (`--packing-version 1.0` opt-in override on CLI/worker/indexer; `openface co-sign` automatically selects the matching profile from `manifest.packing_version`).

---

## 2. Canonical File Inclusion & Ordering

1. **Root Directory Name (`info.name`):**  
   Normalized repository identifier using `--` separator and short 12-char commit suffix (`<org>--<repo>@<commit_12>`, or `<model>@<commit_12>` for bare repo IDs, e.g. `unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0`). Multi-TB dataset partitions retain OpenFace's `--<subset>` suffix (`<org>--<repo>--<subset>@<commit_12>`).
2. **Excluded Paths (Packing Standard v1.1 / v1.2 Section 3):**
   - Any path component starting with `.` (all dotfiles and dot-directories: `.git/`, `.gitattributes`, `.pad/`, `.DS_Store`, `.huggingface/`, `.no_exist/`, `.env`, etc.)
   - Any path component equal to `__pycache__` (e.g. `__pycache__/foo.pyc`, `a/__pycache__/b`)
   - Any path component starting with `id_rsa` (matching `(^|/)id_rsa`, e.g. `id_rsa`, `id_rsa.pub`, `keys/id_rsa`)
   - Case-sensitive lowercase filename suffixes `.pem`, `.key`, `.incomplete`, `.lock`, `.part`
   - OpenFace local sidecar & junk files: `Thumbs.db`, `*.tmp`, `*.metadata`, `*.openface.torrent`, `openface.manifest.v1.json`

   *Legacy v1.0 exclusions:* `.git/`, `.huggingface/`, `.no_exist/`, `.DS_Store`, `Thumbs.db`, `*.tmp`, `*.part`, `*.incomplete`, `*.lock`, `*.metadata`, `*.openface.torrent`, `openface.manifest.v1.json` (retaining dotfiles such as `.gitattributes` for existing v1.0 swarm compatibility).
3. **Symlink Handling:**  
   Symlinks inside snapshots (such as Hugging Face's `~/.cache/huggingface/hub/models--*/snapshots/<rev>/` symlinks pointing to `../../blobs/<sha256>`) MUST be dereferenced to their target regular files before packing.
4. **Canonical Path Normalization & Sorting:**
   - Paths use forward slashes (`/`) only, relative to the snapshot root, UTF-8 encoded, no leading `./` or `/`.
   - Files are sorted strictly lexicographically **per path component** (splitting on `/`, comparing each segment by raw UTF-8 byte order). This guarantees that the v1 `info.files` list matches the exact depth-first traversal order of the BEP-52 bencoded v2 `info["file tree"]` (e.g., `20231101.be/...` precedes `20231101.be-x-old/...`, and `a/b` precedes `a.txt`).
   - Empty directories are ignored.

---

## 3. Deterministic Piece Length Formula

Piece length $L$ MUST be a power of two, at least `16 KiB` (BEP-52 block size) and at most `256 MiB`, chosen deterministically from total payload size $S$ (in bytes).

### 3.1 Packing Standard v1.1 / v1.2 (Section 4 Curve — Default)

Using exact integer comparisons (`MIN_EXP = 18`, `MAX_EXP = 26`, `TARGET_PIECES = 2000`, `MAX_PIECES = 57000`, ceiling `exp = 28`):

```text
exp = 18
while exp < 26 and total_bytes > 2000 * (1 << exp):
    exp += 1
while exp < 28 and total_bytes > 57000 * (1 << exp):
    exp += 1
piece_length = 1 << exp
```

| Total Payload Size $S$ (bytes) | Canonical Piece Length $L$ |
| :--- | :--- |
| `0` .. `524,288,000` | `256 KiB` (`262144`) |
| `524,288,001` .. `1,048,576,000` | `512 KiB` (`524288`) |
| `1,048,576,001` .. `2,097,152,000` | `1 MiB` (`1048576`) |
| `2,097,152,001` .. `4,194,304,000` | `2 MiB` (`2097152`) |
| `4,194,304,001` .. `8,388,608,000` | `4 MiB` (`4194304`) |
| `8,388,608,001` .. `16,777,216,000` | `8 MiB` (`8388608`) |
| `16,777,216,001` .. `33,554,432,000` | `16 MiB` (`16777216`) |
| `33,554,432,001` .. `67,108,864,000` | `32 MiB` (`33554432`) |
| `67,108,864,001` .. `3,825,205,248,000` | `64 MiB` (`67108864`) |
| `3,825,205,248,001` .. `7,650,410,496,000` | `128 MiB` (`134217728`) |
| `7,650,410,496,001` .. unbounded | `256 MiB` (`268435456`) |

### 3.2 Legacy OpenFace v1.0 Formula

| Total Payload Size $S$ | Canonical Piece Length $L$ |
| :--- | :--- |
| $S \le 64\text{ MiB}$ | `256 KiB` (`262144`) |
| $64\text{ MiB} < S \le 512\text{ MiB}$ | `1 MiB` (`1048576`) |
| $512\text{ MiB} < S \le 4\text{ GiB}$ | `4 MiB` (`4194304`) |
| $4\text{ GiB} < S \le 32\text{ GiB}$ | `8 MiB` (`8388608`) |
| $S > 32\text{ GiB}$ | `16 MiB` (`16777216`) |

---

## 4. Hybrid BitTorrent v1 + v2 (`BEP-52`) Layout

OpenFace generates **Hybrid v1+v2** torrents so every archive works simultaneously with:
- Modern BitTorrent v2 clients (`BEP-52`, per-file SHA-256 Merkle roots, exact corruption isolation), AND
- Legacy BitTorrent v1 clients and trackers (`BEP-3`).

### 4.1 BEP-52 Per-File Merkle Trees
- Leaf block size is strictly **16 KiB (`16384` bytes)**.
- For each non-empty file:
  1. Partition file bytes into 16 KiB blocks (final block may be shorter).
  2. Hash each block with `SHA-256` to form leaf hashes.
  3. Pad the leaf layer with 32-byte all-zero hashes (`0x00 * 32`) up to the smallest power of 2 $\ge \max(\text{num\_blocks}, \text{blocks\_per\_piece})$ when file length exceeds one piece, or smallest power of 2 $\ge \text{num\_blocks}$ when file length is $\le$ one piece.
  4. Iteratively compute parent nodes `SHA-256(left || right)` until a single 32-byte **`pieces root`** remains.
  5. For files strictly larger than `piece length`, emit the **`piece layers`** entry keyed by `pieces root` containing the concatenation of the hashes at the piece-length tree layer (without trailing padding nodes beyond the actual piece count of the file).
- Zero-byte files have `length: 0` and omit `pieces root`.

### 4.2 Hybrid v1 Alignment Padding (`BEP-47`)
- **Packing Standard v1.2 and v1.1:**
  - **Single-file torrents (`len(files) == 1`):** Emit **no** `.pad` entries and do **not** zero-pad the final v1 SHA-1 piece.
  - **Multi-file torrents (`len(files) > 1`):** Every real file with `length > 0` (including the final real file) whose size is not an exact multiple of `piece length` is immediately followed by a virtual padding entry:
    ```text
    {"attr": "p", "length": pad_length, "path": [".pad", "<n>-<pad_length>"]}
    ```
    Zero-byte files emit no `.pad` entry. The two versions choose `<n>` differently:
    - **v1.2:** `<n>` is a **1-based counter of emitted pad entries** with no gaps (the first pad in `info.files` is `1`, the next `2`, ...). Zero-byte and piece-aligned files emit no pad and do not advance it. This matches `pirateface/pirateface_cli` `docs/PACKING_SPEC.md` §5 (Packing Standard v1.2, `#598`) and NostrFace's core packer.
    - **v1.1 (frozen):** `<n>` is the **1-based index** of that real file in canonical sorted order (counting zero-byte and piece-aligned real files).

    Example: `a.bin` (exactly one piece), `b.txt` (0 bytes), `c.txt` (`hello`) has a single pad, `.pad/1-262139` under v1.2 and `.pad/3-262139` under v1.1, so the two versions give different infohashes.
- **Legacy OpenFace v1.0:**
  - Every non-empty file whose size is not an exact multiple of `piece length` — **provided at least one non-empty file follows it in canonical sort order** (`hasLaterNonEmpty`) — is followed by `.pad/<pad_length>` with `"attr": "p"` and `"length": pad_length`. Trailing zero-byte files never trigger trailing padding after the last non-empty file.
- `info.pieces` contains the concatenated 20-byte `SHA-1` hashes of each aligned piece (with padding bytes treated as `0x00`).
- OpenFace's `/ws/` BEP-19 WebSeed redirector synthetically serves zero bytes with RFC 7233 `Range` support for both `.pad/<len>` (v1.0) and `.pad/<n>-<len>` (v1.1, v1.2), up to each verified archive's `piece_length - 1` (max `256 MiB`).

### 4.3 `info` Dictionary Fields (Sorted Keys per Bencode)
- `file tree`: BEP-52 nested directory/file map (`""` -> `{"length": N, "pieces root": <32 bytes>}`)
- `files`: BEP-3 v1 multi-file list (with `.pad` alignment entries)
- `meta version`: `2`
- `name`: canonical snapshot name
- `piece length`: deterministic $L$ from Section 3
- `pieces`: concatenated 20-byte SHA-1 hashes

---

## 5. BEP-19 WebSeeds (Zero-Seeder Day-1 Survival)

Top-level `url-list` includes HTTP/HTTPS WebSeed URLs pointing to upstream and mirror endpoints where files can be fetched by relative path (or Hugging Face resolve templates for OpenFace-aware clients). Standard BitTorrent clients automatically fall back to WebSeeds if swarm peer count is 0, while simultaneously seeding verified pieces to incoming peers.

---

## 6. Magnet URI Format

OpenFace emits hybrid Magnet URIs containing both v2 and v1 exact topics, display name, public trackers, and WebSeeds:

```text
magnet:?xt=urn:btmh:1220<infohash_v2_hex>&xt=urn:btih:<infohash_v1_hex>&dn=<url_encoded_name>&tr=<tracker>&ws=<webseed>
```

---

## 7. Security, Provenance & Multi-TB Extensions

Every OpenFace manifest pairs the deterministic torrent metadata with:
- Upstream Hugging Face Git commit SHA (`revision`) and optional `v0.2` dataset partition label (`subset`, canonical torrent name `<org>--<repo>--<subset>@<commit_12>`)
- Per-file full `SHA-256` checksums and deterministic piece-aligned slices (allowing smaller volunteer nodes to collaboratively seed multi-TB archives)
- Automated format & execution safety audit (`safe`, `caution_pickle` if `.pkl`/`.pickle`/`.bin`/`.pt`/`.pth`/`.ckpt`/`.joblib` files are present, `caution_python_code` if `.py`/`.pyc`/`.pyo` custom code files used by `trust_remote_code=True` are present, or `caution_pickle_and_code` if both are present)
- Multi-witness **Ed25519** cryptographic signatures:
  - Public keys and signature `R` points MUST use strict canonical encodings (`y < p`), reject all 8 small-order torsion points and `x = 0` sign-bit variants, and deduplicate by decoded 32-byte key.
  - Domain-separated v2 attestations (`signature_v2_hex`) sign `"openface-witness-v2\n" + witness_id + "\n" + signed_at_rfc3339_utc + "\n" + hex(canonical_digest)`, binding witness identity and timestamp alongside the legacy v1 digest signature (`signature_hex`) for backward compatibility.

---

## 8. Serverless BEP-44 Signed DHT Pointers

To enable zero-DNS, zero-HTTP fallback resolution (`openface pull --dht`, `openface resolve --dht`), witnesses also sign compact BEP-44 mutable Mainline DHT items using the same pinned Ed25519 keys:

- **Fixed 24-byte Salt:** `"of1:" || SHA-256("openface-bep44-v1:" + canonical_key)[:20]`, where `canonical_key` is `<type>:<lowercase_repo_id>` (or `<type>:<lowercase_repo_id>::<lowercase_subset>` for partitioned archives).
- **Compact Bencoded Payload (~140 bytes, strictly `<= 1000` bytes):**
  - `v`: payload schema version (`1`)
  - `i2`: 64-char hex `infohash_v2`
  - `i1`: optional 40-char hex `infohash_v1`
  - `r`: 40-char hex upstream commit SHA (`revision`)
  - `sz`: total archive byte size
  - `sc`: security bitmask (`bit 0 = has_pickle_files`, `bit 1 = has_python_code`) so offline DHT pulls preserve safety warnings
  - `ts`: Unix UTC timestamp
- **Keyless Republishing:** Mirrors (`OPENFACE_DHT_REPUBLISH=true`) and `openface-seeder` nodes store and periodically refresh these pre-signed BEP-44 envelopes across Mainline DHT without holding any private signing keys.

---

## 9. Normative Test Vectors & Zero-Dependency Reference Verifier

Any independent implementation of OpenFace Spec v1.0 or Packing Standard v1.1 / v1.2 (Go, Python, Rust, C++) MUST reproduce the exact `infohash_v1`, `infohash_v2`, per-file `pieces_root`, and canonical file ordering in [`spec/test_vectors.json`](./test_vectors.json).

The normative vectors cover:
1. **Prefix-collision directory sorting (`Issue #4` regression, v1.0 legacy):** `20231101.be/a.txt` MUST sort before `20231101.be-x-old/b.txt` in both v1 `info.files` and v2 `info["file tree"]`.
2. **Sibling directory vs. file ordering & nested `.pad` alignment (v1.0 legacy):** `a/z.bin` vs `a.txt` with exact BEP-47 padding between non-empty files.
3. **Trailing zero-byte files (v1.0 legacy):** Verifies zero-byte files omit `pieces root` and do not introduce trailing `.pad` entries after the final non-empty file.
4. **Multi-piece BEP-52 Merkle tree & `piece layers` (v1.0 legacy):** Verifies non-power-of-two block counts spanning multiple pieces (`piece length = 256 KiB` with `> 256 KiB` payload) produce identical `pieces root`, `piece layers`, v1 SHA-1 pieces, and hybrid infohashes.
5. **Packing Standard v1.1 Golden Conformance Vector (`Issue #12` / `pirateface_cli#417`):** `name = "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0"`, `a/b = "x" * 16385`, `a.txt = "hello"` → exact 477-byte `info` dict with `.pad/1-245759` and `.pad/2-262139`, `btih = 74315edc8eadb7c1473b4d10134190175f932a36`, `btmh = d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815`.
6. **Packing Standard v1.1 Single-File Vector:** Verifies single-file v1.1 torrents emit zero `.pad` entries and do not zero-pad the final v1 SHA-1 piece.
7. **Packing Standard v1.2 Pad Counter (`pirateface_cli` `docs/PACKING_SPEC.md` §6):** `a.bin = "x" * 262144`, `b.txt = ""`, `c.txt = "hello"` → 480-byte `info` dict with the single pad `.pad/1-262139`, `btih = bfcf7fc58a7ca0990bb5dc9c6df7385d97604158`, `btmh = bd44994903a99ee8b5dbbe2b28eb005279ddac7ecbed4d83da00325ff6da2531`.
8. **Frozen v1.1 Pad Index:** The same files under v1.1 keep `.pad/3-262139` and a different infohash, so existing v1.1 swarms still verify.

Run the zero-dependency Python 3 standard-library reference verifier (or `go test ./pkg/torrentpack`) to validate both the test vectors and any live `.torrent` file (v1.0, v1.1 or v1.2; with `--profile auto`, numbered pads are accepted under either the v1.2 or the frozen v1.1 rule):

```bash
python3 spec/verify_packing.py
python3 spec/verify_packing.py --torrent path/to/archive.openface.torrent
```
