# Become an OpenFace Witness

OpenFace relies on **multi-witness cryptographic consensus** rather than trusting a single organization or web gateway. Independent AI research labs, universities, archives, and homelab operators can verify archived Hugging Face commits from scratch and attach their own **Ed25519 v2 co-signatures** to the public catalog.

When multiple independent witnesses co-sign the exact same commit (`InfoHashV2`, file SHA-256s, and BEP-52 Merkle roots), no single compromised server or operator can silently swap model weights.

---

## What a Witness Does (and Does Not Need)

- **Zero model storage required:** `openface co-sign --from-hf` streams every file directly from Hugging Face at the exact pinned Git commit SHA, computes BitTorrent v1/v2 infohashes and SHA-256 digests in bounded RAM (<= 32 MiB/worker even at 256 MiB piece lengths), and automatically matches each manifest's `packing_version` (supporting both legacy OpenFace v1.0 and Packing Standard v1.1 archives) before signing.
- **Or verify local disks:** If you already host verified weights on a lab cluster or NAS, run `openface co-sign --dir <path>` to co-sign directly from local storage without re-downloading.
- **Strictly append-only:** Co-signing (`POST /api/v1/witnesses/cosign`) **only** appends your domain-separated Ed25519 v2 attestation (`openface-witness-v2\n<witness_id>\n<signed_at>\n<canonical_digest>`). It can never alter files, summaries, tiers, or other witnesses' signatures.
- **No private keys on public servers:** Your witness private key stays offline or on a locked-down verification workstation (`0600` permissions).

---

## Step 1: Generate an Ed25519 Witness Keypair

If you use a vault or hardware signer, generate a dedicated Ed25519 key there, keep its public key for Step 2 and follow the [external signer instructions](#external-signer) in Step 3.

Install `openface` from a tagged signed release on GitHub or [Codeberg Releases (`v0.5.0`)](https://codeberg.org/openface-ai/openface/releases/tag/v0.5.0), or build from source via GitHub, [Codeberg](https://codeberg.org/openface-ai/openface), or Radicle P2P (`rad clone rad:z2hKdoupZfFStHJheoc8UjD6MkQ4n --seed z6Mkt7SBHSvu9Kjw26RRNzZSXPRNnRzijppkWszxbZ22gKRM@openface.cx:8776` — see [`docs/node-setup.md`](node-setup.md)), then generate a dedicated witness keypair:

```bash
mkdir -p ~/.openface
openface keygen --out ~/.openface/witness.key
chmod 600 ~/.openface/witness.key
```

Output:
```text
Private key saved to /home/you/.openface/witness.key (keep secret!)
Public witness key : <64-char-lowercase-hex-ed25519-pubkey>
```

> **Key Hygiene:** Back up `~/.openface/witness.key` to an encrypted offline backup (e.g. hardware security module or offline password manager). Never commit it to Git, embed it in Docker images, or place it on a public web server.

---

## Step 2: Register Your Public Witness Key

To prevent Sybil flooding, OpenFace gateways only accept co-signatures from allowlisted canonical Ed25519 public keys (`--cosign-witnesses` / `OPENFACE_COSIGN_WITNESSES`).

1. Choose a stable, human-readable `--witness-id` identifying your organization (for example `stanford-crfm-witness`, `eleuther-archive`, or `homelab-eu-01`). In v2 attestations, `witness_id` and `signed_at` are cryptographically bound inside the Ed25519 signature so they cannot be spoofed.
2. Publish your **64-character hex public key** (never the private key!) on a verifiable channel owned by your organization (e.g. your GitHub org, lab website, or DNS TXT record) and open an onboarding issue/PR on `https://github.com/openface-ai/openface` (or [Codeberg](https://codeberg.org/openface-ai/openface)) with:
   - Your `--witness-id`
   - Your 64-char hex Ed25519 public key
   - A verifiable link proving organizational control of the key
3. Once added to the gateway's co-sign allowlist, your co-signatures immediately appear in `/api/v1/witnesses` and increment `verified_witnesses` across every catalog entry you verify. Users can trust your key **immediately** via `openface trust add` (below) without waiting for a new binary release; established multi-month witnesses can also be proposed for inclusion in clients' pinned `DefaultTrustedWitnessKeys`.

---

## Step 3: Stream-Verify & Co-Sign Archives (`openface co-sign`)

Streaming verification (Option A) and local verification (Option B) both support either signing method. The examples in those sections use a local key file. For an external signer, replace `--sign-key ~/.openface/witness.key` with `--sign-cmd /opt/witness/sign --sign-pubkey "$PUBLIC_KEY"` and unset `OPENFACE_SIGN_KEY`.

### External signer

To keep the private key outside the model checker, point OpenFace at a trusted executable and pin the public key you registered. The executable runs after OpenFace verifies the files. A dry run requests a real signature and prints it locally.

```sh
openface co-sign Qwen/Qwen3-0.6B-FP8 --from-hf --dry-run \
  --witness-id my-lab --sign-pubkey "$PUBLIC_KEY" --sign-cmd /opt/witness/sign
```

For example, with a [NoOops](https://nooops.dev) CLI that supports OpenFace, enable **OpenFace compatibility** on a dedicated key when you create it. The catalog requires both v1 and v2 signatures. Run `nooops connect --openface-key KEY_ID` once and approve the key. Save the following as an executable script at the path above, replacing the CLI path and Key ID. The hosted service is invite-only during development. Self-hosting is also available.

```sh
#!/bin/sh
exec "$HOME/.local/bin/nooops" sign openface KEY_ID
```

Use a dedicated account with noninteractive credential storage. A compromised checker could still ask the signer for signatures. Limit access to the witness key and review usage.

#### Signer interface

* Set `--sign-cmd` and `--sign-pubkey` (or `OPENFACE_SIGN_CMD` and `OPENFACE_SIGN_PUBKEY`). Unset `OPENFACE_SIGN_KEY` and omit `--sign-key`.
* OpenFace runs the absolute executable path directly, with no arguments, a limited environment and a 90-second timeout. Use a wrapper for arguments. Keep credentials out of the wrapper.
* The signer receives `HOME`, `PATH`, `USERPROFILE`, `SystemRoot`, `XDG_CONFIG_HOME`, `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS` when set. macOS also passes `TMPDIR`. Windows also passes `TEMP`, `TMP`, `APPDATA` and `LOCALAPPDATA`. OpenFace does not forward `HF_TOKEN`.
* Read one JSON object from stdin. It contains `version` (1), `purpose` (`openface-witness-attestation`), `repo_type`, `repo_id`, `revision`, `infohash_v2`, `witness_id` and `canonical_digest_hex`.
* Return one JSON object on stdout (8 KiB maximum) with `witness_id`, `public_key_hex`, `signed_at` (UTC in the form `YYYY-MM-DDTHH:MM:SSZ`), `signature_hex` and `signature_v2_hex`. Use the time of signing. OpenFace accepts timestamps from one minute before it starts the signer through one minute after the signer returns. Sign the 32 digest bytes for v1 and the UTF-8 string `openface-witness-v2\n<witness_id>\n<signed_at>\n<canonical_digest_hex>` for v2, using actual line breaks.
* Exit zero on success. OpenFace checks the pinned key, witness ID and both signatures before printing or submitting the result. If the signer exits with an error or returns malformed output, OpenFace can include the last 2 KiB of stderr on one line. Keep secrets out of diagnostics.

### Option A: Zero-Disk Streaming Verification from Hugging Face

Re-hashes every file at the archived commit SHA in memory and submits your v2 Ed25519 co-signature only if every file size, SHA-256, BEP-52 Merkle root, and infohash matches 100%:

```bash
openface co-sign Qwen/Qwen3-0.6B-FP8 \
  --from-hf \
  --sign-key ~/.openface/witness.key \
  --witness-id my-lab-witness
```

### Option B: Verify Against a Local Directory on Disk

```bash
openface co-sign Qwen/Qwen3-0.6B-FP8 \
  --dir ./Qwen--Qwen3-0.6B-FP8 \
  --sign-key ~/.openface/witness.key \
  --witness-id my-lab-witness
```

### Datasets, Subsets & Dry-Run Inspection

```bash
# Inspect the signed payload without submitting (--dry-run)
openface co-sign HuggingFaceFW/fineweb-2 \
  --type dataset \
  --subset eng_Latn \
  --from-hf \
  --sign-key ~/.openface/witness.key \
  --witness-id my-lab-witness \
  --dry-run
```

If **any** byte, file length, SHA-256, or BEP-52 pieces root disagrees with the catalog manifest, `openface co-sign` aborts immediately and refuses to sign.

---

## Step 4: Verify Your Attestations & Automate Co-Signing

Check your witness status and co-signed archive count on the live gateway:

```bash
curl -fsSL https://openface.co/api/v1/witnesses
curl -fsSL https://openface.co/api/v1/repos/model/Qwen/Qwen3-0.6B-FP8 | jq '.verified_witnesses, .manifest.attestations'
```

### Recommended Ongoing Cadence

- Prioritize **Tier-0 Noah's Ark** models (`GET /api/v1/repos?tier=0&status=verified`) and newly indexed official releases.
- Run a periodic scheduled job (e.g. daily systemd timer or cron) on an internal verification runner with `OPENFACE_SIGN_KEY` and `OPENFACE_WITNESS_ID` set via restricted environment files.
- Submitting a co-signature for an archive you already signed is safely idempotent (`already_signed: true`).
- If a private key is ever suspected compromised, notify OpenFace maintainers immediately so the public key can be removed from `--cosign-witnesses` and rotated cleanly.

---

## Step 5: Trusting Independent Witnesses Immediately (`openface trust`)

Starting in `v0.5.0`, users and labs do **not** need to wait for a binary release to trust an independent witness co-signer. `openface trust` manages a local user trust store at `~/.openface/witnesses.json` (written atomically with mode `0600`) that merges with OpenFace's pinned built-in witnesses:

```bash
# List all built-in pinned witnesses and user-added witnesses
openface trust list
openface trust list --json

# Add an independent lab witness public key (validated as a canonical non-small-order Ed25519 point)
openface trust add <64-char-ed25519-pubkey-hex> --label stanford-crfm-witness

# Remove a user-added witness by hex public key or label (built-in pinned keys cannot be removed)
openface trust rm stanford-crfm-witness
```

- Pass `--store <path>` to target a custom trust-store file, or override the entire trust set explicitly with `--trusted-witnesses` / `OPENFACE_TRUSTED_WITNESSES`.
- **Source & Issue Mirrors:** [GitHub](https://github.com/openface-ai/openface) · [Codeberg](https://codeberg.org/openface-ai/openface) · **Radicle P2P** (`rad:z2hKdoupZfFStHJheoc8UjD6MkQ4n` via `rad clone rad:z2hKdoupZfFStHJheoc8UjD6MkQ4n --seed z6Mkt7SBHSvu9Kjw26RRNzZSXPRNnRzijppkWszxbZ22gKRM@openface.cx:8776`).
