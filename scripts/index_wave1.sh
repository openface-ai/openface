#!/usr/bin/env bash
# Zero-disk streaming batch indexer for OpenFace Wave 1 (2026 Frontier Open-Weight Models & Datasets).
# Streams weights in RAM (0 permanent disk), verifies HF LFS SHA-256, signs with Ed25519 witness key,
# and publishes real Hybrid BitTorrent v1+v2 .torrent files + manifests to your OpenFace catalog.
set -euo pipefail

OPENFACE_BIN="${OPENFACE_BIN:-./bin/openface}"
API_URL="${OPENFACE_API:-http://127.0.0.1:8080}"
WEBSEED_GW="${OPENFACE_WEBSEED_GW:-https://openface.co}"
KEY_FILE="${OPENFACE_SIGN_KEY:-$HOME/.config/openface/founder-witness.key}"
WITNESS_ID="${OPENFACE_WITNESS_ID:-openface-founder-1}"
OUT_DIR="${OPENFACE_INDEX_OUT:-./indexed-wave1}"
MODE="${1:-starter}" # "starter" (fast <10GB test wave) or "full" (full Wave 1 2026 frontier)

if [ ! -f "$KEY_FILE" ]; then
  echo "[openface] generating new founder Ed25519 witness key at $KEY_FILE..."
  "$OPENFACE_BIN" keygen --out "$KEY_FILE"
fi

STARTER_REPOS=(
  "model:Qwen/Qwen3-0.6B-FP8"
  "model:black-forest-labs/FLUX.2-klein-4B"
  "dataset:open-thoughts/OpenThoughts3-1.2M"
)

FULL_WAVE1_REPOS=(
  "model:Qwen/Qwen3-0.6B-FP8"
  "model:black-forest-labs/FLUX.2-klein-4B"
  "model:black-forest-labs/flux-3-image-klein"
  "model:black-forest-labs/flux-3-action-base"
  "model:openai/gpt-oss-20b"
  "model:Qwen/Qwen3-Coder-Next"
  "model:mistralai/Devstral-Small-2505"
  "model:google/gemma-4-31B-it"
  "model:allenai/Olmo-3-32B-Think-SFT"
  "model:Qwen/Qwen4-35B-A3B"
  "model:deepseek-ai/DeepSeek-V4.1-Flash"
  "dataset:open-thoughts/OpenThoughts3-1.2M"
)

if [ "$MODE" = "full" ]; then
  TARGETS=("${FULL_WAVE1_REPOS[@]}")
else
  TARGETS=("${STARTER_REPOS[@]}")
fi

echo "[openface] indexing ${#TARGETS[@]} 2026 frontier repositories (mode=$MODE) -> $API_URL"
for item in "${TARGETS[@]}"; do
  repo_type="${item%%:*}"
  repo_id="${item#*:}"
  echo "============================================================"
  echo "[openface] indexing [$repo_type] $repo_id"
  "$OPENFACE_BIN" index-hf \
    --type "$repo_type" \
    --repo "$repo_id" \
    --tier 0 \
    --webseed-gateway "$WEBSEED_GW" \
    --sign-key "$KEY_FILE" \
    --witness-id "$WITNESS_ID" \
    --out "$OUT_DIR" \
    --publish "$API_URL" || echo "[warn] skipped $repo_id (check HF_TOKEN if gated or retry later)"
done

echo "[openface] Wave 1 indexing pass complete!"
