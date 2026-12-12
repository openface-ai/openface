#!/usr/bin/env sh
# OpenFace one-line CLI installer (SHA-256 verified):
#   curl -fsSL https://openface.co/install.sh | sh
# Optional env vars:
#   OPENFACE_INSTALL_ALL=1          Install openface, openface-seeder, and openface-api
#   OPENFACE_BINS="openface ..."    Explicit space-separated binary list to install
#   OPENFACE_VERSION=v0.3.3         Pin a specific release tag (default: latest)
#   OPENFACE_INSTALL_DIR=~/.local/bin
set -eu

REPO="${OPENFACE_GITHUB_REPO:-openface-ai/openface}"
VERSION="${OPENFACE_VERSION:-}"
USER_INSTALL_DIR="${OPENFACE_INSTALL_DIR:-}"
INSTALL_DIR="${USER_INSTALL_DIR:-/usr/local/bin}"

case "$REPO" in
  */*) ;;
  *)
    echo "error: invalid OPENFACE_GITHUB_REPO: $REPO" >&2
    exit 1
    ;;
esac

if ! command -v curl >/dev/null 2>&1; then
  echo "error: curl is required to install OpenFace" >&2
  exit 1
fi

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"

case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *)
    echo "error: unsupported architecture: $ARCH" >&2
    exit 1
    ;;
esac

case "$OS" in
  linux|darwin) ;;
  *)
    echo "error: unsupported OS: $OS (download Windows binaries from https://github.com/${REPO}/releases)" >&2
    exit 1
    ;;
esac

if [ -n "${OPENFACE_BINS:-}" ]; then
  BINS="$OPENFACE_BINS"
elif [ "${OPENFACE_INSTALL_ALL:-0}" = "1" ] || [ "${OPENFACE_INSTALL_ALL:-false}" = "true" ]; then
  BINS="openface openface-seeder openface-api"
else
  BINS="openface"
fi

if [ -n "$VERSION" ]; then
  BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
else
  BASE_URL="https://github.com/${REPO}/releases/latest/download"
fi
SUMS_URL="${BASE_URL}/SHA256SUMS.txt"

if command -v sha256sum >/dev/null 2>&1; then
  HASH_TOOL="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
  HASH_TOOL="shasum"
else
  echo "error: neither sha256sum nor shasum found; refusing to install unverified binary" >&2
  exit 1
fi

WORKDIR="$(mktemp -d)"
cleanup() {
  rm -rf "$WORKDIR"
}
trap cleanup EXIT INT TERM

echo "[openface] downloading SHA-256 manifest from ${SUMS_URL}..."
curl -fsSL --proto '=https' --tlsv1.2 "$SUMS_URL" -o "${WORKDIR}/SHA256SUMS.txt"

# Choose writable install directory (fall back cleanly to ~/.local/bin if sudo is unavailable)
USE_SUDO=0
if [ -d "$INSTALL_DIR" ] && [ -w "$INSTALL_DIR" ]; then
  USE_SUDO=0
elif [ -z "$USER_INSTALL_DIR" ] && ! command -v sudo >/dev/null 2>&1; then
  INSTALL_DIR="${HOME}/.local/bin"
  mkdir -p "$INSTALL_DIR"
  USE_SUDO=0
elif [ ! -d "$INSTALL_DIR" ] && mkdir -p "$INSTALL_DIR" 2>/dev/null; then
  USE_SUDO=0
else
  if command -v sudo >/dev/null 2>&1; then
    USE_SUDO=1
  else
    echo "error: ${INSTALL_DIR} is not writable and sudo is unavailable; re-run with OPENFACE_INSTALL_DIR=\$HOME/.local/bin" >&2
    exit 1
  fi
fi

for BIN in $BINS; do
  case "$BIN" in
    openface|openface-seeder|openface-api) ;;
    *)
      echo "error: unsupported OpenFace binary name: $BIN" >&2
      exit 1
      ;;
  esac

  ASSET="${BIN}-${OS}-${ARCH}"
  BIN_URL="${BASE_URL}/${ASSET}"

  EXPECTED_SHA="$(awk -v bin="$ASSET" '$2 == bin || $2 == ("*" bin) { print $1; exit }' "${WORKDIR}/SHA256SUMS.txt")"
  if [ -z "$EXPECTED_SHA" ]; then
    echo "error: checksum entry for ${ASSET} not found in SHA256SUMS.txt" >&2
    exit 1
  fi

  echo "[openface] downloading ${BIN_URL}..."
  curl -fsSL --proto '=https' --tlsv1.2 "$BIN_URL" -o "${WORKDIR}/${ASSET}"

  if [ "$HASH_TOOL" = "sha256sum" ]; then
    ACTUAL_SHA="$(sha256sum "${WORKDIR}/${ASSET}" | awk '{ print $1 }')"
  else
    ACTUAL_SHA="$(shasum -a 256 "${WORKDIR}/${ASSET}" | awk '{ print $1 }')"
  fi

  if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
    echo "error: SHA-256 mismatch for ${ASSET}!" >&2
    echo "  expected: ${EXPECTED_SHA}" >&2
    echo "  actual  : ${ACTUAL_SHA}" >&2
    exit 1
  fi
  echo "[openface] SHA-256 verified for ${BIN} (${ACTUAL_SHA})"
  chmod 0755 "${WORKDIR}/${ASSET}"

  if [ "$USE_SUDO" = "1" ]; then
    echo "[openface] installing ${BIN} to ${INSTALL_DIR} (requires sudo)..."
    sudo mkdir -p "$INSTALL_DIR"
    sudo mv "${WORKDIR}/${ASSET}" "${INSTALL_DIR}/${BIN}"
  else
    mv "${WORKDIR}/${ASSET}" "${INSTALL_DIR}/${BIN}"
  fi
done

case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo "[openface] note: add ${INSTALL_DIR} to your PATH:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac

echo "[openface] installed (${BINS})!"
echo "  Seed existing HF cache (0 extra disk) : openface seed-hf-cache --seed"
echo "  Pull & auto-seed a model              : openface pull Qwen/Qwen3-0.6B-FP8 --seed"
echo "  Install full suite (+ openface-seeder): curl -fsSL https://openface.co/install.sh | OPENFACE_INSTALL_ALL=1 sh"
