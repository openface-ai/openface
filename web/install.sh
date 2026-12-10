#!/usr/bin/env sh
# OpenFace one-line CLI installer (SHA-256 verified):
#   curl -fsSL https://openface.co/install.sh | sh
set -eu

REPO="${OPENFACE_GITHUB_REPO:-openface-ai/openface}"
INSTALL_DIR="${OPENFACE_INSTALL_DIR:-/usr/local/bin}"

case "$REPO" in
  */*) ;;
  *)
    echo "Invalid OPENFACE_GITHUB_REPO: $REPO" >&2
    exit 1
    ;;
esac

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"

case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *)
    echo "Unsupported architecture: $ARCH" >&2
    exit 1
    ;;
esac

case "$OS" in
  linux|darwin) ;;
  *)
    echo "Unsupported OS: $OS (download Windows binaries from https://github.com/${REPO}/releases)" >&2
    exit 1
    ;;
esac

BIN_NAME="openface-${OS}-${ARCH}"
BASE_URL="https://github.com/${REPO}/releases/latest/download"
BIN_URL="${BASE_URL}/${BIN_NAME}"
SUMS_URL="${BASE_URL}/SHA256SUMS.txt"

WORKDIR="$(mktemp -d)"
cleanup() {
  rm -rf "$WORKDIR"
}
trap cleanup EXIT INT TERM

echo "[openface] downloading ${BIN_URL}..."
curl -fsSL --proto '=https' --tlsv1.2 "$BIN_URL" -o "${WORKDIR}/${BIN_NAME}"

echo "[openface] verifying SHA-256 checksum from ${SUMS_URL}..."
curl -fsSL --proto '=https' --tlsv1.2 "$SUMS_URL" -o "${WORKDIR}/SHA256SUMS.txt"

EXPECTED_SHA="$(awk -v bin="$BIN_NAME" '$2 == bin || $2 == ("*" bin) { print $1; exit }' "${WORKDIR}/SHA256SUMS.txt")"
if [ -z "$EXPECTED_SHA" ]; then
  echo "error: checksum entry for ${BIN_NAME} not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL_SHA="$(sha256sum "${WORKDIR}/${BIN_NAME}" | awk '{ print $1 }')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL_SHA="$(shasum -a 256 "${WORKDIR}/${BIN_NAME}" | awk '{ print $1 }')"
else
  echo "error: neither sha256sum nor shasum found; refusing to install unverified binary" >&2
  exit 1
fi

if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
  echo "error: SHA-256 mismatch for ${BIN_NAME}!" >&2
  echo "  expected: ${EXPECTED_SHA}" >&2
  echo "  actual  : ${ACTUAL_SHA}" >&2
  exit 1
fi
echo "[openface] SHA-256 verified (${ACTUAL_SHA})"

chmod 0755 "${WORKDIR}/${BIN_NAME}"

if [ -w "$INSTALL_DIR" ]; then
  mv "${WORKDIR}/${BIN_NAME}" "${INSTALL_DIR}/openface"
else
  echo "[openface] installing to ${INSTALL_DIR} (requires sudo)..."
  sudo mv "${WORKDIR}/${BIN_NAME}" "${INSTALL_DIR}/openface"
fi

echo "[openface] installed! Run 'openface version' or 'openface pull Qwen/Qwen3-0.6B-FP8' to begin."
