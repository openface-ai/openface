#!/usr/bin/env sh
# OpenFace one-line CLI installer: curl -fsSL https://openface.co/install.sh | sh
set -eu

REPO="${OPENFACE_GITHUB_REPO:-openface-ai/openface}"
INSTALL_DIR="${OPENFACE_INSTALL_DIR:-/usr/local/bin}"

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
    echo "Unsupported OS: $OS (download Windows binaries from https://github.com/$REPO/releases)" >&2
    exit 1
    ;;
esac

BIN_NAME="openface-${OS}-${ARCH}"
URL="https://github.com/${REPO}/releases/latest/download/${BIN_NAME}"

echo "[openface] downloading ${URL}..."
TMP="$(mktemp)"
curl -fL "$URL" -o "$TMP"
chmod +x "$TMP"

if [ -w "$INSTALL_DIR" ]; then
  mv "$TMP" "${INSTALL_DIR}/openface"
else
  echo "[openface] installing to ${INSTALL_DIR} (requires sudo)..."
  sudo mv "$TMP" "${INSTALL_DIR}/openface"
fi

echo "[openface] installed! Run 'openface version' or 'openface serve' to begin."
