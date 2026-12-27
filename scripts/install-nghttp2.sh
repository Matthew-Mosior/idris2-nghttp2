#!/usr/bin/env bash
set -euo pipefail

# Compatibility test against the supported minimum, not a production pin.
version="${NGHTTP2_VERSION:-1.64.0}"
prefix="${1:-$HOME/.local/nghttp2}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 3 \
  "https://github.com/nghttp2/nghttp2/releases/download/v${version}/nghttp2-${version}.tar.gz" \
  -o "$work/nghttp2.tar.gz"
tar -xzf "$work/nghttp2.tar.gz" -C "$work"
cd "$work/nghttp2-$version"
./configure --enable-lib-only --prefix="$prefix"
make -j2
make install
