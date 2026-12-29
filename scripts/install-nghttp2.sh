#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 || -z "$1" ]]; then
    echo "Usage: $0 INSTALL_PREFIX" >&2
    exit 1
fi

version=1.71.0
sha256=0cdd35ecec77919b4b7b245f87fe8d2216e3d62da854eb0838c594ff058042fc
archive="nghttp2-${version}.tar.gz"

mkdir -p -- "$1"
prefix="$(cd -- "$1" && pwd -P)"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

cd "$work"

# Use the release archive, which includes generated configure files.
curl --fail --location --retry 3 --output "$archive" \
    "https://github.com/nghttp2/nghttp2/releases/download/v${version}/${archive}"

printf '%s  %s\n' "$sha256" "$archive" | sha256sum --check
tar -xzf "$archive"
cd "nghttp2-${version}"

# Only the shared C library and its development files are needed by CI.
./configure --prefix="$prefix" --libdir="$prefix/lib" \
    --enable-lib-only --disable-static
make -j "${JOBS:-$(getconf _NPROCESSORS_ONLN)}"
make install

# Verify that pkg-config resolves the new installation rather than the system library.
export PKG_CONFIG_PATH="$prefix/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
installed="$(pkg-config --modversion libnghttp2)"
if [[ "$installed" != "$version" || "$(pkg-config --variable=libdir libnghttp2)" != "$prefix/lib" ]]; then
    echo "Expected nghttp2 $version in $prefix/lib, found $installed" >&2
    exit 1
fi

echo "Installed nghttp2 $installed in $prefix"
