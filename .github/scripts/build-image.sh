#!/usr/bin/env bash
# build-image.sh <version> <dir> [docker buildx build options...]
#
# Builds the container image from the archives that package.sh made, as found in
# <dir>. The platforms, tags and output are up to the options.
set -euo pipefail
cd "$(dirname "$0")/../.."

usage='usage: build-image.sh <version> <dir> [options...]'
version=${1:?$usage}
dir=${2:?$usage}
shift 2

binaries=$(mktemp -d)
trap 'rm -rf "$binaries"' EXIT
for arch in amd64:x86_64 arm64:aarch64; do
  archive=$dir/matter-rs-server-v$version-${arch#*:}-unknown-linux-musl.tar.gz
  [[ -f $archive ]] || continue
  mkdir "$binaries/${arch%:*}"
  tar -xzf "$archive" -C "$binaries/${arch%:*}" --strip-components=1
done

docker buildx build "$@" \
  --build-context "binaries=$binaries" \
  --label "org.opencontainers.image.version=$version" \
  --label org.opencontainers.image.source=https://github.com/Jensderond/matter-rs-server \
  --label org.opencontainers.image.licenses=Apache-2.0 \
  --label "org.opencontainers.image.description=Lightweight Matter server for Home Assistant" \
  .
