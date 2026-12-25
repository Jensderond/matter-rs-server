#!/usr/bin/env bash
# package.sh <version> <target> <out-dir>
#
# Checks the binaries that build-release.sh made for <target> and packs them
# with LICENSE and README.md into
# <out-dir>/matter-rs-server-v<version>-<target>.tar.gz, under a top directory
# of the same name. Needs GNU tar, and a host that can run <target>.
set -euo pipefail
cd "$(dirname "$0")/../.."

usage='usage: package.sh <version> <target> <out-dir>'
version=${1:?$usage}
target=${2:?$usage}
out=${3:?$usage}

name=matter-rs-server-v$version-$target
bins=${CARGO_TARGET_DIR:-target}/$target/release
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/$name" "$out"

for bin in matter-rs-server matter-rs-migrate; do
  kind=$(file -b "$bins/$bin")
  echo "$bin: $kind"
  if [[ $kind != *"statically linked"* && $kind != *"static-pie linked"* ]]; then
    echo "error: $bin is not a static binary" >&2
    exit 1
  fi
  reported=$("$bins/$bin" --version)
  if [[ $reported != "$bin $version" ]]; then
    echo "error: $bin --version says '$reported', expected '$bin $version'" >&2
    exit 1
  fi
  install -m 755 "$bins/$bin" "$stage/$name/$bin"
done
install -m 644 LICENSE README.md "$stage/$name/"

# Fixed order, owner and times: the same binaries give the same archive.
tar --sort=name --owner=0 --group=0 --numeric-owner \
  --mtime="@$(git log -1 --format=%ct)" \
  -C "$stage" -cf - "$name" | gzip -9n > "$out/$name.tar.gz"
tar -tzvf "$out/$name.tar.gz"
