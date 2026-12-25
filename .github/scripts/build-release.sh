#!/usr/bin/env bash
# build-release.sh <target>
#
# Builds the two release binaries for a musl <target>. Needs cargo-zigbuild and
# zig, see .github/requirements-zigbuild.txt.
set -euo pipefail
cd "$(dirname "$0")/../.."

target=${1:?usage: build-release.sh <target>}

cargo zigbuild --release --locked --target "$target" \
  -p matter-rs-server -p matter-rs-migrate --bins
