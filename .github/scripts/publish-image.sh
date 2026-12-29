#!/usr/bin/env bash
# publish-image.sh <tag> <dir>
#
# Pushes the image of the published release <tag>, built from its archives in
# <dir>, for amd64 and arm64. It is tagged with the version, and unless it is a
# pre-release also with <major>.<minor>, and with `latest` if GitHub shows it as
# the latest release. Needs GH_TOKEN, GH_REPO and a login to ghcr.io.
set -euo pipefail
cd "$(dirname "$0")/../.."

usage='usage: publish-image.sh <tag> <dir>'
tag=${1:?$usage}
dir=${2:?$usage}
version=${tag#v}
image=ghcr.io/${GH_REPO,,}

for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl; do
  if [[ ! -f $dir/matter-rs-server-$tag-$target.tar.gz ]]; then
    echo "error: no archive for $target in $dir" >&2
    exit 1
  fi
done

tags=(-t "$image:$version")
if [[ $(gh release view "$tag" --json isPrerelease --jq .isPrerelease) == false ]]; then
  tags+=(-t "$image:${version%.*}")
  # Not for a patch of an older series.
  if [[ $(gh api "repos/$GH_REPO/releases/latest" --jq .tag_name) == "$tag" ]]; then
    tags+=(-t "$image:latest")
  fi
fi

docker buildx create --use --name publish >/dev/null
.github/scripts/build-image.sh "$version" "$dir" --platform linux/amd64,linux/arm64 "${tags[@]}" --push
docker buildx imagetools inspect "$image:$version"
