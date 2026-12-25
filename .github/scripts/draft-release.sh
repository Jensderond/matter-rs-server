#!/usr/bin/env bash
# draft-release.sh <tag> <dir>
#
# Writes SHA256SUMS over the archives in <dir> and puts them all on a draft
# release for <tag>. A draft that exists already is updated, notes included; a
# published release is never touched. Needs GH_TOKEN and GH_REPO.
set -euo pipefail
cd "$(dirname "$0")/../.."

usage='usage: draft-release.sh <tag> <dir>'
tag=${1:?$usage}
dir=${2:?$usage}

notes=docs/release-notes/$tag.md
if [[ ! -s $notes ]]; then
  echo "error: $notes is missing or empty" >&2
  exit 1
fi

for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl; do
  if [[ ! -f $dir/matter-rs-server-$tag-$target.tar.gz ]]; then
    echo "error: no archive for $target in $dir" >&2
    exit 1
  fi
done
(cd "$dir" && sha256sum -- *.tar.gz > SHA256SUMS && cat SHA256SUMS)

# The list, not `gh release view`: only a list tells "no release" from an API
# error, and shows two drafts for one tag.
found=$(TAG=$tag gh api --paginate "repos/$GH_REPO/releases?per_page=100" \
  --jq '.[] | select(.tag_name == env.TAG) | if .draft then "draft" else "published" end')

case $found in
  '')
    gh release create "$tag" --draft --verify-tag --title "$tag" --notes-file "$notes" \
      "$dir"/*.tar.gz "$dir/SHA256SUMS"
    ;;
  draft)
    echo "updating the existing draft for $tag"
    gh release edit "$tag" --title "$tag" --notes-file "$notes"
    gh release upload "$tag" --clobber "$dir"/*.tar.gz "$dir/SHA256SUMS"
    ;;
  *)
    echo "error: not touching $tag, it has a published release or several drafts: ${found//$'\n'/, }" >&2
    exit 1
    ;;
esac
