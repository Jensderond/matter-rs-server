#!/usr/bin/env bash
# check-tag.sh <tag>
#
# Fails unless <tag> is `v` + the version of every workspace crate and
# docs/release-notes/<tag>.md exists. Prints the version on stdout.
set -euo pipefail
cd "$(dirname "$0")/../.."

tag=${1:?usage: check-tag.sh <tag>}

metadata=$(cargo metadata --locked --no-deps --format-version 1)
versions=$(jq -r '[.packages[].version] | unique | .[]' <<<"$metadata")
if [[ $versions == *$'\n'* ]]; then
  echo "error: the workspace crates have different versions: ${versions//$'\n'/, }" >&2
  exit 1
fi
if [[ $tag != "v$versions" ]]; then
  echo "error: tag '$tag' does not match the workspace version, expected 'v$versions'" >&2
  exit 1
fi

notes=docs/release-notes/$tag.md
if [[ ! -s $notes ]]; then
  echo "error: $notes is missing or empty; write the release notes before tagging" >&2
  exit 1
fi

echo "$versions"
