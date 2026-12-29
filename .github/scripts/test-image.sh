#!/usr/bin/env bash
# test-image.sh <image>
#
# Starts <image> the way docker-compose.yml does and waits until Docker calls it
# healthy, twice: the second time on the data of the first.
set -euo pipefail

image=${1:?usage: test-image.sh <image>}
name=matter-rs-server-test-$$
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fabric=
for run in first second; do
  docker run -d --name "$name" --network host -v "$name:/data" \
    -e PORT=55580 -e LISTEN_ADDRESS=127.0.0.1 -e MRS_MDNS_HOSTNAME=matter-rs-server-test \
    --health-interval 2s "$image" >/dev/null
  for _ in $(seq 30); do
    status=$(docker inspect -f '{{.State.Status}}/{{.State.Health.Status}}' "$name")
    [[ $status == running/starting ]] || break
    sleep 1
  done
  log=$(docker logs "$name" 2>&1)
  if [[ $status != running/healthy ]]; then
    echo "error: the $run start is '$status', not healthy" >&2
    echo "$log" >&2
    exit 1
  fi
  now=$(grep -o 'compressed 0x[0-9a-f]*' <<<"$log")
  if [[ -n $fabric && $now != "$fabric" ]]; then
    echo "error: the second start made a new fabric, so /data is not kept" >&2
    exit 1
  fi
  fabric=$now
  echo "$run start: healthy, fabric $now"
  docker stop "$name" >/dev/null
  code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
  if [[ $code != 0 ]]; then
    echo "error: docker stop ended with exit code $code" >&2
    exit 1
  fi
  docker rm "$name" >/dev/null
done

docker run --rm --entrypoint matter-rs-migrate "$image" --version
