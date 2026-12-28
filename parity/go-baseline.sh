#!/usr/bin/env bash
# CI only. Record execution of the original Go code separately from Rust.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${DTS_ISOLATED_RUNNER:?Run the upstream baseline in CI}"
root="$(cd target/upstream/go && pwd)"
out="$PWD/target/parity"
image=golang:1.26.0-bookworm
dts_image=mcr.microsoft.com/dts/dts-emulator@sha256:e85c1dff91544917c64bba4c8084444106d62e842f190b5c1fa0f5ecfcf046a3
# The private pool permits GitHub but does not list the public Go proxy.
# Resolve vanity imports from publisher archives before invoking Go.
uv run --no-project --python 3.14 parity/go_source.py
cache="$(docker volume create)"
dts=
blob=
cleanup() {
  if [[ -n "$blob" ]]; then docker rm -f "$blob" >/dev/null; fi
  if [[ -n "$dts" ]]; then docker rm -f "$dts" >/dev/null; fi
  docker volume rm "$cache" >/dev/null
}
trap cleanup EXIT
modules=(. cmd/orchestratorvet samples/distributedtracing)
common=(-v "$root:/src:ro" -v "$cache:/go" -e GOTOOLCHAIN=local)
docker run --rm "${common[@]}" --network none -w /src \
  -v "$PWD/examples/catalog:/catalog:ro" -e GOWORK=off -e GOPROXY=off \
  "$image" go run -p=1 /catalog/scan.go /src >"$out/go-samples.json"
for module in "${modules[@]}"; do
  grep -qx 'go 1.26.0' "$root/$module/go.mod"
  echo "Verifying pinned Go dependencies for $module (file proxy and direct GitHub)"
  docker run --rm "${common[@]}" -w "/src/$module" \
    -v "$PWD/target/go-proxy:/proxy:ro" -e GOPROXY=file:///proxy \
    -e GONOPROXY=github.com -e GIT_TERMINAL_PROMPT=0 \
    -e HTTPS_PROXY -e HTTP_PROXY -e NO_PROXY -e https_proxy -e http_proxy -e no_proxy \
    "$image" bash -ec 'go mod download && go mod verify' || {
      echo "Go dependency verification failed for $module. No Go tests ran." >&2
      exit 1
    }
done
# Share only a loopback network. Download dependencies before running any tests.
dts="$(docker run -d --network none -e DTS_TASK_HUB_NAMES=default,filters "$dts_image")"
export AZURITE_ACCOUNTS="testaccount:$(openssl rand -base64 32)"
export AZURITE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=testaccount;AccountKey=${AZURITE_ACCOUNTS#*:};BlobEndpoint=http://127.0.0.1:10000/testaccount;"
blob="$(docker run -d --network "container:$dts" -e AZURITE_ACCOUNTS mcr.microsoft.com/azure-storage/azurite:3.37.0)"
# Run one package at a time. Keep the original worker concurrency and
# deadlines inside each package and execute each test exactly once.
status=0
for module in "${modules[@]}"; do
  if ! docker run --rm "${common[@]}" --network "container:$dts" -w "/src/$module" \
    -e DTS_EMULATOR_ENDPOINT=http://127.0.0.1:8080 -e DTS_TASK_HUB=default \
    -e DTS_FILTER_TASK_HUB=filters -e AZURITE_CONNECTION_STRING -e GOPROXY=off \
    "$image" go test -json -p=1 -count=1 -timeout=20m ./... 2>/dev/null \
    | uv run --no-project --python 3.14 parity/go_events.py "$out"; then
    echo "Go baseline failed for $module. Inspect go-events.jsonl and go-failures.jsonl." >&2
    status=1
  fi
done
exit "$status"
