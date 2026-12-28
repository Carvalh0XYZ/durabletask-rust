#!/usr/bin/env bash
# Run from the existing path-filtered CI job.
set -euo pipefail
: "${DTS_ISOLATED_RUNNER:?CI only}"
cd "$(dirname "$0")/.."
mkdir -p target/parity
out=target/parity
rm -f "$out"/*.{json,jsonl,txt,log} target/interop.json target/emulator-build.jsonl
uv run --no-project --python 3.14 parity/check_emulator_artifacts.py
# Microsoft collection probes the development storage account on port 10000.
# Fail on a port collision instead of reusing another job's storage.
blob="$(docker run -d --rm -p 127.0.0.1:10000:10000 mcr.microsoft.com/azure-storage/azurite:3.37.0)"
trap 'docker rm -f "$blob" >/dev/null' EXIT
status=0
# The standalone tree omits the Functions provider. Compile that exact export too.
standalone=
if [[ -f publish/export.py ]]; then
  standalone=$(mktemp -d target/standalone.XXXXXXXX)
  uv run --no-project --python 3.14 publish/export.py "$standalone/sdk" >"$out/export.json"
fi
uv run --no-project --python 3.14 parity/discover.py || status=1
if [[ -f "$out/python.txt" ]]; then
  uv run --no-project --locked parity/python_baseline.py || status=1
  uv run --no-project --locked parity/python_client.py --originals || status=1
fi
docker rm -f "$blob" >/dev/null
trap - EXIT
if [[ -f "$out/go.txt" ]]; then
  uv run --no-project --python 3.14 parity/check_go_events.py || status=1
  bash parity/go-baseline.sh || status=1
fi
docker run --rm --user "$(id -u):$(id -g)" -e CARGO_HOME=/tmp/cargo \
  -e STANDALONE="$standalone" -v "$PWD:/sdk" -w /sdk rust:1.100.0-bookworm bash -ec '
    cargo build --locked -j1 --example interop --example client_bridge
    cargo build --locked -j1 --features managed-proof --example managed --example business
    cargo test --locked -j1 --example workflows -- --test-threads=1
    cargo run --locked -j1 --example workflows -- all Taylor >target/parity/local-workflows.json
    cargo run --locked -j1 --example catalog >target/parity/sample-catalog.json
    if [[ -n "$STANDALONE" ]]; then
      cargo check --locked --all-targets --all-features --target-dir /sdk/target \
        --manifest-path "$STANDALONE/sdk/Cargo.toml"
    fi
    bash parity/consumer.sh
    status=0
    suites=(
      contract replay history tags purge state failure_details history_serialization
      resilience filters rewind failure_properties retry_policy retry_replay scheduled_models
      history_readers export_models version_compare resource_id schedules entity_dispatch
      payload query streamed_history entity_query rewind_client export_client entity_locks
      composition rollover worker_drain entity_worker workflow_context entity_signal
      version_reuse managed_readiness export_storage export_orchestration export_worker
      payload_resolution schedule_wrapper schedule_transitions connection_options
      worker_options retained_history blob_options python_dispatch python_codec
      python_executor python_tracing export_options executor_calls
      history_conversion activity_context channels client_errors codec_containers
      dispatch_recovery executor_events
      client_lifecycle converter_types entity_turns executor_turns
      export_delivery export_encoding
      go_tracing history_events
      managed_options memory_query payload_failures sandbox_profile
      task_cancel task_registry task_teardown turn_history
      worker_filters
      channel_selection client_propagation codec_formats memory_rewind
      payload_io
      export_stream worker_completion
      archive_delivery delivery_tracing local_host
      managed_transport payload_transport python_runtime python_schedules
      python_workflows retained_content scheduler_client session_recovery local_lifecycle
      task_runtime typed_conversion worker_sessions
    )
    for suite in "${suites[@]}"; do
      features=python-oracle
      if [[ "$suite" == managed_transport ]]; then features+=,managed-proof; fi
      cargo test --locked -j1 --features "$features" --test "$suite" -- --test-threads=1 --format pretty >"target/parity/rust-$suite.log" || status=1
    done
    cargo test --locked -j1 --features emulator-tests --no-run \
      --test python_schedule_emulator --test python_emulator --test scheduler_emulator \
      --test python_entities_emulator --test payload_azurite --test archive_azurite \
      --message-format=json-render-diagnostics \
      >target/emulator-build.jsonl || status=1
    exit "$status"
  ' || status=1
uv run --no-project --locked parity/python_client.py --rust-tests || status=1
uv run --no-project --locked interop/proof.py || status=1
if [[ -f "$out/python.txt" ]]; then
  uv run --no-project --locked parity/python_client.py target/upstream/python || status=1
fi
uv run --no-project --python 3.14 parity/report.py --ci
exit "$status"
