# Compare Go samples with local Rust workflow results

From the SDK root, use the pinned durabletask-go checkout in `target/upstream/go`, a local Go toolchain and cached Rust dependencies. Run these commands in order. Stop if any command fails.

```sh
mkdir -p target/parity
env GOWORK=off GOTOOLCHAIN=local GOPROXY=off go run -p=1 examples/catalog/scan.go target/upstream/go >target/parity/go-samples.json
cargo run --offline --locked -j1 --example workflows -- all Taylor >target/parity/local-workflows.json
cargo run --offline --locked -j1 --example catalog >target/parity/sample-catalog.json
```

The scanner uses Go's parser to read the real execution list and package clauses. It does not execute any Go sample. The Rust report checks the list against runnable directories and run instructions. Each result links to the upstream README. Three entries also contain local Rust outcomes.

| Go directory | Rust evidence under `local` |
| --- | --- |
| parallel | Four concurrent updates, a blocked device and a timer race |
| externalevents | Taylor's greeting, ordered checkpoints, early stop, forwarding and timeout |
| retries | Recovery on attempt three, immediate rejection and exhaustion after five attempts |

For example, compare the retry results with `target/upstream/go/samples/retries/README.md`. Run `cargo run --offline --locked -j1 --example workflows -- retries` to inspect that scenario alone.

Local outcomes come from the Rust in-memory host. They do not attest to Go execution or service interoperability. Follow the pinned sample instructions before any live use. Service operations can delete hub data.

## Check the sample evidence in a CI run

By default, `go-events.jsonl` records a skip for `tests/samples::TestSamplesE2E`.
All 23 directories appear in `sample-catalog.json`. Only the three rows above have
a `local` result. The Rust test
`local_lifecycle::catalog::go_catalog_matches_runnable_packages_and_local_workflow_outcomes`
checks those results and the inventory for `tests/samples::TestSampleCatalogue`.
Keep that mapping separate from the opt-in program run.

The packaged quickstart also has a process check. The consumer build copies
`examples/quickstart.rs` into a new application. In `interop/proof.py`,
`consumer_proof` runs `dts-consumer` on the emulator and requires
`WordCount completed with 7 words`. With `--fail-activity`, it requires a
nonzero exit, empty stdout and the activity failure in stderr. Check the
`consumer` field of `target/interop.json` for both outcomes.

The table lists related behavior to check in each run. For each
`suite::case`, look for `test case ... ok` in `rust-suite.log`, keeping any
nested module names in the case. The emulator and Azurite suites exercise
local services. The managed transport test uses a loopback fixture.

| Go sample | Related Rust test |
| --- | --- |
| durabletaskscheduler | `scheduler_emulator::sequence_metadata_and_purge` |
| parallel | `scheduler_emulator::registry::concurrent_instances_join_all_activity_branches` |
| coroutines | `scheduler_emulator::registry::channel_yields_to_durable_branches_or_fails_deadlock` |
| timers | `scheduler_emulator::split_long_timer_history` |
| externalevents | `scheduler_emulator::event_delivery_survives_sender_replay` |
| suborchestrations | `python_emulator::ten_children_fan_out_and_complete_thirty_activities` |
| retries | `python_emulator::nested_retry_attempts` |
| rewind | `scheduler_emulator::rewind_replays_success_and_reruns_failed_activity` |
| continueasnew | `python_emulator::ordered_events_and_rollover` |
| management | `scheduler_emulator::restart_preserves_input_and_tags` |
| scheduledtasks | `python_schedule_emulator::create_describe_and_run` |
| versioning | `scheduler_emulator::registry::strict_workers_share_name_without_crossing_versions` |
| entity | `python_entities_emulator::locked_calls_exclude_competitors_and_release_after_user_exit` |
| dataconverter | `scheduler_emulator::registry::converter_crosses_activity_and_version_boundary` |
| largepayloads | `payload_azurite::dts_externalizes_large_inputs_and_outputs_but_keeps_small_inputs_inline` |
| history | `scheduler_emulator::current_raw_history_and_pinned_continue_as_new` |
| observability | `scheduler_emulator::activity_tags_and_completion_scope` |
| worker | `scheduler_emulator::drained_worker_leaves_queued_work_for_restart` |
| authentication | `managed_transport::connector::local_worker::connection_string_authenticates_a_tls_read` |
| distributedtracing | `scheduler_emulator::trace_service::propagation_through_children_failure_timer_and_events` |
| exporthistory | `archive_azurite::export_scheduler::scheduler_exports_two_generations_to_azurite` |
| replayanalysis | `scheduler_emulator::changed_code_fails_the_waiting_instance_and_serves_the_next` |
| serviceoperations | `scheduler_emulator::filtered_purge_only_owned_completed_window` and `python_entities_emulator::cleanup_of_deleted_class_state_reports_scheduler_owned_cleanup` |

The [profile](../../parity/profiles.json) requires all the Rust checks above
and the collector check. It also requires the 21 Go commands in the upstream
emulator workflow. The runner builds and runs each program with a deadline,
passes Taylor to the external event program and verifies its exit and
`SAMPLE_OK` receipt. The tracing program reads the collector output. The
replay program also checks safe and unsafe inputs with the Go analyzer.
The Rust replay test checks runtime behavior, not Go source diagnostics.

The baseline skip remains visible. The separate emulator run writes
`target/parity/go-samples.log`. The two managed Go commands, `authentication`
and `serviceoperations`, require separate evidence from an empty, disposable
Azure hub. CI never sends them to a shared hub. A passing Rust mapping does
not certify a managed deployment.
