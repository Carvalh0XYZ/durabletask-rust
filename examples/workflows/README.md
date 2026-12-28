# Run workflows locally

Run these commands from the durabletask SDK root with the locked dependencies in the Cargo cache. Each command creates a new in-memory host. It needs no credentials, emulator or network access.

```fish
cargo run --offline --locked --example workflows -- all Taylor
cargo run --offline --locked --example workflows -- retries
cargo run --offline --locked --example workflows -- externalevents Morgan
cargo run --offline --locked --example workflows -- parallel
```

A successful run prints one JSON object. The `localWorkflowProof` field contains observed results. Generated instance IDs stay out of the output so runs with identical input produce comparable evidence. A failed assertion or unexpected workflow failure returns a nonzero exit status.

## What to try

- In `retries.rs`, change the number of temporary outages passed to `run`. Two outages produce three activity attempts and two durable timers. A rejected request stops after one attempt. A persistent outage stops after five attempts. The registry records ordinary activity errors as `RustError`. Only the known outage message qualifies for a retry.
- In `events.rs`, follow the typed checkpoint channel and the separate Stop listener. A pending Stop takes effect after the current checkpoint. The sender also forwards an approval to another instance. Logical time advances through an independent timeout. Pass a different greeting name on the command line or pass an empty string to see input validation fail.
- In `parallel.rs`, change the device list and target version. The workflow races two durable timers and schedules all updates before it waits for results. The host leases the entire batch and completes it in reverse order on one thread. The summary preserves input order and records policy refusals separately from execution failures.

Run the offline behavior scenarios with `cargo test --offline --locked --example workflows`. They also exercise an out-of-order checkpoint and duplicate device IDs. These examples demonstrate local replay and dispatch. They do not measure remote concurrency or test scheduler connectivity.
