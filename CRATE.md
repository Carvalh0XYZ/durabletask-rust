# Durable Task for Rust

A Rust client and worker for the Azure Durable Task Scheduler. The scheduler
stores the history, timers and work queue. Your process runs the workflows,
activities and entities.

This is not a Microsoft product. The code adapts the Go and Python SDKs of
Microsoft. See [NOTICE](NOTICE) and the texts in [licenses](licenses).

## Start

Run `cargo add durabletask-rust` and import the library as `durabletask`.
For example, use `use durabletask::Client;` in your Rust code.

- [QUICKSTART.md](QUICKSTART.md) runs one workflow with a timer and an
  activity on the Microsoft emulator. It needs no cloud account.
- `cargo run --example workflows -- all Taylor` runs retries, external events
  and parallel work in process. It needs no scheduler.

## What it contains

| Goal | Entry point |
| --- | --- |
| Start, query, signal, end and purge instances | `Client` |
| Run one workflow version and its activities | `Workflow` and `Client::work` |
| Run several workflows, activities and entities | `task_registry::TaskRegistry` |
| Test without a scheduler | `local_host::LocalHost` |
| Run recurring schedules | `schedules` and `python_schedules` |
| Keep large payloads in a store | `payload::PayloadCodec` |

## Limits

- **Credentials:** the Azure sign-in types need the feature `managed-proof`.
  `ManagedIdentity`, `AzurePowerShell`, `InteractiveBrowser` and `DefaultAzure`
  have offline tests only. You can also supply your own token provider through
  `resource_id::Options::with_credential`.
- **Azure Functions:** the provider is deferred to a future release.
- **Delivery:** an activity can run more than once. Make each effect safe to
  repeat.
- **Existing workflows:** do not move a running Go or Python instance to this
  crate. Use a new task hub.

## License

Apache-2.0 for this package. The licenses of the adapted sources apply to
those parts.
