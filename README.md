# Durable Task SDK for Rust

> [!IMPORTANT]
> This is an independent project. It is not a Microsoft product, and Microsoft
> did not make, review or endorse it. The code adapts the Go and Python SDKs of
> Microsoft. See [NOTICE](NOTICE).

This SDK lets you write reliable business logic in Rust. You write a workflow as
normal Rust code. The [Azure Durable Task Scheduler](https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/durable-task-scheduler)
(DTS) keeps the history, the timers and the work queue. It gives the work to
another worker after a failure.

The SDK has two roles:

- A **client** starts workflows, reads their state and sends them events.
- A **worker** runs your workflows, activities and entities.

The SDK is version 0.x. Its public API can change between minor versions.

## Rust requirements

Rust 1.100 or later, a C toolchain and a native linker. The build contains its
own protobuf compiler.

## Features

| Feature | Description |
| --- | --- |
| Workflows and activities | Write a workflow as a Rust function. DTS saves the progress after each step. |
| Retries and failures | Retry a failed activity or child workflow with a policy. Read the cause from typed errors. |
| Management | Start, query, wait for, suspend, resume, end, restart, rewind and purge a workflow. |
| Fan-out and fan-in | Schedule many activities, then wait for all results. |
| Durable timers and external events | Wait for a time or for an event. Both stay correct after a restart. |
| Child workflows | Start one workflow from another one. |
| Entities | Keep state under an address. An entity does one operation at a time. |
| Versions | Register several versions of one workflow name. |
| Large payloads | Keep large payloads in a store and send a reference. |
| Schedules and history export | Run recurring workflows. Copy finished histories to a store. |
| Tests in process | Run workflows with a logical clock and without a scheduler. |

[Available features](docs/features.md) names the entry point for each feature.

## Quick start

To use the SDK in another project, run `cargo add durabletask-rust`.
The library name in Rust stays `durabletask`, as in `use durabletask::Client;`.
The package named `durabletask` on crates.io belongs to another project.

To run the example from this repository, follow these steps.

1. Start the DTS emulator:

   ```bash
   docker run -d --rm --name dts -p 127.0.0.1:8080:8080 -p 127.0.0.1:8082:8082 \
     -e DTS_TASK_HUB_NAMES=quick0123456789abcdef \
     mcr.microsoft.com/dts/dts-emulator:latest
   ```

   The dashboard runs on port 8082.

2. Run the sample:

   ```bash
   cargo run --example quickstart -- 8080 quick0123456789abcdef
   ```

3. Stop the emulator:

   ```bash
   docker rm -f dts
   ```

To start without Docker, run `cargo run --example workflows -- all Taylor`.

## Connection to DTS

`Client::emulator` connects to an emulator on this computer.
`Client::scheduler` connects to the Azure service with a token provider.
`connection_options::ConnectionOptions` validates a connection string.

Enable the `managed-proof` feature for the Azure credential factory. Select
`DefaultAzure`, `InteractiveBrowser` or `AzurePowerShell` only through trusted
operator configuration. When you select a tenant, `DefaultAzure` refuses
conflicting environment credentials and skips managed identity. The first
sign-in must finish within the Hello timeout (30 seconds by default).
See [credential options and limits](parity/README.md).

## Samples

| Sample | Description |
| --- | --- |
| [quickstart](examples/quickstart.rs) | One workflow with a timer and an activity on the emulator |
| [workflows](examples/workflows/README.md) | Retries, external events and parallel work without a scheduler |
| [catalog](examples/catalog/README.md) | Rust versions of the Go samples |
| [business](examples/business.rs) | An order workflow with rollback, a killed worker, a child workflow, an entity and several workers |

## Delivery

An activity can run more than once. Give each effect a key and make it safe to
repeat. A result is durable only after the scheduler accepts it.

## References

- [Getting started](docs/getting-started.md)
- [Available features](docs/features.md)
- [Supported patterns](docs/supported-patterns.md)
- [Development guide](docs/development.md)
- [Proof on the Azure service](docs/managed-proof.md)
- [Comparison with the Go and Python SDKs](parity/README.md)
- [Contributing](CONTRIBUTING.md), [security](SECURITY.md) and [support](SUPPORT.md)

## Roadmap

- **Azure Functions:** a Durable Functions provider is planned. This version does
  not contain it.

## License

Apache-2.0, see [LICENSE](LICENSE). The licenses of the adapted Microsoft
sources apply to those parts. See [NOTICE](NOTICE) and [licenses](licenses).

## Trademarks

Microsoft and Azure are trademarks of the Microsoft group of companies. This
project uses the names only to say what it works with.
