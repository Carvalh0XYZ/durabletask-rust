# Available features

| Feature | Entry point | Example or test |
| --- | --- | --- |
| Client | `Client` | `examples/quickstart.rs` |
| One workflow version | `Workflow`, `Client::work_with_control` | `examples/quickstart.rs` |
| Several workflows, activities and entities | `task_registry::TaskRegistry` | `examples/business/order.rs` |
| Worker that reconnects | `session_recovery::Session` | `tests/session_recovery.rs` |
| Drain at stop | `worker_drain::worker_run` | `tests/worker_drain.rs` |
| Retries | `RetryOptions`, `Context::call_with_retry` | `tests/retry_policy.rs` |
| Versions | `worker_options::VersionPolicy` | `tests/worker_options.rs` |
| Entities | `entity_dispatch` | `tests/entity_dispatch.rs` |
| Schedules | `schedules`, `python_schedules` | `tests/schedules.rs` |
| Large payloads | `payload::PayloadCodec` | `tests/payload.rs` |
| History export | `export_client`, `archive_delivery` | `tests/export_client.rs` |
| Tokens and scopes | `resource_id::Options`, `Client::scheduler` | `tests/resource_id.rs` |
| Tests in process | `local_host::LocalHost` | `tests/local_host.rs` |

`parity/API.md` lists the open differences in the public API.

The Azure credential factory requires the `managed-proof` feature.

## Not available

- A provider for Azure Functions
- A storage backend. DTS is the only runtime outside of tests.
