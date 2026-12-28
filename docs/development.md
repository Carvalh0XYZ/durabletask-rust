# Development guide

## Build and check

```bash
cargo build --locked
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
```

The build makes the gRPC code from `proto/orchestrator_service.proto`. That file
is an unchanged copy from durabletask-protobuf.

## Tests

| Group | Command | Needs |
| --- | --- | --- |
| Unit and replay tests | `cargo test --locked` | Nothing else |
| Rust and Python on one emulator | `uv run --no-project --locked interop/proof.py` | Docker, uv, and the examples `interop` and `business` built with the feature `managed-proof` |
| Go and Python SDK parity report | `DTS_ISOLATED_RUNNER=True bash parity/ci.sh` | Docker and uv. Use a runner that nothing else uses. |

The third group uses fixed local ports and runs for a long time. It downloads
the pinned Go and Python sources and runs their own tests too.
[parity/README.md](../parity/README.md) explains the report.

## Workflows

| Workflow | Counterpart at Microsoft |
| --- | --- |
| `durabletask.yml` | `durabletask-python`, package |
| `durabletask-azuremanaged.yml` | `durabletask-python`, scheduler package |
| `typecheck.yml` | `durabletask-python`, types |
| `codeql.yml` | `durabletask-python`, CodeQL |
| `pr-validation.yml` | `durabletask-go`, pull requests |
| `samples-e2e.yml` | `durabletask-go`, samples |
| `release.yml` | `durabletask-python`, `eng/ci/release.yml`. Off. |

## Release

1. Move the entries under `## Unreleased` in `CHANGELOG.md` to the new version.
2. Set the same version in `Cargo.toml` and `Cargo.lock`.
3. Create the tag `v<version>` on a commit where all workflows pass.
4. Run the workflow **Release** with that tag.
