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
| `release-parity.yml` | Extends `durabletask-go` validation with Python and Rust comparisons. |
| `samples-e2e.yml` | `durabletask-go`, samples |
| `release.yml` | `durabletask-python`, `eng/ci/release.yml`. Publishes stable releases to crates.io. |

New commits to a pull request cancel its previous runs of the same workflow.
The Rust tests, Clippy, package, type checks and scheduler emulator still run on
each pull request. The full comparison runs on `main` when `Cargo.toml` changes,
including a version bump. Tags reuse the checked commit.

## Release

For the first crates.io version only, create the tag on the tested `main`
commit before you publish the GitHub release. From a clean checkout of that
tag, run `cargo publish --locked --registry crates-io` with a short-lived token.
Register the trusted publisher described below, then publish the GitHub release.
The workflow checks the existing package against the tagged commit.

For later versions, use the automated process.

1. Move the entries under `## Unreleased` in `CHANGELOG.md` to the new version.
2. Set the same version in `Cargo.toml` and `Cargo.lock`.
3. Merge the pull request. Wait for the SDK, type check, emulator and **Release parity** workflows to pass on the same `main` commit.
   If you fix a release without changing `Cargo.toml`, run **Release parity** from the Actions tab on `main` before tagging the new commit.
4. Create the tag `v<version>` on that commit and publish a stable GitHub release.
5. Check the **Release** run and the [crate](https://crates.io/crates/durabletask-rust).

The release job checks the tag, commit, version and successful builds. It runs
`cargo publish --dry-run` before it requests a temporary crates.io credential.
Trusted Publishing binds the repository, `release.yml` and the `crates-io`
environment. Only version tags can use that environment. Forks, pull requests
and prereleases cannot publish. A rerun checks the checksum and source commit
of an existing version and leaves it in place.
