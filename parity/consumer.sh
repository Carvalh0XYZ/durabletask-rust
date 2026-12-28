#!/usr/bin/env bash
# Build a new application from the local package, outside the SDK workspace.
set -euo pipefail
sdk=$PWD
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cargo package --locked -j1 --no-verify --target-dir "$scratch/package"
archives=("$scratch"/package/package/durabletask-rust-*.crate)
test "${#archives[@]}" -eq 1
archive=${archives[0]}
unpacked=$(basename "$archive" .crate)
sha256sum "$archive" | cut -d ' ' -f1 >target/parity/consumer.sha256
cd "$scratch"
tar -xzf "$archive"
for input in CRATE.md NOTICE QUICKSTART.md Cargo.lock examples/workflows/README.md \
  licenses/{azure-sdk-for-go,go,protobuf,python}.txt; do
  test -s "$unpacked/$input"
done
# Proof programs, test evidence and the repository readme stay in the source tree.
for path in tests parity interop managed-proof.md README.md examples/managed.rs examples/business.rs; do
  test ! -e "$unpacked/$path"
done
mkdir src
cp "$unpacked/examples/quickstart.rs" src/main.rs
cat >Cargo.toml <<TOML
[package]
name = "dts-consumer"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
durabletask-rust = { path = "$unpacked" }
anyhow = "1"
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt", "time"] }
uuid = { version = "1", features = ["v4"] }
TOML
cargo generate-lockfile --offline
cargo tree --locked --offline --depth 1 >"$sdk/target/parity/consumer-tree.txt"
cp Cargo.lock "$sdk/target/parity/consumer.lock"
cargo build --locked --offline -j1 --target-dir "$sdk/target"
