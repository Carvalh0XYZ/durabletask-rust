# Run a Rust workflow on the local DTS emulator

[The example](examples/quickstart.rs) starts one workflow, waits on a one-second durable timer and runs an activity that counts words. The same Rust process runs the client and worker. The emulator stores the history and delivers each turn.

You need Rust and Cargo 1.100, a native linker and C toolchain, Docker with a local Linux container engine, fish 3.6 or later, and `uuidgen`. The package check also uses `tar`, `mktemp` and standard Unix file tools. Allow access to the Rust registry and Microsoft Container Registry or populate the caches first. The build uses a vendored protobuf compiler. The commands assume a native debug build on Linux or macOS and an emulator image compatible with your Docker platform. No cloud credentials are needed.

## Build the example

Start in the SDK directory with its lockfile. Keep the same fish session for the following steps. Stop on any unexpected error.

```fish
set sdk_root (pwd)
set scratch (mktemp -d)
cargo build --locked -j 1 --example quickstart --target-dir "$scratch/sdk-build"
set example "$scratch/sdk-build/debug/examples/quickstart"
```

## Run in an isolated hub

Define this helper once. Each invocation starts a fresh emulator with no persistent volume. Docker chooses an unused port on IPv4 loopback. The helper records the container ID for recovery and removes that container on both success and failure.

```fish
function run_dts_word_count
    set -l binary "$argv[1]"
    set -e argv[1]
    test -x "$binary"; or return 1
    set -l suffix (uuidgen | string lower | string replace -a -- - '' | string sub -l 16)
    string match -qr '^[0-9a-f]{16}$' -- "$suffix"; or return 1
    set -l hub "quick$suffix"
    set -l image mcr.microsoft.com/dts/dts-emulator@sha256:e85c1dff91544917c64bba4c8084444106d62e842f190b5c1fa0f5ecfcf046a3
    set -l container (docker run --detach --rm \
        --env "DTS_TASK_HUB_NAMES=$hub" --publish 127.0.0.1::8080 "$image")
    or return 1
    echo "Disposable container $container" >&2
    set -l port (docker port "$container" 8080/tcp | string match -rg '^127[.]0[.]0[.]1:([0-9]+)$')
    set -l result 1
    if test (count $port) -eq 1
        command "$binary" "$port" "$hub" $argv
        set result $status
    else
        echo "Could not resolve the loopback port" >&2
    end
    docker rm --force "$container" >/dev/null; or return 1
    return $result
end

run_dts_word_count "$example"
echo "Exit status $status"
```

Expect exit status `0` and this line on standard output.

```text
WordCount completed with 7 words
```

The sample text is “A durable timer survives a worker restart.” The client creates a fresh instance ID before it schedules the workflow. The worker replays the same code on each turn. The timer uses the orchestration clock. Propagating `?` lets the SDK suspend the turn until the scheduler delivers the next event. The activity has no external side effects, so redelivery is safe.

The worker stops after it acknowledges the terminal decision. The client then reads the stored state. Success requires the expected instance and workflow name, timer and activity acknowledgements, completed status, custom status `counted` and a decoded output of `7`.

### Exercise a failure

```fish
run_dts_word_count "$example" --fail-activity
echo "Exit status $status"
```

This run sends a blank string. Expect a nonzero exit, an error containing both `workflow failed` and `text contains no words`, and no success line. A timeout or connection error fails this check. The activity gets one attempt. Even a failed orchestration produces a terminal worker acknowledgement.

The binary allows 45 seconds in total, including emulator connection setup and a final read with a 10-second deadline. Only the initial connection and a read-only lookup for the fresh ID retry. The emulator must report that the ID is absent before the client starts it. A timeout drops the local operation and leaves the remote outcome uncertain. The helper discards the entire isolated emulator. Docker downloads and compilation fall outside the binary deadline. If interrupted, use `docker rm --force CONTAINER_ID` with only the ID printed for that invocation.

## Check a fresh consumer against the local package

Start with a clean SDK source tree that includes this guide and the example. Use a scratch directory outside any existing Cargo workspace. The steps below assume crate `durabletask` version `0.1.0`. Adjust the archive and path dependency together if the version changes. Packaging stays local.

```fish
cd "$sdk_root"
cargo package --locked -j 1 --target-dir "$scratch/package-build"
set archive "$scratch/package-build/package/durabletask-0.1.0.crate"
mkdir "$scratch/consumer"
cd "$scratch/consumer"
tar -xzf "$archive"
set unpacked durabletask-0.1.0
ls "$unpacked/QUICKSTART.md" "$unpacked/build.rs" "$unpacked/proto/orchestrator_service.proto"
mkdir src
cp "$unpacked/examples/quickstart.rs" src/main.rs
printf '%s\n' \
    '[package]' \
    'name = "dts-consumer"' \
    'version = "0.1.0"' \
    'edition = "2024"' \
    'publish = false' \
    '' \
    '[dependencies]' \
    'durabletask = { path = "durabletask-0.1.0" }' \
    'anyhow = "1"' \
    'serde_json = "1"' \
    'tokio = { version = "1", features = ["macros", "rt", "time"] }' \
    'uuid = { version = "1", features = ["v4"] }' > Cargo.toml

cargo generate-lockfile
cargo tree --locked --depth 1
cargo build --locked -j 1 --target-dir "$scratch/consumer-build"
set consumer "$scratch/consumer-build/debug/dts-consumer"
run_dts_word_count "$consumer"
echo "Exit status $status"
run_dts_word_count "$consumer" --fail-activity
echo "Exit status $status"
```

Check that the dependency tree resolves `durabletask` inside the unpacked directory. The consumer owns the four additional direct dependencies and its own lockfile. Compare both runs with the success and failure criteria above. Retain the archive, consumer lockfile, dependency tree, output and exit statuses if you need repeatable evidence.

## Clean up local files

Return to the SDK directory. Check that `$scratch` still identifies the temporary directory created above before removing it.

```fish
cd "$sdk_root"
echo "$scratch"
```

After checking the path, remove only that directory and the temporary fish function.

```fish
rm -r -- "$scratch"
functions --erase run_dts_word_count
```
