# Proof on the Azure service

The workflows of this repository use the emulator. Before you use a version in
production, run `examples/business.rs` on your own scheduler. It uses made-up
orders and starts its workers as separate processes.

## Prepare

1. Create one new, empty task hub for this run. Its name is `dtsproof` and 12
   hexadecimal digits. No other program may use it.
2. Give your identity `Durable Task Data Contributor` on this hub.
3. Build the program:
   `cargo build --locked --features managed-proof --example business`

## Run

Set the target yourself. There is no default. Replace the scheduler, the region
and the hub.

```bash
export DTS_PROOF_ENDPOINT=https://example.region.durabletask.io
export DTS_PROOF_HUB=dtsproof012345abcdef
export DTS_PROOF_CONFIRM="business-uat:$DTS_PROOF_ENDPOINT/$DTS_PROOF_HUB"
target/debug/examples/business --azure-cli ./proof
```

`--azure-cli` uses the person who is signed in to the Azure CLI. On an Azure
host, `--managed-identity` uses the system-assigned identity. The last argument
must be a new folder. It keeps the facts of each worker as JSON lines.

The run proves rollback, recovery after a killed worker, a child workflow, an
entity, three workers on one hub, a version change, a long wait without a
worker, a broken stream and a drain. It ends with exit code 0 and one JSON
object.

## Clean up

The program purges its workflow instances. Entity states stay. Delete the task
hub after the run, also when the run failed.
