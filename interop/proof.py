# /// script
# requires-python = ">=3.12"
# dependencies = ["durabletask==1.13.0", "durabletask-azuremanaged==1.13.0"]
# ///
"""Run only against a fresh, loopback-bound Microsoft emulator."""

import json
import os
import subprocess
import tempfile
import uuid
from collections.abc import Generator
from pathlib import Path
from typing import Any

import grpc  # type: ignore[import-untyped]
from durabletask import task
from durabletask.azuremanaged.client import DurableTaskSchedulerClient
from durabletask.azuremanaged.worker import DurableTaskSchedulerWorker
from durabletask.client import OrchestrationStatus
from durabletask.worker import (
    ActivityWorkItemFilter,
    EntityWorkItemFilter,
    OrchestrationWorkItemFilter,
    WorkItemFilters,
)
from routing import routing

IMAGE = (
    "mcr.microsoft.com/dts/dts-emulator@sha256:"
    "e85c1dff91544917c64bba4c8084444106d62e842f190b5c1fa0f5ecfcf046a3"
)
ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "target/debug/examples/interop"


def total(_: task.ActivityContext, data: dict[str, list[int]]) -> dict[str, int]:
    return {"total": sum(data["items"])}


def PythonProof(
    ctx: task.OrchestrationContext, data: dict[str, list[int]]
) -> Generator[task.Task[Any], Any, dict[str, int]]:
    result: dict[str, int] = yield ctx.call_activity(total, input=data)
    return result


def docker(*args: str) -> str:
    return subprocess.check_output(["docker", *args], text=True).strip()


def run(mode: str, port: str, hub: str, directory: str | Path) -> list[str]:
    return subprocess.check_output(
        [BINARY, mode, port, hub], cwd=directory, text=True, timeout=40
    ).splitlines()


def proof(port: str) -> dict[str, object]:
    address = f"127.0.0.1:{port}"
    with grpc.insecure_channel(address) as channel:
        grpc.channel_ready_future(channel).result(timeout=30)
    options: dict[str, Any] = dict(
        host_address=address, token_credential=None, secure_channel=False
    )
    results: dict[str, object] = {"image": IMAGE}
    for hub in ("rustsuccess", "rustfailure", "rustdrift"):
        exhaust = hub == "rustfailure"
        with (
            DurableTaskSchedulerClient(taskhub=hub, **options) as client,
            tempfile.TemporaryDirectory() as directory,
        ):
            instance = client.schedule_new_orchestration(
                "RustProof",
                instance_id="synthetic",
                version="1",
                input={"key": "demo", "exhaust": exhaust},
            )
            before = run("before", port, hub, directory)
            assert before == ["Scheduled", "Activity", "Timer"], before
            assert (Path(directory) / "synthetic-demo").is_dir()
            drift = hub == "rustdrift"
            after = run("drift" if drift else "after", port, hub, directory)
            turns = ["Completed"] if drift else ["Scheduled", "Activity", "Completed"]
            assert after == turns, after
            state = client.wait_for_orchestration_completion(instance, timeout=10)
            assert state is not None
            if drift:
                assert state.runtime_status == OrchestrationStatus.FAILED, state
                assert "non-deterministic schedule" in str(state.failure_details)
            elif exhaust:
                assert state.runtime_status == OrchestrationStatus.FAILED, state
                assert "injected permanent failure" in str(state.failure_details)
            else:
                assert state.runtime_status == OrchestrationStatus.COMPLETED, state
                assert state.get_output() == {"key": "demo", "task": 2}
                assert state.get_custom_status() == "recorded"
            assert len(list(Path(directory).iterdir())) == 1
            results[hub] = dict(
                before=before,
                after=after,
                status=state.runtime_status.name,
                output=state.get_output(),
                effects=len(list(Path(directory).iterdir())),
            )

    worker = DurableTaskSchedulerWorker(taskhub="pythonproof", **options)
    workflow: task.Orchestrator[dict[str, list[int]], dict[str, int]] = PythonProof
    worker.add_orchestrator(workflow)
    worker.add_activity(total)
    worker.use_work_item_filters(
        WorkItemFilters(
            orchestrations=[OrchestrationWorkItemFilter("PythonProof", ["1"])],
            activities=[ActivityWorkItemFilter("total", ["1"])],
            entities=[EntityWorkItemFilter("\x00__durabletask_reject_all__")],
        )
    )
    worker.start()  # type: ignore[no-untyped-call]
    try:
        results["pythonproof"] = json.loads(run("client", port, "pythonproof", ROOT)[0])
    finally:
        worker.stop()  # type: ignore[no-untyped-call]
    results["routing"] = routing(port, run)
    results["scheduleproof"] = json.loads(
        run("recurrence", port, "scheduleproof", ROOT)[0]
    )
    return results


def business(port: str, hub: str) -> dict[str, Any]:
    """Run the made-up order process with separate worker processes."""
    binary = ROOT / "target/debug/examples/business"
    out = ROOT / "target" / f"business-{uuid.uuid4().hex[:8]}"
    output = subprocess.check_output(
        [binary, "--emulator", port, hub, out], text=True, timeout=600
    )
    evidence: dict[str, Any] = json.loads(output)
    if evidence["passed"] is not True:
        raise RuntimeError("the business proof did not pass")
    return evidence


def consumer_proof(port: str, hub: str) -> dict[str, str]:
    binary = ROOT / "target/debug/dts-consumer"
    command = [str(binary), port, hub]
    output = subprocess.check_output(command, text=True, timeout=50).strip()
    if output != "WordCount completed with 7 words":
        raise RuntimeError("unexpected downstream consumer output")
    control = subprocess.run(
        [*command, "--fail-activity"], text=True, capture_output=True, timeout=50
    )
    if (
        not control.returncode
        or control.stdout
        or "workflow failed" not in control.stderr
        or "text contains no words" not in control.stderr
    ):
        raise RuntimeError("missing downstream activity failure")
    return {"success": output, "control": control.stderr.strip()}


def main() -> None:
    hub = "quick" + uuid.uuid4().hex[:16] if os.getenv("DTS_ISOLATED_RUNNER") else None
    hubs = (
        "rustsuccess,rustfailure,rustdrift,pythonproof,routingproof,scheduleproof,"
        "businessproof"
    )
    if hub:
        hubs += f",{hub}"
    container = docker(
        "run",
        "-d",
        "--rm",
        "-e",
        f"DTS_TASK_HUB_NAMES={hubs}",
        "-p",
        "127.0.0.1::8080",
        IMAGE,
    )
    try:
        port = docker("port", container, "8080/tcp").split(":")[-1]
        result = proof(port)
        result["business"] = business(port, "businessproof")
        if hub:
            result["consumer"] = consumer_proof(port, hub)
    finally:
        docker("rm", "-f", container)
    evidence = json.dumps(result, indent=2)
    (ROOT / "target/interop.json").write_text(evidence + "\n")
    print(evidence)


if __name__ == "__main__":
    main()
