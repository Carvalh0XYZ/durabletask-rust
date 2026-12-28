# /// script
# requires-python = ">=3.14"
# dependencies = [
#   "durabletask==1.13.0", "durabletask-azuremanaged==1.13.0", "pytest>=9,<10"
# ]
# ///
"""Run the Microsoft Python client bridge and isolated Rust emulator suites."""

import base64
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any

import grpc  # type: ignore[import-untyped]
import pytest
from durabletask import client, task
from durabletask.internal import orchestrator_service_pb2 as pb
from emulator_artifacts import emulator_binaries
from report import HERE, OUT, load, service_cases

ROOT = Path(__file__).resolve().parents[1]
MODULE = "tests/durabletask-azuremanaged/test_dts_orchestration_e2e.py"
IMAGE = (
    "mcr.microsoft.com/dts/dts-emulator@sha256:"
    "e85c1dff91544917c64bba4c8084444106d62e842f190b5c1fa0f5ecfcf046a3"
)
HUB = "rustclient"


class RustClient:
    def __init__(
        self,
        *,
        host_address: str,
        taskhub: str,
        secure_channel: bool,
        token_credential: object,
    ):
        if (
            host_address != os.environ["ENDPOINT"]
            or taskhub != HUB
            or token_credential is not None
        ):
            raise ValueError("requires the isolated emulator")
        self.port = host_address.rsplit(":", 1)[1]

    def call(self, operation: str, instance: str, **args: Any) -> bytes:
        request = dict(operation=operation, port=self.port, id=instance, **args)
        if request.get("data") is None:
            request.pop("data", None)
        return subprocess.check_output(
            [ROOT / "target/debug/examples/client_bridge"],
            input=json.dumps(request).encode(),
            timeout=60,
        )

    def schedule_new_orchestration(
        self,
        orchestrator: Any,
        *,
        input: Any = None,
        version: str | None = None,
        instance_id: str | None = None,
    ) -> str:
        name = (
            orchestrator
            if isinstance(orchestrator, str)
            else task.get_name(orchestrator)
        )
        return self.call(
            "start",
            instance_id or uuid.uuid4().hex,
            name=name,
            data=input,
            version=version,
        ).decode()

    def state(
        self, operation: str, instance: str, timeout: int = 30
    ) -> client.OrchestrationState | None:
        data = self.call(operation, instance, timeout=timeout)
        return (
            client.parse_orchestration_state(pb.OrchestrationState.FromString(data))
            if data
            else None
        )

    def get_orchestration_state(
        self, instance_id: str
    ) -> client.OrchestrationState | None:
        return self.state("get", instance_id)

    def wait_for_orchestration_completion(
        self, instance_id: str, *, timeout: int = 30
    ) -> client.OrchestrationState | None:
        return self.state("wait", instance_id, timeout)

    def wait_for_orchestration_start(
        self, instance_id: str, *, timeout: int = 30
    ) -> client.OrchestrationState | None:
        return self.state("started", instance_id, timeout)

    def terminate_orchestration(
        self, instance_id: str, *, output: Any = None, recursive: bool = True
    ) -> None:
        self.call("terminate", instance_id, data=output, recursive=recursive)

    def purge_orchestration(self, instance_id: str, recursive: bool = True) -> None:
        self.call("purge", instance_id, recursive=recursive)

    def restart_orchestration(
        self, instance_id: str, *, restart_with_new_instance_id: bool = False
    ) -> str:
        return self.call(
            "restart", instance_id, new_id=restart_with_new_instance_id
        ).decode()

    def raise_orchestration_event(
        self, instance_id: str, event_name: str, *, data: Any = None
    ) -> None:
        self.call("event", instance_id, name=event_name, data=data)


class Adapter:
    def __init__(self) -> None:
        self.results: dict[str, str] = {}

    def pytest_collection_modifyitems(self, items: list[Any]) -> None:
        for item in items:
            item.module.DurableTaskSchedulerClient = RustClient
            self.results[item.nodeid] = "skip"

    def pytest_runtest_logreport(self, report: Any) -> None:
        if report.failed:
            self.results[report.nodeid] = "fail"
        elif report.when == "call" and report.passed:
            self.results[report.nodeid] = "pass"


def docker(*args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.check_output(["docker", *args], text=True, env=env).strip()


STORAGE = {"archive_azurite": "archivefixture", "payload_azurite": "devstoreaccount1"}


def ready_blob(container: str) -> None:
    # Read the startup event from this container, including already emitted lines.
    with subprocess.Popen(
        ["docker", "logs", "--follow", container], stdout=subprocess.PIPE
    ) as logs:
        try:
            subprocess.run(
                ["grep", "-Fqm1", "Azurite Blob service successfully listens on"],
                stdin=logs.stdout,
                timeout=30,
                check=True,
            )
        finally:
            logs.terminate()


def emulator_suite(name: str, binary: Path) -> None:
    # Each suite owns a fresh emulator. Its cases use numbered hubs in turn.
    hubs = ",".join(["default", *(f"case-{n}" for n in range(1, 100))])
    # Docker assigns an unused loopback port for the host readiness probe.
    blob = None
    env = os.environ.copy()
    options = []
    container = docker(
        "run",
        "--rm",
        "-d",
        "-e",
        f"DTS_TASK_HUB_NAMES={hubs}",
        "-p",
        "127.0.0.1::8080",
        IMAGE,
    )
    try:
        if account := STORAGE.get(name):
            key = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
            blob = docker(
                "run",
                "--rm",
                "-d",
                "--network",
                f"container:{container}",
                "-e",
                "AZURITE_ACCOUNTS",
                "mcr.microsoft.com/azure-storage/azurite:3.37.0",
                "azurite-blob",
                "--blobHost",
                "127.0.0.1",
                env={**env, "AZURITE_ACCOUNTS": f"{account}:{key}"},
            )
            ready_blob(blob)
            env["DTS_AZURITE_KEY"] = key
            options = ["-e", "DTS_AZURITE_KEY"]
        address = docker("port", container, "8080/tcp")
        with grpc.insecure_channel(address) as channel:
            grpc.channel_ready_future(channel).result(timeout=30)
        log = ROOT / "target/parity" / f"rust-{name}.log"
        with log.open("w") as output:
            subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "--read-only",
                    "--tmpfs",
                    "/tmp",
                    "--network",
                    f"container:{container}",
                    "--user",
                    f"{os.getuid()}:{os.getgid()}",
                    "-e",
                    "DTS_ISOLATED_RUNNER=True",
                    *options,
                    "-v",
                    f"{binary}:/suite:ro",
                    "rust:1.100.0-bookworm",
                    "timeout",
                    "--kill-after=10s",
                    "8m",
                    "/suite",
                    "--test-threads=1",
                    "--format",
                    "pretty",
                ],
                check=True,
                stdout=output,
                env=env,
            )
    finally:
        try:
            if blob:
                docker("rm", "-f", blob)
        finally:
            docker("rm", "-f", container)


def rust_tests() -> int:
    if not os.getenv("DTS_ISOLATED_RUNNER"):
        raise RuntimeError("emulator tests require CI")
    target = ROOT / "target"
    suites = {
        "python_schedule_emulator",
        "python_emulator",
        "scheduler_emulator",
        "python_entities_emulator",
        *STORAGE,
    }
    binaries = emulator_binaries(target, suites)
    failed = False
    for name, binary in sorted(binaries.items()):
        try:
            emulator_suite(name, binary)
        except (subprocess.SubprocessError, grpc.FutureTimeoutError) as exc:
            print(f"{name} failed: {exc}", file=sys.stderr)
            failed = True
    return int(failed)


def main() -> int:
    if sys.argv[1:] == ["--originals"]:
        return python_originals()
    if sys.argv[1:] == ["--rust-tests"]:
        return rust_tests()
    source = Path(sys.argv[1]).resolve()
    adapter = Adapter()
    output = ROOT / "target/parity/python-client.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory() as temp:
        test = Path(temp) / MODULE
        test.parent.mkdir(parents=True)
        shutil.copyfile(source / MODULE, test)
        os.chdir(temp)
        container = docker(
            "run",
            "--rm",
            "-d",
            "-e",
            f"DTS_TASK_HUB_NAMES={HUB}",
            "-p",
            "127.0.0.1::8080",
            IMAGE,
        )
        try:
            address = docker("port", container, "8080/tcp")
            with grpc.insecure_channel(address) as channel:
                grpc.channel_ready_future(channel).result(timeout=30)
            os.environ.update(ENDPOINT=f"http://{address}", TASKHUB=HUB)
            targets = [f"{MODULE}::{name}" for name in sys.argv[2:]] or [MODULE]
            code = pytest.main(["-q", "--rootdir=.", *targets], plugins=[adapter])
            output.write_text(
                json.dumps(adapter.results, sort_keys=True, indent=2) + "\n"
            )
            return int(code)
        finally:
            docker("rm", "-f", container)


def python_originals() -> int:
    """Run each unmodified Microsoft service module with a fresh hub and worker."""
    if not os.getenv("DTS_ISOLATED_RUNNER"):
        raise RuntimeError("Python emulator tests require CI")
    mapped = {
        node for cases in load(HERE / "equivalents.json").values() for node in cases
    }
    output = OUT / "python-emulator.json"
    output.unlink(missing_ok=True)
    results: dict[str, str] = {}
    failed = False
    for module, expected in service_cases(mapped).items():
        single = OUT / "python-module.json"
        single.unlink(missing_ok=True)
        container = docker(
            "run",
            "--rm",
            "-d",
            "-e",
            "DTS_TASK_HUB_NAMES=default",
            "-p",
            "127.0.0.1::8080",
            IMAGE,
        )
        try:
            address = docker("port", container, "8080/tcp")
            host, port = address.rsplit(":", 1)
            if host != "127.0.0.1" or not port.isdecimal():
                raise RuntimeError("expected one loopback emulator")
            with grpc.insecure_channel(address) as channel:
                grpc.channel_ready_future(channel).result(timeout=30)
            run = subprocess.run(
                [
                    "uv",
                    "run",
                    "--no-project",
                    "--locked",
                    str(HERE / "python_baseline.py"),
                    "--emulator",
                    module,
                    port,
                ],
                timeout=300,
            )
            observed = load(single)
            if (
                run.returncode
                or observed.keys() != expected
                or results.keys() & observed.keys()
            ):
                print(f"Missing or failed Python cases in {module}", file=sys.stderr)
                failed = True
            results.update(observed)
            output.write_text(json.dumps(results, sort_keys=True, indent=2) + "\n")
            single.unlink(missing_ok=True)
        finally:
            docker("rm", "-f", container)
    return int(failed or not results)


if __name__ == "__main__":
    sys.exit(main())
