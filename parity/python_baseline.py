# /// script
# requires-python = ">=3.14"
# dependencies = [
#   "durabletask==1.13.0", "azure-identity>=1.19.0", "azure-storage-blob[aio]>=12,<13",
#   "azure-functions==2.4.0", "opentelemetry-sdk>=1.45.2,<1.46",
#   "pytest>=9,<10", "pytest-asyncio>=1,<2", "pydantic>=2,<3"
# ]
# ///
"""Run pinned Python originals against local backends or the CI emulator."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest
from report import HERE, OUT, load, offline_cases, service_cases


class Outcomes:
    def __init__(self) -> None:
        self.results: dict[str, str] = {}

    def pytest_runtest_logreport(self, report: Any) -> None:
        if self.results.get(report.nodeid) == "fail":
            return
        if report.failed:
            self.results[report.nodeid] = "fail"
        elif report.skipped:
            self.results[report.nodeid] = "skip"
        elif report.when == "call":
            self.results[report.nodeid] = "pass"


def main() -> int:
    source = HERE.parent / "target/upstream/python"
    # Use the archive selected by discovery, including unreleased SDK fixes.
    mapped = {name for ids in load(HERE / "equivalents.json").values() for name in ids}
    output = OUT / "python-original.json"
    if sys.argv[1:2] == ["--emulator"]:
        _, _, module, endpoint = sys.argv
        port = int(endpoint)
        if not os.getenv("DTS_ISOLATED_RUNNER") or not 0 < port <= 65535:
            raise ValueError("expected a CI emulator port")
        targets = service_cases(mapped)[module]
        os.environ.update(ENDPOINT=f"http://127.0.0.1:{port}", TASKHUB="default")
        output = OUT / "python-module.json"
    else:
        allowed = offline_cases(mapped)
        targets = set(sys.argv[1:]) or allowed
        if not targets or targets - allowed:
            raise ValueError("expected reviewed offline Python node IDs")
    # Both Microsoft examples import src.workflows. Run the custom converter
    # in a separate interpreter so imports and pytest plugins cannot collide.
    custom = "examples/custom_data_converter"
    orders = {t for t in targets if t.startswith(f"{custom}/")}
    output.unlink(missing_ok=True)
    previous: dict[str, str] = {}
    if orders and orders != targets:
        subprocess.run([sys.executable, __file__, *sorted(orders)], check=True)
        previous = load(output)
        if previous.keys() != orders:
            raise RuntimeError("missing custom converter results")
        output.unlink()
    outcomes = Outcomes()
    with tempfile.TemporaryDirectory() as temp:
        package = Path(temp) / "durabletask"
        shutil.copytree(source / "durabletask", package)
        shutil.copytree(
            source / "durabletask-azuremanaged/durabletask/azuremanaged",
            package / "azuremanaged",
        )
        sys.path.insert(0, temp)
        selected = targets - previous.keys()
        files = {key.partition("::")[0] for key in selected}
        if orders == targets:
            files.update(
                f"{custom}/src/{name}.py"
                for name in ("__init__", "converter", "workflows")
            )
            sys.path.insert(0, str(Path(temp) / custom))
        example = "examples/in_memory_backend_example"
        if f"{example}/test/test_workflows.py" in files:
            files.update({f"{example}/src/__init__.py", f"{example}/src/workflows.py"})
            sys.path.insert(0, str(Path(temp) / example))
        if any(path.startswith("tests/azure-functions-durable/") for path in files):
            files.add("tests/azure-functions-durable/conftest.py")
            shutil.copytree(
                source / "azure-functions-durable/azure/durable_functions",
                Path(temp) / "azure/durable_functions",
            )
        if "tests/durabletask/test_orchestrator_payload_failure.py" in files:
            files.add("tests/durabletask/test_large_payload.py")
        export_modules = {
            f"tests/durabletask/extensions/history_export/{name}.py"
            for name in (
                "test_activities",
                "test_client",
                "test_entity",
                "test_orchestrator",
            )
        }
        if any(
            path.startswith("tests/durabletask/entities/") for path in files
        ) or files & {
            "tests/durabletask/test_orchestrator_payload_failure.py",
            "tests/durabletask/test_batch_actions.py",
            "tests/durabletask/test_orchestration_dispatch_recovery.py",
            "tests/durabletask/test_delayed_signal_normalization.py",
            "tests/durabletask/test_rewind_e2e.py",
            "tests/durabletask/test_orchestration_e2e.py",
            "tests/durabletask/test_orchestration_async_e2e.py",
            "tests/durabletask/test_orchestration_versioning_e2e.py",
            "tests/durabletask/test_work_item_filters_e2e.py",
            "tests/durabletask/test_large_payload_e2e.py",
            "tests/durabletask/scheduled/test_scheduled_e2e.py",
            *export_modules,
        }:
            files.update(
                {
                    "tests/__init__.py",
                    "tests/durabletask/__init__.py",
                    "tests/durabletask/_port_utils.py",
                }
            )
        if files & export_modules:
            files.update(
                {
                    "tests/durabletask/extensions/__init__.py",
                    "tests/durabletask/extensions/history_export/__init__.py",
                    "tests/durabletask/extensions/history_export/_test_helpers.py",
                }
            )
        for relative in files:
            dest = Path(temp) / relative
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / relative, dest)
        os.chdir(temp)
        code = pytest.main(
            [
                "-q",
                "--rootdir=.",
                "--import-mode=importlib",
                "--asyncio-mode=auto",
                *sorted(selected),
            ],
            plugins=[outcomes],
        )
        from typed_oracle import write_samples

        write_samples(files, OUT)
        outcomes.results.update(previous)
        output.write_text(json.dumps(outcomes.results, sort_keys=True, indent=2) + "\n")
        return int(
            code
            or set(outcomes.results) != targets
            or any(status != "pass" for status in outcomes.results.values())
        )


if __name__ == "__main__":
    sys.exit(main())
