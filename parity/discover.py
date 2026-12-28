"""Fetch immutable Microsoft source archives and collect test identifiers."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PINS = json.loads((ROOT / "parity/sources.json").read_text())
SOURCES = ROOT / "target/upstream"
OUT = ROOT / "target/parity"
SAMPLE = "tests/durabletask-azuremanaged/test_dts_activity_sequence.py"


def fetch(language: str) -> Path:
    pin = PINS[language]
    archive = SOURCES / f"{pin['revision']}.tar.gz"
    if not archive.exists():
        url = f"https://codeload.github.com/microsoft/durabletask-{language}/tar.gz/{pin['revision']}"
        subprocess.run(["curl", "-fsSL", url, "-o", str(archive)], check=True)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != pin["sha256"]:
        raise ValueError(f"{language} archive checksum mismatch")
    destination = SOURCES / language
    with tempfile.TemporaryDirectory(dir=SOURCES) as temp:
        with tarfile.open(archive) as source:
            source.extractall(temp, filter="data")
        if destination.exists():
            shutil.rmtree(destination)
        (Path(temp) / f"durabletask-{language}-{pin['revision']}").rename(destination)
    return destination


def go_inventory(source: Path) -> None:
    names: list[str] = []
    benchmarks: list[str] = []
    sites: list[str] = []
    for path in sorted(source.rglob("*_test.go")):
        relative = path.relative_to(source)
        for number, line in enumerate(path.read_text().splitlines(), 1):
            match = re.match(r"func ((Test|Fuzz|Benchmark)\w*)\(", line)
            if match:
                name = f"{relative.parent}::{match[1]}"
                if match[2] == "Benchmark":
                    benchmarks.append(name)
                else:
                    names.append(name)
            if re.search(r"\bt\.Run\(", line):
                sites.append(f"{relative}:{number}")
    if not names or len(names) != len(set(names)):
        raise ValueError("empty or duplicate Go inventory")
    for label, rows in [
        ("go", names),
        ("benchmarks", benchmarks),
        ("subtest-sites", sites),
    ]:
        (OUT / f"{label}.txt").write_text("".join(f"{row}\n" for row in sorted(rows)))


def collect(source: Path) -> None:
    # Put the tests in their own import root. tests/durabletask otherwise
    # shadows the SDK, and the two example apps both import a package named src.
    prefix = [
        "uv",
        "run",
        "--no-project",
        "--python",
        "3.14",
        "--with",
        str(source),
        "--with",
        str(source / "durabletask-azuremanaged"),
        "--with",
        str(source / "azure-functions-durable"),
        "--with-requirements",
        str(source / "requirements.txt"),
        "--with",
        "azure-storage-blob",
        "--with",
        "aiohttp",
        "--with",
        "opentelemetry-exporter-otlp-proto-grpc",
        "--with",
        "pydantic",
        "pytest",
        "--collect-only",
        "-q",
        "--rootdir=.",
    ]
    names = []
    failures = []
    for folder in [
        "tests/durabletask",
        "tests/durabletask-azuremanaged",
        "tests/azure-functions-durable",
        "examples/custom_data_converter",
        "examples/in_memory_backend_example",
    ]:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            shutil.copytree(source / folder, root / folder)
            if folder.startswith("tests/"):
                shutil.copyfile(
                    source / "tests/__init__.py", root / "tests/__init__.py"
                )
            args = (
                [f"--ignore={SAMPLE}", folder]
                if folder.startswith("tests/")
                else [folder + "/test"]
            )
            proc = subprocess.run(
                prefix + args,
                cwd=root,
                env={
                    **os.environ,
                    "PYTHONPATH": str(
                        root if folder.startswith("tests/") else root / folder
                    ),
                },
                capture_output=True,
                text=True,
            )
            output = proc.stdout
            ids = [
                line
                for line in output.splitlines()
                if line.startswith(folder + "/") and "::" in line
            ]
            count = re.search(r"(\d+) tests? collected", output)
            if (
                proc.returncode
                or not count
                or int(count[1]) != len(ids)
                or re.search(r"\d+ skipped", output)
            ):
                failures.append(folder)
                (OUT / f"{Path(folder).name}-collection.log").write_text(
                    output + proc.stderr
                )
            names.extend(ids)
    if len(names) != len(set(names)):
        failures.append("duplicate node IDs")
    # The module runs a sample at import time. It has no pytest function.
    names.append(SAMPLE + "::<module>")
    (OUT / "python.txt").write_text("".join(f"{row}\n" for row in sorted(names)))
    (OUT / "collection.json").write_text(
        json.dumps({"errors": failures, "pins": PINS}, indent=2) + "\n"
    )
    if failures:
        raise RuntimeError(f"collection failed: {failures}")


if __name__ == "__main__":
    SOURCES.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    go_inventory(fetch("go"))
    python = fetch("python")
    if "--sources-only" not in sys.argv:
        collect(python)
