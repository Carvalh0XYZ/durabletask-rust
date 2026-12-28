"""Resolve the Cargo test executables to mount in the isolated CI containers."""

import json
import os
import re
from pathlib import Path


def _binary(debug: Path, name: str, executable: str) -> Path:
    # Cargo reports paths inside the build container. Only mount this test's
    # own executable from the shared target directory, never a glob match.
    relative = Path(executable).relative_to("/sdk/target/debug")
    stem, _, digest = relative.name.rpartition("-")
    layouts = (Path("deps"), Path("build/durabletask-rust") / digest / "out")
    binary = debug / relative
    if (
        stem != name
        or not re.fullmatch("[0-9a-f]+", digest)
        or relative.parent not in layouts
        or binary.resolve(strict=True) != binary
        or not binary.is_file()
        or not os.access(binary, os.X_OK)
    ):
        raise RuntimeError(f"unexpected test executable for {name}")
    return binary


def emulator_binaries(target: Path, suites: set[str]) -> dict[str, Path]:
    debug = target.resolve(strict=True) / "debug"
    binaries: dict[str, Path] = {}
    with (target / "emulator-build.jsonl").open() as messages:
        for line in messages:
            event = json.loads(line)
            if event.get("reason") != "compiler-artifact" or not event.get(
                "executable"
            ):
                continue
            name = event["target"]["name"]
            if name not in suites or event["target"]["kind"] != ["test"]:
                continue
            if name in binaries:
                raise RuntimeError(f"duplicate test executable for {name}")
            binaries[name] = _binary(debug, name, event["executable"])
    if binaries.keys() != suites:
        raise RuntimeError(f"missing test executables for {suites - binaries.keys()}")
    return binaries
