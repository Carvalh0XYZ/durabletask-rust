"""Check Cargo test discovery without starting a scheduler or blob service."""

import json
import tempfile
from pathlib import Path

from emulator_artifacts import emulator_binaries


def check(target: Path) -> None:
    manifest = target / "emulator-build.jsonl"
    scheduler = "scheduler_emulator"
    storage = "archive_azurite"
    suites = {scheduler, storage}
    debug = target / "debug"
    current = debug / "build/durabletask-rust/35938645b0ff3491/out"
    legacy = debug / "deps"
    current.mkdir(parents=True)
    legacy.mkdir()
    binary = current / "scheduler_emulator-35938645b0ff3491"
    archive = legacy / "archive_azurite-137a1494cde704d7"
    for path in (binary, archive):
        path.touch(mode=0o700)

    def record(name: str, path: Path, kind: str = "test") -> str:
        return (
            json.dumps(
                {
                    "reason": "compiler-artifact",
                    "target": {"name": name, "kind": [kind]},
                    "executable": str(Path("/sdk/target") / path.relative_to(target)),
                }
            )
            + "\n"
        )

    first = record(scheduler, binary)
    second = record(storage, archive)
    manifest.write_text(record(scheduler, archive, "example") + first + second)
    assert emulator_binaries(target, suites) == {scheduler: binary, storage: archive}

    def reject(records: str) -> None:
        manifest.write_text(records)
        try:
            emulator_binaries(target, suites)
        except OSError, ValueError, RuntimeError:
            return
        raise AssertionError("accepted an invalid set of emulator executables")

    reject(first)
    reject(first + second + first)
    reject(record(scheduler, archive) + second)
    reject(first.replace("/debug/", "/debug/../debug/") + second)
    binary.chmod(0o600)
    reject(first + second)
    binary.unlink()
    reject(first + second)
    binary.symlink_to(archive)
    reject(first + second)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory).resolve())
