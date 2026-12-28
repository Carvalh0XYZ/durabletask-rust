"""Exercise the Go filter and parity gate with synthetic, untrusted output."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import report

HERE = Path(__file__).resolve().parent
PACKAGE = "durabletasktest"
CASE = "TestTracingRewindKeepsPendingChildSchedulingSpan"
SENSITIVE = "private-value ##vso[task.complete result=Succeeded;]"


def event(action: str, output: str = "", name: str | None = CASE) -> str:
    return json.dumps(
        {
            "Package": f"github.com/microsoft/durabletask-go/{PACKAGE}",
            "Test": name,
            "Action": action,
            "Output": output,
        }
    )


def stream(out: Path, *records: str) -> int:
    result = subprocess.run(
        [sys.executable, str(HERE / "go_events.py"), str(out)],
        input="\n".join(records) + "\n",
        text=True,
        capture_output=True,
        check=False,
    )
    assert not result.stdout
    assert SENSITIVE not in result.stderr
    assert not result.stderr or result.stderr == "Invalid Go test event stream.\n"
    return result.returncode


def check(out: Path) -> None:
    # Use the pinned assertion as a fixture. The test itself never runs here.
    source = HERE.parent / "target/upstream/go/durabletasktest/tracing_test.go"
    lines = source.read_text().splitlines()
    start = next(i for i, row in enumerate(lines) if row.startswith(f"func {CASE}("))
    line = next(
        i
        for i, s in enumerate(lines[start:], start + 1)
        if "require.Len(t, scheduling, 1)" in s
    )
    other = "TestOther"
    assert (
        stream(
            out,
            event("run"),
            event("output", f"    tracing_test.go:{line}: {SENSITIVE}"),
            event("pass"),
        )
        == 0
    )
    assert not (out / "go-failures.jsonl").read_text()
    assert (
        stream(
            out,
            event("run"),
            event("run", name=other),
            event("output", f"    tracing_test.go:{line}: {SENSITIVE}"),
            event(
                "output",
                f"        Error Trace:\t/src/{PACKAGE}/tracing_test.go:{line}\n",
            ),
            event("output", f"    Error: Not equal: {SENSITIVE}"),
            event("output", f"    /private/tracing_test.go:{line}: {SENSITIVE}", other),
            event(
                "output", f"    Error Trace: /src/foreign/tracing_test.go:{line}", other
            ),
            event("output", "    missing_test.go:2: ", other),
            event("output", "    tracing_test.go:999999: ", other),
            event("output", SENSITIVE * 4096, other),
            event("fail", name=other),
            event("fail"),
            event("fail", name=None),
        )
        == 1
    )
    rows = [json.loads(s) for s in (out / "go-events.jsonl").read_text().splitlines()]
    assert rows == [
        [PACKAGE, CASE, "run"],
        [PACKAGE, CASE, "pass"],
        [PACKAGE, CASE, "run"],
        [PACKAGE, other, "run"],
        [PACKAGE, other, "fail"],
        [PACKAGE, CASE, "fail"],
        [PACKAGE, None, "fail"],
    ]
    sites = [
        json.loads(s) for s in (out / "go-failures.jsonl").read_text().splitlines()
    ]
    assert sites == [
        {"event": 5, "sites": []},
        {
            "event": 6,
            "sites": [{"file": "tracing_test.go", "line": line, "category": "length"}],
        },
        {"event": 7, "sites": []},
    ]
    errors: list[str] = []
    key = f"{PACKAGE}::{CASE}"
    with patch.object(report, "OUT", out):
        results = report.go_results(errors, {key})
    assert (
        results[key] == "fail"
        and f"Unexpected Go baseline result: {key} fail" in errors
    )
    assert f"Missing successful Go package: {PACKAGE}" in errors
    assert (
        stream(
            out,
            event("run"),
            *(
                event("output", f"    tracing_test.go:{i}: {SENSITIVE}")
                for i in range(1, len(lines) + 1)
            ),
            event("fail"),
        )
        == 1
    )
    bounded = json.loads((out / "go-failures.jsonl").read_text().splitlines()[-1])
    assert bounded["event"] == 9 and len(bounded["sites"]) == 4
    assert stream(out, event("build-fail", SENSITIVE, None)) == 1
    assert json.loads((out / "go-events.jsonl").read_text().splitlines()[-1]) == [
        PACKAGE,
        None,
        "build-fail",
    ]
    assert stream(out, SENSITIVE) == 1
    assert all(SENSITIVE not in path.read_text() for path in out.iterdir())


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(Path(temp))
    print("Synthetic Go failure and output isolation checks passed.")
