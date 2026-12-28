"""Keep Go outcomes and bounded source references. Never relay test output."""

import json
import re
import sys
from pathlib import Path
from typing import TextIO

SOURCE = Path(__file__).resolve().parents[1] / "target/upstream/go"
PREFIX = "github.com/microsoft/durabletask-go/"
ACTIONS = {"run", "pass", "fail", "skip", "build-fail"}
MAX_SITES = 4
# Match Go's testing prefix or a testify Error Trace frame. Only the pinned
# source can supply a filename, line and category for the evidence file.
LOCATION = re.compile(
    r"^[ \t]*(?:Error Trace:[ \t]*)?(?P<file>[a-zA-Z0-9_./-]+_test\.go)"
    r":(?P<line>[1-9][0-9]{0,5})(?::|[ \t\r\n]*$)"
)
CATEGORIES = {
    "Equal": "equality",
    "NotEqual": "inequality",
    "NoError": "unexpected-error",
    "Error": "expected-error",
    "ErrorIs": "error-type",
    "Len": "length",
    "Eventually": "eventually",
    "True": "true",
    "False": "false",
    "Contains": "contains",
    "NotContains": "not-contains",
    "Fail": "explicit-failure",
    "Fatal": "fatal",
    "Fatalf": "fatal",
}
type Site = tuple[str, int, str]
type Index = dict[tuple[str, str, int], Site]


def source_index() -> Index:
    index: Index = {}
    # discover.py verifies the archive digest before extracting this tree.
    for path in SOURCE.rglob("*_test.go"):
        if not re.fullmatch(r"[A-Za-z0-9_]+_test\.go", path.name):
            continue
        relative = path.relative_to(SOURCE)
        package = str(relative.parent)
        for number, line in enumerate(path.read_text().splitlines(), 1):
            call = re.search(r"\b(?:require|assert|t)\.(\w+)\(", line)
            if call and call[1] in CATEGORIES:
                site = (path.name, number, CATEGORIES[call[1]])
                index[package, path.name, number] = site
                index[package, f"/src/{relative}", number] = site
    return index


def collect(lines: TextIO, out: Path) -> int:
    index = source_index()
    pending: dict[tuple[str, str], list[Site]] = {}
    status = 0
    with (
        (out / "go-events.jsonl").open("a+") as events,
        (out / "go-failures.jsonl").open("a") as failures,
    ):
        # The three modules append to one event stream.
        events.seek(0)
        position = sum(1 for _ in events)
        for line in lines:
            event = json.loads(line)
            if not isinstance(event, dict) or not isinstance(event.get("Action"), str):
                raise ValueError
            action = event["Action"]
            if action not in ACTIONS and action != "output":
                continue
            package = event.get("Package", event.get("ImportPath", ""))
            name = event.get("Test")
            if not isinstance(package, str) or not (
                isinstance(name, str) or name is None
            ):
                raise ValueError
            package = package.removeprefix(PREFIX)
            key = (package, name or "")
            if action == "output":
                sites = pending.get(key)
                output = event.get("Output")
                if (
                    sites is not None
                    and len(sites) < MAX_SITES
                    and isinstance(output, str)
                ):
                    match = LOCATION.match(output) if len(output) <= 4096 else None
                    if match:
                        site = index.get((package, match["file"], int(match["line"])))
                        if site and site not in sites:
                            sites.append(site)
                continue
            print(json.dumps([package, name, action]), file=events)
            position += 1
            if action == "run" and name:
                pending[key] = []
                continue
            observed = pending.pop(key, [])
            if action in {"fail", "build-fail"}:
                status = 1
                evidence = [
                    {"file": filename, "line": number, "category": category}
                    for filename, number, category in observed
                ]
                print(json.dumps({"event": position, "sites": evidence}), file=failures)
    return status


if __name__ == "__main__":
    try:
        sys.exit(collect(sys.stdin, Path(sys.argv[1])))
    except ValueError, OSError, RecursionError:
        sys.exit("Invalid Go test event stream.")
