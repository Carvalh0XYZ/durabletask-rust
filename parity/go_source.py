"""Prepare a file module proxy for imports outside github.com on private agents."""

import base64
import hashlib
import json
import re
import subprocess
import tarfile
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path

TARGET = Path(__file__).resolve().parents[1] / "target"
GO = TARGET / "upstream/go"
PROXY = TARGET / "go-proxy"
REPOSITORIES = {
    "go.opentelemetry.io/auto": "open-telemetry/opentelemetry-go-instrumentation",
    "go.opentelemetry.io/contrib": "open-telemetry/opentelemetry-go-contrib",
    "go.opentelemetry.io/otel": "open-telemetry/opentelemetry-go",
    "go.opentelemetry.io/proto": "open-telemetry/opentelemetry-proto-go",
    "go.uber.org/goleak": "uber-go/goleak",
    "gonum.org/v1/gonum": "gonum/gonum",
    "github.com/go-logr/logr": "go-logr/logr",
    "go.yaml.in/yaml/v3": "yaml/go-yaml",
    "google.golang.org/genproto": "googleapis/go-genproto",
    "google.golang.org/grpc": "grpc/grpc-go",
    "google.golang.org/protobuf": "protocolbuffers/protobuf-go",
}


def source(module: str, version: str) -> tuple[str, str, str]:
    if module.startswith("golang.org/x/"):
        return "golang/" + module.split("/")[-1], version, ""
    for prefix, repo in REPOSITORIES.items():
        if module == prefix or module.startswith(prefix + "/"):
            folder = module[len(prefix) :].lstrip("/")
            tag = f"{folder}/{version}" if folder else version
            if version.startswith("v0.0.0-"):
                tag = version.split("-")[-1]
            return repo, tag, folder
    raise ValueError(f"unmapped module {module}")


def checksum(files: dict[str, bytes]) -> str:
    # Go x/mod/sumdb/dirhash.Hash1. The Go tool checks the same sums in CI.
    digest = hashlib.sha256()
    for path, data in sorted(files.items()):
        digest.update(f"{hashlib.sha256(data).hexdigest()}  {path}\n".encode())
    return "h1:" + base64.b64encode(digest.digest()).decode()


def archive(module: str, version: str, sums: set[str]) -> None:
    repo, ref, folder = source(module, version)
    print(f"Preparing {module}@{version} from {repo} {ref}", flush=True)
    with tempfile.TemporaryDirectory() as work:
        download = Path(work) / "src.tar.gz"
        url = f"https://codeload.github.com/{repo}/tar.gz/{ref}"
        subprocess.run(
            ["curl", "-fsSL", "--max-time", "180", url, "-o", str(download)], check=True
        )
        with tarfile.open(download) as tar:
            tar.extractall(work, filter="data")
            root = Path(work) / tar.getmembers()[0].name
            stamp = datetime.fromtimestamp(tar.getmembers()[0].mtime, UTC)
        path = root / folder
        mod = (path / "go.mod").read_bytes()
        files = {}
        for item in path.walk():
            directory, children, names = item
            children[:] = [
                name
                for name in children
                if name not in {"vendor", ".git", ".hg", ".svn", ".bzr"}
                and not (directory / name / "go.mod").exists()
            ]
            for name in names:
                entry = directory / name
                if (
                    not entry.is_symlink()
                    and entry.is_file()
                    and name != ".hg_archival.txt"
                ):
                    files[entry.relative_to(path).as_posix()] = entry.read_bytes()
        if folder and "LICENSE" not in files and (root / "LICENSE").exists():
            files["LICENSE"] = (root / "LICENSE").read_bytes()
        content = {f"{module}@{version}/{name}": data for name, data in files.items()}
        for suffix, digest in [
            ("/go.mod", checksum({"go.mod": mod})),
            ("", checksum(content)),
        ]:
            if f"{module} {version}{suffix} {digest}" not in sums:
                raise ValueError(
                    f"pinned go.sum mismatch for {module}@{version}{suffix}"
                )
        out = PROXY / module / "@v"
        out.mkdir(parents=True, exist_ok=True)
        (out / f"{version}.mod").write_bytes(mod)
        info = {"Version": version, "Time": stamp.isoformat()}
        (out / f"{version}.info").write_text(json.dumps(info))
        with zipfile.ZipFile(out / f"{version}.zip", "w", zipfile.ZIP_DEFLATED) as dest:
            for name, data in content.items():
                dest.writestr(name, data)


def manifest(module: str, version: str, expected: str) -> None:
    repo, ref, folder = source(module, version)
    path = f"{folder}/go.mod" if folder else "go.mod"
    url = f"https://raw.githubusercontent.com/{repo}/{ref}/{path}"
    print(f"Verifying manifest only: {module}@{version}", flush=True)
    data = subprocess.check_output(["curl", "-fsSL", "--max-time", "60", url])
    if checksum({"go.mod": data}) != expected:
        raise ValueError(f"pinned go.sum mismatch for {module}@{version}/go.mod")
    out = PROXY / module / "@v"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{version}.mod").write_bytes(data)


def main() -> None:
    pins: dict[tuple[str, str], str] = {}
    for folder in [GO, GO / "cmd/orchestratorvet", GO / "samples/distributedtracing"]:
        pinned = set((folder / "go.sum").read_text().splitlines())
        for row in pinned:
            name, pin, digest = row.split()
            if pins.setdefault((name, pin), digest) != digest:
                raise ValueError(f"conflicting checksums for {name}@{pin}")
        for name, version in re.findall(
            r"^(?:require[ \t]+|[ \t]+)(\S+) (v\S+)",
            (folder / "go.mod").read_text(),
            re.M,
        ):
            if name == "github.com/microsoft/durabletask-go":
                continue
            for suffix in ("", "/go.mod"):
                if not any(
                    row.startswith(f"{name} {version}{suffix} h1:") for row in pinned
                ):
                    raise ValueError(
                        f"missing pinned checksum for {name} {version}{suffix}"
                    )
    if not pins:
        raise ValueError("empty dependency inventory")
    sums = {f"{name} {pin} {digest}" for (name, pin), digest in pins.items()}
    for (module, pin), digest in sorted(pins.items()):
        version = pin.removesuffix("/go.mod")
        if pin != version:
            if (module, version) not in pins:
                manifest(module, version, digest)
        elif not module.startswith("github.com/"):
            archive(module, version, sums)


if __name__ == "__main__":
    main()
