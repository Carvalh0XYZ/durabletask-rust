"""Join collected IDs and runtime observations without inferring Rust passes."""

import json
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "target/parity"
FUNCTIONS = "tests/azure-functions-durable/"
MODULE = "tests/durabletask-azuremanaged/test_dts_orchestration_e2e.py::"
# These opt-in profiles are separate from Microsoft's PR validation job.
MANAGED_SAMPLES = ("authentication", "serviceoperations")
EXPECTED_SKIPS = {
    "tests/samples::TestSamplesE2E": "Separate sample profile.",
    "tests/durabletaskscheduler::TestDTSContinueAsNewSameNewEventsBatch": (
        "Opt-in service batching experiment."
    ),
}


def service_cases(mapped: set[str]) -> dict[str, set[str]]:
    """Group pinned originals which explicitly support a loopback DTS endpoint."""
    modules = (
        "entities/test_dts_class_based_entities_e2e.py",
        "entities/test_dts_delayed_signals_e2e.py",
        "entities/test_dts_entity_failure_handling.py",
        "entities/test_dts_function_based_entities_e2e.py",
        "scheduled/test_dts_scheduled_e2e.py",
        "test_dts_async_orchestration_e2e.py",
        "test_dts_batch_actions.py",
        "test_dts_large_payload_e2e.py",
        "test_dts_orchestration_e2e.py",
        "test_dts_orchestration_versioning_e2e.py",
        "test_dts_rewind_e2e.py",
        "test_dts_work_item_filters_e2e.py",
    )
    groups = {}
    for module in modules:
        path = f"tests/durabletask-azuremanaged/{module}"
        if ids := {key for key in mapped if key.partition("::")[0] == path}:
            groups[path] = ids
    return groups


def offline_cases(mapped: set[str]) -> set[str]:
    modules = {
        "entities/test_entity_id_parsing.py",
        "entities/test_class_based_entities_e2e.py",
        "entities/test_delayed_signals_e2e.py",
        "entities/test_entity_failure_handling.py",
        "entities/test_function_based_entities_e2e.py",
        "test_rewind_e2e.py",
        "test_orchestration_e2e.py",
        "test_orchestration_async_e2e.py",
        "test_orchestration_versioning_e2e.py",
        "test_work_item_filters_e2e.py",
        "scheduled/test_scheduled_e2e.py",
        "test_batch_actions.py",
        "test_grpc_resiliency.py",
        "test_client.py",
        "test_activity_executor.py",
        "test_concurrency_options.py",
        "test_shared.py",
        "test_worker_activity_hooks.py",
        "test_worker_concurrency_loop.py",
        "test_worker_concurrency_loop_async.py",
        "test_delayed_signal_normalization.py",
        "test_worker_resiliency.py",
        "test_orchestration_state.py",
        "test_purge.py",
        "test_purge_timeout.py",
        "test_history_serialization.py",
        "test_serialization.py",
        "test_tracing.py",
        "test_logging.py",
        "test_data_converter.py",
        "test_type_discovery.py",
        "test_orchestration_generator_cleanup.py",
        "test_orchestrator_payload_failure.py",
        "test_data_converter_roundtrip.py",
        "test_orchestration_dispatch_recovery.py",
        "test_failure_details.py",
        "test_build_rewind_result.py",
        "test_work_item_filters.py",
        "scheduled/test_client_filter_and_capability.py",
        "test_entity_executor.py",
        "test_large_payload.py",
        "test_large_payload_e2e.py",
        "test_orchestration_executor.py",
        "test_task_composition.py",
        "scheduled/test_models.py",
        "scheduled/test_schedule_entity.py",
        "scheduled/test_transitions.py",
        "extensions/history_export/test_models.py",
        "extensions/history_export/test_activities.py",
        "extensions/history_export/test_azure_blob_writer_e2e.py",
        "extensions/history_export/test_client.py",
        "extensions/history_export/test_entity.py",
        "extensions/history_export/test_orchestrator.py",
        "extensions/history_export/test_serialization.py",
        "extensions/history_export/test_transitions_and_exceptions.py",
    }
    paths = {f"tests/durabletask/{module}" for module in modules}
    managed = {
        "test_azuremanaged_grpc_resiliency.py",
        "test_durabletask_grpc_interceptor.py",
        "test_resource_id.py",
        "test_logging.py",
        "test_dts_purge.py",
        "test_sandboxes_extension.py",
    }
    paths.update(f"tests/durabletask-azuremanaged/{name}" for name in managed)
    functions = {
        "test_activity_adapter_compat.py",
        "test_client_compat.py",
        "test_client_lifecycle.py",
        "test_converters.py",
        "test_decorator_compat.py",
        "test_durable_orchestration_status_compat.py",
        "test_entity_context_compat.py",
        "test_entity_testing_support.py",
        "test_orchestration_context_compat.py",
        "test_http_builtin_compat.py",
        "test_history_export_compat.py",
        "test_internal_infra_compat.py",
        "test_orchestrator_compat.py",
        "test_serialization_compat.py",
        "test_unit_testing_support.py",
        "test_serialization_configuration.py",
        "test_worker_compat.py",
    }
    paths.update(f"tests/azure-functions-durable/{name}" for name in functions)
    paths.add("examples/in_memory_backend_example/test/test_workflows.py")
    paths.add("examples/custom_data_converter/test/test_custom_converter.py")
    return {key for key in mapped if key.partition("::")[0] in paths}


def load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text()) if path.exists() else {}


def inventory(label: str, errors: list[str]) -> set[str]:
    name = f"{label}.txt"
    expected = (HERE / "catalog" / name).read_text().splitlines()
    path = OUT / name
    observed = path.read_text().splitlines() if path.exists() else []
    if observed != expected or not expected:
        errors.append(f"Inventory differs from pinned catalog: {name}")
    return set(expected)


def subtest_of_declaration(key: str, declared: set[str]) -> bool:
    package, _, case = key.partition("::")
    root, separator, _ = case.partition("/")
    return bool(separator) and f"{package}::{root}" in declared


def go_parents(observed: set[str]) -> set[str]:
    parents = set()
    for key in observed:
        package, _, case = key.partition("::")
        while "/" in case:
            case = case.rsplit("/", 1)[0]
            prefix = f"{package}::{case}"
            if prefix in observed:
                parents.add(prefix)
    return parents


def go_results(errors: list[str], declared: set[str]) -> dict[str, str]:
    results: dict[str, str] = {}
    packages: set[str] = set()
    path = OUT / "go-events.jsonl"
    if not path.exists():
        errors.append("Go runtime discovery has not run")
        return results
    for line in path.read_text().splitlines():
        package, name, action = json.loads(line)
        if not name:
            if action in {"fail", "build-fail"}:
                errors.append(f"{package}: {action}")
            if action == "pass":
                packages.add(package)
            continue
        key = f"{package}::{name}"
        if action == "fail" or (action == "skip" and key not in EXPECTED_SKIPS):
            errors.append(f"Unexpected Go baseline result: {key} {action}")
        results[key] = action
    for key, action in results.items():
        if action not in {"pass", "fail", "skip"}:
            errors.append(f"No terminal Go result: {key}")
    required = {name for name in declared if "/testdata/" not in name}
    for package in sorted({key.split("::")[0] for key in required} - packages):
        errors.append(f"Missing successful Go package: {package}")
    for key in sorted(required - results.keys()):
        errors.append(f"Missing Go runtime ID: {key}")
    return results


def rust_results() -> dict[str, str]:
    results = {}
    for log in OUT.glob("rust-*.log"):
        suite = log.stem.removeprefix("rust-")
        for test, status in re.findall(
            r"^test (\S+) \.\.\. (ok|FAILED|ignored)", log.read_text(), re.MULTILINE
        ):
            results[f"{suite}::{test}"] = {
                "ok": "pass",
                "FAILED": "fail",
                "ignored": "skip",
            }[status]
    return results


def profiles(rust: dict[str, str], errors: list[str]) -> dict[str, dict[str, str]]:
    """Require every observation for upstream tests that run a whole program group."""
    groups = load(HERE / "profiles.json")
    samples = groups["samples"]
    listed = load(OUT / "go-samples.json").get("listed", [])
    catalog_ok = sorted(samples) == sorted(listed) and all(samples.values())
    if not catalog_ok:
        errors.append("Rust sample coverage differs from the pinned Go catalog")
    # The two managed commands need a disposable Azure hub. Never run them in CI.
    expected = set(samples).difference(MANAGED_SAMPLES)
    log = OUT / "go-samples.log"
    output = log.read_text() if log.exists() else ""
    receipts = re.findall(r"\bSAMPLE_OK (\w+)\s*$", output, re.MULTILINE)
    passed = re.findall(r"^\s*--- PASS: TestSamplesE2E/(\w+) ", output, re.MULTILINE)
    receipts_ok = sorted(receipts) == sorted(passed) == sorted(expected)
    if not receipts_ok:
        errors.append(
            "Missing, duplicate or unexpected Go sample receipts or test results"
        )
    checks = {
        "durabletaskscheduler::TestSchedulerCookieTransports": groups["cookies"],
        "tests/samples::TestSamplesE2E": [
            test for tests in samples.values() for test in tests
        ],
    }
    results = {
        name: {test: rust.get(test, "missing") for test in tests}
        for name, tests in checks.items()
    }
    if not catalog_ok or not receipts_ok:
        results["tests/samples::TestSamplesE2E"]["Go sample profile"] = "fail"
    return results


def main() -> None:
    errors: list[str] = []
    collection = load(OUT / "collection.json")
    pins = load(HERE / "sources.json")
    if collection.get("pins") != pins:
        errors.append("Missing or incorrect collection pins")
    errors.extend(collection.get("errors", []))
    declared = inventory("go", errors)
    python = inventory("python", errors)
    baseline = go_results(errors, declared)
    originals = load(OUT / "python-original.json")
    services = load(OUT / "python-emulator.json")
    if originals.keys() & services.keys():
        errors.append("Python result reported by more than one runner")
    rust = rust_results()
    client = load(OUT / "python-client.json")
    exclusions = load(HERE / "exclusions.json")
    cases: dict[str, str] = {}
    mappings = load(HERE / "equivalents.json")
    if not mappings or not exclusions:
        errors.append("Missing mapping or exclusion file")
    for equivalent, ids in mappings.items():
        if not ids:
            errors.append(f"Empty mapping: {equivalent}")
        for name in ids:
            if name in cases:
                raise ValueError(f"duplicate mapping: {name}")
            cases[name] = equivalent
    evidence = profiles(rust, errors)
    for name in evidence.keys() - baseline.keys():
        errors.append(f"Missing Go profile: {name}")
    summary: dict[str, Any] = {"errors": errors, "pins": pins, "profiles": evidence}
    go = declared | baseline.keys()
    parents = go_parents(set(baseline))
    unknown = set(cases) - go - python
    provisional = {key for key in unknown if subtest_of_declaration(key, declared)}
    summary["provisional_go_ids"] = sorted(provisional)
    for name in sorted(unknown):
        if name not in provisional or "--ci" in sys.argv or baseline:
            errors.append(f"Unknown source ID: {name}")
    for prefix in exclusions:
        if not any(key.startswith(prefix) for key in go | python):
            errors.append(f"Unknown exclusion: {prefix}")
    individual: Counter[str] = Counter()
    release: Counter[str] = Counter()
    deferred: Counter[str] = Counter()
    for source, ids in [("go", go), ("python", python)]:
        rows = []
        leaves: Counter[str] = Counter()
        counts = Counter(
            dict.fromkeys(("pass", "fail", "skip", "unmapped", "excluded"), 0)
        )
        for name in sorted(ids):
            exclusion = next(
                (
                    reason
                    for prefix, reason in exclusions.items()
                    if name.startswith(prefix)
                ),
                None,
            )
            test = cases.get(name)
            if exclusion and test:
                raise ValueError(f"conflicting mapping: {name}")
            if exclusion:
                status = "excluded"
            elif name in evidence:
                if test:
                    raise ValueError(f"duplicate profile mapping: {name}")
                observations = evidence[name]
                status = (
                    "pass"
                    if observations and set(observations.values()) == {"pass"}
                    else "fail"
                )
                if baseline.get(name) != "pass" and name not in EXPECTED_SKIPS:
                    status = "fail"
                if status != "pass":
                    errors.append(f"Incomplete profile: {name}")
            elif test:
                status = rust.get(test, "skip")
            else:
                status = "unmapped"
            counts[status] += 1
            if (source == "go" and name in baseline and name not in parents) or (
                source == "python" and not name.endswith("::<module>")
            ):
                leaves[status] += 1
                if source == "python" and name.startswith(FUNCTIONS):
                    deferred[status] += 1
                elif status != "excluded":
                    release[status] += 1
            rows.append(
                {
                    "id": name,
                    "rust": status,
                    "equivalent": list(evidence[name]) if name in evidence else test,
                    "reason": exclusion,
                    "baseline": baseline.get(name)
                    if source == "go"
                    else originals.get(name, services.get(name)),
                    "baseline_skip_reason": EXPECTED_SKIPS.get(name)
                    if baseline.get(name) == "skip"
                    else None,
                    "rust_client_python_worker": client.get(name),
                }
            )
        (OUT / f"{source}-cases.json").write_text(json.dumps(rows, indent=2) + "\n")
        summary[source] = {"ids": len(ids), "rust": dict(counts)}
        individual.update(leaves)
        summary[f"{source}_leaves"] = {
            "ids": sum(leaves.values()),
            "applicable": sum(leaves.values()) - leaves["excluded"],
            "rust": dict(leaves),
        }
    summary["go_observed_parents"] = len(parents)
    summary["individual_cases"] = {
        "applicable": sum(individual.values()) - individual["excluded"],
        "rust": dict(individual),
    }
    offline = offline_cases(set(cases))
    expected_services = {
        node for group in service_cases(set(cases)).values() for node in group
    }
    for name in sorted(services.keys() - expected_services):
        errors.append(f"Unknown Python emulator test: {name}")
    if "--ci" in sys.argv:
        for name in sorted(expected_services - services.keys()):
            errors.append(f"Missing Python emulator result: {name}")
    for name in sorted(set(originals) - offline):
        errors.append(f"Unknown offline Python test: {name}")
    if "--ci" in sys.argv:
        for name in sorted(offline - set(originals)):
            errors.append(f"Missing original Python result: {name}")
    expected = {name for name in python if name.startswith(MODULE)}
    for name in sorted(set(client) - expected):
        errors.append(f"Unknown client test: {name}")
    if "--ci" in sys.argv:
        for name in sorted(expected - set(client)):
            errors.append(f"No test result with Rust client: {name}")
        for test in sorted(set(cases.values()) - rust.keys()):
            errors.append(f"Missing Rust equivalent: {test}")
    for group, results in (
        ("Rust", rust),
        ("Rust client", client),
        ("Python", originals),
        ("Python emulator", services),
    ):
        for name, status in results.items():
            if status != "pass":
                errors.append(f"Unexpected {group} result: {name} {status}")
    summary["python_baseline"] = dict(Counter((originals | services).values()))
    summary["python_emulator"] = dict(Counter(services.values()))
    summary["go_baseline"] = dict(Counter(baseline.values()))
    summary["python_original_with_rust_client"] = dict(Counter(client.values()))
    summary["rust_tests"] = dict(Counter(rust.values()))
    summary["go_subtest_sites"] = len(inventory("subtest-sites", errors))
    summary["benchmarks"] = len(inventory("benchmarks", errors))
    summary["release_scope"] = {
        "applicable": release.total(),
        "rust": dict(release),
        "deferred_functions": dict(deferred),
        "parity_complete": bool(release)
        and not errors
        and release["pass"] == release.total(),
    }
    summary["managed_go_samples"] = dict.fromkeys(MANAGED_SAMPLES, "pending")
    summary["managed_qualification"] = "pending"
    summary["complete"] = (
        not errors
        and summary["managed_qualification"] == "pass"
        and all(
            summary[lang]["rust"]["pass"] + summary[lang]["rust"]["excluded"]
            == summary[lang]["ids"]
            for lang in ("python", "go")
        )
    )
    output = json.dumps(summary, sort_keys=True, indent=2)
    (OUT / "summary.json").write_text(output + "\n")
    print(output)
    if ("--ci" in sys.argv and errors) or (
        "--require-complete" in sys.argv and not summary["complete"]
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
