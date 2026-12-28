"""Filtered Rust and Python workers share a synthetic emulator hub."""

import tempfile
from collections.abc import Callable, Generator
from pathlib import Path
from threading import Event
from typing import Any

from durabletask import entities, task
from durabletask.azuremanaged.client import DurableTaskSchedulerClient
from durabletask.azuremanaged.worker import DurableTaskSchedulerWorker
from durabletask.client import OrchestrationStatus
from durabletask.worker import (
    ActivityWorkItemFilter,
    EntityWorkItemFilter,
    OrchestrationWorkItemFilter,
    WorkItemFilters,
)

HUB = "routingproof"
REJECT = "\x00__durabletask_reject_all__"
Runner = Callable[[str, str, str, str | Path], list[str]]


def seed(
    ctx: task.OrchestrationContext, name: str
) -> Generator[task.Task[Any], Any, list[str]]:
    # Both actions commit in one turn. Seeing ready proves its sibling was queued.
    results: list[str] = yield task.when_all(
        [
            ctx.call_activity(name, return_type=str),
            ctx.call_activity("ready", return_type=str),
        ]
    )
    return results


def record(ctx: task.ActivityContext, _: Any) -> str:
    return f"python-record:{ctx.orchestration_id}"


def other(ctx: task.ActivityContext, _: Any) -> str:
    return f"python-other:{ctx.orchestration_id}"


def RustProof(_: task.OrchestrationContext, data: str) -> str:
    return f"python-v2:{data}"


def separate(_: task.OrchestrationContext, data: str) -> str:
    return f"python-separate:{data}"


def completed(client: DurableTaskSchedulerClient, instance: str) -> object:
    state = client.wait_for_orchestration_completion(instance, timeout=15)
    assert state and state.runtime_status == OrchestrationStatus.COMPLETED, state
    return state.get_output()


def routing(port: str, run: Runner) -> dict[str, object]:
    options: dict[str, Any] = dict(
        host_address=f"127.0.0.1:{port}",
        taskhub=HUB,
        token_credential=None,
        secure_channel=False,
    )
    queued = {"activity-name": Event(), "activity-version": Event()}
    signal = Event()

    def ready(ctx: task.ActivityContext, _: Any) -> str:
        queued[ctx.orchestration_id].set()
        return "queued"

    def receipt(ctx: entities.EntityContext, data: str) -> None:
        if ctx.operation == "mark" and data == "filter-proof":
            signal.set()

    with (
        DurableTaskSchedulerClient(**options) as client,
        DurableTaskSchedulerWorker(**options) as producer,
        DurableTaskSchedulerWorker(**options) as consumer,
        tempfile.TemporaryDirectory() as directory,
    ):
        workflow: task.Orchestrator[str, list[str]] = seed
        producer.add_orchestrator(workflow)
        producer.add_activity(ready)
        producer.use_work_item_filters(
            WorkItemFilters(
                orchestrations=[OrchestrationWorkItemFilter("seed", ["1", "2"])],
                activities=[ActivityWorkItemFilter("ready", ["1", "2"])],
                entities=[EntityWorkItemFilter(REJECT)],
            )
        )
        producer.start()  # type: ignore[no-untyped-call]
        client.schedule_new_orchestration(
            "seed", instance_id="activity-name", version="1", input="other"
        )
        client.schedule_new_orchestration(
            "seed", instance_id="activity-version", version="2", input="record"
        )
        for instance, event in queued.items():
            assert event.wait(15), instance
        client.signal_entity(
            entities.EntityInstanceId("receipt", "probe"), "mark", "filter-proof"
        )
        client.schedule_new_orchestration(
            "separate", instance_id="workflow-name", version="1", input="name"
        )
        client.schedule_new_orchestration(
            "RustProof", instance_id="workflow-version", version="2", input="version"
        )

        client.schedule_new_orchestration(
            "WorkflowOnly", instance_id="only", version="1", input="control"
        )
        only_progress = run("workflow-only", port, HUB, directory)
        assert only_progress == ["Completed"], only_progress
        only = completed(client, "only")
        assert only == {"worker": "rust-only", "input": "control"}, only

        client.schedule_new_orchestration(
            "RustProof", instance_id="synthetic", version="1", input={"key": "demo"}
        )
        progress = run("after", port, HUB, directory)
        assert progress == [
            "Scheduled",
            "Activity",
            "Timer",
            "Scheduled",
            "Activity",
            "Completed",
        ], progress
        control = completed(client, "synthetic")
        assert control == {"key": "demo", "task": 2}, control

        # Withheld work must still be deliverable to its explicitly matching owner.
        consumer.add_orchestrator(RustProof)
        consumer.add_orchestrator(separate)
        consumer.add_activity(record)
        consumer.add_activity(other)
        consumer.add_entity(receipt)
        consumer.use_work_item_filters(
            WorkItemFilters(
                orchestrations=[
                    OrchestrationWorkItemFilter("RustProof", ["2"]),
                    OrchestrationWorkItemFilter("separate", ["1"]),
                ],
                activities=[
                    ActivityWorkItemFilter("record", ["2"]),
                    ActivityWorkItemFilter("other", ["1"]),
                ],
                entities=[EntityWorkItemFilter("receipt")],
            )
        )
        consumer.start()  # type: ignore[no-untyped-call]
        outputs = {
            instance: completed(client, instance)
            for instance in (*queued, "workflow-name", "workflow-version")
        }
        assert outputs == {
            "activity-name": ["python-other:activity-name", "queued"],
            "activity-version": ["python-record:activity-version", "queued"],
            "workflow-name": "python-separate:name",
            "workflow-version": "python-v2:version",
        }, outputs
        assert signal.wait(15), "missing entity signal"
        return {
            "workflow_only": only,
            "rust": control,
            "python": outputs,
            "entity": "receipt.mark",
        }
