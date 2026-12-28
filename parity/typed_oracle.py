"""Build typed history and failure samples from the pinned Python SDK."""

import importlib
import json
import runpy
import traceback
from dataclasses import fields, is_dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from durabletask import history
from durabletask.internal import orchestrator_service_pb2 as pb
from google.protobuf.json_format import ParseDict  # type: ignore[import-untyped]


def _field(name: str) -> str:
    special = {
        "span_id": "spanID",
        "orchestration_span_id": "orchestrationSpanID",
        "message": "errorMessage",
    }
    first, *rest = name.split("_")
    return special.get(name, first + "".join(part.title() for part in rest))


def _wire_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if is_dataclass(value):
        return {
            _field(field.name): _wire_value(item)
            for field in fields(value)
            if (item := getattr(value, field.name)) is not None
        }
    return value


def _sample(event: history.HistoryEvent, expected: dict[str, Any]) -> dict[str, Any]:
    kind = type(event).__name__
    wire = pb.HistoryEvent(eventId=event.event_id)
    wire.timestamp.FromDatetime(event.timestamp)
    start = getattr(event, "scheduled_start_timestamp", None)
    naive = start is not None and start.tzinfo is None
    mixed = bool(getattr(event, "orchestration_state", None))
    if type(event) is not history.HistoryEvent:
        field = next(
            f
            for f in wire.DESCRIPTOR.fields
            if f.containing_oneof is not None and f.message_type.name == kind
        )
        # Naive timestamps and mixed state have no lossless protobuf representation.
        # Rust binds these two original sample inputs to the decoded envelopes.
        values = {
            _field(f.name): _wire_value(item)
            for f in fields(event)
            if f.name not in {"event_id", "timestamp", "orchestration_state"}
            and not (naive and f.name == "scheduled_start_timestamp")
            and (item := getattr(event, f.name)) is not None
        }
        payload = getattr(wire, field.name)
        ParseDict(values, payload)
        payload.SetInParent()
    return {
        "wire": list(wire.SerializeToString()),
        "kind": kind,
        "naive_start": naive,
        "mixed_state": mixed,
        "expected": expected,
    }


def _history(path: Path) -> dict[str, Any]:
    namespace = runpy.run_path(str(path))
    return {
        "declared": sorted(
            cls.__name__
            for name in history.__all__
            if isinstance(cls := getattr(history, name), type)
            and issubclass(cls, history.HistoryEvent)
        ),
        "samples": [
            _sample(event, namespace["_legacy_to_dict"](event))
            for event in namespace["_SAMPLE_EVENTS"]
        ],
    }


def _group(base: bool) -> dict[str, str]:
    class UnexpectedExit(BaseException):
        pass

    try:
        raise ValueError("nested failure")
    except ValueError as error:
        error.add_note("nested diagnostic note")
        nested_frames = "".join(traceback.format_tb(error.__traceback__))
        inner = ExceptionGroup("inner group", [error])
    other = UnexpectedExit("unexpected exit") if base else RuntimeError("other failure")
    group = BaseExceptionGroup("outer group", [inner, other])
    group.add_note("group diagnostic note")
    try:
        raise group
    except BaseExceptionGroup as caught:
        return {
            "outer_frames": "".join(traceback.format_tb(caught.__traceback__)),
            "nested_frames": nested_frames,
            "other_type": f"{type(other).__module__}.{type(other).__qualname__}",
            "trace": "".join(traceback.format_exception(caught)),
            "message": str(caught),
        }


def _orders(out: Path) -> None:
    from durabletask.serialization import JsonDataConverter
    from pydantic import ValidationError

    # This process has just run the pinned custom converter example.
    PydanticDataConverter = importlib.import_module(
        "src.converter"
    ).PydanticDataConverter
    models = importlib.import_module("src.workflows")
    Order, OrderItem, Receipt = models.Order, models.OrderItem, models.Receipt
    converter = PydanticDataConverter()
    order = models.sample_order()
    try:
        JsonDataConverter().serialize(order)
    except TypeError:
        pass
    else:
        raise AssertionError("default codec unexpectedly accepted a model")
    encoded = converter.serialize(order)
    restored = converter.deserialize(encoded, Order)
    assert isinstance(restored, Order) and isinstance(restored.items[0], OrderItem)
    total = models.calculate_total(None, restored)
    receipt = Receipt(
        customer=restored.customer,
        item_count=sum(item.quantity for item in restored.items),
        total=total,
        confirmation_id=models.charge_payment(None, total),
    )
    invalid = Order.model_construct(
        customer=order.customer,
        placed_at=order.placed_at,
        items=[OrderItem.model_construct(name="Widget", quantity=-1, unit_price=25.0)],
    )
    bad = converter.serialize(invalid)
    try:
        converter.deserialize(bad, Order)
    except ValidationError as error:
        assert any(entry["loc"] == ("items", 0, "quantity") for entry in error.errors())
    else:
        raise AssertionError("invalid quantity passed validation")
    (out / "typed-orders.json").write_text(
        json.dumps(
            {"order": encoded, "invalid": bad, "receipt": converter.serialize(receipt)}
        )
    )


def write_samples(files: set[str], out: Path) -> None:
    if "examples/custom_data_converter/test/test_custom_converter.py" in files:
        _orders(out)
    path = "tests/durabletask/test_history_serialization.py"
    if path in files:
        (out / "typed-history.json").write_text(json.dumps(_history(Path(path))))
    if "tests/durabletask/test_failure_details.py" in files:
        (out / "typed-groups.json").write_text(
            json.dumps([_group(False), _group(True)])
        )
