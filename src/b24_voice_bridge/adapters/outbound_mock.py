"""Synthetic outbound gateway and deterministic CRM trigger demo."""

from collections import Counter
from datetime import UTC, datetime
from threading import Lock
from uuid import NAMESPACE_URL, UUID, uuid5

from ..core.contracts import Scope
from ..outbound import (
    READY_STAGE,
    CallOutcome,
    CallResult,
    CrmTrigger,
    Entity,
    OutboundIngress,
    Placement,
    PlacementCommand,
    Resolution,
)

_TIME = datetime(2026, 1, 1, tzinfo=UTC)


class MockOutbound:
    """Store each placement decision and each composite resolution once."""

    def __init__(self, *, reject_record: int | None = None) -> None:
        """Create empty mock ledgers with optional deterministic gateway rejection."""
        self._reject_record = reject_record
        self._placements: dict[UUID, tuple[PlacementCommand, Placement]] = {}
        self._resolutions: dict[UUID, Resolution] = {}
        self._lock = Lock()

    def place(self, command: PlacementCommand) -> Placement:
        """Queue once or replay the recorded gateway decision."""
        status: Placement = "rejected" if command.record_id == self._reject_record else "queued"
        with self._lock:
            previous, status = self._placements.setdefault(command.key, (command, status))
            if previous != command:
                raise ValueError("conflicting placement command")
            return status

    def resolve(self, resolution: Resolution) -> None:
        """Record status, next step and notification together under one key."""
        with self._lock:
            if self._resolutions.setdefault(resolution.key, resolution) != resolution:
                raise ValueError("conflicting resolution")

    def queued(self) -> tuple[PlacementCommand, ...]:
        """Return successful placements in deterministic key order."""
        with self._lock:
            return tuple(
                command
                for command, status in sorted(self._placements.values(), key=lambda x: x[0].key)
                if status == "queued"
            )

    def resolutions(self) -> tuple[Resolution, ...]:
        """Return applied resolutions in deterministic key order."""
        with self._lock:
            return tuple(self._resolutions[key] for key in sorted(self._resolutions))


def trigger_fixture(scope: Scope, entity: Entity, record_id: int) -> CrmTrigger:
    """Build a synthetic ready record with stable IDs and no personal data."""
    activation = uuid5(NAMESPACE_URL, f"urn:b24-voice-bridge:outbound:{entity}:{record_id}")
    return CrmTrigger(
        scope=scope,
        event_id=uuid5(activation, "trigger"),
        occurred_at=_TIME,
        entity=entity,
        record_id=record_id,
        activation_id=activation,
        stage=READY_STAGE[entity],
        task_type="outbound_call" if entity == "task" else None,
        ready=True,
        callable_contact=True,
        call_allowed=True,
        confirmed=True,
    )


def run_outbound_mock(scope: Scope) -> dict[str, int | dict[str, int]]:
    """Exercise all terminal branches, replay, and conflicts through JSON ingress."""
    mock = MockOutbound(reject_record=6)
    ingress = OutboundIngress(scope, mock.place, mock.resolve)
    entities: tuple[Entity, ...] = ("appointment", "deal", "lead", "order", "payment", "task")
    outcomes: tuple[CallOutcome, ...] = (
        "confirmed",
        "declined",
        "rescheduled",
        "no_answer",
        "timeout",
    )
    receipts: Counter[str] = Counter()
    for index, entity in enumerate(entities, 1):
        trigger = trigger_fixture(scope, entity, index)
        for delivery in (
            trigger,
            trigger,
            trigger.model_copy(update={"event_id": uuid5(trigger.event_id, "replay")}),
        ):
            receipts[ingress.accept_trigger(delivery.model_dump_json())] += 1
    unready = trigger_fixture(scope, "deal", 7).model_copy(update={"ready": False})
    receipts[ingress.accept_trigger(unready.model_dump_json())] += 1
    queued = mock.queued()
    for command, outcome in zip(
        sorted(queued, key=lambda call: call.record_id), outcomes, strict=True
    ):
        result = CallResult(
            scope=scope,
            event_id=uuid5(command.call_id, "result"),
            occurred_at=_TIME,
            call_id=command.call_id,
            outcome=outcome,
        )
        body = result.model_dump_json()
        for _ in range(2):
            receipts[ingress.accept_result(body)] += 1
        competing = result.model_copy(
            update={
                "event_id": uuid5(command.call_id, "competing"),
                "outcome": "timeout" if outcome == "confirmed" else "confirmed",
            }
        )
        receipts[ingress.accept_result(competing.model_dump_json())] += 1
    return {
        "queued": len(queued),
        "receipts": dict(receipts),
        "outcomes": dict(Counter(resolution.outcome for resolution in mock.resolutions())),
    }
