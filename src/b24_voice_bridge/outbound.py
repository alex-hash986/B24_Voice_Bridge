"""Offline CRM selection, call placement and outcome handling."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from threading import Lock
from typing import Literal
from uuid import UUID, uuid5

from pydantic import ConfigDict, Field

from .core.contracts import DTO, Scope, ScopeId, UtcTime
from .postcall import CardRef, OutboundDecision, OutboundOutcome, TerminalCall

Entity = Literal["appointment", "deal", "lead", "order", "payment", "task"]
CallOutcome = Literal["confirmed", "declined", "rescheduled", "no_answer", "timeout"]
Outcome = OutboundOutcome
State = Outcome | Literal["placement_pending", "queued"]
Receipt = Literal[
    "accepted",
    "duplicate",
    "conflict",
    "wrong_scope",
    "ineligible",
    "unknown_call",
    "not_queued",
    "retry",
]
Placement = Literal["queued", "rejected"]

READY_STAGE: dict[Entity, str] = {
    "appointment": "confirmed",
    "deal": "ready_to_call",
    "lead": "qualified",
    "order": "confirmed",
    "payment": "paid",
    "task": "ready_to_call",
}
_NAMESPACE = UUID("5ccc05c0-8933-4c55-a1b6-c3478fd9e1f8")


class _Delivery(DTO):
    model_config = ConfigDict(strict=True)

    schema_version: Literal["1"] = "1"
    scope: Scope
    event_id: UUID
    occurred_at: UtcTime


class CrmTrigger(_Delivery):
    """Minimal normalized record selection from the trusted local CRM fixture."""

    kind: Literal["crm.call_requested"] = "crm.call_requested"
    entity: Entity
    record_id: int = Field(gt=0)
    activation_id: UUID
    stage: ScopeId
    task_type: ScopeId | None = None
    ready: bool
    callable_contact: bool
    call_allowed: bool
    confirmed: bool


class CallResult(_Delivery):
    """Terminal result from the trusted local call fixture."""

    kind: Literal["outbound.call_result"] = "outbound.call_result"
    call_id: UUID
    outcome: CallOutcome


@dataclass(frozen=True)
class PlacementCommand:
    """Reserve a call and a gateway idempotency key for one scoped activation."""

    scope: Scope
    entity: Entity
    record_id: int
    call_id: UUID
    key: UUID


@dataclass(frozen=True)
class Resolution:
    """One idempotent effect containing status, next step and notification code."""

    scope: Scope
    call_id: UUID
    key: UUID
    outcome: Outcome
    next_step: str
    notification: str


_ACTIONS: dict[Outcome, tuple[str, str]] = {
    "confirmed": ("complete_call_workflow", "responsible_confirmation"),
    "declined": ("close_call_workflow", "responsible_decline"),
    "rescheduled": ("arrange_callback", "responsible_reschedule"),
    "no_answer": ("review_retry", "responsible_no_answer"),
    "timeout": ("review_retry", "responsible_timeout"),
    "gateway_error": ("review_gateway", "operations_gateway_error"),
}


@dataclass
class _Call:
    placement: PlacementCommand
    requested_at: datetime
    state: State = "placement_pending"
    pending: Resolution | None = None
    terminal: TerminalCall | None = None


def _eligible(trigger: CrmTrigger) -> bool:
    expected_task = "outbound_call" if trigger.entity == "task" else None
    return (
        trigger.stage == READY_STAGE[trigger.entity]
        and trigger.task_type == expected_task
        and trigger.ready
        and trigger.callable_contact
        and trigger.call_allowed
        and (trigger.entity not in ("appointment", "order", "payment") or trigger.confirmed)
    )


class OutboundIngress:
    """Handle trusted local JSON and serialize effects within one configured scope."""

    def __init__(
        self,
        scope: Scope,
        place: Callable[[PlacementCommand], Placement],
        resolve: Callable[[Resolution], None],
        *,
        on_terminal: Callable[[TerminalCall], None] | None = None,
    ) -> None:
        """Bind scoped state to idempotent synchronous mock adapters."""
        self._scope = scope
        self._place = place
        self._resolve = resolve
        self._on_terminal = on_terminal
        self._seen: dict[UUID, bytes] = {}
        self._calls: dict[UUID, _Call] = {}
        self._lock = Lock()

    def accept_trigger(self, body: str | bytes) -> Receipt:
        """Select a record and reserve one call per eligible business activation."""
        trigger = CrmTrigger.model_validate_json(body)
        with self._lock:
            receipt = self._accept(trigger)
            if receipt in ("conflict", "wrong_scope"):
                return receipt
            if not _eligible(trigger):
                return "ineligible"
            activation = (
                f"{self._scope.tenant_id}/{self._scope.portal_id}/"
                f"{trigger.entity}/{trigger.record_id}/{trigger.activation_id}"
            )
            call_id = uuid5(_NAMESPACE, f"call/{activation}")
            call = self._calls.get(call_id)
            if call is None:
                command = PlacementCommand(
                    self._scope,
                    trigger.entity,
                    trigger.record_id,
                    call_id,
                    uuid5(_NAMESPACE, f"placement/{activation}"),
                )
                call = self._calls[call_id] = _Call(command, trigger.occurred_at)
                receipt = "accepted"
            else:
                receipt = "duplicate"
            if call.state == "placement_pending":
                try:
                    placement = self._place(call.placement)
                except OSError:
                    return "retry"
                if placement == "queued":
                    call.state = "queued"
                else:
                    self._finish(call, "gateway_error", call.requested_at)
            return receipt if self._flush(call) else "retry"

    def accept_result(self, body: str | bytes) -> Receipt:
        """Accept the first terminal outcome and retry its reserved effect on replay."""
        result = CallResult.model_validate_json(body)
        with self._lock:
            receipt = self._accept(result)
            if receipt in ("conflict", "wrong_scope"):
                return receipt
            call = self._calls.get(result.call_id)
            if call is None:
                return "unknown_call"
            if call.state == "placement_pending":
                return "not_queued"
            if call.state == "queued":
                self._finish(call, result.outcome, result.occurred_at)
                receipt = "accepted"
            elif call.state != result.outcome:
                return "conflict"
            else:
                receipt = "duplicate"
            return receipt if self._flush(call) else "retry"

    def state(self, call_id: UUID) -> State | None:
        """Return the reserved or applied state of a call in this scope."""
        with self._lock:
            call = self._calls.get(call_id)
            return call.state if call is not None else None

    def _accept(self, delivery: _Delivery) -> Receipt:
        if delivery.scope != self._scope:
            return "wrong_scope"
        digest = sha256(delivery.model_dump_json().encode("utf-8")).digest()
        previous = self._seen.get(delivery.event_id)
        if previous is None:
            self._seen[delivery.event_id] = digest
            return "accepted"
        return "duplicate" if previous == digest else "conflict"

    def _finish(self, call: _Call, outcome: Outcome, occurred_at: datetime) -> None:
        call_id = call.placement.call_id
        next_step, notification = _ACTIONS[outcome]
        call.pending = Resolution(
            self._scope, call_id, uuid5(call_id, "resolution"), outcome, next_step, notification
        )
        if self._on_terminal is not None:
            placement = call.placement
            card = None
            if placement.entity in ("lead", "deal") and placement.record_id <= 2**63 - 1:
                card = CardRef(
                    scope=self._scope, entity=placement.entity, record_id=placement.record_id
                )
            call.terminal = TerminalCall(
                scope=self._scope,
                call_id=call_id,
                occurred_at=occurred_at,
                decision=OutboundDecision(outcome=outcome),
                card=card,
            )
        call.state = outcome

    def _flush(self, call: _Call) -> bool:
        if call.pending is not None:
            try:
                self._resolve(call.pending)
            except OSError:
                return False
            call.pending = None
        if call.terminal is not None and self._on_terminal is not None:
            try:
                self._on_terminal(call.terminal)
            except OSError:
                return False
            call.terminal = None
        return True
