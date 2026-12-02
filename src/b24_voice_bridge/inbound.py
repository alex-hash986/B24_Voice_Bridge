"""Ordered routing for the trusted, in-process inbound fixture source."""

from collections.abc import Callable
from dataclasses import dataclass, field
from threading import Lock
from typing import Literal, Self
from uuid import UUID

from pydantic import Field, model_validator

from .core.contracts import (
    CallEnded,
    CallEvent,
    CallStarted,
    DialogueEnded,
    DialogueStarted,
    IntentRecognized,
    OperatorFallback,
    ProcessingFailed,
    Scope,
)
from .core.events import EventInbox
from .postcall import CardRef, InboundDecision, TerminalCall

State = Literal["waiting", "dialogue", "callback_routed", "operator_routed", "ended"]
Reason = Literal["request_callback", "requested", "unknown_intent", "processing_error", "timeout"]
Receipt = Literal["accepted", "duplicate", "conflict", "wrong_scope", "sequence_conflict"]


class FixtureDelivery(CallEvent):
    """Inbound event from a synthetic stream numbered contiguously from one."""

    direction: Literal["inbound"]
    sequence: int = Field(strict=True, ge=1)
    confidence: float | None = Field(default=None, strict=True, ge=0, le=1)

    @model_validator(mode="after")
    def check_stream_contract(self) -> Self:
        """Check producer, first position and confidence against the event kind."""
        payload = self.payload
        if isinstance(payload, (CallStarted, CallEnded)):
            expected_source = "telephony"
        elif isinstance(payload, (DialogueStarted, DialogueEnded, IntentRecognized)):
            expected_source = "voice"
        elif isinstance(payload, ProcessingFailed) and payload.stage in ("telephony", "dialogue"):
            expected_source = "telephony" if payload.stage == "telephony" else "voice"
        elif isinstance(payload, OperatorFallback):
            expected_source = "voice"
        else:
            raise ValueError("unsupported inbound event kind")
        if self.source != expected_source or (self.sequence == 1) != isinstance(
            payload, CallStarted
        ):
            raise ValueError("invalid inbound producer or sequence")
        if self.confidence is not None and not isinstance(payload, IntentRecognized):
            raise ValueError("confidence requires an intent event")
        return self


@dataclass(frozen=True)
class RouteCommand:
    """One mock routing action with a stable scoped idempotency key."""

    scope: Scope
    call_id: UUID
    destination: Literal["callback_queue", "operator"]
    reason: Reason

    @property
    def key(self) -> tuple[str, str, UUID]:
        """Identify the single permitted routing action for this scoped call."""
        return self.scope.tenant_id, self.scope.portal_id, self.call_id


@dataclass
class _Call:
    state: State = "waiting"
    dialogue_id: UUID | None = None
    next_sequence: int = 1
    buffered: dict[int, FixtureDelivery] = field(default_factory=dict)
    rejected: set[UUID] = field(default_factory=set)
    pending: RouteCommand | None = None
    terminal: TerminalCall | None = None


class FixtureIngress:
    """Accept explicitly trusted local fixtures for one configured tenant and portal."""

    def __init__(
        self,
        scope: Scope,
        dispatch: Callable[[RouteCommand], None],
        *,
        on_terminal: Callable[[TerminalCall], None] | None = None,
        find_card: Callable[[Scope, UUID], CardRef | None] | None = None,
    ) -> None:
        """Bind the local source to a scope and an idempotent mock action."""
        self._scope = scope
        self._dispatch = dispatch
        self._on_terminal = on_terminal
        self._find_card = find_card
        self._inbox = EventInbox(scope)
        self._calls: dict[UUID, _Call] = {}
        self._lock = Lock()

    def accept_fixture(self, body: str | bytes) -> Receipt:
        """Validate local JSON, then apply contiguous events and deliver reserved actions."""
        event = FixtureDelivery.model_validate_json(body)
        with self._lock:
            disposition = self._inbox.accept(event)
            if disposition == "wrong_scope" or disposition == "conflict":
                return disposition
            call = self._calls.setdefault(event.call_id, _Call())
            if event.event_id in call.rejected:
                return "sequence_conflict"
            if disposition == "accepted":
                if event.sequence < call.next_sequence or event.sequence in call.buffered:
                    call.rejected.add(event.event_id)
                    return "sequence_conflict"
                call.buffered[event.sequence] = event
            self._drain(call)
            return disposition

    def state(self, call_id: UUID) -> State | None:
        """Read the latest applied state in this ingress's configured scope."""
        with self._lock:
            call = self._calls.get(call_id)
            return call.state if call is not None and call.next_sequence > 1 else None

    def _drain(self, call: _Call) -> None:
        while True:
            if call.pending is not None:
                self._dispatch(call.pending)
                call.pending = None
            if call.terminal is not None and self._on_terminal is not None:
                self._on_terminal(call.terminal)
                call.terminal = None
            event = call.buffered.get(call.next_sequence)
            if event is None:
                return
            if (
                isinstance(event.payload, CallEnded)
                and call.state != "ended"
                and self._on_terminal is not None
            ):
                route: Literal["callback_queue", "operator"] | None = None
                if call.state == "callback_routed":
                    route = "callback_queue"
                elif call.state == "operator_routed":
                    route = "operator"
                card = self._find_card(self._scope, event.call_id) if self._find_card else None
                call.terminal = TerminalCall(
                    scope=self._scope,
                    call_id=event.call_id,
                    occurred_at=event.occurred_at,
                    decision=InboundDecision(outcome=event.payload.outcome, route=route),
                    card=card,
                )
            del call.buffered[call.next_sequence]
            call.next_sequence += 1
            reason = _transition(call, event)
            if reason is not None:
                if reason == "request_callback":
                    call.state = "callback_routed"
                    call.pending = RouteCommand(
                        self._scope, event.call_id, "callback_queue", reason
                    )
                else:
                    call.state = "operator_routed"
                    call.pending = RouteCommand(self._scope, event.call_id, "operator", reason)


def _transition(call: _Call, event: FixtureDelivery) -> Reason | None:
    payload = event.payload
    if isinstance(payload, CallEnded):
        call.state = "ended"
    if call.state not in ("waiting", "dialogue"):
        return None
    if isinstance(payload, DialogueStarted) and call.state == "waiting":
        call.state = "dialogue"
        call.dialogue_id = payload.dialogue_id
    elif isinstance(payload, IntentRecognized) and payload.dialogue_id == call.dialogue_id:
        if payload.intent == "unknown" or event.confidence is None or event.confidence < 0.70:
            return "unknown_intent"
        return "request_callback" if payload.intent == "request_callback" else "requested"
    elif isinstance(payload, OperatorFallback):
        return payload.reason
    elif isinstance(payload, ProcessingFailed):
        return "timeout" if payload.code == "timeout" else "processing_error"
    elif isinstance(payload, DialogueEnded) and payload.dialogue_id == call.dialogue_id:
        if payload.outcome == "failed":
            return "processing_error"
        call.state = "waiting"
        call.dialogue_id = None
    return None
