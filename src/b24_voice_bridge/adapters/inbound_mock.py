"""Synthetic inbound deliveries and an idempotent routing action."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from threading import Lock
from uuid import NAMESPACE_URL, UUID, uuid5

from ..core.contracts import (
    CallEnded,
    CallStarted,
    DialogueStarted,
    IntentRecognized,
    OperatorFallback,
    Payload,
    ProcessingFailed,
    Scope,
)
from ..inbound import FixtureDelivery, FixtureIngress, RouteCommand


class MockRouting:
    """Record each scoped routing effect once in memory."""

    def __init__(self) -> None:
        """Create an empty thread-safe action ledger."""
        self._actions: dict[tuple[str, str, UUID], RouteCommand] = {}
        self._lock = Lock()

    def dispatch(self, command: RouteCommand) -> None:
        """Apply a routing command or acknowledge an identical retry."""
        with self._lock:
            if self._actions.setdefault(command.key, command) != command:
                raise ValueError("conflicting routing command")

    def actions(self) -> tuple[RouteCommand, ...]:
        """Return a snapshot in deterministic key order."""
        with self._lock:
            return tuple(self._actions[key] for key in sorted(self._actions))


def inbound_fixture(scope: Scope, scenario: str) -> tuple[FixtureDelivery, ...]:
    """Build one stable, contiguous synthetic call stream."""
    namespace = uuid5(NAMESPACE_URL, f"urn:b24-voice-bridge:inbound:{scenario}")
    dialogue_id = uuid5(namespace, "dialogue")
    outcomes: dict[str, Payload] = {
        "callback": IntentRecognized(dialogue_id=dialogue_id, intent="request_callback"),
        "operator": IntentRecognized(dialogue_id=dialogue_id, intent="speak_to_operator"),
        "unknown": IntentRecognized(dialogue_id=dialogue_id, intent="unknown"),
        "low_confidence": IntentRecognized(dialogue_id=dialogue_id, intent="request_callback"),
        "timeout": ProcessingFailed(stage="dialogue", code="timeout"),
        "error": ProcessingFailed(stage="dialogue", code="unavailable"),
        "fallback": OperatorFallback(reason="processing_error"),
    }
    payloads: tuple[Payload, ...] = (
        CallStarted(),
        DialogueStarted(dialogue_id=dialogue_id),
        outcomes[scenario],
        CallEnded(outcome="completed"),
    )
    return tuple(
        FixtureDelivery(
            scope=scope,
            event_id=uuid5(namespace, str(sequence)),
            call_id=uuid5(namespace, "call"),
            occurred_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=sequence),
            direction="inbound",
            source="telephony" if isinstance(payload, (CallStarted, CallEnded)) else "voice",
            payload=payload,
            sequence=sequence,
            confidence=(0.4 if scenario == "low_confidence" else 0.9)
            if isinstance(payload, IntentRecognized)
            else None,
        )
        for sequence, payload in enumerate(payloads, start=1)
    )


def run_inbound_mock(scope: Scope) -> dict[str, dict[str, int]]:
    """Exercise out-of-order and duplicate delivery through the fixture ingress."""
    routing = MockRouting()
    ingress = FixtureIngress(scope, routing.dispatch)
    receipts: Counter[str] = Counter()
    for scenario in (
        "callback",
        "error",
        "fallback",
        "low_confidence",
        "operator",
        "timeout",
        "unknown",
    ):
        started, dialogue, outcome, ended = inbound_fixture(scope, scenario)
        for event in (outcome, ended, outcome, started, dialogue, outcome):
            receipts[ingress.accept_fixture(event.model_dump_json())] += 1
    return {
        "receipts": dict(receipts),
        "routes": dict(Counter(action.destination for action in routing.actions())),
        "reasons": dict(Counter(action.reason for action in routing.actions())),
    }
