"""Deterministic telephony and voice pipeline with synthetic artifact references."""

from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

from ..core.contracts import (
    CallEnded,
    CallEvent,
    CallStarted,
    DialogueEnded,
    DialogueStarted,
    Direction,
    IntentRecognized,
    OperatorFallback,
    Payload,
    ProcessingFailed,
    Scope,
    SummaryReady,
    TranscriptReady,
)


def _id(scenario: str, name: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"urn:b24-voice-bridge:mock:{scenario}:{name}")


def mock_events(scope: Scope) -> tuple[CallEvent, ...]:
    """Simulate inbound success and outbound fallback with stable delivery IDs."""
    dialogue = _id("inbound", "dialogue")
    transcript = _id("inbound", "transcript")
    inbound: tuple[Payload, ...] = (
        CallStarted(),
        DialogueStarted(dialogue_id=dialogue),
        IntentRecognized(dialogue_id=dialogue, intent="request_callback"),
        DialogueEnded(dialogue_id=dialogue, outcome="completed"),
        CallEnded(outcome="completed"),
        TranscriptReady(artifact_id=transcript),
        SummaryReady(artifact_id=_id("inbound", "summary"), transcript_id=transcript),
    )
    dialogue = _id("outbound", "dialogue")
    outbound: tuple[Payload, ...] = (
        CallStarted(),
        DialogueStarted(dialogue_id=dialogue),
        ProcessingFailed(stage="dialogue", code="timeout"),
        OperatorFallback(reason="processing_error"),
        DialogueEnded(dialogue_id=dialogue, outcome="transferred"),
        CallEnded(outcome="transferred"),
    )
    scenarios: tuple[tuple[Direction, tuple[Payload, ...]], ...] = (
        ("inbound", inbound),
        ("outbound", outbound),
    )
    origin = datetime(2026, 1, 1, tzinfo=UTC)
    return tuple(
        CallEvent(
            scope=scope,
            event_id=_id(direction, payload.kind),
            call_id=_id(direction, "call"),
            occurred_at=origin + timedelta(seconds=index),
            direction=direction,
            source="telephony" if isinstance(payload, (CallStarted, CallEnded)) else "voice",
            payload=payload,
        )
        for direction, payloads in scenarios
        for index, payload in enumerate(payloads)
    )
