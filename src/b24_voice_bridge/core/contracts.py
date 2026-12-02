"""Versioned, scoped call events and their typed payloads."""

from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
)


class DTO(BaseModel):
    """Base for immutable contracts with closed fields and safe validation messages."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


def to_utc(value: datetime) -> datetime:
    """Normalize an aware datetime to UTC."""
    return value.astimezone(UTC)


UtcTime = Annotated[AwareDatetime, Field(strict=True), AfterValidator(to_utc)]
ScopeId = Annotated[str, StringConstraints(strict=True, pattern=r"^[a-z0-9][a-z0-9_-]{0,63}$")]
Direction = Literal["inbound", "outbound"]


class Scope(DTO):
    """Tenant and portal assigned by trusted application configuration."""

    tenant_id: ScopeId
    portal_id: ScopeId


class CallStarted(DTO):
    """Call arrival or initiation."""

    kind: Literal["call.started"] = "call.started"


class CallEnded(DTO):
    """Final telephony outcome."""

    kind: Literal["call.ended"] = "call.ended"
    outcome: Literal["completed", "no_answer", "failed", "transferred"]


class DialogueStarted(DTO):
    """Start of a particular voice dialogue."""

    kind: Literal["dialogue.started"] = "dialogue.started"
    dialogue_id: UUID


class DialogueEnded(DTO):
    """Voice dialogue result."""

    kind: Literal["dialogue.ended"] = "dialogue.ended"
    dialogue_id: UUID
    outcome: Literal["completed", "interrupted", "transferred", "failed"]


class IntentRecognized(DTO):
    """Closed intent vocabulary for the initial scenarios."""

    kind: Literal["intent.recognized"] = "intent.recognized"
    dialogue_id: UUID
    intent: Literal["request_callback", "speak_to_operator", "unknown"]


class TranscriptReady(DTO):
    """Opaque reference to a transcript in a scoped protected store."""

    kind: Literal["transcript.ready"] = "transcript.ready"
    artifact_id: UUID


class SummaryReady(DTO):
    """Opaque reference to a summary in a scoped protected store."""

    kind: Literal["summary.ready"] = "summary.ready"
    artifact_id: UUID
    transcript_id: UUID


class ProcessingFailed(DTO):
    """Stable failure codes without external error text."""

    kind: Literal["processing.failed"] = "processing.failed"
    stage: Literal["telephony", "dialogue", "transcription", "summary", "crm"]
    code: Literal["timeout", "unavailable", "invalid_response", "rejected"]


class OperatorFallback(DTO):
    """Request for operator handoff."""

    kind: Literal["operator.fallback"] = "operator.fallback"
    reason: Literal["requested", "unknown_intent", "processing_error"]


Payload = Annotated[
    CallStarted
    | CallEnded
    | DialogueStarted
    | DialogueEnded
    | IntentRecognized
    | TranscriptReady
    | SummaryReady
    | ProcessingFailed
    | OperatorFallback,
    Field(discriminator="kind"),
]


class CallEvent(DTO):
    """Immutable emitted event with a UUID retained on every redelivery."""

    schema_version: Literal["1"] = "1"
    scope: Scope
    event_id: UUID
    call_id: UUID
    occurred_at: UtcTime
    direction: Direction
    source: Literal["telephony", "voice", "crm"]
    payload: Payload
