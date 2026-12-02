"""Synthetic post-call artifacts and the restricted CRM card projection."""

from collections.abc import Callable
from typing import Annotated, Literal, Self, get_args
from uuid import UUID, uuid5

from pydantic import ConfigDict, Field, StringConstraints, model_validator

from .core.contracts import (
    DTO,
    CallEvent,
    ProcessingFailed,
    Scope,
    SummaryReady,
    TranscriptReady,
    UtcTime,
)

InboundOutcome = Literal["completed", "no_answer", "failed", "transferred"]
OutboundOutcome = Literal[
    "confirmed", "declined", "rescheduled", "no_answer", "timeout", "gateway_error"
]
CardEntity = Literal["lead", "deal"]
RecordId = Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
_SUMMARY_UNAVAILABLE = "Synthetic summary unavailable."
ShortText = Annotated[str, StringConstraints(strict=True, min_length=1, max_length=255)]


class CardRef(DTO):
    """A CRM record reference obtained from trusted scoped routing."""

    scope: Scope
    entity: CardEntity
    record_id: RecordId


class InboundDecision(DTO):
    """First terminal inbound outcome with the previous routing decision."""

    direction: Literal["inbound"] = "inbound"
    outcome: InboundOutcome
    route: Literal["callback_queue", "operator"] | None = None


class OutboundDecision(DTO):
    """First terminal outbound outcome, including gateway rejection."""

    direction: Literal["outbound"] = "outbound"
    outcome: OutboundOutcome


class TerminalCall(DTO):
    """Stable post-call handoff retained verbatim across retry."""

    model_config = ConfigDict(strict=True)
    schema_version: Literal["1"] = "1"
    scope: Scope
    call_id: UUID
    occurred_at: UtcTime
    decision: Annotated[InboundDecision | OutboundDecision, Field(discriminator="direction")]
    card: CardRef | None = None


class Transcript(DTO):
    """Synthetic transcript content generated from a fixed template."""

    scope: Scope
    call_id: UUID
    artifact_id: UUID
    text: ShortText


class Summary(DTO):
    """Synthetic summary with an explicit link to its transcript."""

    scope: Scope
    call_id: UUID
    artifact_id: UUID
    transcript_id: UUID
    text: ShortText


def _summary_text(direction: str, outcome: str, route: str | None = None) -> str:
    suffix = f" Route: {route}." if route else ""
    return f"Synthetic {direction} call. Outcome: {outcome}.{suffix}"


class CardFields(DTO):
    """Exact allowlist of single-value synthetic string fields."""

    UF_CRM_VB_CALL_ID: UUID
    UF_CRM_VB_OUTCOME: InboundOutcome | OutboundOutcome
    UF_CRM_VB_SUMMARY: ShortText

    @model_validator(mode="after")
    def check_summary(self) -> Self:
        """Accept only the fixed projections corresponding to this outcome."""
        outcome = self.UF_CRM_VB_OUTCOME
        allowed = {_SUMMARY_UNAVAILABLE}
        if outcome in get_args(InboundOutcome):
            allowed.update(
                _summary_text("inbound", outcome, route)
                for route in (None, "callback_queue", "operator")
            )
        if outcome in get_args(OutboundOutcome):
            allowed.add(_summary_text("outbound", outcome))
        if self.UF_CRM_VB_SUMMARY not in allowed:
            raise ValueError("invalid synthetic summary")
        return self


class CardUpdate(DTO):
    """One scoped write per call, independent of delivery and destination."""

    card: CardRef
    fields: CardFields
    occurred_at: UtcTime | None = None

    @property
    def key(self) -> tuple[str, str, UUID]:
        """Use the scope and call ID as the write idempotency key."""
        return self.card.scope.tenant_id, self.card.scope.portal_id, self.fields.UF_CRM_VB_CALL_ID


class PostCallResult(DTO):
    """Artifacts, lifecycle events and the status of the card effect."""

    transcript: Transcript | None = None
    summary: Summary | None = None
    events: tuple[CallEvent, ...] = ()
    card_status: Literal["applied", "duplicate", "skipped", "failed"] = "skipped"


class CardWriteError(RuntimeError):
    """A stable write disposition with no response contents."""


WriteStatus = Literal["applied", "duplicate", "skipped"]
CardWriter = Callable[[CardUpdate], WriteStatus]
ArtifactFault = Literal["missing_transcript", "invalid_transcript", "invalid_summary"]


def process_call(
    scope: Scope,
    terminal: TerminalCall,
    write: CardWriter,
    *,
    fault: ArtifactFault | None = None,
) -> PostCallResult:
    """Generate deterministic artifacts and project a safe result into a scoped card."""
    if terminal.scope != scope or (terminal.card is not None and terminal.card.scope != scope):
        raise ValueError("wrong_scope")

    # Validate even when a caller constructs a DTO with an unchecked model_copy.
    terminal = TerminalCall.model_validate_json(terminal.model_dump_json())
    decision = terminal.decision
    namespace = uuid5(terminal.call_id, f"postcall/v1/{scope.tenant_id}/{scope.portal_id}")
    events: list[CallEvent] = []

    def emit(payload: TranscriptReady | SummaryReady | ProcessingFailed) -> None:
        name: str = payload.kind
        if isinstance(payload, ProcessingFailed):
            name = f"{name}/{payload.stage}/{payload.code}"
        events.append(
            CallEvent(
                scope=scope,
                call_id=terminal.call_id,
                occurred_at=terminal.occurred_at,
                direction=decision.direction,
                event_id=uuid5(namespace, name),
                source="crm"
                if isinstance(payload, ProcessingFailed) and payload.stage == "crm"
                else "voice",
                payload=payload,
            )
        )

    transcript = None
    summary = None
    if fault in ("missing_transcript", "invalid_transcript") or decision.outcome in (
        "no_answer",
        "timeout",
        "gateway_error",
        "failed",
    ):
        emit(
            ProcessingFailed(
                stage="transcription",
                code="invalid_response" if fault == "invalid_transcript" else "unavailable",
            )
        )
    else:
        transcript = Transcript(
            scope=scope,
            call_id=terminal.call_id,
            artifact_id=uuid5(namespace, "transcript"),
            text="Synthetic dialogue fixture.",
        )
        emit(TranscriptReady(artifact_id=transcript.artifact_id))
        if fault == "invalid_summary":
            emit(ProcessingFailed(stage="summary", code="invalid_response"))
        else:
            route = decision.route if isinstance(decision, InboundDecision) else None
            summary = Summary(
                scope=scope,
                call_id=terminal.call_id,
                artifact_id=uuid5(namespace, "summary"),
                transcript_id=transcript.artifact_id,
                text=_summary_text(decision.direction, decision.outcome, route),
            )
            emit(
                SummaryReady(artifact_id=summary.artifact_id, transcript_id=transcript.artifact_id)
            )

    status: Literal["applied", "duplicate", "skipped", "failed"] = "skipped"
    if terminal.card is None:
        emit(ProcessingFailed(stage="crm", code="unavailable"))
    else:
        try:
            status = write(
                CardUpdate(
                    card=terminal.card,
                    occurred_at=terminal.occurred_at,
                    fields=CardFields(
                        UF_CRM_VB_CALL_ID=terminal.call_id,
                        UF_CRM_VB_OUTCOME=decision.outcome,
                        UF_CRM_VB_SUMMARY=summary.text if summary else _SUMMARY_UNAVAILABLE,
                    ),
                )
            )
        except CardWriteError:
            status = "failed"
            emit(ProcessingFailed(stage="crm", code="rejected"))
        except OSError:
            status = "failed"
            emit(ProcessingFailed(stage="crm", code="unavailable"))

    return PostCallResult(
        transcript=transcript, summary=summary, events=tuple(events), card_status=status
    )
