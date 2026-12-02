"""Closed contracts for external notifications and scoped call traces."""

from hashlib import sha256
from typing import Annotated, Literal, Protocol, Self
from uuid import UUID, uuid5

from pydantic import Field

from .core.contracts import DTO
from .postcall import InboundDecision, OutboundDecision, TerminalCall


class CallNotification(DTO):
    """Versioned external event carrying only a managed call ID and decision."""

    schema_version: Literal["1"] = "1"
    kind: Literal["call.completed"] = "call.completed"
    call_id: UUID
    idempotency_key: UUID
    decision: Annotated[InboundDecision | OutboundDecision, Field(discriminator="direction")]

    @classmethod
    def from_terminal(cls, terminal: TerminalCall) -> Self:
        """Project the terminal decision onto the external contract."""
        terminal = TerminalCall.model_validate_json(terminal.model_dump_json(warnings=False))
        scope = terminal.scope
        return cls(
            call_id=terminal.call_id,
            idempotency_key=uuid5(
                terminal.call_id, f"notification/v1/{scope.tenant_id}/{scope.portal_id}"
            ),
            decision=terminal.decision,
        )


def notification_digest(event: CallNotification) -> str:
    """Hash the exact UTF-8 JSON sent to the recipient."""
    return sha256(event.model_dump_json().encode()).hexdigest()


class NotificationReceipt(DTO):
    """Positive delivery evidence from the configured recipient."""

    status: Literal["delivered"]
    idempotency_key: UUID
    digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]

    def matches(self, event: CallNotification) -> bool:
        return self.idempotency_key == event.idempotency_key and (
            self.digest == notification_digest(event)
        )


class NotificationTransport(Protocol):
    """One destination with explicit delivery and positive reconciliation."""

    def send(self, event: CallNotification) -> bool:
        """Send using event.idempotency_key and report confirmed delivery."""
        ...

    def confirmed(self, event: CallNotification) -> bool:
        """Check whether this exact event was delivered without sending again."""
        ...


Stage = Literal["ingress", "postcall", "crm", "timeline", "notification", "final"]
Disposition = Literal[
    "received",
    "decided",
    "absent",
    "confirmed",
    "pending",
    "applied",
    "duplicate",
    "skipped",
    "conflict",
]
NotificationStatus = Literal["applied", "duplicate", "pending", "conflict"]


class CallStep(DTO):
    """A fixed-vocabulary trace entry with no source payload."""

    stage: Stage
    status: Disposition
