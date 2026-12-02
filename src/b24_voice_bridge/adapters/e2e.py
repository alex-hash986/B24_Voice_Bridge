"""Drive synthetic call deliveries through the restricted Bitrix24 writer."""

import json
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from uuid import UUID, uuid5

from ..config import Settings
from ..core.contracts import Scope
from ..inbound import FixtureIngress
from ..integrations import (
    CallNotification,
    Disposition,
    NotificationReceipt,
    Stage,
    notification_digest,
)
from ..outbound import CallResult, OutboundIngress
from ..postcall import CardRef, PostCallResult, TerminalCall, process_call
from .bitrix import QA_DEAL_31_FIELDS, BitrixClient, BitrixError
from .card_store import CardStore
from .inbound_mock import MockRouting, inbound_fixture
from .integration_store import IntegrationStore
from .notification_webhook import WebhookNotifications
from .outbound_mock import MockOutbound, trigger_fixture

Mode = Literal["happy_path", "duplicate", "failure_and_recovery", "notification_recovery"]
Direction = Literal["inbound", "outbound"]
Fault = Literal["crm.item.update", "crm.timeline.comment.add"]


class _PostcallPending(OSError):
    """Keep the ingress handoff available while an effect is pending."""


class OfflineNotifications:
    """A local destination with exact-event confirmation and optional lost acknowledgement."""

    def __init__(self, *, lose_ack: bool = False) -> None:
        self.events: dict[UUID, CallNotification] = {}
        self.sends = 0
        self.lose_ack = lose_ack

    def send(self, event: CallNotification) -> bool:
        """Record the event and optionally simulate a lost acknowledgement."""
        self.sends += 1
        self.events[event.idempotency_key] = event
        return not self.lose_ack

    def confirmed(self, event: CallNotification) -> bool:
        """Check exact delivery in the simulated destination."""
        return self.events.get(event.idempotency_key) == event

    def exchange(
        self,
        method: Literal["POST", "GET"],
        path: str,
        headers: dict[str, str],
        body: bytes | None,
    ) -> tuple[int, bytes]:
        """Serve the webhook contract entirely in memory."""
        key = UUID(headers["Idempotency-Key"])
        if method == "POST" and path == "/notifications" and body is not None:
            event = CallNotification.model_validate_json(body)
            if event.idempotency_key != key:
                return 400, b""
            if not self.send(event):
                raise OSError("fixture_ack_lost")
        elif method == "GET" and path == f"/notifications/{key}" and body is None:
            event_or_none = self.events.get(key)
            if event_or_none is None:
                return 404, b""
            event = event_or_none
        else:
            return 400, b""
        receipt = NotificationReceipt(
            status="delivered", idempotency_key=key, digest=notification_digest(event)
        )
        return 200, receipt.model_dump_json().encode()


class OfflineBitrix(BitrixClient):
    """Simulate REST effects and optionally lose one acknowledgement after applying it."""

    def __init__(self, scope: Scope, fault: Fault | None = None) -> None:
        self._scope = scope
        self._qa_deal_31 = True
        self.fault = fault
        self.item: dict[str, object] = {"id": 31}
        self.comments: list[str] = []
        self.field_mutations = 0
        self.methods: list[str] = []

    def _dispatch(self, method: str, body: bytes) -> dict[str, object]:
        self.methods.append(method)
        data = json.loads(body)
        if method == "crm.item.fields":
            return {
                "fields": {
                    code: {
                        "type": "string",
                        "isRequired": False,
                        "isReadOnly": False,
                        "isImmutable": False,
                        "isMultiple": False,
                    }
                    for _, code in QA_DEAL_31_FIELDS
                }
            }
        if method == "crm.item.get":
            return {"item": self.item.copy()}
        if method == "crm.timeline.comment.list":
            return {"value": [{"COMMENT": comment} for comment in self.comments[-50:]]}
        if method == "crm.item.update":
            self.item.update(data["fields"])
            self.field_mutations += 1
            result: dict[str, object] = {"item": self.item.copy()}
        elif method == "crm.timeline.comment.add":
            self.comments.append(data["fields"]["COMMENT"])
            result = {"value": len(self.comments)}
        else:
            raise BitrixError("method_denied")
        if method == self.fault:
            self.fault = None
            raise BitrixError("retry_exhausted")
        return result


def _delivery(
    scope: Scope, direction: Direction, finish: Callable[[TerminalCall], None]
) -> tuple[UUID, Callable[[], str]]:
    if direction == "inbound":
        events = inbound_fixture(scope, "callback")
        call_id = events[0].call_id

        def find_card(trusted_scope: Scope, key: UUID) -> CardRef | None:
            if key == call_id:
                return CardRef(scope=trusted_scope, entity="deal", record_id=31)
            return None

        inbound = FixtureIngress(
            scope, MockRouting().dispatch, on_terminal=finish, find_card=find_card
        )
        for event in events[:-1]:
            inbound.accept_fixture(event.model_dump_json())
        body = events[-1].model_dump_json()
        return call_id, lambda: inbound.accept_fixture(body)

    gateway = MockOutbound()
    outbound = OutboundIngress(scope, gateway.place, gateway.resolve, on_terminal=finish)
    trigger = trigger_fixture(scope, "deal", 31)
    outbound.accept_trigger(trigger.model_dump_json())
    outbound_call_id = gateway.queued()[0].call_id
    body = CallResult(
        scope=scope,
        call_id=outbound_call_id,
        event_id=uuid5(outbound_call_id, "result"),
        occurred_at=trigger.occurred_at,
        outcome="confirmed",
    ).model_dump_json()
    return outbound_call_id, lambda: outbound.accept_result(body)


def deliver(
    scope: Scope,
    direction: Direction,
    client: BitrixClient,
    ledger: CardStore,
    *,
    integrations: IntegrationStore | None = None,
) -> tuple[UUID, PostCallResult, Callable[[], str]]:
    """Deliver one fixture and provide replay of the same event on the same ingress."""
    results: list[PostCallResult] = []

    def record(call_id: UUID, stage: Stage, status: Disposition) -> None:
        if integrations is not None:
            integrations.record(call_id, stage, status)

    def finish(terminal: TerminalCall) -> None:
        call_id = terminal.call_id
        record(call_id, "postcall", "decided")
        result = process_call(
            scope, terminal, lambda update: client.write_deal_timeline(update, ledger)
        )
        results.append(result)
        if integrations is not None:
            crm, timeline = ledger.deal_status(call_id)
            effects: tuple[tuple[Stage, str], ...] = (("crm", crm), ("timeline", timeline))
            for stage, status in effects:
                if status in ("local", "remote"):
                    record(call_id, stage, "confirmed")
                else:
                    record(call_id, stage, "pending" if status == "pending" else "absent")
        final: Disposition
        card_status = result.card_status
        if card_status == "failed" or card_status == "skipped":
            record(call_id, "notification", "skipped")
            final = "pending" if card_status == "failed" else "skipped"
        elif integrations is not None:
            notification = integrations.publish(terminal)
            record(call_id, "notification", notification)
            final = card_status if notification == "duplicate" else notification
        else:
            final = card_status
        record(call_id, "final", final)
        if final == "pending":
            raise _PostcallPending("postcall_pending")

    call_id, receive = _delivery(scope, direction, finish)

    def replay() -> str:
        record(call_id, "ingress", "received")
        previous = len(results)
        try:
            receipt = receive()
        except _PostcallPending:
            # Inbound propagates the retry signal while outbound returns a receipt.
            if integrations is None:
                raise
            return "retry"
        if receipt == "duplicate" and len(results) == previous:
            record(call_id, "final", "duplicate")
        return receipt

    try:
        replay()
    except _PostcallPending:
        pass
    return call_id, results[0], replay


def run_offline(mode: Mode, direction: Direction) -> dict[str, object]:
    """Exercise a fresh SQLite ledger and report only dispositions and counts."""
    scope = Scope(tenant_id="demo-tenant", portal_id="demo-portal")
    fault: Fault | None = "crm.timeline.comment.add" if mode == "failure_and_recovery" else None
    client = OfflineBitrix(scope, fault)
    notifications = OfflineNotifications(lose_ack=mode == "notification_recovery")
    transport = WebhookNotifications(notifications.exchange)
    with TemporaryDirectory() as temp:
        path = Path(temp) / "e2e.sqlite3"
        ledger = CardStore(scope, path)
        integrations = IntegrationStore(scope, path, transport)
        call_id, first, replay = deliver(
            scope, direction, client, ledger, integrations=integrations
        )
        report: dict[str, object] = {
            "first": first.card_status,
            "initial_sqlite": ledger.deal_status(call_id),
        }
        if mode != "happy_path":
            if mode == "duplicate":
                report["ingress_replay"] = replay()
            requests = len(client.methods)
            ledger = CardStore(scope, path)
            integrations = IntegrationStore(scope, path, transport)
            _, second, _ = deliver(scope, direction, client, ledger, integrations=integrations)
            report["reopened"] = second.card_status
            report["reopened_requests"] = len(client.methods) - requests
        report.update(
            final_sqlite=ledger.deal_status(call_id),
            field_mutations=client.field_mutations,
            comments=len(client.comments),
            call_id=str(call_id),
            notifications=notifications.sends,
            trace=[step.model_dump(mode="json") for step in integrations.summary(call_id)],
        )
        return report


def run_live(settings: Settings, path: Path) -> dict[str, object]:
    """Replay the outbound fixture against the approved deal with a persistent ledger."""
    client = BitrixClient(settings, qa_deal_31=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    ledger = CardStore(settings.scope, path)
    call_id, result, _ = deliver(settings.scope, "outbound", client, ledger)
    return {"status": result.card_status, "sqlite": ledger.deal_status(call_id)}
