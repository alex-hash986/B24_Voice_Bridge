"""Offline tests of the notification boundary and SQLite reservations."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import Literal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from b24_voice_bridge.adapters.e2e import OfflineNotifications
from b24_voice_bridge.adapters.integration_store import IntegrationStore
from b24_voice_bridge.adapters.notification_webhook import WebhookNotifications
from b24_voice_bridge.core.contracts import Scope
from b24_voice_bridge.integrations import CallNotification, NotificationReceipt, notification_digest
from b24_voice_bridge.postcall import CardRef, InboundDecision, TerminalCall

SCOPE = Scope(tenant_id="fixture-tenant", portal_id="fixture-portal")
OTHER = Scope(tenant_id="other-tenant", portal_id="fixture-portal")


@pytest.fixture
def ledger_path() -> Iterator[Path]:
    with TemporaryDirectory() as directory:
        yield Path(directory) / "integration.sqlite"


def terminal() -> TerminalCall:
    """Build a synthetic terminal decision with trusted routing."""
    return TerminalCall(
        scope=SCOPE,
        call_id=uuid4(),
        occurred_at=datetime(2026, 12, 1, tzinfo=UTC),
        decision=InboundDecision(outcome="completed", route="operator"),
        card=CardRef(scope=SCOPE, entity="deal", record_id=31),
    )


def test_closed_projection_and_scoped_replay(ledger_path: Path) -> None:
    path = ledger_path
    transport = OfflineNotifications()
    store = IntegrationStore(SCOPE, path, transport)
    call = terminal()
    assert store.publish(call) == "applied"
    event = next(iter(transport.events.values()))
    assert event.model_dump(mode="json") == {
        "schema_version": "1",
        "kind": "call.completed",
        "call_id": str(call.call_id),
        "idempotency_key": str(event.idempotency_key),
        "decision": {"direction": "inbound", "outcome": "completed", "route": "operator"},
    }
    with pytest.raises(ValidationError):
        CallNotification.model_validate({**event.model_dump(), "extra": "fixture"})
    reopened = IntegrationStore(SCOPE, path, transport)
    assert reopened.publish(call) == "duplicate"
    changed = call.model_copy(update={"decision": InboundDecision(outcome="failed")})
    assert reopened.publish(changed) == "conflict"
    invalid = call.model_copy(
        update={"decision": call.decision.model_copy(update={"outcome": "fixture"})}
    )
    with pytest.raises(ValidationError):
        reopened.publish(invalid)
    other = IntegrationStore(OTHER, path, transport)
    with pytest.raises(ValueError, match="wrong_scope"):
        other.publish(call)
    store.record(call.call_id, "ingress", "received")
    assert len(reopened.summary(call.call_id)) == 1
    assert other.summary(call.call_id) == ()
    assert transport.sends == 1
    assert other.publish(call.model_copy(update={"scope": OTHER, "card": None})) == "applied"
    assert transport.sends == 2


def test_concurrent_replay_reserves_once(ledger_path: Path) -> None:
    entered = Event()
    release = Event()

    class BlockingTransport(OfflineNotifications):
        def send(self, event: CallNotification) -> bool:
            entered.set()
            assert release.wait(5)
            return super().send(event)

    transport = BlockingTransport()
    path = ledger_path
    first = IntegrationStore(SCOPE, path, transport)
    second = IntegrationStore(SCOPE, path, transport)
    call = terminal()
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(first.publish, call)
        try:
            assert entered.wait(5)
            assert second.publish(call) == "pending"
        finally:
            release.set()
        assert result.result(timeout=5) == "applied"
    assert second.publish(call) == "duplicate"
    assert transport.sends == 1


def test_transport_error_leaves_pending_without_resend(ledger_path: Path) -> None:
    class UnavailableTransport(OfflineNotifications):
        def send(self, event: CallNotification) -> bool:
            self.sends += 1
            raise OSError("fixture")

        def confirmed(self, event: CallNotification) -> bool:
            raise OSError("fixture")

    path = ledger_path
    call = terminal()
    transport = UnavailableTransport()
    assert IntegrationStore(SCOPE, path, transport).publish(call) == "pending"
    assert IntegrationStore(SCOPE, path, transport).publish(call) == "pending"
    assert transport.sends == 1


@pytest.mark.parametrize("fault", ["missing", "accepted", "invalid", "wrong_key", "wrong_digest"])
def test_webhook_pending_and_manual_receipt(ledger_path: Path, fault: str) -> None:
    call = terminal()
    event = CallNotification.from_terminal(call)
    key = str(event.idempotency_key)
    receipt = NotificationReceipt(
        status="delivered", idempotency_key=event.idempotency_key, digest=notification_digest(event)
    )
    wrong_key = receipt.model_copy(update={"idempotency_key": uuid4()})
    wrong_digest = receipt.model_copy(update={"digest": "0" * 64})
    requests: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def exchange(
        method: Literal["POST", "GET"], path: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, bytes]:
        requests.append((method, path, headers, body))
        if method == "POST":
            raise TimeoutError("fixture")
        responses = {
            "missing": (404, b""),
            "accepted": (202, receipt.model_dump_json().encode()),
            "invalid": (200, b"{}"),
            "wrong_key": (200, wrong_key.model_dump_json().encode()),
            "wrong_digest": (200, wrong_digest.model_dump_json().encode()),
        }
        return responses[fault]

    transport = WebhookNotifications(exchange)
    store = IntegrationStore(SCOPE, ledger_path, transport)
    assert store.reconcile(call, receipt) == "conflict"
    assert store.publish(call) == "pending"
    reopened = IntegrationStore(SCOPE, ledger_path, transport)
    assert reopened.publish(call) == "pending"
    assert reopened.reconcile(call, wrong_key) == "conflict"
    assert reopened.reconcile(call, wrong_digest) == "conflict"
    assert IntegrationStore(OTHER, ledger_path, transport).reconcile(call, receipt) == "conflict"
    assert reopened.reconcile(call, receipt) == "applied"
    assert reopened.reconcile(call, receipt) == "duplicate"
    assert reopened.publish(call) == "duplicate"
    headers = {"Idempotency-Key": key, "Accept": "application/json"}
    assert requests == [
        (
            "POST",
            "/notifications",
            {**headers, "Content-Type": "application/json"},
            event.model_dump_json().encode(),
        ),
        ("GET", f"/notifications/{key}", headers, None),
    ]
