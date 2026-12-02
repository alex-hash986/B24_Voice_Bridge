"""Offline end-to-end checks for deal fields, timeline and durable replay."""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NoReturn
from uuid import uuid5

import pytest
from pydantic import SecretStr

from b24_voice_bridge.adapters import bitrix, e2e
from b24_voice_bridge.adapters.bitrix import QA_DEAL_31_FIELDS, QA_DEAL_31_HOST, BitrixClient
from b24_voice_bridge.adapters.card_store import CardStore
from b24_voice_bridge.adapters.e2e import Direction, OfflineBitrix, deliver, run_offline
from b24_voice_bridge.adapters.outbound_mock import trigger_fixture
from b24_voice_bridge.config import Settings
from b24_voice_bridge.core.contracts import Scope
from b24_voice_bridge.outbound import CrmTrigger, Entity

SCOPE = Scope(tenant_id="e2e-tenant", portal_id="e2e-portal")


@pytest.fixture
def ledger_path() -> Iterator[Path]:
    with TemporaryDirectory() as directory:
        yield Path(directory) / "e2e.sqlite"


@pytest.mark.parametrize("direction", ["inbound", "outbound"])
def test_happy_path(
    direction: Direction, ledger_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = CardStore(SCOPE, ledger_path)
    client = OfflineBitrix(SCOPE)
    dispatch = client._dispatch
    bodies: dict[str, object] = {}

    def record(method: str, body: bytes) -> dict[str, object]:
        bodies[method] = json.loads(body)
        return dispatch(method, body)

    monkeypatch.setattr(client, "_dispatch", record)
    call_id, result, _ = deliver(SCOPE, direction, client, ledger)
    assert result.card_status == "applied"
    assert result.summary is not None and result.summary.call_id == call_id
    assert result.events and all(event.call_id == call_id for event in result.events)
    assert ledger.deal_status(call_id) == ("remote", "remote")
    outcome = "confirmed" if direction == "outbound" else "completed"
    fields = dict(
        zip(
            (code for _, code in QA_DEAL_31_FIELDS),
            (str(call_id), outcome, result.summary.text),
            strict=True,
        )
    )
    assert client.item == {"id": 31, **fields}
    assert bodies["crm.item.update"] == {
        "id": 31,
        "entityTypeId": 2,
        "useOriginalUfNames": "Y",
        "fields": fields,
    }
    marker = uuid5(call_id, "timeline/v1/e2e-tenant/e2e-portal")
    comment = f"Synthetic call. Outcome: {outcome}. [VB:{marker}]"
    assert client.comments == [comment]
    assert bodies["crm.timeline.comment.add"] == {
        "fields": {"ENTITY_ID": 31, "ENTITY_TYPE_ID": 2, "COMMENT": comment}
    }
    assert client.methods == ["crm.item.fields", "crm.item.update", "crm.timeline.comment.add"]


@pytest.mark.parametrize("direction", ["inbound", "outbound"])
def test_duplicate(direction: Direction) -> None:
    report = run_offline("duplicate", direction)
    assert report.pop("notifications") == 1
    assert report.pop("call_id")
    assert report.pop("trace") == [
        {"stage": "ingress", "status": "received"},
        {"stage": "postcall", "status": "decided"},
        {"stage": "crm", "status": "confirmed"},
        {"stage": "timeline", "status": "confirmed"},
        {"stage": "notification", "status": "applied"},
        {"stage": "final", "status": "applied"},
        {"stage": "ingress", "status": "received"},
        {"stage": "final", "status": "duplicate"},
        {"stage": "ingress", "status": "received"},
        {"stage": "postcall", "status": "decided"},
        {"stage": "crm", "status": "confirmed"},
        {"stage": "timeline", "status": "confirmed"},
        {"stage": "notification", "status": "duplicate"},
        {"stage": "final", "status": "duplicate"},
    ]
    assert report == {
        "first": "applied",
        "initial_sqlite": ("remote", "remote"),
        "ingress_replay": "duplicate",
        "reopened": "duplicate",
        "reopened_requests": 0,
        "final_sqlite": ("remote", "remote"),
        "field_mutations": 1,
        "comments": 1,
    }


@pytest.mark.parametrize("direction", ["inbound", "outbound"])
def test_failure_and_recovery(direction: Direction) -> None:
    report = run_offline("failure_and_recovery", direction)
    assert report.pop("notifications") == 1
    assert report.pop("call_id")
    trace = report.pop("trace")
    assert isinstance(trace, list)
    assert trace[2:6] == [
        {"stage": "crm", "status": "confirmed"},
        {"stage": "timeline", "status": "pending"},
        {"stage": "notification", "status": "skipped"},
        {"stage": "final", "status": "pending"},
    ]
    assert trace[-1] == {"stage": "final", "status": "applied"}
    assert report == {
        "first": "failed",
        "initial_sqlite": ("remote", "pending"),
        "reopened": "applied",
        "reopened_requests": 1,
        "final_sqlite": ("remote", "remote"),
        "field_mutations": 1,
        "comments": 1,
    }


@pytest.mark.parametrize("direction", ["inbound", "outbound"])
def test_notification_recovery(direction: Direction) -> None:
    report = run_offline("notification_recovery", direction)
    assert report["first"] == "applied"
    assert report["reopened"] == "duplicate"
    assert report["reopened_requests"] == 0
    assert report["notifications"] == 1
    trace = report["trace"]
    assert isinstance(trace, list)
    assert trace[4:6] == [
        {"stage": "notification", "status": "pending"},
        {"stage": "final", "status": "pending"},
    ]
    assert trace[-2:] == [
        {"stage": "notification", "status": "applied"},
        {"stage": "final", "status": "applied"},
    ]


def test_reconcile_lost_field_acknowledgement(ledger_path: Path) -> None:
    client = OfflineBitrix(SCOPE, "crm.item.update")
    ledger = CardStore(SCOPE, ledger_path)
    call_id, result, _ = deliver(SCOPE, "outbound", client, ledger)
    assert result.card_status == "failed"
    assert ledger.deal_status(call_id) == ("pending", "absent")
    reopened = CardStore(SCOPE, ledger_path)
    same_call, result, _ = deliver(SCOPE, "outbound", client, reopened)
    assert same_call == call_id
    assert result.card_status == "applied"
    assert reopened.deal_status(call_id) == ("remote", "remote")
    assert client.methods == [
        "crm.item.fields",
        "crm.item.update",
        "crm.item.get",
        "crm.timeline.comment.add",
    ]
    assert client.field_mutations == len(client.comments) == 1
    client.methods.clear()
    _, duplicate, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert duplicate.card_status == "duplicate"
    assert client.methods == []


def test_missing_comment_evidence_keeps_pending(ledger_path: Path) -> None:
    client = OfflineBitrix(SCOPE, "crm.timeline.comment.add")
    call_id, _, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    # Simulate a committed comment that the next read cannot see.
    comment = client.comments.pop()
    ledger = CardStore(SCOPE, ledger_path)
    _, result, _ = deliver(SCOPE, "outbound", client, ledger)
    assert result.card_status == "failed"
    assert ledger.deal_status(call_id) == ("remote", "pending")
    assert client.methods[-1] == "crm.timeline.comment.list"
    assert client.methods.count("crm.timeline.comment.add") == 1
    client.comments.append(comment)
    _, result, _ = deliver(SCOPE, "outbound", client, ledger)
    assert result.card_status == "applied"
    assert ledger.deal_status(call_id) == ("remote", "remote")


@pytest.mark.parametrize("effect", ["crm.item.update", "crm.timeline.comment.add"])
@pytest.mark.parametrize("read_unavailable", [False, True])
def test_no_ack_or_remote_effect_requires_reconciliation(
    effect: str, read_unavailable: bool, ledger_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = OfflineBitrix(SCOPE)
    dispatch = client._dispatch
    read = "crm.item.get" if effect == "crm.item.update" else "crm.timeline.comment.list"

    def without_effect(method: str, body: bytes) -> dict[str, object]:
        if method == effect:
            client.methods.append(method)
            return {}  # A response with no confirmation after the durable reservation.
        if read_unavailable and method == read:
            client.methods.append(method)
            raise bitrix.BitrixError("retry_exhausted")
        return dispatch(method, body)

    monkeypatch.setattr(client, "_dispatch", without_effect)
    call_id, first, _ = deliver(SCOPE, "inbound", client, CardStore(SCOPE, ledger_path))
    assert first.card_status == "failed"
    expected = ("pending", "absent") if effect == "crm.item.update" else ("remote", "pending")
    assert CardStore(SCOPE, ledger_path).deal_status(call_id) == expected

    client.methods.clear()
    for _ in range(2):
        ledger = CardStore(SCOPE, ledger_path)
        _, retry, _ = deliver(SCOPE, "inbound", client, ledger)
        assert retry.card_status == "failed"
        assert ledger.deal_status(call_id) == expected
    assert client.methods == [read, read]
    assert client.field_mutations == int(effect == "crm.timeline.comment.add")
    assert client.comments == []


def test_mismatched_fields_block_next_call_until_reconciled(ledger_path: Path) -> None:
    client = OfflineBitrix(SCOPE, "crm.item.update")
    old_call, first, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert first.card_status == "failed"
    actual = client.item.copy()
    client.item.pop(QA_DEAL_31_FIELDS[-1][1])
    client.methods.clear()
    ledger = CardStore(SCOPE, ledger_path)
    _, retry, _ = deliver(SCOPE, "outbound", client, ledger)
    assert retry.card_status == "failed"
    new_call, blocked, _ = deliver(SCOPE, "inbound", client, ledger)
    assert blocked.card_status == "failed"
    assert ledger.deal_status(old_call) == ("pending", "absent")
    assert ledger.deal_status(new_call) == ("absent", "absent")
    assert client.methods == ["crm.item.get"]

    client.item = actual
    _, recovered, _ = deliver(SCOPE, "outbound", client, ledger)
    assert recovered.card_status == "applied"
    assert client.field_mutations == len(client.comments) == 1
    _, later, _ = deliver(SCOPE, "inbound", client, ledger)
    assert later.card_status == "applied"
    assert ledger.deal_status(new_call) == ("remote", "remote")
    later_item = client.item.copy()
    client.methods.clear()
    _, duplicate, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert duplicate.card_status == "duplicate"
    assert client.item == later_item
    assert client.methods == []
    assert client.field_mutations == len(client.comments) == 2


@pytest.mark.parametrize("same_call", [True, False])
def test_late_older_postcall_keeps_confirmed_fields_and_marker(
    same_call: bool, ledger_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = OfflineBitrix(SCOPE)
    direction: Direction = "outbound" if same_call else "inbound"
    call_id, first, _ = deliver(SCOPE, direction, client, CardStore(SCOPE, ledger_path))
    assert first.card_status == "applied"
    actual = client.item.copy()
    client.methods.clear()
    if same_call:

        def older(scope: Scope, entity: Entity, record_id: int) -> CrmTrigger:
            trigger = trigger_fixture(scope, entity, record_id)
            return trigger.model_copy(update={"occurred_at": trigger.occurred_at - timedelta(1)})

        monkeypatch.setattr(e2e, "trigger_fixture", older)
    ledger = CardStore(SCOPE, ledger_path)
    old_call, stale, _ = deliver(SCOPE, "outbound", client, ledger)
    assert (old_call == call_id) is same_call
    assert stale.card_status == "skipped"
    assert ledger.deal_status(call_id) == ("remote", "remote")
    if not same_call:
        assert ledger.deal_status(old_call) == ("absent", "absent")
    marker = uuid5(call_id, "timeline/v1/e2e-tenant/e2e-portal")
    outcome = "confirmed" if same_call else "completed"
    assert client.comments == [f"Synthetic call. Outcome: {outcome}. [VB:{marker}]"]
    assert client.item == actual
    assert client.methods == []
    assert client.field_mutations == 1


def test_legacy_journal_replays_without_rest(ledger_path: Path) -> None:
    client = OfflineBitrix(SCOPE)
    call_id, first, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert first.card_status == "applied"
    with closing(sqlite3.connect(ledger_path)) as db, db:
        db.execute("UPDATE card_writes SET payload=json_remove(payload, '$.occurred_at')")
    client.methods.clear()
    _, retry, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert retry.card_status == "duplicate"
    assert client.methods == []
    assert client.field_mutations == len(client.comments) == 1
    assert CardStore(SCOPE, ledger_path).deal_status(call_id) == ("remote", "remote")


def test_qa_dispatch_lost_comment_response(
    ledger_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        tenant_id=SCOPE.tenant_id,
        portal_id=SCOPE.portal_id,
        webhook_base=SecretStr(f"https://{QA_DEAL_31_HOST}/rest/1/fixture/"),
    )
    portal = OfflineBitrix(SCOPE)
    delays: list[float] = []

    class Response:
        status = 200

        def __init__(self, result: object) -> None:
            self.result = result

        def getheader(self, key: str) -> None:
            return None

        def read(self, limit: int) -> bytes:
            return json.dumps({"result": self.result}).encode()

    class Connection:
        def __init__(self, host: str, timeout: int) -> None:
            assert host == QA_DEAL_31_HOST and timeout == 5

        def request(self, verb: str, path: str, *, body: bytes, headers: dict[str, str]) -> None:
            assert verb == "POST"
            self.method = path.rsplit("/", 1)[-1]
            self.result = portal._dispatch(self.method, body)

        def getresponse(self) -> Response:
            if self.method == "crm.timeline.comment.add":
                raise TimeoutError
            return Response(self.result.get("value", self.result))

        def close(self) -> None:
            pass

    monkeypatch.setattr(bitrix, "HTTPSConnection", Connection)
    monkeypatch.setattr(bitrix, "monotonic", lambda: 0.0)
    monkeypatch.setattr(bitrix, "sleep", delays.append)
    monkeypatch.setattr(bitrix, "_dispatchers", {})
    client = BitrixClient(settings, qa_deal_31=True)
    ledger = CardStore(SCOPE, ledger_path)
    call_id, first, _ = deliver(SCOPE, "outbound", client, ledger)
    assert first.card_status == "failed"
    assert ledger.deal_status(call_id) == ("remote", "pending")
    _, recovered, _ = deliver(SCOPE, "outbound", client, CardStore(SCOPE, ledger_path))
    assert recovered.card_status == "applied"
    assert ledger.deal_status(call_id) == ("remote", "remote")
    assert portal.methods == [
        "crm.item.fields",
        "crm.item.update",
        "crm.timeline.comment.add",
        "crm.timeline.comment.list",
    ]
    assert delays == [0.5, 0.5, 1.0]

    def reject_network(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("unexpected REST request")

    monkeypatch.setattr(bitrix, "HTTPSConnection", reject_network)
    ordinary_client = BitrixClient(settings)
    with pytest.raises(bitrix.BitrixError, match="method_denied"):
        ordinary_client._dispatch("crm.timeline.comment.add", b"{}")
    with pytest.raises(bitrix.BitrixError, match="wrong_qa_card"):
        client.item_fields(SCOPE, 1)
