"""Post-call handoffs, safe projections and replay under contention or lost ACKs."""

import json
import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from pydantic import SecretStr, ValidationError

from b24_voice_bridge.adapters.bitrix import BitrixClient, FieldMetadata
from b24_voice_bridge.adapters.card_store import CardStore
from b24_voice_bridge.adapters.inbound_mock import MockRouting, inbound_fixture
from b24_voice_bridge.adapters.outbound_mock import MockOutbound, trigger_fixture
from b24_voice_bridge.adapters.postcall_mock import run_postcall_mock
from b24_voice_bridge.config import Settings
from b24_voice_bridge.core.contracts import ProcessingFailed, Scope
from b24_voice_bridge.inbound import FixtureIngress
from b24_voice_bridge.outbound import OutboundIngress
from b24_voice_bridge.postcall import (
    ArtifactFault,
    CardFields,
    CardRef,
    InboundDecision,
    TerminalCall,
    process_call,
)

SCOPE = Scope(tenant_id="tenant", portal_id="portal")


@pytest.fixture
def card_dir() -> Iterator[Path]:
    """Provide a fresh directory for one SQLite ledger."""
    with TemporaryDirectory() as temp:
        yield Path(temp)


def terminal() -> TerminalCall:
    """Build a terminal inbound decision with a trusted card reference."""
    return TerminalCall(
        scope=SCOPE,
        call_id=uuid4(),
        occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
        decision=InboundDecision(outcome="completed", route="operator"),
        card=CardRef(scope=SCOPE, entity="lead", record_id=1),
    )


def test_demo() -> None:
    assert run_postcall_mock(SCOPE) == {
        "applied": 2,
        "duplicate": 2,
        "mutations": 2,
        "processing.failed": 1,
        "summary.ready": 1,
        "transcript.ready": 1,
    }


@pytest.mark.parametrize(
    ("fault", "stage", "code"),
    [
        ("missing_transcript", "transcription", "unavailable"),
        ("invalid_transcript", "transcription", "invalid_response"),
        ("invalid_summary", "summary", "invalid_response"),
    ],
)
def test_partial_artifacts(
    card_dir: Path,
    fault: ArtifactFault,
    stage: str,
    code: str,
) -> None:
    call = terminal()
    store = CardStore(SCOPE, card_dir / "cards.sqlite")
    result = process_call(SCOPE, call, store.write, fault=fault)
    assert result.card_status == "applied"
    assert result.summary is None
    assert (result.transcript is not None) == (stage == "summary")
    failure = result.events[-1].payload
    assert isinstance(failure, ProcessingFailed)
    assert (failure.stage, failure.code) == (stage, code)
    assert all(e.scope == SCOPE and e.call_id == call.call_id for e in result.events)
    replay = process_call(SCOPE, call, store.write, fault=fault)
    assert replay.card_status == "duplicate"
    assert replay.events == result.events


def test_scope_and_closed_card_fields(card_dir: Path) -> None:
    call = terminal()
    store = CardStore(SCOPE, card_dir / "cards.sqlite")
    foreign = Scope(tenant_id="tenant", portal_id="other")
    wrong_card = CardRef(scope=foreign, entity="lead", record_id=1)
    with pytest.raises(ValueError, match="wrong_scope"):
        process_call(SCOPE, call.model_copy(update={"card": wrong_card}), store.write)
    with pytest.raises(ValueError, match="wrong_scope"):
        process_call(foreign, call, store.write)
    with pytest.raises(ValidationError):
        CardFields.model_validate(
            {
                "UF_CRM_VB_CALL_ID": call.call_id,
                "UF_CRM_VB_OUTCOME": "completed",
                "UF_CRM_VB_SUMMARY": "Untrusted free text",
            }
        )
    with pytest.raises(ValidationError):
        CardFields.model_validate(
            {
                "UF_CRM_VB_CALL_ID": call.call_id,
                "UF_CRM_VB_OUTCOME": "completed",
                "UF_CRM_VB_SUMMARY": "Synthetic summary unavailable.",
                "COMMENTS": "test",
            }
        )
    assert store.count() == 0
    without_card = process_call(SCOPE, call.model_copy(update={"card": None}), store.write)
    assert without_card.card_status == "skipped"
    assert without_card.events[-1].payload == ProcessingFailed(stage="crm", code="unavailable")


def test_concurrent_replay_and_conflict(card_dir: Path) -> None:
    path = card_dir / "cards.sqlite"
    call = terminal()
    store = CardStore(SCOPE, path)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: process_call(SCOPE, call, store.write), range(16)))
    assert sum(result.card_status == "applied" for result in results) == 1
    assert sum(result.card_status == "duplicate" for result in results) == 15
    assert results[0].summary is not None
    assert results[0].transcript is not None
    assert results[0].summary.transcript_id == results[0].transcript.artifact_id
    assert all(result.events == results[0].events for result in results)
    reopened = CardStore(SCOPE, path)
    newer = terminal()
    assert process_call(SCOPE, newer, reopened.write).card_status == "applied"
    assert process_call(SCOPE, call, reopened.write).card_status == "duplicate"
    changed = call.model_copy(update={"card": CardRef(scope=SCOPE, entity="deal", record_id=1)})
    assert process_call(SCOPE, changed, reopened.write).card_status == "failed"
    assert reopened.count() == 2
    with closing(sqlite3.connect(path)) as db:
        fields = db.execute("SELECT fields FROM cards").fetchone()[0]
    assert json.loads(fields)["UF_CRM_VB_CALL_ID"] == str(newer.call_id)


def test_first_terminal_and_lost_handoff_ack() -> None:
    captured: list[TerminalCall] = []

    def finish(call: TerminalCall) -> None:
        captured.append(call)
        if len(captured) == 1:
            raise OSError("test")

    ingress = FixtureIngress(SCOPE, MockRouting().dispatch, on_terminal=finish)
    start, dialogue, intent, end = inbound_fixture(SCOPE, "callback")
    for event in (end, start, dialogue):
        ingress.accept_fixture(event.model_dump_json())
    assert captured == []
    with pytest.raises(OSError):
        ingress.accept_fixture(intent.model_dump_json())
    ingress.accept_fixture(end.model_dump_json())
    another_end = end.model_copy(update={"event_id": uuid4(), "sequence": 5})
    ingress.accept_fixture(another_end.model_dump_json())
    assert len(captured) == 2 and captured[0] == captured[1]
    assert captured[0].decision == InboundDecision(outcome="completed", route="callback_queue")


def test_gateway_rejection_retries_same_handoff() -> None:
    captured: list[TerminalCall] = []

    def finish(call: TerminalCall) -> None:
        captured.append(call)
        if len(captured) == 1:
            raise OSError("test")

    gateway = MockOutbound(reject_record=1)
    ingress = OutboundIngress(SCOPE, gateway.place, gateway.resolve, on_terminal=finish)
    trigger = trigger_fixture(SCOPE, "lead", 1)
    assert ingress.accept_trigger(trigger.model_dump_json()) == "retry"
    assert ingress.accept_trigger(trigger.model_dump_json()) == "duplicate"
    assert len(captured) == 2 and captured[0] == captured[1]
    assert captured[0].decision.outcome == "gateway_error"
    assert captured[0].card == CardRef(scope=SCOPE, entity="lead", record_id=1)
    assert len(gateway.resolutions()) == 1


@pytest.mark.parametrize(
    "mode",
    [
        "success",
        "timeout",
        "metadata_denied",
        "length_denied",
        "bool_id",
        "float_id",
        "wrong_field",
    ],
)
def test_bitrix_write_reservation(
    card_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    fields = tuple(
        FieldMetadata(
            code=code,
            type="string",
            required=False,
            read_only=False,
            immutable=False,
            multiple=False,
            max_length=4 if mode == "length_denied" else 255,
        )
        for code in sorted(CardFields.model_fields)
    )
    settings = Settings(
        tenant_id=SCOPE.tenant_id,
        portal_id=SCOPE.portal_id,
        webhook_base=SecretStr("https://postcall.example/rest/1/fixture/"),
    )
    client = BitrixClient(settings)
    monkeypatch.setattr(
        client, "item_fields", lambda *_: fields if mode != "metadata_denied" else ()
    )
    methods: list[str] = []

    def request(
        method: str, body: bytes
    ) -> tuple[
        # Only these two transport outcomes are needed by this fixture.
        str, float, dict[str, object]
    ]:
        methods.append(method)
        data = json.loads(body)
        assert data["entityTypeId"] == 1 and data["id"] == 1
        assert data["useOriginalUfNames"] == "Y"
        assert set(data["fields"]) == set(CardFields.model_fields)
        if mode == "timeout":
            return "retry", 0.0, {}
        item = {"id": {"bool_id": True, "float_id": 1.0}.get(mode, 1), **data["fields"]}
        if mode == "wrong_field":
            item["UF_CRM_VB_OUTCOME"] = "no_answer"
        return "ok", 0.0, {"item": item}

    monkeypatch.setattr(client, "_request", request)
    path = card_dir / "remote.sqlite"
    call = terminal()
    ledger = CardStore(SCOPE, path)

    # Use the actual bound method through a fresh ledger on replay.
    first = process_call(SCOPE, call, lambda update: client.write_card(update, ledger))
    reopened = CardStore(SCOPE, path)
    second = process_call(SCOPE, call, lambda update: client.write_card(update, reopened))
    if mode == "success":
        assert (first.card_status, second.card_status) == ("applied", "duplicate")
    else:
        assert (first.card_status, second.card_status) == ("failed", "failed")
        assert second.events[-1].payload == ProcessingFailed(stage="crm", code="rejected")
    assert methods == ([] if mode.endswith("_denied") else ["crm.item.update"])
    with closing(sqlite3.connect(path)) as db:
        rows = db.execute("SELECT status FROM card_writes").fetchall()
    if mode.endswith("_denied"):
        assert rows == []
    else:
        assert rows == [("remote" if mode == "success" else "pending",)]
