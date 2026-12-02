"""Regression coverage for the inbound fixture and routing boundary."""

import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from pydantic import ValidationError

from b24_voice_bridge.adapters.inbound_mock import MockRouting, inbound_fixture, run_inbound_mock
from b24_voice_bridge.core.contracts import Scope
from b24_voice_bridge.inbound import FixtureDelivery, FixtureIngress, RouteCommand

SCOPE = Scope(tenant_id="tenant", portal_id="portal")


def test_demo_routes() -> None:
    """Run all branches through the same entry point as the CLI."""
    assert run_inbound_mock(SCOPE) == {
        "receipts": {"accepted": 28, "duplicate": 14},
        "routes": {"callback_queue": 1, "operator": 6},
        "reasons": {
            "request_callback": 1,
            "requested": 1,
            "unknown_intent": 2,
            "timeout": 1,
            "processing_error": 2,
        },
    }


def test_order_scope_and_conflicts() -> None:
    """Buffer early deliveries and reject conflicting or cross-scope events."""
    routing = MockRouting()
    ingress = FixtureIngress(SCOPE, routing.dispatch)
    started, dialogue, intent, ended = inbound_fixture(SCOPE, "callback")
    for field in ("tenant_id", "portal_id"):
        alien = intent.model_copy(update={"scope": SCOPE.model_copy(update={field: "other"})})
        assert ingress.accept_fixture(alien.model_dump_json()) == "wrong_scope"
    assert ingress.accept_fixture(ended.model_dump_json()) == "accepted"
    assert ingress.accept_fixture(intent.model_dump_json()) == "accepted"
    assert ingress.state(started.call_id) is None
    assert not routing.actions()
    updated = intent.model_copy(update={"confidence": 0.1})
    assert ingress.accept_fixture(updated.model_dump_json()) == "conflict"
    competing = updated.model_copy(update={"event_id": uuid4()})
    for _ in range(2):
        assert ingress.accept_fixture(competing.model_dump_json()) == "sequence_conflict"
    ingress.accept_fixture(started.model_dump_json())
    assert ingress.state(started.call_id) == "waiting"
    ingress.accept_fixture(dialogue.model_dump_json())
    assert ingress.state(started.call_id) == "ended"
    late = FixtureDelivery.model_validate(
        {
            **intent.model_dump(),
            "event_id": uuid4(),
            "sequence": 5,
            "confidence": 0.1,
        }
    )
    ingress.accept_fixture(late.model_dump_json())
    assert [action.destination for action in routing.actions()] == ["callback_queue"]


def test_retry_and_concurrent_redelivery() -> None:
    """Retry after a lost acknowledgement without repeating the effect."""
    routing = MockRouting()
    attempts: list[RouteCommand] = []

    def dispatch(command: RouteCommand) -> None:
        attempts.append(command)
        routing.dispatch(command)
        if len(attempts) == 1:
            raise RuntimeError("lost acknowledgement")

    ingress = FixtureIngress(SCOPE, dispatch)
    started, dialogue, timeout, ended = inbound_fixture(SCOPE, "timeout")
    for event in (ended, dialogue, started):
        ingress.accept_fixture(event.model_dump_json())
    body = timeout.model_dump_json()
    with pytest.raises(RuntimeError, match="lost acknowledgement"):
        ingress.accept_fixture(body)
    assert ingress.state(started.call_id) == "operator_routed"
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(ingress.accept_fixture, [body] * 16)) == ["duplicate"] * 16
    assert ingress.state(started.call_id) == "ended"
    assert len(attempts) == 2
    assert routing.actions() == (attempts[0],)


def test_intent_from_another_dialogue_is_ignored() -> None:
    """Avoid routing on an intent from a dialogue other than the active one."""
    routing = MockRouting()
    ingress = FixtureIngress(SCOPE, routing.dispatch)
    started, dialogue, intent, ended = inbound_fixture(SCOPE, "callback")
    body = intent.model_dump(mode="json")
    body["payload"]["dialogue_id"] = str(uuid4())
    for delivery in (started.model_dump_json(), dialogue.model_dump_json(), json.dumps(body)):
        assert ingress.accept_fixture(delivery) == "accepted"
    assert ingress.state(started.call_id) == "dialogue"
    assert ingress.accept_fixture(ended.model_dump_json()) == "accepted"
    assert ingress.state(started.call_id) == "ended"
    assert not routing.actions()


@pytest.mark.parametrize(
    "update",
    [
        {"source": "crm"},
        {"sequence": "3"},
        {"confidence": "0.9"},
        {"confidence": 1.1},
        {"extra_field": True},
        {"direction": "outbound"},
    ],
)
def test_closed_input(update: dict[str, object]) -> None:
    """Reject invalid synthetic envelopes before any effect."""
    routing = MockRouting()
    ingress = FixtureIngress(SCOPE, routing.dispatch)
    intent = inbound_fixture(SCOPE, "callback")[2]
    with pytest.raises(ValidationError):
        ingress.accept_fixture(json.dumps({**intent.model_dump(mode="json"), **update}))
    assert not routing.actions()
