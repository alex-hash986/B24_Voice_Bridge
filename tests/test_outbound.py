"""Coverage of CRM selection and both outbound effect boundaries."""

import json
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from pydantic import ValidationError

from b24_voice_bridge.adapters.outbound_mock import MockOutbound, run_outbound_mock, trigger_fixture
from b24_voice_bridge.core.contracts import Scope
from b24_voice_bridge.outbound import (
    CallResult,
    CrmTrigger,
    Entity,
    OutboundIngress,
    Placement,
    PlacementCommand,
    Resolution,
)

SCOPE = Scope(tenant_id="tenant", portal_id="portal")


def test_demo() -> None:
    """Exercise every outcome, selection and conflict through the CLI scenario."""
    assert run_outbound_mock(SCOPE) == {
        "queued": 5,
        "receipts": {"accepted": 11, "duplicate": 17, "conflict": 5, "ineligible": 1},
        "outcomes": {
            "confirmed": 1,
            "declined": 1,
            "gateway_error": 1,
            "no_answer": 1,
            "rescheduled": 1,
            "timeout": 1,
        },
    }


@pytest.mark.parametrize(
    ("entity", "update"),
    [
        ("deal", {"stage": "closed"}),
        ("deal", {"task_type": "outbound_call"}),
        ("lead", {"ready": False}),
        ("task", {"task_type": None}),
        ("task", {"call_allowed": False}),
        ("appointment", {"confirmed": False}),
        ("order", {"confirmed": False}),
        ("payment", {"confirmed": False}),
        ("payment", {"callable_contact": False}),
    ],
)
def test_selection(entity: Entity, update: dict[str, object]) -> None:
    """Reject non-ready records without reserving their business activation."""
    mock = MockOutbound()
    ingress = OutboundIngress(SCOPE, mock.place, mock.resolve)
    valid = trigger_fixture(SCOPE, entity, 1)
    invalid = valid.model_copy(update=update)
    assert ingress.accept_trigger(invalid.model_dump_json()) == "ineligible"
    assert ingress.accept_trigger(valid.model_dump_json()) == "conflict"
    assert not mock.queued()
    retry = valid.model_copy(update={"event_id": uuid4()})
    assert ingress.accept_trigger(retry.model_dump_json()) == "accepted"


@pytest.mark.parametrize(
    "update",
    [
        {"ready": "true"},
        {"record_id": "1"},
        {"record_id": 0},
        {"record_id": True},
        {"phone": "fixture"},
        {"schema_version": "2"},
        {"entity": "other"},
        {"occurred_at": "2026-01-01T00:00:00"},
    ],
)
def test_closed_trigger(update: dict[str, object]) -> None:
    """Reject malformed input before there are side effects."""
    mock = MockOutbound()
    ingress = OutboundIngress(SCOPE, mock.place, mock.resolve)
    trigger = trigger_fixture(SCOPE, "deal", 1)
    with pytest.raises(ValidationError):
        ingress.accept_trigger(json.dumps(trigger.model_dump(mode="json") | update))
    assert not mock.queued()
    assert not mock.resolutions()


def test_scope_activation_and_terminal_conflict() -> None:
    """Isolate tenant and portal, and permit an explicitly new activation."""
    mock = MockOutbound()
    ingress = OutboundIngress(SCOPE, mock.place, mock.resolve)
    trigger = trigger_fixture(SCOPE, "deal", 1)
    assert ingress.accept_trigger(trigger.model_dump_json()) == "accepted"
    (call,) = mock.queued()
    assert call.call_id != call.key
    result = CallResult(
        scope=SCOPE,
        event_id=uuid4(),
        call_id=call.call_id,
        occurred_at=trigger.occurred_at,
        outcome="rescheduled",
    )
    for field in ("tenant_id", "portal_id"):
        foreign = SCOPE.model_copy(update={field: "foreign"})
        alien_trigger = trigger.model_copy(update={"scope": foreign})
        assert ingress.accept_trigger(alien_trigger.model_dump_json()) == "wrong_scope"
        alien_result = result.model_copy(update={"scope": foreign})
        assert ingress.accept_result(alien_result.model_dump_json()) == "wrong_scope"
        other = OutboundIngress(foreign, mock.place, mock.resolve)
        assert other.accept_trigger(alien_trigger.model_dump_json()) == "accepted"
    fresh = trigger.model_copy(update={"activation_id": uuid4(), "event_id": uuid4()})
    assert ingress.accept_trigger(fresh.model_dump_json()) == "accepted"
    assert len({queued.key for queued in mock.queued()}) == 4
    assert ingress.accept_result(result.model_dump_json()) == "accepted"
    alternate = result.model_copy(update={"outcome": "confirmed", "event_id": uuid4()})
    assert ingress.accept_result(alternate.model_dump_json()) == "conflict"
    assert ingress.state(call.call_id) == "rescheduled"
    (resolution,) = mock.resolutions()
    assert resolution.next_step == "arrange_callback"
    assert resolution.notification == "responsible_reschedule"
    assert resolution.key not in (call.key, call.call_id)
    other_call = result.model_copy(update={"call_id": uuid4(), "event_id": uuid4()})
    assert ingress.accept_result(other_call.model_dump_json()) == "unknown_call"


def test_lost_acknowledgements_and_concurrent_replay() -> None:
    """Recover both effects using their original keys after lost acknowledgements."""
    mock = MockOutbound()
    placements: list[PlacementCommand] = []
    resolutions: list[Resolution] = []

    def place(command: PlacementCommand) -> Placement:
        placements.append(command)
        decision = mock.place(command)
        if len(placements) == 1:
            raise OSError("lost acknowledgement")
        return decision

    def resolve(resolution: Resolution) -> None:
        resolutions.append(resolution)
        mock.resolve(resolution)
        if len(resolutions) == 1:
            raise OSError("lost acknowledgement")

    ingress = OutboundIngress(SCOPE, place, resolve)
    trigger = trigger_fixture(SCOPE, "deal", 1)
    body = trigger.model_dump_json()
    assert ingress.accept_trigger(body) == "retry"
    (call,) = mock.queued()
    assert ingress.state(call.call_id) == "placement_pending"
    result = CallResult(
        scope=SCOPE,
        event_id=uuid4(),
        call_id=call.call_id,
        occurred_at=trigger.occurred_at,
        outcome="timeout",
    ).model_dump_json()
    assert ingress.accept_result(result) == "not_queued"
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(ingress.accept_trigger, [body] * 16)) == ["duplicate"] * 16
    assert ingress.state(call.call_id) == "queued"
    assert ingress.accept_result(result) == "retry"
    assert ingress.state(call.call_id) == "timeout"
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(ingress.accept_result, [result] * 16)) == ["duplicate"] * 16
    assert placements == [call, call]
    assert resolutions == list(mock.resolutions()) * 2
    assert mock.queued() == (call,)


def test_trigger_utc_normalization() -> None:
    """Equivalent UTC instants remain the same delivery on redelivery."""
    mock = MockOutbound()
    ingress = OutboundIngress(SCOPE, mock.place, mock.resolve)
    trigger = trigger_fixture(SCOPE, "deal", 1)
    offset = trigger.model_dump(mode="json") | {"occurred_at": "2026-01-01T07:00:00+07:00"}
    assert CrmTrigger.model_validate_json(json.dumps(offset)).occurred_at == trigger.occurred_at
    assert ingress.accept_trigger(trigger.model_dump_json()) == "accepted"
    assert ingress.accept_trigger(json.dumps(offset)) == "duplicate"
