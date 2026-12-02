"""Offline end-to-end replay through both call ingresses and a temporary card store."""

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid5

from ..core.contracts import Scope
from ..inbound import FixtureIngress
from ..outbound import CallResult, OutboundIngress
from ..postcall import CardRef, TerminalCall, process_call
from .card_store import CardStore
from .inbound_mock import MockRouting, inbound_fixture
from .outbound_mock import MockOutbound, trigger_fixture


def run_postcall_mock(scope: Scope) -> dict[str, int]:
    """Process an inbound and outbound call, then replay their CRM updates."""
    counts: Counter[str] = Counter()
    with TemporaryDirectory() as temp:
        store = CardStore(scope, Path(temp) / "cards.sqlite")
        terminals: list[TerminalCall] = []

        def finish(terminal: TerminalCall) -> None:
            terminals.append(terminal)
            result = process_call(scope, terminal, store.write)
            counts[result.card_status] += 1
            counts.update(event.payload.kind for event in result.events)

        def find_card(trusted_scope: Scope, call_id: UUID) -> CardRef | None:
            return (
                CardRef(scope=trusted_scope, entity="lead", record_id=1)
                if call_id == events[0].call_id
                else None
            )

        events = inbound_fixture(scope, "callback")
        inbound = FixtureIngress(
            scope, MockRouting().dispatch, on_terminal=finish, find_card=find_card
        )
        for event in (*events, events[-1]):
            inbound.accept_fixture(event.model_dump_json())

        gateway = MockOutbound()
        outbound = OutboundIngress(scope, gateway.place, gateway.resolve, on_terminal=finish)
        trigger = trigger_fixture(scope, "deal", 2)
        outbound.accept_trigger(trigger.model_dump_json())
        call = gateway.queued()[0]
        result = CallResult(
            scope=scope,
            call_id=call.call_id,
            event_id=uuid5(call.call_id, "result"),
            occurred_at=trigger.occurred_at,
            outcome="no_answer",
        )
        outbound.accept_result(result.model_dump_json())
        outbound.accept_result(result.model_dump_json())

        reopened = CardStore(scope, Path(temp) / "cards.sqlite")
        for terminal in terminals:
            counts[process_call(scope, terminal, reopened.write).card_status] += 1
        counts["mutations"] = reopened.count()
    return dict(counts)
