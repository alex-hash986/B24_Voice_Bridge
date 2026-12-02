"""Regression tests for scoped acceptance and the offline REST adapter."""

import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from unittest.mock import patch

from pydantic import SecretStr, ValidationError

from b24_voice_bridge.adapters.bitrix import BitrixClient, BitrixError
from b24_voice_bridge.adapters.mock import mock_events
from b24_voice_bridge.config import Settings
from b24_voice_bridge.core.contracts import CallEvent, Scope
from b24_voice_bridge.core.events import EventInbox, canonical_json


class EventTests(unittest.TestCase):
    """Exercise the normalized wire format and the acceptance boundary."""

    def setUp(self) -> None:
        """Use a deterministic fixture and a fresh inbox."""
        self.scope = Scope(tenant_id="mock", portal_id="portal")
        self.events = mock_events(self.scope)
        self.inbox = EventInbox(self.scope)

    def test_wire_format(self) -> None:
        """Normalize offsets and reject naïve times and unexpected fields."""
        data = json.loads(canonical_json(self.events[0]))
        data["occurred_at"] = "2026-01-01T07:00:00+07:00"
        normalized = CallEvent.model_validate_json(json.dumps(data))
        self.assertEqual(normalized.occurred_at, datetime(2026, 1, 1, tzinfo=UTC))
        self.assertEqual(canonical_json(normalized), canonical_json(self.events[0]))

        for key, value in (
            ("occurred_at", "2026-01-01T00:00:00"),
            ("payload", {"kind": "call.started", "phone": "redacted"}),
            ("payload", {"kind": "other"}),
            ("payload", {"kind": "call.ended"}),
            ("schema_version", "2"),
        ):
            with self.subTest(field=key, value=value), self.assertRaises(ValidationError):
                CallEvent.model_validate_json(json.dumps(data | {key: value}))

    def test_concurrent_replay(self) -> None:
        """One delivery wins, while scope mismatch and ID reuse are distinguished."""
        event = self.events[0]
        with ThreadPoolExecutor(max_workers=4) as executor:
            outcomes = list(executor.map(self.inbox.accept, [event] * 16))
        self.assertEqual(outcomes.count("accepted"), 1)
        self.assertEqual(outcomes.count("duplicate"), 15)
        self.assertEqual(
            self.inbox.accept(event.model_copy(update={"direction": "outbound"})), "conflict"
        )
        foreign = Scope(tenant_id=self.scope.tenant_id, portal_id="foreign")
        with self.assertLogs("b24_voice_bridge.core.events", level="WARNING") as logs:
            self.assertEqual(
                self.inbox.accept(event.model_copy(update={"scope": foreign})), "wrong_scope"
            )
        self.assertNotIn("foreign", " ".join(logs.output))
        self.assertNotIn(str(event.event_id), " ".join(logs.output))


class BitrixTests(unittest.TestCase):
    """Use a scripted HTTPS connection without contacting a real portal."""

    def test_shared_rate_limit_and_safe_projection(self) -> None:
        """Throttle two credentials on one host and retry a server throttle."""
        first = Settings(webhook_base=SecretStr("https://B24.example.test/rest/1/demo-key/"))
        second = Settings(webhook_base=SecretStr("https://b24.example.test/rest/2/other-key"))
        clients = BitrixClient(first), BitrixClient(second)
        self.assertNotIn("demo-key", repr(first))
        self.assertNotIn("webhook_base", first.model_dump())
        field = {
            "type": "string",
            "isRequired": False,
            "isReadOnly": False,
            "isMultiple": False,
            "isImmutable": False,
            "title": "private",
        }
        clock = 100.0
        starts: list[float] = []

        def now() -> float:
            return clock

        def delay(seconds: float) -> None:
            nonlocal clock
            clock += seconds

        def request(*args: object, **kwargs: object) -> None:
            starts.append(clock)

        module = "b24_voice_bridge.adapters.bitrix"
        with (
            patch(f"{module}.HTTPSConnection") as https,
            patch(f"{module}.monotonic", side_effect=now),
            patch(f"{module}.sleep", side_effect=delay),
        ):
            conn = https.return_value
            conn.request.side_effect = request
            response = conn.getresponse.return_value
            response.status = 200
            response.getheader.side_effect = ["2", None, None]
            response.read.side_effect = [
                b'{"error":"QUERY_LIMIT_EXCEEDED","error_description":"private"}',
                json.dumps({"result": {"fields": {"z": field, "a": field}}}).encode(),
                b'{"result":{"fields":{}}}',
            ]
            with self.assertRaisesRegex(BitrixError, "^wrong_scope$"):
                clients[0].item_fields(Scope(tenant_id="foreign", portal_id="portal"), 2)
            fields = clients[0].item_fields(first.scope, 2)
            self.assertEqual([record.code for record in fields], ["a", "z"])
            self.assertNotIn("private", repr(fields))
            self.assertEqual(clients[1].item_fields(second.scope, 2), ())
            self.assertEqual(starts, [100, 102, 102.5])

    def test_redirect_rejected(self) -> None:
        """Close the initial connection without forwarding the credential."""
        settings = Settings(webhook_base=SecretStr("https://redirect.example.test/rest/1/key"))
        with patch("b24_voice_bridge.adapters.bitrix.HTTPSConnection") as https:
            conn = https.return_value
            response = conn.getresponse.return_value
            response.status = 302
            response.getheader.return_value = None
            with self.assertRaisesRegex(BitrixError, "^rejected$"):
                BitrixClient(settings).item_fields(settings.scope, 2)
            conn.request.assert_called_once()
            conn.close.assert_called_once()
