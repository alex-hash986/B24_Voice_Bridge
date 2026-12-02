"""Webhook protocol for one notification recipient via an injected HTTP exchange."""

from typing import Literal, Protocol

from pydantic import ValidationError

from ..integrations import CallNotification, NotificationReceipt


class WebhookExchange(Protocol):
    """Exchange a request with one configured recipient and bound response size."""

    def __call__(
        self,
        method: Literal["POST", "GET"],
        path: str,
        headers: dict[str, str],
        body: bytes | None,
    ) -> tuple[int, bytes]: ...


class WebhookNotifications:
    """Send closed JSON and look up a delivery receipt by scoped key."""

    def __init__(self, exchange: WebhookExchange) -> None:
        self._exchange = exchange

    def send(self, event: CallNotification) -> bool:
        event = CallNotification.model_validate_json(event.model_dump_json(warnings=False))
        return self._check("POST", "/notifications", event, event.model_dump_json().encode())

    def confirmed(self, event: CallNotification) -> bool:
        return self._check("GET", f"/notifications/{event.idempotency_key}", event, None)

    def _check(
        self, method: Literal["POST", "GET"], path: str, event: CallNotification, body: bytes | None
    ) -> bool:
        headers = {"Accept": "application/json", "Idempotency-Key": str(event.idempotency_key)}
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            status, response = self._exchange(method, path, headers, body)
            if status not in (200, 201) or len(response) > 1024:
                return False
            return NotificationReceipt.model_validate_json(response).matches(event)
        except (OSError, ValidationError):
            return False
