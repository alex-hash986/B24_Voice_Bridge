"""Scoped acceptance and deduplication for the in-process mock."""

import hashlib
import json
import logging
from threading import Lock
from typing import Literal
from uuid import UUID

from .contracts import CallEvent, Scope

logger = logging.getLogger(__name__)
Disposition = Literal["accepted", "duplicate", "conflict", "wrong_scope"]


def canonical_json(event: CallEvent) -> str:
    """Serialize normalized event fields with a stable key order."""
    return json.dumps(
        event.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


class EventInbox:
    """Atomically classify events within one configured scope for one process."""

    def __init__(self, scope: Scope) -> None:
        self._scope = scope
        self._seen: dict[UUID, bytes] = {}
        self._lock = Lock()

    def accept(self, event: CallEvent) -> Disposition:
        """Accept once, detect changed redeliveries, and log closed labels only."""
        if event.scope != self._scope:
            logger.warning("event disposition=wrong_scope")
            return "wrong_scope"

        digest = hashlib.sha256(canonical_json(event).encode("utf-8")).digest()
        with self._lock:
            previous = self._seen.get(event.event_id)
            if previous is None:
                self._seen[event.event_id] = digest
                disposition: Disposition = "accepted"
            else:
                disposition = "duplicate" if previous == digest else "conflict"
        logger.info("event kind=%s disposition=%s", event.payload.kind, disposition)
        return disposition
