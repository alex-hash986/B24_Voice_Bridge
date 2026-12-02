"""SQLite notification reservations and an append-only call trace."""

import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import UUID, uuid5

from ..core.contracts import Scope
from ..integrations import (
    CallNotification,
    CallStep,
    Disposition,
    NotificationReceipt,
    NotificationStatus,
    NotificationTransport,
    Stage,
    notification_digest,
)
from ..postcall import TerminalCall


class IntegrationStore:
    """Bind external delivery and trace queries to one trusted scope."""

    def __init__(self, scope: Scope, path: Path, transport: NotificationTransport) -> None:
        self._scope = scope
        self._path = path
        self._transport = transport
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS notification_writes (
                    key TEXT PRIMARY KEY, digest TEXT NOT NULL, status TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS call_steps (
                    seq INTEGER PRIMARY KEY, key TEXT NOT NULL,
                    stage TEXT NOT NULL, status TEXT NOT NULL
                )
            """)
            db.execute("CREATE INDEX IF NOT EXISTS call_steps_key ON call_steps (key, seq)")

    def _key(self, call_id: UUID) -> str:
        return str(uuid5(call_id, f"trace/v1/{self._scope.tenant_id}/{self._scope.portal_id}"))

    def record(self, call_id: UUID, stage: Stage, status: Disposition) -> None:
        """Append only validated stage and status labels."""
        step = CallStep(stage=stage, status=status)
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute(
                "INSERT INTO call_steps (key, stage, status) VALUES (?, ?, ?)",
                (self._key(call_id), step.stage, step.status),
            )

    def summary(self, call_id: UUID) -> tuple[CallStep, ...]:
        """Read ordered steps for the scoped call without loading source data."""
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute(
                "SELECT stage, status FROM call_steps WHERE key=? ORDER BY seq",
                (self._key(call_id),),
            )
            return tuple(CallStep(stage=stage, status=status) for stage, status in rows)

    def publish(self, terminal: TerminalCall) -> NotificationStatus:
        """Reserve once before send and reconcile only on positive evidence."""
        if terminal.scope != self._scope or (terminal.card and terminal.card.scope != self._scope):
            raise ValueError("wrong_scope")
        event = CallNotification.from_terminal(terminal)
        key = str(event.idempotency_key)
        digest = notification_digest(event)
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT digest, status FROM notification_writes WHERE key=?", (key,)
            ).fetchone()
            if row is None:
                db.execute(
                    "INSERT INTO notification_writes VALUES (?, ?, 'pending')", (key, digest)
                )
            elif row[0] != digest:
                return "conflict"
            elif row[1] == "confirmed":
                return "duplicate"

        check = self._transport.send if row is None else self._transport.confirmed
        try:
            confirmed = check(event)
        except Exception:  # noqa: BLE001
            # External adapters may include arbitrary response text in exceptions.
            confirmed = False
        if confirmed is not True:
            return "pending"
        return self._confirm(key, digest)

    def reconcile(self, terminal: TerminalCall, receipt: NotificationReceipt) -> NotificationStatus:
        """Record a receipt verified manually against this store's recipient and scope."""
        receipt = NotificationReceipt.model_validate_json(receipt.model_dump_json(warnings=False))
        if terminal.scope != self._scope or not receipt.matches(
            CallNotification.from_terminal(terminal)
        ):
            return "conflict"
        return self._confirm(str(receipt.idempotency_key), receipt.digest)

    def _confirm(self, key: str, digest: str) -> NotificationStatus:
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            updated = db.execute(
                "UPDATE notification_writes SET status='confirmed' "
                "WHERE key=? AND digest=? AND status='pending'",
                (key, digest),
            )
            if updated.rowcount == 1:
                return "applied"
            row = db.execute(
                "SELECT digest FROM notification_writes WHERE key=?", (key,)
            ).fetchone()
            return "duplicate" if row is not None and row[0] == digest else "conflict"
