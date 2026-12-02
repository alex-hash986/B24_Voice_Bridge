"""SQLite card projection and durable reservations for external CRM writes."""

import sqlite3
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from uuid import UUID

from ..core.contracts import Scope
from ..postcall import CardUpdate, CardWriteError, WriteStatus


class CardStore:
    """Serialize effects across connections sharing one local SQLite file."""

    def __init__(self, scope: Scope, path: Path) -> None:
        """Create the local ledger and synthetic card projection tables."""
        self._scope = scope
        self._path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS card_writes (
                    tenant TEXT NOT NULL, portal TEXT NOT NULL, call TEXT NOT NULL,
                    payload TEXT NOT NULL, status TEXT NOT NULL,
                    PRIMARY KEY (tenant, portal, call)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS cards (
                    tenant TEXT NOT NULL, portal TEXT NOT NULL, entity TEXT NOT NULL,
                    record INTEGER NOT NULL, fields TEXT NOT NULL,
                    PRIMARY KEY (tenant, portal, entity, record)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS timeline_writes (
                    tenant TEXT NOT NULL, portal TEXT NOT NULL, call TEXT NOT NULL,
                    status TEXT NOT NULL,
                    PRIMARY KEY (tenant, portal, call)
                )
            """)

    def write(self, update: CardUpdate) -> WriteStatus:
        """Atomically record the call and overwrite only its local projection fields."""
        return self._write(update, None)

    def publish(
        self,
        update: CardUpdate,
        prepare: Callable[[CardUpdate], Callable[[], None]],
        *,
        verify: Callable[[CardUpdate], bool] | None = None,
    ) -> WriteStatus:
        """Persist a reservation before issuing a single external mutation."""
        return self._write(update, prepare, verify)

    def _write(
        self,
        update: CardUpdate,
        prepare: Callable[[CardUpdate], Callable[[], None]] | None,
        verify: Callable[[CardUpdate], bool] | None = None,
    ) -> WriteStatus:
        if update.card.scope != self._scope:
            raise CardWriteError("wrong_scope")
        update = CardUpdate.model_validate_json(update.model_dump_json())
        tenant, portal, call_id = update.key
        key = (tenant, portal, str(call_id))
        payload = update.model_dump_json(exclude_none=True)
        completed = "local" if prepare is None else "remote"
        send = None
        try:
            with closing(sqlite3.connect(self._path)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT payload, status FROM card_writes WHERE tenant=? AND portal=? AND call=?",
                    key,
                ).fetchone()
                if row is not None:
                    saved = CardUpdate.model_validate_json(row[0])
                    if (
                        verify is not None
                        and row[1] == "remote"
                        and saved.card == update.card
                        and saved.occurred_at is not None
                        and update.occurred_at is not None
                        and saved.occurred_at > update.occurred_at
                    ):
                        return "skipped"
                    if not self._matches_payload(update, saved, ordered=verify is not None):
                        raise CardWriteError("write_conflict")
                    if row[1] == "pending" and verify is not None and verify(update):
                        db.execute(
                            "UPDATE card_writes SET status=? WHERE tenant=? AND portal=? AND call=?",
                            (completed, *key),
                        )
                        return "applied"
                    if row[1] != completed:
                        raise CardWriteError("write_unconfirmed")
                    return "duplicate"
                if verify is not None and self._superseded(db, update):
                    return "skipped"
                if prepare is None:
                    db.execute(
                        """
                        INSERT INTO cards VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT (tenant, portal, entity, record)
                        DO UPDATE SET fields=excluded.fields
                        """,
                        (
                            tenant,
                            portal,
                            update.card.entity,
                            update.card.record_id,
                            update.fields.model_dump_json(),
                        ),
                    )
                else:
                    send = prepare(update)
                db.execute(
                    "INSERT INTO card_writes VALUES (?, ?, ?, ?, ?)",
                    (*key, payload, completed if send is None else "pending"),
                )
            if send is not None:
                send()
                with closing(sqlite3.connect(self._path)) as db, db:
                    db.execute(
                        "UPDATE card_writes SET status=? WHERE tenant=? AND portal=? AND call=?",
                        (completed, *key),
                    )
        except sqlite3.Error:
            raise OSError("card_store_unavailable") from None
        return "applied"

    @staticmethod
    def _matches_payload(update: CardUpdate, saved: CardUpdate, *, ordered: bool = True) -> bool:
        if saved.occurred_at is None or not ordered:
            return saved.card == update.card and saved.fields == update.fields
        return saved == update

    @staticmethod
    def _superseded(db: sqlite3.Connection, update: CardUpdate) -> bool:
        rows = db.execute(
            """
            SELECT payload, status FROM card_writes
            WHERE tenant=? AND portal=? AND status IN ('pending', 'remote')
              AND json_extract(payload, '$.card.entity')=?
              AND json_extract(payload, '$.card.record_id')=?
            """,
            (*update.key[:2], update.card.entity, update.card.record_id),
        )
        pending = False
        for payload, status in rows:
            if status == "pending":
                pending = True
                continue
            saved = CardUpdate.model_validate_json(payload)
            if saved.occurred_at is not None and (
                update.occurred_at is None
                or (saved.occurred_at, saved.key[2]) > (update.occurred_at, update.key[2])
            ):
                return True
        # An unresolved mutation can still complete. Keep the next writer out.
        if pending:
            raise CardWriteError("write_unconfirmed")
        return False

    def publish_comment(
        self, update: CardUpdate, send: Callable[[], None], verify: Callable[[], bool]
    ) -> WriteStatus:
        """Reserve one comment and reconcile an uncertain send by positive evidence."""
        if update.card.scope != self._scope:
            raise CardWriteError("wrong_scope")
        tenant, portal, call_id = update.key
        key = (tenant, portal, str(call_id))
        try:
            with closing(sqlite3.connect(self._path)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                card = db.execute(
                    "SELECT payload, status FROM card_writes WHERE tenant=? AND portal=? AND call=?",
                    key,
                ).fetchone()
                if (
                    card is None
                    or card[1] != "remote"
                    or not self._matches_payload(update, CardUpdate.model_validate_json(card[0]))
                ):
                    raise CardWriteError("card_unconfirmed")
                row = db.execute(
                    "SELECT status FROM timeline_writes WHERE tenant=? AND portal=? AND call=?",
                    key,
                ).fetchone()
                if row == ("remote",):
                    return "duplicate"
                if row is None:
                    db.execute("INSERT INTO timeline_writes VALUES (?, ?, ?, 'pending')", key)
                else:
                    if not verify():
                        raise CardWriteError("comment_unconfirmed")
                    self._confirm_comment(db, key)
                    return "applied"
            send()
            with closing(sqlite3.connect(self._path)) as db, db:
                self._confirm_comment(db, key)
        except sqlite3.Error:
            raise OSError("card_store_unavailable") from None
        return "applied"

    @staticmethod
    def _confirm_comment(db: sqlite3.Connection, key: tuple[str, str, str]) -> None:
        db.execute(
            "UPDATE timeline_writes SET status='remote' WHERE tenant=? AND portal=? AND call=?",
            key,
        )

    def count(self) -> int:
        """Count synthetic card mutations recorded for this scope."""
        with closing(sqlite3.connect(self._path)) as db:
            row = db.execute(
                "SELECT count(*) FROM card_writes WHERE tenant=? AND portal=? AND status='local'",
                (self._scope.tenant_id, self._scope.portal_id),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def deal_status(self, call_id: UUID) -> tuple[str, str]:
        """Return the field and comment dispositions without reading their contents."""
        key = (self._scope.tenant_id, self._scope.portal_id, str(call_id))
        with closing(sqlite3.connect(self._path)) as db:
            row = db.execute(
                """
                SELECT writes.status, coalesce(timeline.status, 'absent')
                FROM card_writes AS writes
                LEFT JOIN timeline_writes AS timeline USING (tenant, portal, call)
                WHERE writes.tenant=? AND writes.portal=? AND writes.call=?
                """,
                key,
            ).fetchone()
        return (str(row[0]), str(row[1])) if row else ("absent", "absent")
