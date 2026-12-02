"""Bitrix24 webhook client with a shared per-host dispatcher."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPSConnection
from threading import Lock
from time import monotonic, sleep
from typing import Literal
from urllib.parse import urlsplit
from uuid import uuid5

from pydantic import Field, StrictBool, StrictStr

from ..config import Settings
from ..core.contracts import DTO, Scope
from ..postcall import CardUpdate, CardWriteError, WriteStatus
from .card_store import CardStore

_METHOD = "crm.item.fields"
_UPDATE_METHOD = "crm.item.update"
_GET_METHOD = "crm.item.get"
_COMMENT_ADD = "crm.timeline.comment.add"
_COMMENT_LIST = "crm.timeline.comment.list"
_MUTATIONS = frozenset({_UPDATE_METHOD, _COMMENT_ADD})
_QA_ONLY_METHODS = frozenset({_GET_METHOD, _COMMENT_ADD, _COMMENT_LIST})
ALLOWED_METHODS = frozenset({_METHOD}) | _MUTATIONS | _QA_ONLY_METHODS
_MAX_BODY = 2 * 1024 * 1024
_MAX_RETRY_DELAY = 60.0
QA_DEAL_31_HOST = "b24-c53p0d.bitrix24.ru"
QA_DEAL_31_FIELDS = (
    ("UF_CRM_VB_CALL_ID", "UF_CRM_1796116222"),
    ("UF_CRM_VB_OUTCOME", "UF_CRM_1796116235"),
    ("UF_CRM_VB_SUMMARY", "UF_CRM_1796116249"),
)


class BitrixError(RuntimeError):
    """A fixed error code safe to expose without upstream response details."""


class FieldMetadata(DTO):
    """Normalized field metadata without labels, defaults or field values."""

    code: StrictStr
    type: StrictStr
    required: StrictBool
    read_only: StrictBool
    immutable: StrictBool
    multiple: StrictBool
    min_length: int = Field(default=0, strict=True, ge=0)
    max_length: int = Field(default=0, strict=True, ge=0)


def _string_limits(field: dict[str, object]) -> tuple[int, int]:
    settings = field.get("settings")
    if field.get("type") != "string" or not isinstance(settings, dict):
        return 0, 0
    limits: list[int] = []
    for key in ("MIN_LENGTH", "MAX_LENGTH"):
        value = settings.get(key, 0)
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            value = int(value)
        if type(value) is not int or value < 0:
            raise ValueError("invalid field length")
        limits.append(value)
    return limits[0], limits[1]


class _HostDispatcher:
    def __init__(self) -> None:
        self.lock = Lock()
        self.next_start = 0.0


_dispatchers: dict[str, _HostDispatcher] = {}
_dispatchers_lock = Lock()


def _retry_after(value: str | None) -> float:
    if value is None:
        return 0.0
    value = value.strip()
    if value.isascii() and value.isdigit():
        if len(value.lstrip("0")) > 2:
            return _MAX_RETRY_DELAY + 1
        return float(value.lstrip("0") or "0")
    try:
        deadline = parsedate_to_datetime(value)
        if deadline.tzinfo is not None:
            return max(0.0, (deadline - datetime.now(UTC)).total_seconds())
    except (ValueError, OverflowError):
        pass
    return 0.0


class BitrixClient:
    """Read metadata and publish restricted updates for a trusted scope."""

    def __init__(self, settings: Settings, *, qa_deal_31: bool = False) -> None:
        if settings.webhook_base is None:
            raise BitrixError("webhook_missing")
        self._scope = settings.scope
        endpoint = urlsplit(settings.webhook_base.get_secret_value())
        self._host = endpoint.netloc
        if qa_deal_31 and self._host != QA_DEAL_31_HOST:
            raise BitrixError("wrong_qa_host")
        self._qa_deal_31 = qa_deal_31
        self._path = endpoint.path
        with _dispatchers_lock:
            if self._host not in _dispatchers:
                _dispatchers[self._host] = _HostDispatcher()
            self._dispatcher = _dispatchers[self._host]

    def item_fields(
        self, scope: Scope, entity_type_id: int, *, original_names: bool = True
    ) -> tuple[FieldMetadata, ...]:
        """Return sorted field metadata for a standard or custom CRM entity type."""
        if scope != self._scope:
            raise BitrixError("wrong_scope")
        if type(entity_type_id) is not int or entity_type_id < 1:
            raise BitrixError("invalid_entity_type")
        if self._qa_deal_31 and entity_type_id != 2:
            raise BitrixError("wrong_qa_card")

        body = json.dumps(
            {"entityTypeId": entity_type_id, "useOriginalUfNames": "Y" if original_names else "N"},
            sort_keys=True,
        ).encode("utf-8")
        result = self._dispatch(_METHOD, body)
        try:
            fields = result["fields"]
            if isinstance(fields, dict) and all(isinstance(key, str) for key in fields):
                metadata: list[FieldMetadata] = []
                for code in sorted(fields):
                    field = fields[code]
                    if not isinstance(field, dict):
                        break
                    minimum, maximum = _string_limits(field)
                    metadata.append(
                        FieldMetadata(
                            code=code,
                            type=field["type"],
                            required=field["isRequired"],
                            read_only=field["isReadOnly"],
                            immutable=field["isImmutable"],
                            multiple=field["isMultiple"],
                            min_length=minimum,
                            max_length=maximum,
                        )
                    )
                else:
                    return tuple(metadata)
        except (KeyError, TypeError, ValueError):
            pass
        raise BitrixError("invalid_fields_response")

    def write_card(self, update: CardUpdate, ledger: CardStore) -> WriteStatus:
        """Publish one validated update through a durable, shared reservation ledger."""
        if update.card.scope != self._scope:
            raise CardWriteError("wrong_scope")
        if self._qa_deal_31 and (update.card.entity != "deal" or update.card.record_id != 31):
            raise CardWriteError("wrong_qa_card")
        return ledger.publish(update, self._prepare_update)

    def write_deal_timeline(self, update: CardUpdate, ledger: CardStore) -> WriteStatus:
        """Write both effects for QA deal 31 with independent durable confirmations."""
        update = CardUpdate.model_validate_json(update.model_dump_json())
        if update.card.scope != self._scope:
            raise CardWriteError("wrong_scope")
        if not self._qa_deal_31 or update.card.entity != "deal" or update.card.record_id != 31:
            raise CardWriteError("wrong_qa_card")
        tenant, portal, call_id = update.key
        marker = uuid5(call_id, f"timeline/v1/{tenant}/{portal}")
        comment = f"Synthetic call. Outcome: {update.fields.UF_CRM_VB_OUTCOME}. [VB:{marker}]"

        def send() -> None:
            result = self._qa_effect(
                _COMMENT_ADD,
                {"fields": {"ENTITY_ID": 31, "ENTITY_TYPE_ID": 2, "COMMENT": comment}},
            ).get("value")
            if type(result) is not int or result <= 0:
                raise CardWriteError("comment_unconfirmed")

        def verify() -> bool:
            rows = self._qa_effect(
                _COMMENT_LIST,
                {
                    "filter": {"ENTITY_ID": 31, "ENTITY_TYPE": "deal"},
                    "order": {"ID": "DESC"},
                    "select": ["COMMENT"],
                },
            ).get("value")
            return isinstance(rows, list) and any(
                isinstance(row, dict) and row.get("COMMENT") == comment for row in rows
            )

        if ledger.publish(update, self._prepare_update, verify=self._verify_deal) == "skipped":
            return "skipped"
        return ledger.publish_comment(update, send, verify)

    def _qa_effect(self, method: str, payload: dict[str, object]) -> dict[str, object]:
        try:
            return self._dispatch(method, json.dumps(payload, sort_keys=True).encode("utf-8"))
        except BitrixError:
            raise CardWriteError("write_unconfirmed") from None

    def _verify_deal(self, update: CardUpdate) -> bool:
        result = self._qa_effect(
            _GET_METHOD, {"entityTypeId": 2, "id": 31, "useOriginalUfNames": "Y"}
        )
        return self._matches_card(update, self._update_fields(update), result)

    def _update_fields(self, update: CardUpdate) -> dict[str, str]:
        fields: dict[str, str] = update.fields.model_dump(mode="json")
        if self._qa_deal_31:
            return {remote: fields[logical] for logical, remote in QA_DEAL_31_FIELDS}
        return fields

    @staticmethod
    def _matches_card(
        update: CardUpdate, fields: dict[str, str], result: dict[str, object]
    ) -> bool:
        item = result.get("item")
        return (
            isinstance(item, dict)
            and type(item.get("id")) is int
            and item.get("id") == update.card.record_id
            and all(item.get(code) == value for code, value in fields.items())
        )

    def _prepare_update(self, update: CardUpdate) -> Callable[[], None]:
        entity_type_id = 1 if update.card.entity == "lead" else 2
        fields = self._update_fields(update)
        try:
            metadata = {
                field.code: field for field in self.item_fields(self._scope, entity_type_id)
            }
        except BitrixError:
            raise CardWriteError("field_metadata_unavailable") from None
        for code in sorted(fields):
            field = metadata.get(code)
            if (
                field is None
                or field.type != "string"
                or field.multiple
                or field.read_only
                or field.immutable
                or len(fields[code]) < field.min_length
                or (field.max_length > 0 and len(fields[code]) > field.max_length)
            ):
                raise CardWriteError("invalid_card_fields")
        body = json.dumps(
            {
                "entityTypeId": entity_type_id,
                "id": update.card.record_id,
                "useOriginalUfNames": "Y",
                "fields": fields,
            },
            sort_keys=True,
        ).encode("utf-8")

        def send() -> None:
            try:
                result = self._dispatch(_UPDATE_METHOD, body)
            except BitrixError:
                raise CardWriteError("write_unconfirmed") from None
            if not self._matches_card(update, fields, result):
                raise CardWriteError("write_unconfirmed")

        return send

    def _dispatch(self, method: str, body: bytes) -> dict[str, object]:
        if method not in ALLOWED_METHODS or (method in _QA_ONLY_METHODS and not self._qa_deal_31):
            raise BitrixError("method_denied")
        dispatcher = self._dispatcher
        for attempt in range(1 if method in _MUTATIONS else 3):
            with dispatcher.lock:
                delay = dispatcher.next_start - monotonic()
                if delay > _MAX_RETRY_DELAY:
                    raise BitrixError("retry_delay_exceeded")
                if delay > 0:
                    sleep(delay)
                try:
                    outcome, retry_after, result = self._request(method, body)
                finally:
                    # Measure from completion, which also covers slow connection setup.
                    dispatcher.next_start = monotonic() + 0.5
                if outcome == "ok":
                    return result
                if outcome == "retry":
                    dispatcher.next_start = monotonic() + max(2**attempt, retry_after)
                elif retry_after:
                    dispatcher.next_start = monotonic() + max(0.5, retry_after)
            if outcome != "retry":
                raise BitrixError(outcome)
            if retry_after > _MAX_RETRY_DELAY:
                raise BitrixError("retry_delay_exceeded")
        raise BitrixError("retry_exhausted")

    def _request(
        self, method: str, body: bytes
    ) -> tuple[
        Literal["ok", "retry", "operation_limited", "rejected", "invalid_response"],
        float,
        dict[str, object],
    ]:
        connection = HTTPSConnection(self._host, timeout=5)
        try:
            connection.request(
                "POST",
                f"{self._path}/{method}",
                body=body,
                headers={"Content-Type": "application/json"},
            )
            response = connection.getresponse()
            delay = _retry_after(response.getheader("Retry-After"))
            status = response.status
            if 300 <= status < 400:
                return "rejected", 0, {}
            raw = response.read(_MAX_BODY + 1)
        except TimeoutError:
            return "retry", 0, {}
        except (OSError, HTTPException):
            return "rejected", 0, {}
        finally:
            connection.close()

        if len(raw) > _MAX_BODY:
            return "invalid_response", 0, {}
        try:
            data = json.loads(raw)
        except (ValueError, RecursionError):
            data = None
        error = data.get("error") if isinstance(data, dict) else None
        if error == "OPERATION_TIME_LIMIT":
            return "operation_limited", delay or 300, {}
        if status == 429 or error == "QUERY_LIMIT_EXCEEDED":
            return "retry", delay, {}
        if not 200 <= status < 300 or error is not None:
            return "rejected", 0, {}
        result = data.get("result") if isinstance(data, dict) else None
        if method in (_COMMENT_ADD, _COMMENT_LIST):
            valid = type(result) is int if method == _COMMENT_ADD else isinstance(result, list)
            return ("ok", 0, {"value": result}) if valid else ("invalid_response", 0, {})
        if not isinstance(result, dict):
            return "invalid_response", 0, {}
        return "ok", 0, result
