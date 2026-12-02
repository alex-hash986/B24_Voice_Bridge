"""Load trusted application scope and optional local listener settings."""

import re
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .core.contracts import Scope, ScopeId

_HOST = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
_PATH = re.compile(r"/rest/[1-9][0-9]*/[A-Za-z0-9_-]+/?")


class Settings(BaseSettings):
    """Trusted environment settings, with an optional HTTPS webhook credential."""

    model_config = SettingsConfigDict(
        env_prefix="B24VB_",
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )

    tenant_id: ScopeId = "demo-tenant"
    portal_id: ScopeId = "demo-portal"
    local_host: Literal["127.0.0.1"] = "127.0.0.1"
    local_port: int | None = Field(default=None, ge=1, le=65535)
    webhook_base: SecretStr | None = Field(default=None, exclude=True)

    @field_validator("webhook_base")
    @classmethod
    def validate_webhook(cls, value: SecretStr | None) -> SecretStr | None:
        """Constrain the credential to HTTPS and the webhook base path."""
        if value is None:
            return None
        raw = value.get_secret_value()
        parsed = urlsplit(raw)
        if (
            not raw.isascii()
            or any(ord(char) <= 32 for char in raw)
            or parsed.scheme != "https"
            or not _HOST.fullmatch(parsed.netloc.lower())
            or not _PATH.fullmatch(parsed.path)
            or "?" in raw
            or "#" in raw
        ):
            raise ValueError("invalid HTTPS webhook base")
        return SecretStr(f"https://{parsed.netloc.lower()}{parsed.path.rstrip('/')}")

    @property
    def scope(self) -> Scope:
        """Build the scope used by application entry points."""
        return Scope(tenant_id=self.tenant_id, portal_id=self.portal_id)


def load_settings() -> Settings:
    """Read environment configuration and expose a fixed error message."""
    try:
        return Settings()
    except ValidationError:
        pass
    raise ValueError("invalid B24VB configuration")
