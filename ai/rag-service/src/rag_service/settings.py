import ipaddress
import math
import os
from dataclasses import dataclass, field
from urllib.parse import urlsplit


def _url(value: str, *, local_only: bool = False) -> str:
    parts = urlsplit(value)
    if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username
            or parts.password or parts.query or parts.fragment):
        raise ValueError("Invalid dependency URL")
    try:
        loopback = parts.hostname.lower() == "localhost" or ipaddress.ip_address(parts.hostname).is_loopback
    except ValueError:
        loopback = parts.hostname.lower() == "localhost"
    if (parts.scheme == "http" and not loopback) or (local_only and not loopback):
        raise ValueError("Dependency URL must use HTTPS remotely; local provider must be loopback")
    try:
        parts.port
    except ValueError as exc:
        raise ValueError("Invalid dependency URL port") from exc
    return value.rstrip("/")


@dataclass(frozen=True)
class Settings:
    search_url: str = "http://localhost:8080"
    provider: str = "local"
    provider_url: str = "http://localhost:11434/v1"
    provider_model: str = "llama3.2"
    provider_api_key: str = field(default="", repr=False)
    search_timeout: float = 10.0
    provider_timeout: float = 60.0
    max_context_tokens: int = 3000
    max_sources: int = 5
    min_sources: int = 1
    max_excerpt_bytes: int = 2000
    max_output_tokens: int = 512

    def __post_init__(self) -> None:
        if self.provider not in {"local", "external"}:
            raise ValueError("RAG_PROVIDER must be local or external")
        _url(self.search_url)
        _url(self.provider_url, local_only=self.provider == "local")
        if self.provider == "external" and (not self.provider_api_key or urlsplit(self.provider_url).scheme != "https"):
            raise ValueError("External provider requires HTTPS and an API key")
        if not self.provider_model.strip():
            raise ValueError("Provider model is required")
        if not all(math.isfinite(x) and 0 < x <= 300 for x in (self.search_timeout, self.provider_timeout)):
            raise ValueError("Timeouts must be between 0 and 300 seconds")
        if not (1 <= self.max_context_tokens <= 16000 and 1 <= self.max_sources <= 100
                and 1 <= self.min_sources <= self.max_sources and 1 <= self.max_excerpt_bytes <= 16000
                and 1 <= self.max_output_tokens <= 4096):
            raise ValueError("Invalid RAG limits")

    @classmethod
    def from_environment(cls) -> "Settings":
        provider = os.getenv("RAG_PROVIDER", "local")
        url = os.getenv("RAG_PROVIDER_URL", "")
        if provider == "external" and not url:
            raise ValueError("RAG_PROVIDER_URL must be explicitly configured for external providers")
        return cls(
            search_url=os.getenv("RAG_SEARCH_URL", "http://localhost:8080"),
            provider=provider,
            provider_url=url or "http://localhost:11434/v1",
            provider_model=os.getenv("RAG_PROVIDER_MODEL", "llama3.2"),
            provider_api_key=os.getenv("RAG_PROVIDER_API_KEY", ""),
            search_timeout=float(os.getenv("RAG_SEARCH_TIMEOUT_SECONDS", "10")),
            provider_timeout=float(os.getenv("RAG_PROVIDER_TIMEOUT_SECONDS", "60")),
            max_context_tokens=int(os.getenv("RAG_MAX_CONTEXT_TOKENS", "3000")),
            max_sources=int(os.getenv("RAG_MAX_SOURCES", "5")),
            min_sources=int(os.getenv("RAG_MIN_SOURCES", "1")),
            max_excerpt_bytes=int(os.getenv("RAG_MAX_EXCERPT_BYTES", "2000")),
            max_output_tokens=int(os.getenv("RAG_MAX_OUTPUT_TOKENS", "512")),
        )
