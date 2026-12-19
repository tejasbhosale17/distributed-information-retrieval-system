from dataclasses import dataclass
import os
import re

DEFAULT_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
DEFAULT_REVISION = "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
_REVISION = re.compile(r"^[0-9a-f]{40}$")


@dataclass(frozen=True)
class Settings:
    model: str
    revision: str
    expected_dimension: int
    inference_batch_size: int
    max_batch_size: int
    max_text_chars: int
    cpu_threads: int

    @classmethod
    def from_environment(cls) -> "Settings":
        settings = cls(
            model=os.getenv("EMBEDDING_MODEL", DEFAULT_MODEL),
            revision=os.getenv("EMBEDDING_MODEL_REVISION", DEFAULT_REVISION),
            expected_dimension=_integer("EMBEDDING_DIMENSION", 384),
            inference_batch_size=_integer("EMBEDDING_BATCH_SIZE", 16),
            max_batch_size=_integer("EMBEDDING_MAX_BATCH_SIZE", 64),
            max_text_chars=_integer("EMBEDDING_MAX_TEXT_CHARS", 16000),
            cpu_threads=_integer("EMBEDDING_CPU_THREADS", 2),
        )
        if not settings.model.strip() or any(ch.isspace() for ch in settings.model):
            raise ValueError("EMBEDDING_MODEL must be a non-empty model identifier")
        if not _REVISION.fullmatch(settings.revision):
            raise ValueError("EMBEDDING_MODEL_REVISION must be a 40-character commit SHA")
        if settings.expected_dimension < 1:
            raise ValueError("EMBEDDING_DIMENSION must be positive")
        if not 1 <= settings.inference_batch_size <= settings.max_batch_size <= 256:
            raise ValueError(
                "Embedding batch sizes must satisfy 1 <= batch <= max batch <= 256"
            )
        if settings.max_text_chars < 1:
            raise ValueError("EMBEDDING_MAX_TEXT_CHARS must be positive")
        if not 1 <= settings.cpu_threads <= 64:
            raise ValueError("EMBEDDING_CPU_THREADS must be between 1 and 64")
        return settings


def _integer(name: str, default: int) -> int:
    value = os.getenv(name)
    try:
        return default if value is None else int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


