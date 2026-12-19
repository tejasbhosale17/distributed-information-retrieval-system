from dataclasses import dataclass
import math
import re
from typing import Any
from urllib.parse import urlsplit

import httpx

from .errors import WorkerError

_REVISION = re.compile(r"^[0-9a-f]{40}$")


@dataclass(frozen=True)
class EmbeddingResult:
    model: str
    revision: str
    dimension: int
    vectors: list[list[float]]


class EmbeddingClient:
    def __init__(
        self,
        *,
        base_url: str,
        timeout_seconds: float,
        batch_size: int,
        expected_dimension: int,
    ) -> None:
        _validate_endpoint(base_url)
        if timeout_seconds <= 0 or batch_size < 1 or expected_dimension < 1:
            raise ValueError("Invalid embedding client limits")
        self._base_url = base_url.rstrip("/")
        self._batch_size = batch_size
        self._expected_dimension = expected_dimension
        self._client = httpx.Client(
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=False,
            trust_env=False,
        )

    def close(self) -> None:
        self._client.close()

    def embed_documents(self, texts: list[str]) -> EmbeddingResult:
        info_response = self._client.get(f"{self._base_url}/v1/model")
        info_response.raise_for_status()
        info = info_response.json()
        model = _required_string(info, "model")
        revision = _required_string(info, "revision")
        dimension = info.get("dimension")
        if not _REVISION.fullmatch(revision):
            raise WorkerError(
                "EMBEDDING",
                "INVALID_MODEL_REVISION",
                "Embedding service returned an unpinned model revision",
            )
        if (
            isinstance(dimension, bool)
            or not isinstance(dimension, int)
            or dimension != self._expected_dimension
            or info.get("normalized") is not True
        ):
            raise WorkerError(
                "EMBEDDING",
                "MODEL_DIMENSION_MISMATCH",
                "Embedding service model dimension or normalization does not match configuration",
            )

        vectors: list[list[float]] = []
        for start in range(0, len(texts), self._batch_size):
            response = self._client.post(
                f"{self._base_url}/v1/embeddings/documents",
                json={"texts": texts[start : start + self._batch_size]},
            )
            response.raise_for_status()
            body = response.json()
            if (
                body.get("model") != model
                or body.get("revision") != revision
                or body.get("dimension") != dimension
                or body.get("normalized") is not True
            ):
                raise WorkerError(
                    "EMBEDDING",
                    "MODEL_IDENTITY_CHANGED",
                    "Embedding model identity changed during document processing",
                )
            batch = body.get("embeddings")
            if not isinstance(batch, list) or len(batch) != min(
                self._batch_size, len(texts) - start
            ):
                raise WorkerError(
                    "EMBEDDING",
                    "INVALID_EMBEDDING_BATCH",
                    "Embedding service returned an unexpected batch size",
                )
            vectors.extend(_validate_vectors(batch, dimension))

        return EmbeddingResult(model, revision, dimension, vectors)


def _validate_vectors(value: list[Any], dimension: int) -> list[list[float]]:
    result: list[list[float]] = []
    for vector in value:
        if not isinstance(vector, list) or len(vector) != dimension:
            raise WorkerError(
                "EMBEDDING",
                "INVALID_EMBEDDING_DIMENSION",
                "Embedding service returned an invalid vector dimension",
            )
        numbers: list[float] = []
        for number in vector:
            if isinstance(number, bool) or not isinstance(number, (int, float)):
                raise WorkerError(
                    "EMBEDDING",
                    "INVALID_EMBEDDING_VALUE",
                    "Embedding service returned a non-numeric vector value",
                )
            numeric = float(number)
            if not math.isfinite(numeric):
                raise WorkerError(
                    "EMBEDDING",
                    "INVALID_EMBEDDING_VALUE",
                    "Embedding service returned a non-finite vector value",
                )
            numbers.append(numeric)
        norm = math.sqrt(sum(number * number for number in numbers))
        if abs(norm - 1.0) > 1e-3:
            raise WorkerError(
                "EMBEDDING",
                "INVALID_EMBEDDING_NORM",
                "Embedding service returned a non-normalized vector",
            )
        result.append(numbers)
    return result


def _required_string(value: dict[str, Any], key: str) -> str:
    item = value.get(key)
    if not isinstance(item, str) or not item.strip():
        raise WorkerError(
            "EMBEDDING",
            "INVALID_MODEL_METADATA",
            f"Embedding service returned invalid {key}",
        )
    return item


def _validate_endpoint(value: str) -> None:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("EMBEDDING_SERVICE_URL must be an HTTP(S) base URL")
    if parsed.scheme != "https" and parsed.hostname not in {
        "localhost",
        "127.0.0.1",
        "embedding-service",
    }:
        raise ValueError("Remote embedding services must use HTTPS")
