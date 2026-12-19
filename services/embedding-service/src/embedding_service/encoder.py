from dataclasses import dataclass
import logging
import math
import threading
from typing import Protocol

import numpy as np

from .settings import Settings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ModelInfo:
    model: str
    revision: str
    dimension: int
    max_sequence_length: int
    normalized: bool = True


class Encoder(Protocol):
    info: ModelInfo

    def encode(self, texts: list[str]) -> list[list[float]]: ...


class SentenceTransformerEncoder:
    def __init__(self, settings: Settings) -> None:
        log.info(
            "Loading embedding model",
            extra={"model": settings.model, "revision": settings.revision, "device": "cpu"},
        )
        import torch
        from sentence_transformers import SentenceTransformer

        torch.set_num_threads(settings.cpu_threads)
        torch.set_num_interop_threads(settings.cpu_threads)
        log.info("Embedding runtime configured", extra={"cpu_threads": settings.cpu_threads})
        model = SentenceTransformer(
            settings.model,
            revision=settings.revision,
            device="cpu",
        )
        log.info("Embedding model weights loaded")
        dimension = model.get_sentence_embedding_dimension()
        if dimension != settings.expected_dimension:
            raise ValueError(
                f"Model output dimension {dimension} does not match configured "
                f"dimension {settings.expected_dimension}"
            )
        self._model = model
        self._batch_size = settings.inference_batch_size
        self._lock = threading.Lock()
        self.info = ModelInfo(
            model=settings.model,
            revision=settings.revision,
            dimension=dimension,
            max_sequence_length=model.max_seq_length,
        )
        log.info(
            "Embedding model loaded",
            extra={
                "model": self.info.model,
                "revision": self.info.revision,
                "dimension": self.info.dimension,
                "max_sequence_length": self.info.max_sequence_length,
                "device": "cpu",
                "cpu_threads": settings.cpu_threads,
            },
        )

    def encode(self, texts: list[str]) -> list[list[float]]:
        with self._lock:
            vectors = self._model.encode(
                texts,
                batch_size=self._batch_size,
                show_progress_bar=False,
                convert_to_numpy=True,
                normalize_embeddings=True,
            )
        matrix = np.asarray(vectors, dtype=np.float32)
        if matrix.shape != (len(texts), self.info.dimension):
            raise RuntimeError("Model returned an unexpected embedding shape")
        if not np.isfinite(matrix).all():
            raise RuntimeError("Model returned a non-finite embedding value")
        for vector in matrix:
            norm = float(np.linalg.norm(vector))
            if not math.isfinite(norm) or abs(norm - 1.0) > 1e-3:
                raise RuntimeError("Model returned a non-normalized embedding")
        return matrix.tolist()
