import os
import time

import numpy as np
import pytest

from embedding_service.encoder import SentenceTransformerEncoder
from embedding_service.settings import Settings

pytestmark = pytest.mark.model


@pytest.mark.skipif(
    os.getenv("RUN_MODEL_SMOKE_TEST") != "1",
    reason="set RUN_MODEL_SMOKE_TEST=1 to download/load the pinned model",
)
def test_pinned_model_generates_normalized_multilingual_vectors():
    settings = Settings.from_environment()
    encoder = SentenceTransformerEncoder(settings)
    texts = [
        "Distributed information retrieval systems index documents.",
        "Les systèmes distribués indexent des documents.",
    ]

    started = time.perf_counter()
    vectors = np.asarray(encoder.encode(texts), dtype=np.float32)
    elapsed = time.perf_counter() - started

    assert vectors.shape == (2, 384)
    assert np.isfinite(vectors).all()
    assert np.allclose(np.linalg.norm(vectors, axis=1), 1.0, atol=1e-3)
    assert elapsed > 0
    print(
        f"model={encoder.info.model} revision={encoder.info.revision} "
        f"dimension={encoder.info.dimension} batch={len(texts)} "
        f"elapsed_seconds={elapsed:.4f}"
    )
