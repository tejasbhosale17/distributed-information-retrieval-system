import pytest

from embedding_service.encoder import ModelInfo
from embedding_service.settings import Settings


class FakeEncoder:
    info = ModelInfo(
        model="test-model",
        revision="a" * 40,
        dimension=3,
        max_sequence_length=128,
    )

    def encode(self, texts: list[str]) -> list[list[float]]:
        return [[1.0, 0.0, 0.0] for _ in texts]


@pytest.fixture
def settings() -> Settings:
    return Settings(
        model="test-model",
        revision="a" * 40,
        expected_dimension=3,
        inference_batch_size=2,
        max_batch_size=4,
        max_text_chars=100,
        cpu_threads=1,
    )


@pytest.fixture
def fake_encoder() -> FakeEncoder:
    return FakeEncoder()
