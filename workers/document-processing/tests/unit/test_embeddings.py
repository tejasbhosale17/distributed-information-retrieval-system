import pytest

from document_worker.embeddings import EmbeddingClient
from document_worker.errors import WorkerError


class FakeResponse:
    def __init__(self, value):
        self._value = value

    def raise_for_status(self):
        return None

    def json(self):
        return self._value


class FakeHttpClient:
    def __init__(self, dimension=3):
        self.dimension = dimension
        self.batches = []

    def get(self, url):
        return FakeResponse(
            {
                "model": "test/model",
                "revision": "a" * 40,
                "dimension": self.dimension,
                "normalized": True,
            }
        )

    def post(self, url, json):
        self.batches.append(json["texts"])
        return FakeResponse(
            {
                "model": "test/model",
                "revision": "a" * 40,
                "dimension": self.dimension,
                "normalized": True,
                "embeddings": [[1.0, 0.0, 0.0] for _ in json["texts"]],
            }
        )

    def close(self):
        pass


def test_batches_and_validates_normalized_vectors(monkeypatch):
    fake = FakeHttpClient()
    monkeypatch.setattr("document_worker.embeddings.httpx.Client", lambda **kwargs: fake)
    client = EmbeddingClient(
        base_url="http://embedding-service:8081",
        timeout_seconds=10,
        batch_size=2,
        expected_dimension=3,
    )

    result = client.embed_documents(["one", "two", "three"])

    assert fake.batches == [["one", "two"], ["three"]]
    assert (result.model, result.revision, result.dimension) == (
        "test/model", "a" * 40, 3
    )
    assert len(result.vectors) == 3


def test_rejects_mismatched_model_dimension(monkeypatch):
    fake = FakeHttpClient(dimension=2)
    monkeypatch.setattr("document_worker.embeddings.httpx.Client", lambda **kwargs: fake)
    client = EmbeddingClient(
        base_url="http://embedding-service:8081",
        timeout_seconds=10,
        batch_size=2,
        expected_dimension=3,
    )

    with pytest.raises(WorkerError, match="dimension"):
        client.embed_documents(["one"])


@pytest.mark.parametrize(
    "url",
    [
        "http://untrusted.example",
        "http://user:password@embedding-service:8081",
        "http://embedding-service:8081/path?token=secret",
    ],
)
def test_rejects_insecure_or_credentialed_embedding_endpoint(url):
    with pytest.raises(ValueError):
        EmbeddingClient(
            base_url=url,
            timeout_seconds=10,
            batch_size=2,
            expected_dimension=3,
        )
