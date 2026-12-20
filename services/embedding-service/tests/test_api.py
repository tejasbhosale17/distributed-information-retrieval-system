import httpx
import pytest

from embedding_service.api import create_app


def _client(app):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


@pytest.mark.asyncio
async def test_health_model_and_batched_document_embeddings(settings, fake_encoder):
    app = create_app(settings, fake_encoder)
    async with _client(app) as client:
        assert (await client.get("/health/live")).json() == {"status": "alive"}
        assert (await client.get("/health/ready")).status_code == 200
        model = (await client.get("/v1/model")).json()
        assert model["model"] == "test-model"
        assert model["revision"] == "a" * 40
        assert model["dimension"] == 3

        response = await client.post(
            "/v1/embeddings/documents",
            json={"texts": ["first document", "second document"]},
            headers={"X-Correlation-ID": "trace-123"},
        )
        metrics = (await client.get("/metrics")).text
    assert response.status_code == 200
    assert response.headers["X-Correlation-ID"] == "trace-123"
    assert 'route="/v1/embeddings/documents",status="200"' in metrics
    assert len(response.json()["embeddings"]) == 2
    assert response.json()["dimension"] == 3


@pytest.mark.asyncio
async def test_query_embedding_and_invalid_batches(settings, fake_encoder):
    app = create_app(settings, fake_encoder)
    async with _client(app) as client:
        response = await client.post(
            "/v1/embeddings/query",
            json={"text": "a multilingual query"},
        )
        oversized = await client.post(
            "/v1/embeddings/documents",
            json={"texts": ["x"] * 5},
        )
        blank = await client.post(
            "/v1/embeddings/documents",
            json={"texts": [" "]},
        )

    assert response.status_code == 200
    assert response.json()["embedding"] == [1.0, 0.0, 0.0]
    assert oversized.status_code == 413
    assert blank.status_code == 422


@pytest.mark.asyncio
async def test_readiness_is_unavailable_until_model_is_loaded(settings):
    app = create_app(settings)
    async with _client(app) as client:
        assert (await client.get("/health/live")).status_code == 200
        assert (await client.get("/health/ready")).status_code == 503
        assert (
            await client.post("/v1/embeddings/query", json={"text": "hello"})
        ).status_code == 503
