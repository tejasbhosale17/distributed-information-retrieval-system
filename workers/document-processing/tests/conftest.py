import hashlib
import json
from types import SimpleNamespace
import uuid

import pytest

from document_worker.settings import Settings
from document_worker.embeddings import EmbeddingResult
from document_worker.pipeline import handle_record as _handle_record


class FakeEmbeddingClient:
    def embed_documents(self, texts: list[str]) -> EmbeddingResult:
        return EmbeddingResult(
            model="test/multilingual-model",
            revision="a" * 40,
            dimension=384,
            vectors=[[1.0] + [0.0] * 383 for _ in texts],
        )


async def handle_record(*args, **kwargs):
    kwargs.setdefault("embedding_client", FakeEmbeddingClient())
    return await _handle_record(*args, **kwargs)


@pytest.fixture
def worker_settings() -> Settings:
    return Settings(
        kafka_bootstrap_servers="localhost:9094",
        input_topic="document.ingestion.requested.v1",
        output_topic="document.processing.completed.v1",
        dead_letter_topic="document.processing.dlq.v1",
        consumer_group="document-worker-tests",
        database_host="localhost",
        database_port=5432,
        database_name="retrieval",
        database_user="retrieval",
        database_password="test",
        s3_endpoint="http://localhost:9000",
        s3_bucket="documents",
        s3_region="us-east-1",
        s3_access_key="test",
        s3_secret_key="test",
        max_attempts=3,
        max_document_bytes=1024 * 1024,
        max_extracted_chars=1_000_000,
        max_tokens_per_document=100_000,
        max_pdf_pages=100,
        chunk_tokens=5,
        chunk_overlap_tokens=1,
        simhash_distance=3,
        embedding_service_url="http://embedding-service:8081",
        embedding_request_timeout_seconds=60,
        embedding_batch_size=32,
        embedding_dimension=384,
    )


def build_ingestion_record(
    content: bytes,
    *,
    mime_type: str = "text/plain",
    document_id: uuid.UUID | None = None,
    document_version: int = 1,
    event_id: uuid.UUID | None = None,
    operation: str = "UPSERT",
) -> SimpleNamespace:
    document_id = document_id or uuid.uuid4()
    event_id = event_id or uuid.uuid4()
    envelope = {
        "schemaVersion": "1.0",
        "eventId": str(event_id),
        "eventType": "DocumentIngestionRequested",
        "occurredAt": "2026-12-18T00:00:00Z",
        "producer": "platform-api",
        "correlationId": "corr-1",
        "documentId": str(document_id),
        "documentVersion": document_version,
        "contentHash": hashlib.sha256(content).hexdigest(),
        "jobId": str(uuid.uuid4()),
        "payload": {
            "operation": operation,
            "title": "Test document",
            "source": "tests",
            "sourceUri": None,
            "mimeType": mime_type,
            "languageHint": "en",
            "objectStorageKey": f"documents/{document_id}/{document_version}/raw",
            "metadata": {},
            "requestedAt": "2026-12-18T00:00:00Z",
        },
    }
    return SimpleNamespace(
        topic="document.ingestion.requested.v1",
        partition=0,
        offset=1,
        key=str(document_id).encode(),
        value=json.dumps(envelope).encode(),
        document_id=document_id,
        envelope=envelope,
    )
