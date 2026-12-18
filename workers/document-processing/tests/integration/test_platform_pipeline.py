import asyncio
import json
import os
import uuid

import httpx
import pytest
from aiokafka import AIOKafkaConsumer


pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_java_ingestion_reaches_processed_document_event():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    api_url = os.getenv("PLATFORM_API_URL")
    token = os.getenv("PLATFORM_API_TOKEN")
    if not bootstrap or not api_url or not token:
        pytest.skip(
            "Set KAFKA_BOOTSTRAP_SERVERS, PLATFORM_API_URL and PLATFORM_API_TOKEN "
            "with the Compose worker and Java ingestion service running"
        )

    group_id = f"document-worker-e2e-{uuid.uuid4()}"
    consumer = AIOKafkaConsumer(
        "document.processing.completed.v1",
        bootstrap_servers=bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="latest",
    )
    await consumer.start()
    try:
        deadline = asyncio.get_running_loop().time() + 15
        while not consumer.assignment():
            if asyncio.get_running_loop().time() >= deadline:
                pytest.fail("Kafka output consumer did not receive a partition assignment")
            await asyncio.sleep(0.1)
        consumer.seek_to_end(*consumer.assignment())

        content = (
            "Distributed information retrieval validates ingestion, "
            "document processing, normalization, tokenization and chunking."
        )
        headers = {
            "Authorization": f"Bearer {token}",
            "Idempotency-Key": f"pytest-{uuid.uuid4()}",
        }
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.post(
                f"{api_url.rstrip('/')}/api/v1/documents",
                headers=headers,
                json={
                    "title": "Pytest ingestion pipeline",
                    "source": "integration-test",
                    "mimeType": "text/plain",
                    "languageHint": "en",
                    "content": content,
                },
            )
        assert response.status_code == 202, response.text
        accepted = response.json()

        deadline = asyncio.get_running_loop().time() + 60
        while asyncio.get_running_loop().time() < deadline:
            try:
                message = await asyncio.wait_for(consumer.getone(), timeout=1)
            except asyncio.TimeoutError:
                continue
            envelope = json.loads(message.value)
            if (
                envelope.get("documentId") == accepted["documentId"]
                and envelope.get("documentVersion") == accepted["version"]
            ):
                assert envelope["eventType"] == "DocumentProcessingCompleted"
                assert envelope["payload"]["chunkCount"] >= 1
                assert envelope["payload"]["chunkIds"]
                assert envelope["payload"]["language"] == "en"
                assert envelope["contentHash"]
                return
        pytest.fail(
            f"No processed event observed for document {accepted['documentId']} "
            f"version {accepted['version']}"
        )
    finally:
        await consumer.stop()
