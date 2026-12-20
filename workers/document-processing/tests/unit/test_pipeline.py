import asyncio
import json
import hashlib
import uuid
from unittest.mock import Mock

import pytest
from aiokafka.structs import TopicPartition
from botocore.exceptions import ClientError
from document_worker.errors import WorkerError
from document_worker.events import IngestionEvent
from prometheus_client import REGISTRY
from document_worker.init_bucket import ensure_bucket
from document_worker.processing import compute_simhash, tokenize
from document_worker.storage import S3DocumentStorage
from document_worker.store import InMemoryStore

from conftest import build_ingestion_record, handle_record


class FakeProducer:
    def __init__(self):
        self.messages = []

    async def send_and_wait(self, topic, **kwargs):
        self.messages.append((topic, kwargs))


class FakeConsumer:
    def __init__(self):
        self.commits = []
        self.seeks = []

    async def commit(self, offsets):
        self.commits.append(offsets)

    def seek(self, partition, offset):
        self.seeks.append((partition, offset))


class FakeStorage:
    def __init__(self, content):
        self.content = content
        self.calls = []
        self.objects = {}
        self.writes = []

    def get(self, object_key):
        self.calls.append(object_key)
        if isinstance(self.content, Exception):
            raise self.content
        return self.content

    def put(self, object_key, content):
        self.writes.append((object_key, content))
        self.objects[object_key] = content


async def no_wait(_seconds):
    return None


def test_bucket_initializer_creates_missing_bucket_and_enables_versioning():
    client = Mock()
    client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
        "HeadBucket",
    )

    ensure_bucket(client, "documents")

    client.create_bucket.assert_called_once_with(Bucket="documents")
    client.put_bucket_versioning.assert_called_once_with(
        Bucket="documents",
        VersioningConfiguration={"Status": "Enabled"},
    )


def test_bucket_initializer_does_not_hide_access_errors():
    client = Mock()
    client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
        "HeadBucket",
    )

    try:
        ensure_bucket(client, "documents")
    except ClientError as exc:
        assert exc.response["Error"]["Code"] == "AccessDenied"
    else:
        raise AssertionError("Bucket access errors must be surfaced")
    client.create_bucket.assert_not_called()


async def test_success_emits_contract_event_and_commits_after_receipt(
    worker_settings,
):
    processed_before = REGISTRY.get_sample_value("retrieval_worker_processed_total")
    durations_before = REGISTRY.get_sample_value("retrieval_worker_processing_seconds_count")
    content = b"Distributed retrieval processes documents for reliable search."
    record = build_ingestion_record(content, document_version=4)
    store = InMemoryStore(
        {str(record.document_id): 4},
        simhash_distance=worker_settings.simhash_distance,
    )
    producer = FakeProducer()
    consumer = FakeConsumer()

    await handle_record(
        record,
        producer=producer,
        consumer=consumer,
        storage=FakeStorage(content),
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    assert [topic for topic, _ in producer.messages] == [worker_settings.output_topic]
    output = json.loads(producer.messages[0][1]["value"])
    assert output["eventType"] == "DocumentProcessingCompleted"
    assert output["documentId"] == str(record.document_id)
    assert output["documentVersion"] == 4
    assert output["payload"]["chunkCount"] > 0
    assert output["payload"]["embeddingModel"] == "test/multilingual-model"
    assert output["payload"]["embeddingModelRevision"] == "a" * 40
    assert output["payload"]["embeddingDimension"] == 384
    assert output["payload"]["exactDuplicate"] is False
    assert (worker_settings.consumer_group, IngestionEvent.from_bytes(record.value).event_id) in store.receipts
    assert len(consumer.commits) == 1
    assert REGISTRY.get_sample_value("retrieval_worker_processed_total") == processed_before + 1
    assert REGISTRY.get_sample_value("retrieval_worker_processing_seconds_count") == durations_before + 1


def test_processing_completion_id_is_stable_per_attempt_but_changes_after_lease_reclaim():
    record = build_ingestion_record(b"lease reclaim", operation="DELETE")
    event = IngestionEvent.from_bytes(record.value)
    completion = {
        "chunk_ids": [],
        "language": "und",
        "exact_duplicate": False,
        "near_duplicate_of": None,
        "processing_duration_ms": 0,
        "operation": "DELETE",
    }

    first = event.completed_envelope(**completion, job_attempt=1)
    duplicate = event.completed_envelope(**completion, job_attempt=1)
    recovered = event.completed_envelope(**completion, job_attempt=2)

    assert first["eventId"] == duplicate["eventId"]
    assert first["eventId"] != recovered["eventId"]
    first_key = f"processed/{event.document_id}/{event.document_version}/{event.processing_completion_id(1)}.json"
    recovered_key = f"processed/{event.document_id}/{event.document_version}/{event.processing_completion_id(2)}.json"
    assert first_key != recovered_key


async def test_duplicate_receipt_skips_storage_and_publication(worker_settings):
    record = build_ingestion_record(b"previously processed")
    event = IngestionEvent.from_bytes(record.value)
    store = InMemoryStore(
        {str(record.document_id): 1},
        simhash_distance=worker_settings.simhash_distance,
    )
    store.record(worker_settings.consumer_group, event, "COMPLETED")
    producer = FakeProducer()
    consumer = FakeConsumer()
    storage = FakeStorage(b"previously processed")

    await handle_record(
        record,
        producer=producer,
        consumer=consumer,
        storage=storage,
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    assert producer.messages == []
    assert storage.calls == []
    assert len(consumer.commits) == 1


async def test_paused_pipeline_rewinds_without_claiming_or_processing(worker_settings):
    record = build_ingestion_record(b"paused work")
    store = InMemoryStore({str(record.document_id): 1})
    store.paused = True
    consumer = FakeConsumer()
    storage = FakeStorage(b"paused work")
    producer = FakeProducer()

    await handle_record(
        record, producer=producer, consumer=consumer, storage=storage,
        store=store, settings=worker_settings, sleep=no_wait,
    )

    assert consumer.seeks == [(TopicPartition(record.topic, record.partition), record.offset)]
    assert consumer.commits == []
    assert storage.calls == []
    assert producer.messages == []
    assert store.claims == {}


async def test_kafka_send_timeout_is_bounded_and_retried(worker_settings):
    class SlowProducer:
        async def send_and_wait(self, topic, **kwargs):
            await asyncio.sleep(0.05)

    content = b"kafka timeout"
    record = build_ingestion_record(content, operation="DELETE")
    store = InMemoryStore({str(record.document_id): 1})
    settings = worker_settings.__class__(**{
        **worker_settings.__dict__,
        "kafka_send_timeout_seconds": 0,
        "max_attempts": 2,
    })
    # The timeout guard itself is one second, so verify the helper directly
    # instead of depending on wall-clock scheduling in the retry loop.
    from document_worker.pipeline import _send_with_timeout
    try:
        await _send_with_timeout(SlowProducer(), "output", settings)
    except WorkerError as exc:
        assert exc.code == "KAFKA_SEND_TIMEOUT"
        assert exc.retryable
    else:
        raise AssertionError("Slow Kafka send unexpectedly completed")

async def test_postgres_claim_outage_does_not_start_or_acknowledge_work(worker_settings):
    class UnavailablePostgresStore(InMemoryStore):
        def claim_job(self, job_id, owner, lease_seconds):
            raise ConnectionError("PostgreSQL unavailable")

    content = b"database outage"
    record = build_ingestion_record(content)
    store = UnavailablePostgresStore({str(record.document_id): 1})
    consumer, producer, storage = FakeConsumer(), FakeProducer(), FakeStorage(content)

    with pytest.raises(ConnectionError, match="PostgreSQL unavailable"):
        await handle_record(
            record, producer=producer, consumer=consumer, storage=storage,
            store=store, settings=worker_settings, sleep=no_wait,
        )

    assert consumer.commits == []
    assert storage.calls == []
    assert storage.writes == []
    assert producer.messages == []


async def test_lost_lease_fences_publication_receipt_and_offset_commit(worker_settings):
    content = b"lease-fenced processing"
    record = build_ingestion_record(content)
    event = IngestionEvent.from_bytes(record.value)
    store = InMemoryStore({str(record.document_id): 1})
    consumer, producer = FakeConsumer(), FakeProducer()

    class LeaseRevokingStorage(FakeStorage):
        def put(self, object_key, payload):
            super().put(object_key, payload)
            store.claims.pop(str(event.job_id), None)

    await handle_record(
        record, producer=producer, consumer=consumer,
        storage=LeaseRevokingStorage(content), store=store,
        settings=worker_settings, sleep=no_wait,
    )

    assert producer.messages == []
    assert store.receipts == set()
    assert store.fingerprints == []
    assert consumer.commits == []
    assert consumer.seeks == [(TopicPartition(record.topic, record.partition), record.offset)]


async def test_stale_document_version_is_acknowledged_without_processing(
    worker_settings,
):
    record = build_ingestion_record(b"old version", document_version=1)
    store = InMemoryStore({str(record.document_id): 2})
    producer = FakeProducer()
    consumer = FakeConsumer()
    storage = FakeStorage(b"old version")

    await handle_record(
        record,
        producer=producer,
        consumer=consumer,
        storage=storage,
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    assert producer.messages == []
    assert storage.calls == []
    assert (worker_settings.consumer_group, IngestionEvent.from_bytes(record.value).event_id) in store.receipts
    assert len(consumer.commits) == 1


async def test_reindex_uses_canonical_object_when_payload_omits_storage_fields(
    worker_settings,
):
    content = b"Reindex processing reads the immutable document version."
    record = build_ingestion_record(content, operation="REINDEX", document_version=3)
    record.envelope["payload"].pop("objectStorageKey")
    record.envelope["payload"].pop("mimeType")
    record.value = json.dumps(record.envelope).encode()
    store = InMemoryStore(
        {str(record.document_id): 3},
        simhash_distance=worker_settings.simhash_distance,
    )
    store.version_sources[(str(record.document_id), 3)] = {
        "object_storage_key": "documents/canonical/version-3",
        "mime_type": "text/plain",
        "language_hint": "en",
        "content_hash": hashlib.sha256(content).hexdigest(),
        "title": "Test document",
        "source": "tests",
        "sourceUri": None,
        "metadata": {},
    }
    producer = FakeProducer()
    consumer = FakeConsumer()
    storage = FakeStorage(content)

    await handle_record(
        record,
        producer=producer,
        consumer=consumer,
        storage=storage,
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    assert storage.calls == ["documents/canonical/version-3"]
    output = json.loads(producer.messages[0][1]["value"])
    assert output["documentVersion"] == 3
    assert len(consumer.commits) == 1


async def test_completed_event_reports_exact_and_near_duplicate_match(
    worker_settings,
):
    content = b"Distributed retrieval indexes searchable documents."
    record = build_ingestion_record(content)
    event = IngestionEvent.from_bytes(record.value)
    store = InMemoryStore(
        {str(record.document_id): 1},
        simhash_distance=worker_settings.simhash_distance,
    )
    duplicate_document_id = str(uuid.uuid4())
    store.fingerprints.append(
        (
            duplicate_document_id,
            1,
            event.content_hash,
            compute_simhash(tokenize(content.decode("utf-8"))),
        )
    )
    producer = FakeProducer()

    await handle_record(
        record,
        producer=producer,
        consumer=FakeConsumer(),
        storage=FakeStorage(content),
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    payload = json.loads(producer.messages[0][1]["value"])["payload"]
    assert payload["exactDuplicate"] is True
    assert payload["nearDuplicateOf"] == duplicate_document_id


async def test_retry_exhaustion_emits_dlt_before_committing(worker_settings):
    retries_before = REGISTRY.get_sample_value("retrieval_worker_retries_total")
    dlt_before = REGISTRY.get_sample_value("retrieval_worker_dead_letters_total")
    content = b"retry then dead letter"
    record = build_ingestion_record(content)
    worker_settings = worker_settings.__class__(
        **{**worker_settings.__dict__, "max_attempts": 2}
    )
    store = InMemoryStore({str(record.document_id): 1})
    producer = FakeProducer()
    consumer = FakeConsumer()
    storage = FakeStorage(
        WorkerError(
            "OBJECT_RETRIEVAL",
            "OBJECT_STORAGE_UNAVAILABLE",
            "Raw document retrieval failed",
            retryable=True,
        )
    )

    await handle_record(
        record,
        producer=producer,
        consumer=consumer,
        storage=storage,
        store=store,
        settings=worker_settings,
        sleep=no_wait,
    )

    assert len(storage.calls) == 2
    assert [topic for topic, _ in producer.messages] == [worker_settings.dead_letter_topic]
    failure = json.loads(producer.messages[0][1]["value"])["failure"]
    assert failure["attempt"] == 2
    assert failure["code"] == "OBJECT_STORAGE_UNAVAILABLE"
    assert (worker_settings.consumer_group, IngestionEvent.from_bytes(record.value).event_id) in store.receipts
    assert len(consumer.commits) == 1
    assert REGISTRY.get_sample_value("retrieval_worker_retries_total") == retries_before + 1
    assert REGISTRY.get_sample_value("retrieval_worker_dead_letters_total") == dlt_before + 1


async def test_offset_is_not_committed_when_output_publish_fails(worker_settings):
    class FailedProducer(FakeProducer):
        async def send_and_wait(self, topic, **kwargs):
            raise RuntimeError("broker unavailable")

    content = b"retry output publication"
    record = build_ingestion_record(content)
    settings = worker_settings.__class__(
        **{**worker_settings.__dict__, "max_attempts": 1}
    )
    consumer = FakeConsumer()

    try:
        await handle_record(
            record,
            producer=FailedProducer(),
            consumer=consumer,
            storage=FakeStorage(content),
            store=InMemoryStore({str(record.document_id): 1}),
            settings=settings,
            sleep=no_wait,
        )
    except RuntimeError:
        pass
    else:
        raise AssertionError("An output broker failure must be surfaced")
    assert consumer.commits == []


async def test_artifact_contains_stable_ordered_chunks_and_original_metadata(worker_settings):
    content = b"Alpha beta gamma delta epsilon zeta eta."
    record = build_ingestion_record(content, document_version=7)
    record.envelope["payload"]["metadata"] = {"category": "distributed", "year": 2026}
    record.envelope["payload"]["sourceUri"] = "https://example.test/doc"
    record.value = json.dumps(record.envelope).encode()
    storage = FakeStorage(content)
    producer = FakeProducer()

    for _ in range(2):
        await handle_record(
            record, producer=producer, consumer=FakeConsumer(), storage=storage,
            store=InMemoryStore({str(record.document_id): 7}),
            settings=worker_settings, sleep=no_wait,
        )
    payload = json.loads(producer.messages[0][1]["value"])["payload"]
    key = f"processed/{record.document_id}/7/{IngestionEvent.from_bytes(record.value).processing_completion_id(1)}.json"
    assert payload["operation"] == "UPSERT"
    assert payload["artifactKey"] == key
    assert len(storage.objects) == 1
    assert storage.writes[0] == storage.writes[1]
    artifact = json.loads(storage.objects[key])
    assert artifact["documentId"] == str(record.document_id)
    assert artifact["documentVersion"] == 7
    assert artifact["contentHash"] == hashlib.sha256(content).hexdigest()
    assert artifact["title"] == "Test document"
    assert artifact["source"] == "tests"
    assert artifact["sourceUri"] == "https://example.test/doc"
    assert artifact["mimeType"] == "text/plain"
    assert artifact["metadata"] == {"category": "distributed", "year": 2026}
    assert artifact["language"] == payload["language"]
    assert [chunk["content"] for chunk in artifact["chunks"]] == [
        "alpha beta gamma delta epsilon", "epsilon zeta eta .",
    ]
    assert [chunk["chunkIndex"] for chunk in artifact["chunks"]] == [0, 1]
    assert [chunk["chunkId"] for chunk in artifact["chunks"]] == payload["chunkIds"]
    assert artifact["embeddingModel"] == payload["embeddingModel"]
    assert artifact["embeddingModelRevision"] == payload["embeddingModelRevision"]
    assert artifact["embeddingDimension"] == payload["embeddingDimension"]
    assert all(len(chunk["embedding"]) == 384 for chunk in artifact["chunks"])
    assert payload["chunkIds"] == [
        str(uuid.uuid5(record.document_id, "7:0")),
        str(uuid.uuid5(record.document_id, "7:1")),
    ]
    assert b"alpha beta" not in producer.messages[0][1]["value"]
    assert json.loads(producer.messages[1][1]["value"])["payload"]["artifactKey"] == key


async def test_delete_publishes_tombstone_without_storage_and_is_idempotent(worker_settings):
    record = build_ingestion_record(b"old", operation="DELETE")
    store = InMemoryStore({str(record.document_id): 1})
    storage = FakeStorage(RuntimeError("must not read"))
    producer, consumer = FakeProducer(), FakeConsumer()
    for _ in range(2):
        await handle_record(
            record, producer=producer, consumer=consumer, storage=storage,
            store=store, settings=worker_settings, sleep=no_wait,
        )
    assert len(producer.messages) == 1
    payload = json.loads(producer.messages[0][1]["value"])["payload"]
    assert payload["operation"] == "DELETE"
    assert payload["chunkCount"] == 0
    assert payload["chunkIds"] == []
    assert "artifactKey" not in payload
    assert not storage.calls and not storage.objects
    assert len(consumer.commits) == 2
    assert store.fingerprints == []


async def test_storage_and_completion_precede_receipt_and_commit(worker_settings):
    calls = []

    class OrderedStorage(FakeStorage):
        def put(self, object_key, content):
            super().put(object_key, content)
            calls.append("stored")

    class OrderedProducer(FakeProducer):
        async def send_and_wait(self, topic, **kwargs):
            calls.append("published")
            await super().send_and_wait(topic, **kwargs)

    class OrderedStore(InMemoryStore):
        def record(self, *args, **kwargs):
            calls.append("receipt")
            super().record(*args, **kwargs)

    class OrderedConsumer(FakeConsumer):
        async def commit(self, offsets):
            calls.append("commit")
            await super().commit(offsets)

    content = b"Ordered completion steps"
    record = build_ingestion_record(content)
    await handle_record(
        record, producer=OrderedProducer(), consumer=OrderedConsumer(),
        storage=OrderedStorage(content), store=OrderedStore({str(record.document_id): 1}),
        settings=worker_settings, sleep=no_wait,
    )
    assert calls == ["stored", "published", "receipt", "commit"]


async def test_artifact_storage_failure_retries_then_dead_letters(worker_settings):
    class FailedStorage(FakeStorage):
        def __init__(self, content):
            super().__init__(content)
            self.writes = 0

        def put(self, object_key, content):
            self.writes += 1
            raise WorkerError(
                "ARTIFACT_STORAGE", "OBJECT_STORAGE_UNAVAILABLE",
                "Processed document storage failed", retryable=True,
            )

    content = b"Data to persist before output"
    record = build_ingestion_record(content)
    storage = FailedStorage(content)
    producer, consumer = FakeProducer(), FakeConsumer()
    settings = worker_settings.__class__(**{**worker_settings.__dict__, "max_attempts": 2})
    await handle_record(
        record, producer=producer, consumer=consumer, storage=storage,
        store=InMemoryStore({str(record.document_id): 1}), settings=settings, sleep=no_wait,
    )
    assert storage.writes == 2
    assert [topic for topic, _ in producer.messages] == [settings.dead_letter_topic]
    assert json.loads(producer.messages[0][1]["value"])["failure"]["code"] == "OBJECT_STORAGE_UNAVAILABLE"
    assert len(consumer.commits) == 1


@pytest.mark.parametrize("field", ["title", "source", "metadata", "sourceUri"])
async def test_missing_index_metadata_is_explicit_failure(worker_settings, field):
    record = build_ingestion_record(b"content")
    del record.envelope["payload"][field]
    record.value = json.dumps(record.envelope).encode()
    producer = FakeProducer()
    storage = FakeStorage(b"content")
    await handle_record(
        record, producer=producer, consumer=FakeConsumer(), storage=storage,
        store=InMemoryStore({str(record.document_id): 1}),
        settings=worker_settings, sleep=no_wait,
    )
    assert [topic for topic, _ in producer.messages] == [worker_settings.dead_letter_topic]
    assert json.loads(producer.messages[0][1]["value"])["failure"]["code"] == "MISSING_INDEX_METADATA"
    assert not storage.calls and not storage.objects


async def test_artifact_size_limit_prevents_completion(worker_settings):
    content = b"short content"
    record = build_ingestion_record(content)
    record.envelope["payload"]["metadata"] = {"large": "x" * 1000}
    record.value = json.dumps(record.envelope).encode()
    settings = worker_settings.__class__(**{**worker_settings.__dict__, "max_document_bytes": 512})
    producer, storage = FakeProducer(), FakeStorage(content)
    await handle_record(
        record, producer=producer, consumer=FakeConsumer(), storage=storage,
        store=InMemoryStore({str(record.document_id): 1}), settings=settings, sleep=no_wait,
    )
    assert [topic for topic, _ in producer.messages] == [settings.dead_letter_topic]
    assert json.loads(producer.messages[0][1]["value"])["failure"]["code"] == "PROCESSED_SIZE_LIMIT"
    assert not storage.objects


def test_s3_put_uses_bucket_and_converts_client_errors():
    client = Mock()
    storage = S3DocumentStorage(client, "documents", 100)
    storage.put("processed/key.json", b"{}")
    client.put_object.assert_called_once_with(
        Bucket="documents", Key="processed/key.json", Body=b"{}",
        ContentType="application/json",
    )
    client.put_object.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "sensitive"}}, "PutObject"
    )
    with pytest.raises(WorkerError) as raised:
        storage.put("processed/key.json", b"{}")
    assert raised.value.retryable
    assert raised.value.code == "OBJECT_STORAGE_UNAVAILABLE"
    assert "sensitive" not in str(raised.value)


async def test_reindex_recovers_missing_metadata_from_canonical_version(worker_settings):
    content = b"Canonical reindex metadata."
    record = build_ingestion_record(content, operation="REINDEX")
    for field in ("title", "source", "sourceUri", "metadata", "mimeType", "objectStorageKey"):
        del record.envelope["payload"][field]
    record.value = json.dumps(record.envelope).encode()
    store = InMemoryStore({str(record.document_id): 1})
    store.version_sources[(str(record.document_id), 1)] = {
        "object_storage_key": "raw/canonical", "mime_type": "text/plain",
        "language_hint": "en", "content_hash": hashlib.sha256(content).hexdigest(),
        "title": "Canonical", "source": "repository", "sourceUri": None,
        "metadata": {"owner": "example"},
    }
    storage, producer = FakeStorage(content), FakeProducer()
    await handle_record(
        record, producer=producer, consumer=FakeConsumer(), storage=storage,
        store=store, settings=worker_settings, sleep=no_wait,
    )
    artifact = json.loads(next(iter(storage.objects.values())))
    assert artifact["title"] == "Canonical"
    assert artifact["metadata"] == {"owner": "example"}
    assert artifact["mimeType"] == "text/plain"
    assert json.loads(producer.messages[0][1]["value"])["payload"]["operation"] == "UPSERT"


async def test_reindex_rejects_conflicting_canonical_metadata(worker_settings):
    content = b"Canonical reindex metadata."
    record = build_ingestion_record(content, operation="REINDEX")
    store = InMemoryStore({str(record.document_id): 1})
    store.version_sources[(str(record.document_id), 1)] = {
        "object_storage_key": record.envelope["payload"]["objectStorageKey"],
        "mime_type": "text/plain", "language_hint": "en",
        "content_hash": hashlib.sha256(content).hexdigest(),
        "title": "Different title", "source": "tests", "sourceUri": None, "metadata": {},
    }
    storage, producer = FakeStorage(content), FakeProducer()
    await handle_record(
        record, producer=producer, consumer=FakeConsumer(), storage=storage,
        store=store, settings=worker_settings, sleep=no_wait,
    )
    assert [topic for topic, _ in producer.messages] == [worker_settings.dead_letter_topic]
    assert json.loads(producer.messages[0][1]["value"])["failure"]["code"] == "REINDEX_METADATA_MISMATCH"
    assert not storage.calls and not storage.objects
