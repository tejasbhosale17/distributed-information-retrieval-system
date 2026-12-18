import json
import hashlib
import uuid
from unittest.mock import Mock

from botocore.exceptions import ClientError
from document_worker.errors import WorkerError
from document_worker.events import IngestionEvent
from document_worker.init_bucket import ensure_bucket
from document_worker.pipeline import handle_record
from document_worker.processing import compute_simhash, tokenize
from document_worker.store import InMemoryStore

from conftest import build_ingestion_record


class FakeProducer:
    def __init__(self):
        self.messages = []

    async def send_and_wait(self, topic, **kwargs):
        self.messages.append((topic, kwargs))


class FakeConsumer:
    def __init__(self):
        self.commits = []

    async def commit(self, offsets):
        self.commits.append(offsets)


class FakeStorage:
    def __init__(self, content):
        self.content = content
        self.calls = []

    def get(self, object_key):
        self.calls.append(object_key)
        if isinstance(self.content, Exception):
            raise self.content
        return self.content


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
    assert "embeddingModel" not in output["payload"]
    assert "embeddingDimension" not in output["payload"]
    assert output["payload"]["exactDuplicate"] is False
    assert (worker_settings.consumer_group, IngestionEvent.from_bytes(record.value).event_id) in store.receipts
    assert len(consumer.commits) == 1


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
