import asyncio
import json
import logging
import random
import socket
import time
import uuid
from dataclasses import replace
from typing import Any, Awaitable, Callable

from aiokafka.structs import OffsetAndMetadata, TopicPartition

from .errors import EventValidationError, LeaseLost, WorkerError
from .events import IngestionEvent
from .metrics import DEAD_LETTERS, PROCESSED, PROCESSING, RETRIES
from .processing import process_document
from .settings import Settings

log = logging.getLogger(__name__)
_RETRY_DELAYS_SECONDS = (1, 5, 30, 120, 600)


async def handle_record(
    record: Any,
    *,
    producer: Any,
    consumer: Any,
    storage: Any,
    store: Any,
    embedding_client: Any,
    settings: Settings,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    lease_context: dict[str, Any] = {}
    try:
        await _handle_record(
            record,
            producer=producer,
            consumer=consumer,
            storage=storage,
            store=store,
            embedding_client=embedding_client,
            settings=settings,
            sleep=sleep,
            lease_context=lease_context,
        )
    finally:
        heartbeat = lease_context.get("heartbeat")
        if heartbeat is not None:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)


async def _handle_record(
    record: Any,
    *,
    producer: Any,
    consumer: Any,
    storage: Any,
    store: Any,
    embedding_client: Any,
    settings: Settings,
    sleep: Callable[[float], Awaitable[None]],
    lease_context: dict[str, Any],
) -> None:
    event: IngestionEvent | None = None
    try:
        event = IngestionEvent.from_bytes(record.value)
        if record.key != str(event.document_id).encode("utf-8"):
            raise EventValidationError(
                "INVALID_PARTITION_KEY",
                "Kafka key must match documentId",
            )
    except EventValidationError as exc:
        await _dead_letter_invalid_record(record, producer, settings, exc)
        await _commit(record, consumer)
        log.error(
            "Invalid ingestion event sent to dead letter topic",
            extra={"stage": exc.stage, "error_code": exc.code, "topic": record.topic},
        )
        return

    if await asyncio.to_thread(store.has_receipt, settings.consumer_group, event.event_id):
        await _commit(record, consumer)
        log.info(
            "Duplicate ingestion event acknowledged",
            extra={"event_id": str(event.event_id), "document_id": str(event.document_id)},
        )
        return

    if await asyncio.to_thread(store.pipeline_paused):
        await _rewind(record, consumer)
        await sleep(1)
        return

    current_version = await asyncio.to_thread(store.current_version, event.document_id)
    if event.document_version < current_version:
        await asyncio.to_thread(store.mark_stale, event.job_id)
        await asyncio.to_thread(
            store.record, settings.consumer_group, event, "STALE"
        )
        await _commit(record, consumer)
        log.info(
            "Stale document version acknowledged",
            extra={
                "event_id": str(event.event_id),
                "document_id": str(event.document_id),
                "document_version": event.document_version,
                "current_version": current_version,
            },
        )
        return
    if event.document_version > current_version:
        raise WorkerError(
            "VERSION_CHECK",
            "DOCUMENT_VERSION_NOT_AVAILABLE",
            "Event version is newer than canonical document metadata",
            retryable=True,
        )

    owner = f"{socket.gethostname()}:{uuid.uuid4()}"
    lease = await asyncio.to_thread(
        store.claim_job, event.job_id, owner, settings.job_lease_seconds
    )
    if lease is None:
        state = await asyncio.to_thread(store.job_state, event.job_id)
        if state in {"INDEXING", "COMPLETED", "FAILED", "CANCELLED"}:
            await asyncio.to_thread(
                store.record, settings.consumer_group, event, "ALREADY_ADVANCED"
            )
            await _commit(record, consumer)
            return
        await _rewind(record, consumer)
        await sleep(1)
        return

    lost = asyncio.Event()
    lease_context["heartbeat"] = asyncio.create_task(
        _renew_lease(store, lease, settings, lost)
    )

    for attempt in range(1, settings.max_attempts + 1):
        try:
            await _assert_lease(store, lease, lost)

            if event.operation == "DELETE":
                await _assert_lease(store, lease, lost)
                output = event.completed_envelope(
                    chunk_ids=[], language="und", exact_duplicate=False,
                    near_duplicate_of=None, processing_duration_ms=0,
                    operation="DELETE",
                    job_attempt=lease.attempt,
                )
                await _send_with_timeout(
                    producer,
                    settings.output_topic,
                    settings,
                    key=str(event.document_id).encode("utf-8"),
                    value=json.dumps(output, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
                )
                PROCESSED.inc()
                await asyncio.to_thread(
                    store.record, settings.consumer_group, event, "PROCESSING_PUBLISHED",
                    None, event.job_id, lease.token,
                )
                await _commit(record, consumer)
                return

            processing_event = event
            payload = dict(event.original_envelope["payload"])
            if event.operation == "REINDEX":
                version_source = await asyncio.to_thread(
                    store.version_source,
                    event.document_id,
                    event.document_version,
                )
                if version_source is None:
                    raise WorkerError(
                        "VERSION_CHECK",
                        "DOCUMENT_VERSION_NOT_AVAILABLE",
                        "Canonical document version is not available for reindex",
                        retryable=True,
                    )
                for payload_key, source_key in (
                    ("objectStorageKey", "object_storage_key"),
                    ("mimeType", "mime_type"),
                    ("languageHint", "language_hint"),
                    ("title", "title"), ("source", "source"),
                    ("sourceUri", "sourceUri"), ("metadata", "metadata"),
                ):
                    if source_key not in version_source:
                        raise WorkerError(
                            "VERSION_CHECK", "MISSING_INDEX_METADATA",
                            "Canonical document metadata is incomplete",
                        )
                    if payload_key in payload and payload[payload_key] != version_source[source_key]:
                        raise WorkerError(
                            "VERSION_CHECK", "REINDEX_METADATA_MISMATCH",
                            "Reindex event does not match canonical document metadata",
                        )
                    payload[payload_key] = version_source[source_key]
                processing_event = replace(
                    event,
                    object_storage_key=version_source["object_storage_key"],
                    mime_type=version_source["mime_type"],
                    language_hint=version_source["language_hint"],
                )
                if processing_event.content_hash != version_source["content_hash"]:
                    raise WorkerError(
                        "OBJECT_VALIDATION",
                        "CONTENT_HASH_MISMATCH",
                        "Reindex event hash does not match canonical document metadata",
                    )
            if (
                processing_event.object_storage_key is None
                or processing_event.mime_type is None
            ):
                raise WorkerError(
                    "EVENT_VALIDATION",
                    "MISSING_OBJECT_REFERENCE",
                    "Document event does not identify a stored object and media type",
                )
            for key in ("title", "source"):
                if not isinstance(payload.get(key), str) or not payload[key].strip():
                    raise WorkerError(
                        "EVENT_VALIDATION", "MISSING_INDEX_METADATA",
                        f"Document event requires a non-empty {key}",
                    )
            if "metadata" not in payload or not isinstance(payload["metadata"], dict):
                raise WorkerError(
                    "EVENT_VALIDATION", "MISSING_INDEX_METADATA",
                    "Document event requires a metadata object",
                )
            if "sourceUri" not in payload or (
                payload["sourceUri"] is not None
                and not isinstance(payload["sourceUri"], str)
            ):
                raise WorkerError(
                    "EVENT_VALIDATION", "MISSING_INDEX_METADATA",
                    "Document event requires a string or null sourceUri",
                )

            started_at = time.monotonic()
            raw_document = await asyncio.to_thread(
                storage.get, processing_event.object_storage_key
            )
            processed = await asyncio.to_thread(
                process_document,
                processing_event,
                raw_document,
                max_pdf_pages=settings.max_pdf_pages,
                max_extracted_chars=settings.max_extracted_chars,
                max_tokens_per_document=settings.max_tokens_per_document,
                chunk_tokens=settings.chunk_tokens,
                chunk_overlap_tokens=settings.chunk_overlap_tokens,
                max_processed_bytes=settings.max_document_bytes,
            )
            embeddings = await asyncio.to_thread(
                embedding_client.embed_documents, processed.chunk_contents
            )
            if embeddings.dimension != settings.embedding_dimension:
                raise WorkerError(
                    "EMBEDDING",
                    "MODEL_DIMENSION_MISMATCH",
                    "Embedding output dimension does not match the configured index dimension",
                )
            completion_id = event.processing_completion_id(lease.attempt)
            artifact_key = (
                f"processed/{event.document_id}/{event.document_version}/{completion_id}.json"
            )
            artifact = {
                "documentId": str(event.document_id),
                "documentVersion": event.document_version,
                "contentHash": event.content_hash,
                "title": payload["title"],
                "source": payload["source"],
                "sourceUri": payload["sourceUri"],
                "mimeType": processing_event.mime_type,
                "metadata": payload["metadata"],
                "language": processed.language,
                "embeddingModel": embeddings.model,
                "embeddingModelRevision": embeddings.revision,
                "embeddingDimension": embeddings.dimension,
                "chunks": [
                    {
                        "chunkId": chunk_id,
                        "chunkIndex": index,
                        "content": content,
                        "embedding": vector,
                    }
                    for index, (chunk_id, content, vector) in enumerate(
                        zip(
                            processed.chunk_ids,
                            processed.chunk_contents,
                            embeddings.vectors,
                            strict=True,
                        )
                    )
                ],
            }
            encoded = bytearray()
            encoder = json.JSONEncoder(
                ensure_ascii=False, separators=(",", ":"), sort_keys=True,
                allow_nan=False,
            )
            for part in encoder.iterencode(artifact):
                encoded.extend(part.encode("utf-8"))
                if len(encoded) > settings.max_document_bytes:
                    raise WorkerError(
                        "PROCESSING", "PROCESSED_SIZE_LIMIT",
                        "Processed document exceeds the configured size limit",
                    )
            await asyncio.to_thread(storage.put, artifact_key, bytes(encoded))
            await _assert_lease(store, lease, lost)
            exact_duplicate, near_duplicate_of = await asyncio.to_thread(
                store.duplicate_matches, event, processed.simhash
            )
            duration_ms = max(0, int((time.monotonic() - started_at) * 1000))
            output = event.completed_envelope(
                chunk_ids=processed.chunk_ids,
                language=processed.language,
                exact_duplicate=exact_duplicate,
                near_duplicate_of=near_duplicate_of,
                processing_duration_ms=duration_ms,
                operation="UPSERT",
                artifact_key=artifact_key,
                embedding_model=embeddings.model,
                embedding_model_revision=embeddings.revision,
                embedding_dimension=embeddings.dimension,
                job_attempt=lease.attempt,
            )
            await _assert_lease(store, lease, lost)
            await _send_with_timeout(
                producer,
                settings.output_topic,
                settings,
                key=str(event.document_id).encode("utf-8"),
                value=json.dumps(output, separators=(",", ":"), ensure_ascii=False).encode(
                    "utf-8"
                ),
            )
            PROCESSED.inc()
            PROCESSING.observe(duration_ms / 1000)
            await asyncio.to_thread(
                store.record,
                settings.consumer_group,
                event,
                "PROCESSING_PUBLISHED",
                processed.simhash,
                event.job_id,
                lease.token,
            )
            await _commit(record, consumer)
            log.info(
                "Document processing completed",
                extra={
                    "event_id": str(event.event_id),
                    "correlation_id": event.correlation_id,
                    "job_id": str(event.job_id),
                    "document_id": str(event.document_id),
                    "document_version": event.document_version,
                    "chunk_count": len(processed.chunk_ids),
                    "exact_duplicate": exact_duplicate,
                    "near_duplicate_of": near_duplicate_of,
                    "processing_duration_ms": duration_ms,
                    "embedding_model": embeddings.model,
                    "embedding_dimension": embeddings.dimension,
                },
            )
            return
        except LeaseLost:
            await _rewind(record, consumer)
            log.warning(
                "Worker lost its processing lease; message will be retried",
                extra={"job_id": str(event.job_id), "event_id": str(event.event_id)},
            )
            return
        except WorkerError as exc:
            if not exc.retryable:
                await _publish_failure(
                    record, event, producer, store, consumer, settings, exc, attempt,
                    lease, lost,
                )
                return
            last_error: Exception = exc
        except Exception as exc:
            last_error = exc

        if attempt >= settings.max_attempts:
            failure = (
                last_error
                if isinstance(last_error, WorkerError)
                else WorkerError(
                    "PROCESSING",
                    "PROCESSING_FAILED",
                    "Document processing failed after bounded retries",
                )
            )
            await _publish_failure(
                record, event, producer, store, consumer, settings, failure, attempt,
                lease, lost,
            )
            return

        delay = _retry_delay(attempt)
        RETRIES.inc()
        log.warning(
            "Document processing attempt will be retried",
            extra={
                "event_id": str(event.event_id),
                "correlation_id": event.correlation_id,
                "job_id": str(event.job_id),
                "document_id": str(event.document_id),
                "document_version": event.document_version,
                "attempt": attempt,
                "retry_delay_seconds": delay,
                "error_code": (
                    last_error.code
                    if isinstance(last_error, WorkerError)
                    else type(last_error).__name__
                ),
            },
        )
        await sleep(delay)


async def _publish_failure(
    record: Any,
    event: IngestionEvent,
    producer: Any,
    store: Any,
    consumer: Any,
    settings: Settings,
    failure: WorkerError,
    attempt: int,
    lease: Any,
    lost: asyncio.Event,
) -> None:
    await _assert_lease(store, lease, lost)
    dead_letter = event.dead_letter_envelope(
        stage=failure.stage,
        code=failure.code,
        message=str(failure),
        attempt=attempt,
        job_attempt=lease.attempt,
    )
    await _send_with_timeout(
        producer,
        settings.dead_letter_topic,
        settings,
        key=str(event.document_id).encode("utf-8"),
        value=json.dumps(dead_letter, separators=(",", ":"), ensure_ascii=False).encode(
            "utf-8"
        ),
    )
    DEAD_LETTERS.inc()
    await asyncio.to_thread(
        store.record, settings.consumer_group, event, "DEAD_LETTERED",
        None, event.job_id, lease.token,
    )
    await _commit(record, consumer)
    log.error(
        "Document event sent to dead letter topic",
        extra={
            "event_id": str(event.event_id),
            "correlation_id": event.correlation_id,
            "job_id": str(event.job_id),
            "document_id": str(event.document_id),
            "document_version": event.document_version,
            "attempt": attempt,
            "stage": failure.stage,
            "error_code": failure.code,
        },
    )


async def _dead_letter_invalid_record(
    record: Any,
    producer: Any,
    settings: Settings,
    failure: EventValidationError,
) -> None:
    try:
        original = json.loads(record.value)
    except (UnicodeDecodeError, json.JSONDecodeError):
        original = None
    if isinstance(original, dict):
        original["failure"] = {
            "component": "document-worker",
            "stage": failure.stage,
            "code": failure.code,
            "message": str(failure),
            "attempt": 1,
            "retryable": False,
        }
        value = json.dumps(original, separators=(",", ":"), ensure_ascii=False).encode(
            "utf-8"
        )
    else:
        value = record.value
    await _send_with_timeout(
        producer,
        settings.dead_letter_topic,
        settings,
        key=record.key,
        value=value,
        headers=[("failure", f"{failure.code}:{failure}".encode("utf-8"))],
    )
    DEAD_LETTERS.inc()


async def _send_with_timeout(producer: Any, topic: str, settings: Settings, **kwargs: Any) -> None:
    try:
        await asyncio.wait_for(
            producer.send_and_wait(topic, **kwargs),
            timeout=settings.kafka_send_timeout_seconds,
        )
    except TimeoutError as exc:
        raise WorkerError(
            "KAFKA", "KAFKA_SEND_TIMEOUT",
            "Kafka output publication timed out", retryable=True,
        ) from exc


async def _commit(record: Any, consumer: Any) -> None:
    partition = TopicPartition(record.topic, record.partition)
    await consumer.commit(
        {partition: OffsetAndMetadata(record.offset + 1, "")}
    )


async def _rewind(record: Any, consumer: Any) -> None:
    consumer.seek(TopicPartition(record.topic, record.partition), record.offset)


async def _renew_lease(store: Any, lease: Any, settings: Settings, lost: asyncio.Event) -> None:
    while True:
        await asyncio.sleep(settings.job_lease_heartbeat_seconds)
        try:
            renewed = await asyncio.to_thread(
                store.renew_lease, lease.job_id, lease.token, settings.job_lease_seconds
            )
        except Exception:
            log.exception("Worker lease renewal failed", extra={"job_id": str(lease.job_id)})
            lost.set()
            return
        if not renewed:
            lost.set()
            return


async def _assert_lease(store: Any, lease: Any, lost: asyncio.Event) -> None:
    if lost.is_set() or not await asyncio.to_thread(
        store.lease_is_current, lease.job_id, lease.token
    ):
        lost.set()
        raise LeaseLost()


def _retry_delay(attempt: int) -> float:
    ceiling = _RETRY_DELAYS_SECONDS[min(attempt - 1, len(_RETRY_DELAYS_SECONDS) - 1)]
    return random.uniform(ceiling * 0.5, ceiling)
