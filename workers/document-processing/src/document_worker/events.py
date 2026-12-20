from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re
import uuid
from typing import Any

from .errors import EventValidationError

_SHA256 = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class IngestionEvent:
    event_id: uuid.UUID
    document_id: uuid.UUID
    document_version: int
    job_id: uuid.UUID
    content_hash: str
    correlation_id: str | None
    operation: str
    mime_type: str | None
    object_storage_key: str | None
    language_hint: str | None
    original_envelope: dict[str, Any]

    @classmethod
    def from_bytes(cls, value: bytes) -> "IngestionEvent":
        try:
            envelope = json.loads(value)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise EventValidationError("INVALID_JSON", "Kafka value is not a JSON event") from exc
        if not isinstance(envelope, dict):
            raise EventValidationError("INVALID_ENVELOPE", "Kafka event must be a JSON object")
        if envelope.get("schemaVersion") != "1.0":
            raise EventValidationError("UNSUPPORTED_SCHEMA", "Unsupported event schema version")
        if envelope.get("eventType") != "DocumentIngestionRequested":
            raise EventValidationError("UNSUPPORTED_EVENT", "Unsupported event type")

        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise EventValidationError("INVALID_PAYLOAD", "Event payload must be an object")

        try:
            event_id = uuid.UUID(_required_string(envelope, "eventId"))
            document_id = uuid.UUID(_required_string(envelope, "documentId"))
            job_id = uuid.UUID(_required_string(envelope, "jobId"))
            version = envelope.get("documentVersion")
            if isinstance(version, bool) or not isinstance(version, int) or version < 1:
                raise ValueError("documentVersion must be a positive integer")
            content_hash = _required_string(envelope, "contentHash")
            if not _SHA256.fullmatch(content_hash):
                raise ValueError("contentHash must be a lowercase SHA-256 hex digest")
            operation = _required_string(payload, "operation")
            if operation not in {"UPSERT", "REINDEX", "DELETE"}:
                raise ValueError("operation is unsupported")
            mime_type = _optional_string(payload, "mimeType")
            object_key = _optional_string(payload, "objectStorageKey")
            if operation == "UPSERT" and (mime_type is None or object_key is None):
                raise ValueError("UPSERT events require mimeType and objectStorageKey")
        except ValueError as exc:
            raise EventValidationError("INVALID_ENVELOPE", str(exc)) from exc

        correlation_id = envelope.get("correlationId")
        if correlation_id is not None and not isinstance(correlation_id, str):
            raise EventValidationError("INVALID_ENVELOPE", "correlationId must be a string")
        language_hint = payload.get("languageHint")
        if language_hint is not None and not isinstance(language_hint, str):
            raise EventValidationError("INVALID_PAYLOAD", "languageHint must be a string")

        return cls(
            event_id=event_id,
            document_id=document_id,
            document_version=version,
            job_id=job_id,
            content_hash=content_hash,
            correlation_id=correlation_id,
            operation=operation,
            mime_type=mime_type,
            object_storage_key=object_key,
            language_hint=language_hint,
            original_envelope=envelope,
        )

    def processing_completion_id(self, job_attempt: int) -> str:
        output_name = "DocumentProcessingCompleted"
        if job_attempt != 1:
            output_name += f":{job_attempt}"
        return str(uuid.uuid5(self.event_id, output_name))

    def completed_envelope(
        self,
        *,
        chunk_ids: list[str],
        language: str,
        exact_duplicate: bool,
        near_duplicate_of: str | None,
        processing_duration_ms: int,
        operation: str,
        artifact_key: str | None = None,
        embedding_model: str | None = None,
        embedding_model_revision: str | None = None,
        embedding_dimension: int | None = None,
        job_attempt: int = 1,
    ) -> dict[str, Any]:
        # Preserve the existing first-attempt ID while fencing later lease claims.
        output_id = uuid.UUID(self.processing_completion_id(job_attempt))
        payload = {
            "chunkCount": len(chunk_ids),
            "exactDuplicate": exact_duplicate,
            "nearDuplicateOf": near_duplicate_of,
            "language": language,
            "chunkIds": chunk_ids,
            "processingDurationMs": processing_duration_ms,
            "operation": operation,
        }
        if artifact_key is not None:
            payload["artifactKey"] = artifact_key
        if operation == "UPSERT":
            if (
                not embedding_model
                or not embedding_model_revision
                or embedding_dimension is None
            ):
                raise ValueError("UPSERT completion requires embedding model metadata")
            payload["embeddingModel"] = embedding_model
            payload["embeddingModelRevision"] = embedding_model_revision
            payload["embeddingDimension"] = embedding_dimension
        return {
            "schemaVersion": "1.0",
            "eventId": str(output_id),
            "eventType": "DocumentProcessingCompleted",
            "occurredAt": datetime.now(timezone.utc).isoformat(),
            "producer": "document-worker",
            "correlationId": self.correlation_id,
            "documentId": str(self.document_id),
            "documentVersion": self.document_version,
            "contentHash": self.content_hash,
            "jobId": str(self.job_id),
            "jobAttempt": job_attempt,
            "payload": payload,
        }

    def dead_letter_envelope(
        self, *, stage: str, code: str, message: str, attempt: int,
        job_attempt: int = 1,
    ) -> dict[str, Any]:
        envelope = json.loads(json.dumps(self.original_envelope))
        envelope["failure"] = {
            "component": "document-worker",
            "stage": stage,
            "code": code,
            "message": message,
            "attempt": attempt,
            "retryable": False,
            "occurredAt": datetime.now(timezone.utc).isoformat(),
        }
        envelope["jobAttempt"] = job_attempt
        return envelope


def _required_string(source: dict[str, Any], key: str) -> str:
    value = source.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _optional_string(source: dict[str, Any], key: str) -> str | None:
    value = source.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string when present")
    return value
