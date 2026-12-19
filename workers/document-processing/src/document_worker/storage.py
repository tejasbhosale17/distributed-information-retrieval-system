from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from .errors import WorkerError


class S3DocumentStorage:
    def __init__(self, client: Any, bucket: str, max_document_bytes: int):
        self._client = client
        self._bucket = bucket
        self._max_document_bytes = max_document_bytes

    def put(self, object_key: str, content: bytes) -> None:
        if len(content) > self._max_document_bytes:
            raise WorkerError(
                "ARTIFACT_STORAGE", "PROCESSED_SIZE_LIMIT",
                "Processed document exceeds the configured size limit",
            )
        try:
            self._client.put_object(
                Bucket=self._bucket, Key=object_key, Body=content,
                ContentType="application/json",
            )
        except (BotoCoreError, ClientError) as exc:
            raise WorkerError(
                "ARTIFACT_STORAGE", "OBJECT_STORAGE_UNAVAILABLE",
                "Processed document storage failed", retryable=True,
            ) from exc

    def get(self, object_key: str) -> bytes:
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=object_key)
            if response.get("ContentLength", 0) > self._max_document_bytes:
                response["Body"].close()
                raise WorkerError(
                    "OBJECT_RETRIEVAL",
                    "DOCUMENT_SIZE_LIMIT",
                    "Stored document exceeds the configured size limit",
                )
            body = response["Body"]
            try:
                content = body.read(self._max_document_bytes + 1)
            finally:
                body.close()
        except WorkerError:
            raise
        except (BotoCoreError, ClientError, KeyError) as exc:
            raise WorkerError(
                "OBJECT_RETRIEVAL",
                "OBJECT_STORAGE_UNAVAILABLE",
                "Raw document retrieval failed",
                retryable=True,
            ) from exc
        if len(content) > self._max_document_bytes:
            raise WorkerError(
                "OBJECT_RETRIEVAL",
                "DOCUMENT_SIZE_LIMIT",
                "Stored document exceeds the configured size limit",
            )
        return content
