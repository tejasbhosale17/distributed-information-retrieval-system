from dataclasses import dataclass
import os

from psycopg.conninfo import make_conninfo


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    input_topic: str
    output_topic: str
    dead_letter_topic: str
    consumer_group: str
    database_host: str
    database_port: int
    database_name: str
    database_user: str
    database_password: str
    s3_endpoint: str
    s3_bucket: str
    s3_region: str
    s3_access_key: str
    s3_secret_key: str
    max_attempts: int
    max_document_bytes: int
    max_extracted_chars: int
    max_tokens_per_document: int
    max_pdf_pages: int
    chunk_tokens: int
    chunk_overlap_tokens: int
    simhash_distance: int
    embedding_service_url: str
    embedding_request_timeout_seconds: int
    embedding_batch_size: int
    embedding_dimension: int
    job_lease_seconds: int = 900
    job_lease_heartbeat_seconds: int = 30
    kafka_send_timeout_seconds: int = 30

    @property
    def database_conninfo(self) -> str:
        return make_conninfo(
            host=self.database_host,
            port=self.database_port,
            dbname=self.database_name,
            user=self.database_user,
            password=self.database_password,
            connect_timeout=5,
        )

    @classmethod
    def from_environment(cls) -> "Settings":
        settings = cls(
            kafka_bootstrap_servers=_required("KAFKA_BOOTSTRAP_SERVERS"),
            input_topic=os.getenv(
                "KAFKA_INPUT_TOPIC", "document.ingestion.requested.v1"
            ),
            output_topic=os.getenv(
                "KAFKA_OUTPUT_TOPIC", "document.processing.completed.v1"
            ),
            dead_letter_topic=os.getenv(
                "KAFKA_DLT_TOPIC", "document.processing.dlq.v1"
            ),
            consumer_group=os.getenv(
                "KAFKA_GROUP_ID", "document-worker-v1"
            ),
            database_host=os.getenv("DATABASE_HOST", "postgres"),
            database_port=_integer("DATABASE_PORT", 5432),
            database_name=os.getenv("DATABASE_NAME", "retrieval"),
            database_user=os.getenv("DATABASE_USER", "retrieval"),
            database_password=_required("DATABASE_PASSWORD"),
            s3_endpoint=_required("S3_ENDPOINT"),
            s3_bucket=_required("DOCUMENTS_BUCKET"),
            s3_region=os.getenv("S3_REGION", "us-east-1"),
            s3_access_key=_required("S3_ACCESS_KEY"),
            s3_secret_key=_required("S3_SECRET_KEY"),
            max_attempts=_integer("WORKER_MAX_ATTEMPTS", 5),
            max_document_bytes=_integer("WORKER_MAX_DOCUMENT_BYTES", 26214400),
            max_extracted_chars=_integer("WORKER_MAX_EXTRACTED_CHARS", 5000000),
            max_tokens_per_document=_integer("WORKER_MAX_TOKENS_PER_DOCUMENT", 1000000),
            max_pdf_pages=_integer("WORKER_MAX_PDF_PAGES", 1000),
            chunk_tokens=_integer("WORKER_CHUNK_TOKENS", 512),
            chunk_overlap_tokens=_integer("WORKER_CHUNK_OVERLAP_TOKENS", 50),
            simhash_distance=_integer("WORKER_SIMHASH_DISTANCE", 5),
            embedding_service_url=os.getenv(
                "EMBEDDING_SERVICE_URL", "http://embedding-service:8081"
            ),
            embedding_request_timeout_seconds=_integer(
                "EMBEDDING_REQUEST_TIMEOUT_SECONDS", 60
            ),
            embedding_batch_size=_integer("WORKER_EMBEDDING_BATCH_SIZE", 32),
            embedding_dimension=_integer("EMBEDDING_DIMENSION", 384),
            job_lease_seconds=_integer("WORKER_JOB_LEASE_SECONDS", 900),
            job_lease_heartbeat_seconds=_integer("WORKER_JOB_LEASE_HEARTBEAT_SECONDS", 30),
            kafka_send_timeout_seconds=_integer("WORKER_KAFKA_SEND_TIMEOUT_SECONDS", 30),
        )
        if not 1 <= settings.max_attempts <= 10:
            raise ValueError("WORKER_MAX_ATTEMPTS must be between 1 and 10")
        if (
            settings.max_document_bytes < 1
            or settings.max_extracted_chars < 1
            or settings.max_tokens_per_document < 1
            or settings.max_pdf_pages < 1
        ):
            raise ValueError("Document, extraction, token and PDF limits must be positive")
        if settings.chunk_tokens < 1 or not 0 <= settings.chunk_overlap_tokens < settings.chunk_tokens:
            raise ValueError("Chunk overlap must be non-negative and smaller than chunk size")
        if not 0 <= settings.simhash_distance <= 64:
            raise ValueError("WORKER_SIMHASH_DISTANCE must be between 0 and 64")
        if (
            settings.embedding_request_timeout_seconds < 1
            or settings.embedding_batch_size < 1
            or settings.embedding_dimension < 1
        ):
            raise ValueError("Embedding timeout, batch size and dimension must be positive")
        if settings.kafka_send_timeout_seconds < 1:
            raise ValueError("WORKER_KAFKA_SEND_TIMEOUT_SECONDS must be positive")
        if (
            settings.job_lease_seconds < 30
            or settings.job_lease_seconds > 3600
            or settings.job_lease_heartbeat_seconds < 1
            or settings.job_lease_heartbeat_seconds >= settings.job_lease_seconds // 2
        ):
            raise ValueError("Worker job lease and heartbeat settings are invalid")
        return settings


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"{name} must be set")
    return value


def _integer(name: str, default: int) -> int:
    value = os.getenv(name)
    try:
        return default if value is None else int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
