import asyncio
import logging
import os
import signal

import boto3
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from botocore.config import Config
from prometheus_client import start_http_server

from .metrics import READY
from .pipeline import handle_record
from .settings import Settings
from .embeddings import EmbeddingClient
from .storage import S3DocumentStorage
from .store import PostgresStore

log = logging.getLogger(__name__)


async def run_worker(settings: Settings) -> None:
    metrics_port = int(os.getenv("WORKER_METRICS_PORT", "0"))
    if not 0 <= metrics_port <= 65535:
        raise ValueError("WORKER_METRICS_PORT must be between 0 and 65535")
    embedding_client = EmbeddingClient(
        base_url=settings.embedding_service_url,
        timeout_seconds=settings.embedding_request_timeout_seconds,
        batch_size=settings.embedding_batch_size,
        expected_dimension=settings.embedding_dimension,
    )
    consumer = AIOKafkaConsumer(
        settings.input_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_interval_ms=900_000,
        session_timeout_ms=30_000,
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        max_request_size=30 * 1024 * 1024,
    )
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        region_name=settings.s3_region,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        config=Config(
            connect_timeout=5,
            read_timeout=20,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )
    storage = S3DocumentStorage(s3, settings.s3_bucket, settings.max_document_bytes)
    store = PostgresStore(settings.database_conninfo, settings.simhash_distance)
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopping.set)
        except NotImplementedError:
            pass

    producer_started = False
    consumer_started = False
    metrics_server = None
    try:
        if metrics_port:
            metrics_server, _ = start_http_server(metrics_port, addr=os.getenv("WORKER_METRICS_ADDRESS", "127.0.0.1"))
        await producer.start()
        producer_started = True
        await consumer.start()
        consumer_started = True
        READY.set(1)
        log.info(
            "Document worker started",
            extra={
                "consumer_group": settings.consumer_group,
                "input_topic": settings.input_topic,
                "output_topic": settings.output_topic,
                "dead_letter_topic": settings.dead_letter_topic,
            },
        )
        while not stopping.is_set():
            records = await consumer.getmany(timeout_ms=1000, max_records=1)
            for partition_records in records.values():
                for record in partition_records:
                    await handle_record(
                        record,
                        producer=producer,
                        consumer=consumer,
                        storage=storage,
                        store=store,
                        embedding_client=embedding_client,
                        settings=settings,
                    )
                    if stopping.is_set():
                        break
                if stopping.is_set():
                    break
    finally:
        READY.set(0)
        log.info("Document worker stopping")
        try:
            if consumer_started:
                await consumer.stop()
        finally:
            try:
                if producer_started:
                    await producer.stop()
            finally:
                try:
                    s3.close()
                finally:
                    embedding_client.close()
                    if metrics_server is not None:
                        metrics_server.shutdown()
                        metrics_server.server_close()


def configure_logging() -> None:
    import json
    import sys

    class JsonFormatter(logging.Formatter):
        _reserved = set(logging.makeLogRecord({}).__dict__) | {"message", "asctime"}

        def format(self, record: logging.LogRecord) -> str:
            fields = {
                key: value
                for key, value in record.__dict__.items()
                if key not in self._reserved and not key.startswith("_")
            }
            fields.update(
                {
                    "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
                    "level": record.levelname,
                    "logger": record.name,
                    "message": record.getMessage(),
                }
            )
            if record.exc_info:
                fields["exception"] = self.formatException(record.exc_info)
            return json.dumps(fields, default=str, ensure_ascii=False)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


def main() -> None:
    configure_logging()
    settings = Settings.from_environment()
    try:
        asyncio.run(run_worker(settings))
    except KeyboardInterrupt:
        pass
