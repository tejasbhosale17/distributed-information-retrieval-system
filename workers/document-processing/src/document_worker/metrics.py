from prometheus_client import Counter, Gauge, Histogram

READY = Gauge("retrieval_worker_ready", "Worker Kafka consumer and producer have started")
PROCESSED = Counter("retrieval_worker_processed", "Processing completion events published")
PROCESSING = Histogram("retrieval_worker_processing_seconds", "Document processing duration")
RETRIES = Counter("retrieval_worker_retries", "Processing retries scheduled")
DEAD_LETTERS = Counter("retrieval_worker_dead_letters", "Dead-letter messages successfully published")
