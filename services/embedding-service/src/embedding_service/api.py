from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import re
import sys
import time
import uuid

from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from .encoder import Encoder, ModelInfo, SentenceTransformerEncoder
from .settings import Settings

REQUESTS = Counter("retrieval_embedding_http_requests", "Embedding HTTP requests", ("route", "method", "status"))
DURATION = Histogram("retrieval_embedding_http_request_seconds", "Embedding HTTP request duration", ("route", "method"))
log = logging.getLogger("embedding.requests")
log.setLevel(logging.INFO)
if not log.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(handler)
log.propagate = False


class TextBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    texts: list[str] = Field(min_length=1, max_length=256)


class QueryText(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: str = Field(min_length=1, max_length=16000)


class EmbeddingResponse(BaseModel):
    model: str
    revision: str
    dimension: int
    normalized: bool
    embeddings: list[list[float]]


class QueryEmbeddingResponse(BaseModel):
    model: str
    revision: str
    dimension: int
    normalized: bool
    embedding: list[float]


def create_app(settings: Settings | None = None, encoder: Encoder | None = None) -> FastAPI:
    config = settings or Settings.from_environment()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        if application.state.encoder is None:
            application.state.encoder = SentenceTransformerEncoder(config)
        yield

    application = FastAPI(
        title="Local Embedding Service",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.encoder = encoder
    application.state.settings = config

    @application.middleware("http")
    async def observe(request: Request, call_next):
        if request.url.path == "/metrics":
            return await call_next(request)
        correlation_id = request.headers.get("X-Correlation-ID", "")
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", correlation_id):
            correlation_id = str(uuid.uuid4())
        start = time.monotonic()
        status = 500
        method = request.method if request.method in {"GET", "POST"} else "OTHER"
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Correlation-ID"] = correlation_id
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "unmatched")
            elapsed = time.monotonic() - start
            REQUESTS.labels(route, method, str(status)).inc()
            DURATION.labels(route, method).observe(elapsed)
            log.info(json.dumps({"timestamp": datetime.now(timezone.utc).isoformat(),
                                 "event": "http_request", "correlation_id": correlation_id,
                                 "route": route, "method": method, "status": status, "duration_seconds": elapsed}))

    @application.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(content=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    def ready_encoder(request: Request) -> Encoder:
        current = request.app.state.encoder
        if current is None:
            raise HTTPException(status_code=503, detail="Embedding model is not ready")
        return current

    def validate_texts(texts: list[str], config: Settings) -> None:
        if len(texts) > config.max_batch_size:
            raise HTTPException(status_code=413, detail="Embedding batch is too large")
        if any(not text.strip() for text in texts):
            raise HTTPException(status_code=422, detail="Texts must not be blank")
        if any(len(text) > config.max_text_chars for text in texts):
            raise HTTPException(status_code=413, detail="Text exceeds configured limit")

    def response_metadata(info: ModelInfo) -> dict[str, object]:
        return {
            "model": info.model,
            "revision": info.revision,
            "dimension": info.dimension,
            "normalized": info.normalized,
        }

    @application.get("/health/live")
    def live() -> dict[str, str]:
        return {"status": "alive"}

    @application.get("/health/ready")
    def ready(request: Request) -> dict[str, str]:
        ready_encoder(request)
        return {"status": "ready"}

    @application.get("/v1/model")
    def model_info(request: Request) -> dict[str, object]:
        current = ready_encoder(request)
        return {
            **response_metadata(current.info),
            "maxSequenceLength": current.info.max_sequence_length,
            "device": "cpu",
        }

    @application.post("/v1/embeddings/documents", response_model=EmbeddingResponse)
    def embed_documents(batch: TextBatch, request: Request) -> dict[str, object]:
        current = ready_encoder(request)
        validate_texts(batch.texts, request.app.state.settings)
        vectors = current.encode(batch.texts)
        return {**response_metadata(current.info), "embeddings": vectors}

    @application.post("/v1/embeddings/query", response_model=QueryEmbeddingResponse)
    def embed_query(query: QueryText, request: Request) -> dict[str, object]:
        current = ready_encoder(request)
        validate_texts([query.text], request.app.state.settings)
        vectors = current.encode([query.text])
        return {
            **response_metadata(current.info),
            "embedding": vectors[0],
        }

    return application


app = create_app()
