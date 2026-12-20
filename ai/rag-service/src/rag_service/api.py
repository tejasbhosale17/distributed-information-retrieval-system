from contextlib import asynccontextmanager
from typing import Literal

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .dependencies import ChatProvider, DependencyFailure, Provider, cited_evidence, post_json, select_evidence
from .settings import Settings


class AnswerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=1, max_length=1000)
    mode: Literal["HYBRID"] = "HYBRID"
    maxContextTokens: int | None = Field(default=None, ge=1, le=16000)
    provider: Literal["local", "external"] | None = None

    @field_validator("question")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Question must not be blank")
        return value.strip()


class Citation(BaseModel):
    id: str
    documentId: str
    documentVersion: int
    chunkId: None = None
    excerpt: str


class AnswerResponse(BaseModel):
    answer: str
    citations: list[Citation]
    sufficientEvidence: bool
    provider: str
    warnings: list[str]


def create_app(settings: Settings | None = None, client: httpx.AsyncClient | None = None,
               provider: Provider | None = None) -> FastAPI:
    config = settings or Settings.from_environment()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if client is None:
            async with httpx.AsyncClient(follow_redirects=False, trust_env=False) as managed:
                app.state.client = managed
                yield
        else:
            yield

    app = FastAPI(title="Optional RAG service", lifespan=lifespan)
    app.state.client = client

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "alive"}

    @app.post("/api/v1/answers", response_model=AnswerResponse)
    async def answer(body: AnswerRequest, request: Request,
                     authorization: str | None = Header(default=None)) -> AnswerResponse:
        if not authorization or not authorization.startswith("Bearer ") or not authorization[7:].strip():
            raise HTTPException(status_code=401, detail="Bearer token required",
                                headers={"WWW-Authenticate": "Bearer"})
        if body.provider is not None and body.provider != config.provider:
            raise HTTPException(status_code=400, detail="Requested provider is not configured")
        if body.maxContextTokens is not None and body.maxContextTokens > config.max_context_tokens:
            raise HTTPException(status_code=400, detail="Context limit exceeds server maximum")
        http = request.app.state.client
        if http is None:
            raise HTTPException(status_code=503, detail="RAG service is not ready")
        try:
            result = await post_json(http, config.search_url.rstrip("/") + "/api/v1/search/hybrid",
                {"Authorization": authorization}, {"query": body.question, "mode": "HYBRID",
                "size": config.max_sources, "from": 0, "highlight": True, "explain": False},
                config.search_timeout, "search")
            evidence = select_evidence(result, config, body.maxContextTokens or config.max_context_tokens)
            warnings = ["Citations identify retrieved excerpts; they do not establish factual accuracy or entailment."]
            if len(evidence) < config.min_sources:
                return AnswerResponse(answer="Insufficient evidence to answer.", citations=[],
                                      sufficientEvidence=False, provider=config.provider_model, warnings=warnings)
            current = provider or ChatProvider(http, config)
            sufficient, generated = await current.generate(body.question, evidence)
            if not sufficient:
                return AnswerResponse(answer="Insufficient evidence to answer.", citations=[],
                                      sufficientEvidence=False, provider=config.provider_model, warnings=warnings)
            if not generated:
                raise DependencyFailure("provider")
            cited = cited_evidence(generated, evidence)
            return AnswerResponse(answer=generated, citations=[
                Citation(id=e.identifier, documentId=e.document_id, documentVersion=e.document_version, excerpt=e.excerpt)
                for e in cited], sufficientEvidence=True, provider=config.provider_model, warnings=warnings)
        except DependencyFailure as exc:
            if exc.status in (401, 403):
                raise HTTPException(status_code=exc.status, detail="Search authorization failed") from exc
            raise HTTPException(status_code=exc.status, detail=f"{exc.dependency.capitalize()} dependency failed") from exc

    return app


app = create_app()
