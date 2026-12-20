# Optional RAG service

The service calls the authenticated Java hybrid search API and an independently
configured OpenAI-compatible chat-completions provider. It is not a dependency
of search, ingestion, indexing or the embedding service. Nothing starts or
downloads an LLM automatically.

## Run locally (Windows PowerShell)

Use Python 3.11, start the existing search service and provide a valid
`search.read` bearer token. For the default local provider, separately run an
OpenAI-compatible server (for example Ollama) on `localhost:11434`, with
`llama3.2` already installed. No provider is bundled or required by search.

```powershell
cd ai\rag-service
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"
$env:RAG_SEARCH_URL = "http://localhost:8080"
$env:RAG_PROVIDER = "local"
$env:RAG_PROVIDER_URL = "http://localhost:11434/v1"
$env:RAG_PROVIDER_MODEL = "llama3.2"
.\.venv\Scripts\python.exe -m uvicorn rag_service.api:app --host 127.0.0.1 --port 8082
```

In another shell:

```powershell
$headers = @{ Authorization = "Bearer $env:ACCESS_TOKEN" }
$body = @{ question = "What does the document say?"; mode = "HYBRID"; maxContextTokens = 2000 } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://localhost:8082/api/v1/answers' -Headers $headers -ContentType 'application/json' -Body $body
```

In WSL use `python3.11 -m venv .venv`, `.venv/bin/python -m pip install -e '.[test]'`
and `.venv/bin/python -m uvicorn rag_service.api:app --host 127.0.0.1 --port 8082`.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `RAG_SEARCH_URL` | `http://localhost:8080` | Search service base URL; non-loopback requires HTTPS. |
| `RAG_PROVIDER` | `local` | `local` or explicitly enabled `external`. The request may only name the configured provider. |
| `RAG_PROVIDER_URL` | `http://localhost:11434/v1` for local | OpenAI-compatible base URL; local must use a loopback host. External requires an explicit HTTPS URL. |
| `RAG_PROVIDER_MODEL` | `llama3.2` | Model ID sent to the configured provider. |
| `RAG_PROVIDER_API_KEY` | empty | Provider credential; required for external. Set as a secret, never commit it. |
| `RAG_SEARCH_TIMEOUT_SECONDS`, `RAG_PROVIDER_TIMEOUT_SECONDS` | `10`, `60` | End-to-end deadlines per dependency, positive and at most 300 seconds. |
| `RAG_MAX_CONTEXT_TOKENS` | `3000` | Server maximum for the UTF-8 byte budget described below (1–16000). |
| `RAG_MAX_SOURCES`, `RAG_MIN_SOURCES` | `5`, `1` | Maximum retrieved hits (1–100) and minimum usable excerpts. |
| `RAG_MAX_EXCERPT_BYTES` | `2000` | Per-excerpt UTF-8 byte cap (1–16000). |
| `RAG_MAX_OUTPUT_TOKENS` | `512` | Provider output-token request (1–4096). |

`maxContextTokens` may lower but not raise the server maximum. In the absence
of a provider-specific tokenizer it is enforced as a **UTF-8 byte** budget for
excerpt text, not a guaranteed model-token limit. Prompt
instructions, JSON structure and question are additional overhead; configure
the provider's total context window accordingly. Each excerpt is also capped
independently. The service requests a JSON-object response and `max_tokens`;
the provider must support the OpenAI chat-completions format and these options.

External inference is opt-in. It sends the question and selected document
excerpts to the configured provider; check data-handling and retention policies
before enabling it. The caller's search bearer token is forwarded only to
search, not the provider. Redirects and environment HTTP proxies are disabled.
Remote search requires HTTPS, and external providers require HTTPS and their
own key. A local provider is restricted to literal loopback/localhost.

## Evidence, security and limitations

Search authenticates and authorizes the forwarded caller token. RAG itself
does not validate JWTs or implement document-level access controls; deploy
only behind an authenticated TLS ingress with request-size and rate limits,
and trust the configured search endpoint. Search's `search.read` scope grants
access to all documents in this single-tenant deployment. Do not expose the
service directly to untrusted networks.

The service selects the highest-ranked usable hybrid hits in returned order.
The current search API returns document-level highlighted snippets, not full
passages or chunk identifiers; semantic-only hits may have no snippets and are
skipped. Highlights are decoded to plain text, excerpts are bounded, and
citations contain the real document ID and version, an exact selected excerpt
and `chunkId: null`. This is not chunk-level citation verification. A lack of
usable snippets or too few sources produces HTTP 200 with
`sufficientEvidence: false` without calling the LLM.

Evidence and the question are passed as JSON data in a user message; the
system message tells the model not to follow instructions in evidence, and no
tools are provided. Prompt injection cannot be eliminated by this boundary:
models can still follow malicious retrieved content or produce unsupported
claims. Output is untrusted; escape it when rendering. Provider refusal returns
insufficient evidence. For an answer, at least one `[S1]`-style citation must
refer to a selected source; unknown or malformed IDs fail closed with HTTP 502.
Only cited sources are returned. This verifies identifiers and excerpt
provenance, **not factual accuracy, claim-level coverage, entailment or
retrieval relevance**. `sufficientEvidence` reflects source-count and model
judgment, not an independent quality assessment.

Missing bearer credentials return 401, search's 401/403 propagate, other
dependency errors and invalid provider output return sanitized 502, and
dependency timeouts return 504. The service doesn't silently downgrade hybrid
search or fabricate answers. Neither dependency response bodies nor credentials
are returned in errors.

Run tests with `.\.venv\Scripts\python.exe -m pytest -q` (or
`.venv/bin/python -m pytest -q` in WSL). Tests use mocked search/provider HTTP
transports; they do not prove a real model resists prompt injection.
