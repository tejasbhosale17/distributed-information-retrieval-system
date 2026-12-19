from dataclasses import dataclass
import hashlib
import math
import re
import uuid

from langdetect import DetectorFactory, LangDetectException, detect

from .errors import WorkerError
from .events import IngestionEvent
from .extractors import extract_text, normalize_text

DetectorFactory.seed = 0
_TOKEN_PATTERN = re.compile(r"[\w]+(?:['’][\w]+)*|[^\w\s]", re.UNICODE)
_SIMHASH_MASK = (1 << 64) - 1


@dataclass(frozen=True)
class ProcessedDocument:
    chunk_ids: list[str]
    chunk_contents: list[str]
    normalized_text: str
    tokens: list[str]
    language: str
    sha256: str
    simhash: int


def process_document(
    event: IngestionEvent,
    raw_document: bytes,
    *,
    max_pdf_pages: int,
    max_extracted_chars: int,
    max_tokens_per_document: int,
    chunk_tokens: int,
    chunk_overlap_tokens: int,
    max_processed_bytes: int | None = None,
) -> ProcessedDocument:
    actual_hash = hashlib.sha256(raw_document).hexdigest()
    if actual_hash != event.content_hash:
        raise WorkerError(
            "OBJECT_VALIDATION",
            "CONTENT_HASH_MISMATCH",
            "Stored object does not match the ingestion event content hash",
        )

    extracted = extract_text(
        raw_document, event.mime_type, max_pdf_pages, max_extracted_chars
    )
    if len(extracted) > max_extracted_chars:
        raise WorkerError(
            "EXTRACTION",
            "EXTRACTED_TEXT_LIMIT",
            "Extracted text exceeds the configured character limit",
        )
    normalized = normalize_text(extracted)
    tokens = tokenize(normalized, max_tokens_per_document)
    language = identify_language(normalized, event.language_hint)
    if max_processed_bytes is not None:
        # Bound overlapping windows before materializing them.
        token_bytes = [len(token.encode("utf-8")) for token in tokens]
        start = 0
        end = min(chunk_tokens, len(tokens))
        window_bytes = sum(token_bytes[start:end]) + max(0, end - start - 1)
        total_bytes = 0
        while start < len(tokens):
            total_bytes += window_bytes + 64
            if total_bytes > max_processed_bytes:
                raise WorkerError(
                    "PROCESSING", "PROCESSED_SIZE_LIMIT",
                    "Processed document exceeds the configured size limit",
                )
            if end == len(tokens):
                break
            next_start = end - chunk_overlap_tokens
            next_end = min(next_start + chunk_tokens, len(tokens))
            window_bytes -= sum(token_bytes[start:next_start])
            window_bytes += sum(token_bytes[end:next_end])
            window_bytes += (next_end - next_start) - (end - start)
            start, end = next_start, next_end
    chunks = chunk_tokens_into_windows(tokens, chunk_tokens, chunk_overlap_tokens)
    chunk_ids = [
        str(uuid.uuid5(event.document_id, f"{event.document_version}:{index}"))
        for index in range(len(chunks))
    ]
    return ProcessedDocument(
        chunk_ids=chunk_ids,
        chunk_contents=[" ".join(chunk) for chunk in chunks],
        normalized_text=normalized,
        tokens=tokens,
        language=language,
        sha256=actual_hash,
        simhash=compute_simhash(tokens),
    )


def tokenize(text: str, max_tokens: int = 1_000_000) -> list[str]:
    tokens: list[str] = []
    for match in _TOKEN_PATTERN.finditer(text.casefold()):
        tokens.append(match.group())
        if len(tokens) > max_tokens:
            raise WorkerError(
                "TOKENIZATION",
                "TOKEN_LIMIT",
                "Document exceeds the configured token limit",
            )
    return tokens


def chunk_tokens_into_windows(
    tokens: list[str], max_tokens: int, overlap_tokens: int
) -> list[list[str]]:
    if max_tokens < 1:
        raise ValueError("max_tokens must be positive")
    if not 0 <= overlap_tokens < max_tokens:
        raise ValueError("overlap_tokens must be non-negative and smaller than max_tokens")
    chunks: list[list[str]] = []
    start = 0
    while start < len(tokens):
        end = min(start + max_tokens, len(tokens))
        chunks.append(tokens[start:end])
        if end == len(tokens):
            break
        start = end - overlap_tokens
    return chunks


def identify_language(text: str, language_hint: str | None) -> str:
    if len(text) < 20:
        return language_hint or "und"
    try:
        return detect(text[:100_000])
    except LangDetectException:
        return language_hint or "und"


def compute_simhash(tokens: list[str]) -> int:
    if not tokens:
        return 0
    stride = max(1, math.ceil(len(tokens) / 100_000))
    weights = [0] * 64
    for index in range(0, len(tokens), stride):
        digest = hashlib.blake2b(
            tokens[index].encode("utf-8"), digest_size=8
        ).digest()
        value = int.from_bytes(digest, byteorder="big", signed=False)
        for bit in range(64):
            weights[bit] += 1 if value & (1 << bit) else -1
    fingerprint = 0
    for bit, weight in enumerate(weights):
        if weight >= 0:
            fingerprint |= 1 << bit
    return fingerprint & _SIMHASH_MASK


def simhash_bits(fingerprint: int) -> str:
    return f"{fingerprint:064b}"


def hamming_distance(left: int, right: int) -> int:
    return (left ^ right).bit_count()
