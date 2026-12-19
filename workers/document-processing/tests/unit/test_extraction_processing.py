from io import BytesIO
import json
import uuid
import pytest

from pypdf import PdfWriter

from document_worker.errors import EventValidationError, WorkerError
from document_worker.events import IngestionEvent
from document_worker.extractors import extract_text, normalize_text
from document_worker.processing import (
    chunk_tokens_into_windows,
    compute_simhash,
    hamming_distance,
    process_document,
    tokenize,
)

from conftest import build_ingestion_record


def test_plain_text_normalization_and_unicode_tokenization():
    text = normalize_text("  Café\t retrieval \r\n\r\n\r\n\u0000index  ")
    assert text == "Café retrieval\n\nindex"
    assert tokenize(text) == ["café", "retrieval", "index"]


def test_json_and_html_extraction():
    json_text = extract_text(
        b'{"title":"Distributed Search","tags":["Kafka","index"]}',
        "application/json",
        100,
        100000,
    )
    assert '"Distributed Search"' in json_text

    html_text = extract_text(
        b"<h1>Search</h1><script>doNotInclude()</script><p>documents</p>",
        "text/html",
        100,
        100000,
    )
    assert "Search" in html_text
    assert "documents" in html_text
    assert "doNotInclude" not in html_text


def test_pdf_extraction_handles_valid_empty_document():
    writer = PdfWriter()
    writer.add_blank_page(width=72, height=72)
    output = BytesIO()
    writer.write(output)
    assert extract_text(output.getvalue(), "application/pdf", 10, 100000) == ""


def test_chunk_windows_respect_overlap_and_chunk_size():
    chunks = chunk_tokens_into_windows(
        ["a", "b", "c", "d", "e", "f", "g"],
        max_tokens=4,
        overlap_tokens=1,
    )
    assert chunks == [["a", "b", "c", "d"], ["d", "e", "f", "g"]]


def test_simhash_recognizes_near_text():
    first = compute_simhash(tokenize("distributed retrieval indexes searchable documents"))
    second = compute_simhash(tokenize("distributed retrieval index searchable documents"))
    assert hamming_distance(first, second) <= 8
    assert 0 <= first < 2**64


def test_process_document_preserves_document_version_and_stable_chunk_ids():
    record = build_ingestion_record(
        b"Distributed retrieval processes documents for search.",
        document_version=7,
    )
    event = IngestionEvent.from_bytes(record.value)
    processed = process_document(
        event,
        b"Distributed retrieval processes documents for search.",
        max_pdf_pages=100,
        max_extracted_chars=100000,
        max_tokens_per_document=10000,
        chunk_tokens=3,
        chunk_overlap_tokens=1,
    )
    assert processed.sha256 == event.content_hash
    assert len(processed.chunk_ids) == 3
    assert processed.chunk_ids[0] == str(
        uuid.uuid5(event.document_id, "7:0")
    )
    assert processed.language == "en"


def test_process_document_rejects_mismatched_object_hash():
    record = build_ingestion_record(b"original")
    event = IngestionEvent.from_bytes(record.value)
    try:
        process_document(
            event,
            b"tampered",
            max_pdf_pages=100,
            max_extracted_chars=100000,
            max_tokens_per_document=10000,
            chunk_tokens=10,
            chunk_overlap_tokens=0,
        )
    except WorkerError as exc:
        assert exc.code == "CONTENT_HASH_MISMATCH"
    else:
        raise AssertionError("Mismatched content hash must be rejected")


def test_overlapping_windows_are_bounded_before_materializing():
    content = b"a " * 100
    event = IngestionEvent.from_bytes(build_ingestion_record(content).value)
    with pytest.raises(WorkerError) as raised:
        process_document(
            event, content, max_pdf_pages=100, max_extracted_chars=10000,
            max_tokens_per_document=1000, chunk_tokens=50, chunk_overlap_tokens=49,
            max_processed_bytes=500,
        )
    assert raised.value.code == "PROCESSED_SIZE_LIMIT"


def test_input_event_requires_supported_envelope_and_version():
    record = build_ingestion_record(b"content")
    envelope = json.loads(record.value)
    envelope["documentVersion"] = 0
    with pytest.raises(EventValidationError) as raised:
        IngestionEvent.from_bytes(json.dumps(envelope).encode())
    assert raised.value.code == "INVALID_ENVELOPE"
