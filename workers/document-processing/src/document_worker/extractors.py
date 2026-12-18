import json
import re
import unicodedata
from io import BytesIO

from bs4 import BeautifulSoup
from pypdf import PdfReader

from .errors import WorkerError

SUPPORTED_MIME_TYPES = {
    "text/plain",
    "application/json",
    "text/html",
    "application/pdf",
}
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_EXCESS_NEWLINES = re.compile(r"\n{3,}")


def extract_text(
    data: bytes,
    mime_type: str,
    max_pdf_pages: int,
    max_extracted_chars: int,
) -> str:
    if mime_type not in SUPPORTED_MIME_TYPES:
        raise WorkerError("EXTRACTION", "UNSUPPORTED_MIME_TYPE", "Unsupported document media type")
    if mime_type == "application/pdf":
        try:
            reader = PdfReader(BytesIO(data), strict=False)
            if reader.is_encrypted:
                raise WorkerError("PDF_PARSE", "ENCRYPTED_PDF", "Encrypted PDFs are not supported")
            if len(reader.pages) > max_pdf_pages:
                raise WorkerError("PDF_PARSE", "PDF_PAGE_LIMIT", "PDF exceeds the configured page limit")
            parts: list[str] = []
            total_chars = 0
            for page in reader.pages:
                page_text = page.extract_text() or ""
                total_chars += len(page_text)
                if total_chars > max_extracted_chars:
                    raise WorkerError(
                        "PDF_PARSE",
                        "EXTRACTED_TEXT_LIMIT",
                        "PDF extracted text exceeds the configured character limit",
                    )
                parts.append(page_text)
            return "\n".join(parts)
        except WorkerError:
            raise
        except Exception as exc:
            raise WorkerError("PDF_PARSE", "INVALID_PDF", "PDF text extraction failed") from exc

    text = _decode_utf8(data)
    if mime_type == "text/plain":
        return text
    if mime_type == "application/json":
        try:
            parsed = json.loads(text)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise WorkerError("JSON_PARSE", "INVALID_JSON", "JSON document parsing failed") from exc
        extracted = json.dumps(parsed, ensure_ascii=False, sort_keys=True, indent=2)
        if len(extracted) > max_extracted_chars:
            raise WorkerError(
                "JSON_PARSE",
                "EXTRACTED_TEXT_LIMIT",
                "JSON extracted text exceeds the configured character limit",
            )
        return extracted
    soup = BeautifulSoup(text, "html.parser")
    for element in soup(["script", "style", "noscript", "template"]):
        element.decompose()
    extracted = soup.get_text(separator="\n")
    if len(extracted) > max_extracted_chars:
        raise WorkerError(
            "HTML_PARSE",
            "EXTRACTED_TEXT_LIMIT",
            "HTML extracted text exceeds the configured character limit",
        )
    return extracted


def normalize_text(text: str) -> str:
    normalized = unicodedata.normalize("NFC", text.replace("\r\n", "\n").replace("\r", "\n"))
    normalized = _CONTROL_CHARS.sub("", normalized)
    lines = [re.sub(r"[^\S\n]+", " ", line).strip() for line in normalized.split("\n")]
    return _EXCESS_NEWLINES.sub("\n\n", "\n".join(lines)).strip()


def _decode_utf8(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise WorkerError("TEXT_DECODE", "INVALID_UTF8", "Document is not valid UTF-8") from exc
