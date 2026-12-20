"""Reproducible, opt-in BEIR benchmark for the running retrieval platform."""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import math
import os
import platform
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape


ROOT = Path(__file__).resolve().parents[1]
SCIFACT_URL = "https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/scifact.zip"
MEMBERS = ("corpus.jsonl", "queries.jsonl", "qrels/test.tsv")
MAX_DOWNLOAD_BYTES = 100_000_000
MAX_MEMBER_BYTES = 100_000_000
MODES = ("KEYWORD", "SEMANTIC", "HYBRID")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def download_scifact(destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    archive = destination / "scifact.zip"
    if archive.exists() or (destination / "scifact").exists():
        raise FileExistsError("Dataset already exists; choose an empty destination.")
    request = urllib.request.Request(SCIFACT_URL, headers={"User-Agent": "retrieval-benchmark/1"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response, archive.open("xb") as target:
            total = 0
            while block := response.read(1024 * 1024):
                total += len(block)
                if total > MAX_DOWNLOAD_BYTES:
                    raise ValueError("Dataset archive exceeds the download limit")
                target.write(block)
        with zipfile.ZipFile(archive) as source:
            for name in MEMBERS:
                member = source.getinfo(f"scifact/{name}")
                if member.file_size > MAX_MEMBER_BYTES:
                    raise ValueError(f"Dataset member exceeds the size limit: {name}")
                target_path = destination / "scifact" / Path(name)
                target_path.parent.mkdir(parents=True, exist_ok=True)
                with source.open(member) as input_file, target_path.open("xb") as output_file:
                    shutil.copyfileobj(input_file, output_file)
        print(f"Downloaded {archive} sha256={sha256_file(archive)}")
    except (OSError, ValueError, zipfile.BadZipFile, KeyError) as error:
        raise RuntimeError(f"Dataset download/extraction failed; inspect {destination}: {error}") from error


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def load_dataset(directory: Path, limit: int, query_limit: int, seed: int) -> dict[str, Any]:
    if limit < 1 or query_limit < 1:
        raise ValueError("Document and query limits must be positive")
    corpus = read_jsonl(directory / MEMBERS[0])
    ids = [str(doc["_id"]) for doc in corpus]
    if len(set(ids)) != len(ids):
        raise ValueError("Corpus contains duplicate document IDs")
    corpus.sort(key=lambda doc: str(doc["_id"]))
    rng = random.Random(seed)
    selected = rng.sample(corpus, min(limit, len(corpus)))
    selected.sort(key=lambda doc: str(doc["_id"]))
    selected_ids = {str(doc["_id"]) for doc in selected}
    qrels: dict[str, dict[str, int]] = {}
    with (directory / MEMBERS[2]).open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            query_id, doc_id, relevance = row["query-id"], row["corpus-id"], int(row["score"])
            if relevance > 0 and doc_id in selected_ids:
                judgments = qrels.setdefault(query_id, {})
                if doc_id in judgments:
                    raise ValueError("Duplicate query/document relevance judgment")
                judgments[doc_id] = relevance
    queries = read_jsonl(directory / MEMBERS[1])
    query_ids = [str(query["_id"]) for query in queries]
    if len(set(query_ids)) != len(query_ids):
        raise ValueError("Queries contain duplicate IDs")
    queries.sort(key=lambda query: str(query["_id"]))
    eligible_queries = [query for query in queries if str(query["_id"]) in qrels]
    selected_queries = eligible_queries[:query_limit]
    if not selected_queries:
        raise ValueError("No queries have positive judgments within the selected corpus")
    return {
        "documents": selected,
        "queries": selected_queries,
        "qrels": qrels,
        "metadata": {
            "format": "BEIR",
            "name": directory.name,
            "split": "test",
            "corpus_documents": len(corpus),
            "selected_documents": len(selected),
            "total_queries": len(queries),
            "eligible_queries": len(eligible_queries),
            "selected_queries": len(selected_queries),
            "seed": seed,
            "document_limit": limit,
            "query_limit": query_limit,
            "files_sha256": {name: sha256_file(directory / Path(name)) for name in MEMBERS},
            "sampling": "seeded random sample of corpus sorted by ID; queries sorted by ID",
            "qrels_scope": "positive test judgments restricted to sampled documents",
        },
    }


def relevance_metrics(ranking: list[str], judgments: dict[str, int]) -> dict[str, float]:
    relevant = {doc: grade for doc, grade in judgments.items() if grade > 0}
    if not relevant:
        raise ValueError("A query must have at least one relevant document")
    if len(ranking) != len(set(ranking)):
        raise ValueError("Duplicate document IDs in search results")
    top = ranking[:10]
    found = sum(1 for doc in top if doc in relevant)
    dcg = sum((2 ** relevant.get(doc, 0) - 1) / math.log2(rank + 2)
              for rank, doc in enumerate(top))
    ideal = sorted(relevant.values(), reverse=True)[:10]
    idcg = sum((2 ** grade - 1) / math.log2(rank + 2) for rank, grade in enumerate(ideal))
    reciprocal = next((1.0 / rank for rank, doc in enumerate(ranking, 1) if doc in relevant), 0.0)
    return {
        "precision_at_10": found / 10.0,
        "recall_at_10": found / len(relevant),
        "ndcg_at_10": dcg / idcg,
        "mrr_at_100": reciprocal,
    }


def percentile(values: list[float], percentage: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentage / 100.0
    low, high = math.floor(position), math.ceil(position)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str,
                         headers: Any, newurl: str) -> None:
        return None


class HttpClient:
    def __init__(self, base: str, token: str | None, timeout: float):
        parsed = urllib.parse.urlsplit(base)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username or parsed.password or parsed.path not in ("", "/")
                or parsed.query or parsed.fragment):
            raise ValueError("Service URL must be an HTTP(S) origin without credentials or path")
        if parsed.scheme == "http" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("Plain HTTP is allowed only on loopback")
        self.base = base.rstrip("/")
        self.token = token
        self.timeout = timeout
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, method: str, path: str, body: dict[str, Any] | None = None,
                headers: dict[str, str] | None = None) -> tuple[int, dict[str, Any]]:
        request_headers = {"Accept": "application/json"}
        if self.token:
            request_headers["Authorization"] = f"Bearer {self.token}"
        if headers:
            request_headers.update(headers)
        data = None
        if body is not None:
            request_headers["Content-Type"] = "application/json"
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(self.base + path, data=data, headers=request_headers, method=method)
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                payload = response.read()
                decoded = json.loads(payload) if payload else {}
                if not isinstance(decoded, dict):
                    raise ValueError("Expected a JSON object")
                return response.status, decoded
        except urllib.error.HTTPError as error:
            return error.code, {}
        except (urllib.error.URLError, TimeoutError, socket.timeout, OSError) as error:
            raise ConnectionError(f"{method} {path}: {type(error).__name__}") from error


def command_output(arguments: list[str]) -> str | None:
    try:
        result = subprocess.run(arguments, cwd=ROOT, capture_output=True, text=True,
                                timeout=10, check=True)
        return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def memory_info() -> dict[str, Any]:
    if os.name == "nt":
        import ctypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [
                ("length", ctypes.c_ulong), ("load", ctypes.c_ulong),
                ("total_physical", ctypes.c_ulonglong), ("available_physical", ctypes.c_ulonglong),
                ("total_pagefile", ctypes.c_ulonglong), ("available_pagefile", ctypes.c_ulonglong),
                ("total_virtual", ctypes.c_ulonglong), ("available_virtual", ctypes.c_ulonglong),
                ("available_extended_virtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatus()
        status.length = ctypes.sizeof(status)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return {"error": "GlobalMemoryStatusEx failed"}
        return {"physical_bytes": status.total_physical,
                "available_physical_bytes": status.available_physical}
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        return {"physical_bytes": page_size * os.sysconf("SC_PHYS_PAGES"),
                "available_physical_bytes": page_size * os.sysconf("SC_AVPHYS_PAGES")}
    except (ValueError, OSError, AttributeError) as error:
        return {"error": str(error)}


def environment() -> dict[str, Any]:
    git_status = command_output(["git", "status", "--porcelain"])
    tracked_diff = command_output(["git", "diff", "--binary", "HEAD"])
    return {
        "timestamp_utc": utc_now(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "logical_cpus": os.cpu_count(),
        "memory": memory_info(),
        "python": platform.python_version(),
        "git_revision": command_output(["git", "rev-parse", "HEAD"]),
        "git_dirty": None if git_status is None else bool(git_status),
        "tracked_diff_sha256": (hashlib.sha256(tracked_diff.encode("utf-8")).hexdigest()
                                if tracked_diff is not None else None),
        "benchmark_script_sha256": sha256_file(Path(__file__)),
        "library_smoke_sha256": sha256_file(ROOT / "benchmarks" / "LibrarySmoke.java"),
        "docker": command_output(["docker", "version", "--format", "{{.Server.Version}}"]),
        "docker_resources": command_output(
            ["docker", "info", "--format", "{{.NCPU}} CPUs; {{.MemTotal}} bytes RAM"]),
        "compose": command_output(["docker", "compose", "version", "--short"]),
        "java": command_output(["java", "--version"]),
    }


def probe(client: HttpClient, path: str) -> dict[str, Any]:
    try:
        status, response = client.request("GET", path)
        return {"available": status == 200, "http_status": status, "response": response}
    except (ConnectionError, ValueError) as error:
        return {"available": False, "error": str(error)}


def indexed_count(opensearch: HttpClient, source: str) -> int:
    status, payload = opensearch.request(
        "POST", "/documents-read/_count", {"query": {"term": {"source": source}}})
    if status != 200 or not isinstance(payload.get("count"), int):
        raise RuntimeError(f"OpenSearch count failed (HTTP {status})")
    return payload["count"]


def ingest(platform_api: HttpClient, documents: list[dict[str, Any]], source: str,
           events_path: Path) -> tuple[list[dict[str, Any]], float]:
    accepted: list[dict[str, Any]] = []
    start = time.perf_counter()
    with events_path.open("x", encoding="utf-8") as events:
        for doc in documents:
            doc_id = str(doc["_id"])
            title = str(doc.get("title") or "").strip()[:240]
            text = str(doc.get("text") or "").strip()
            if not title:
                title = f"Document {doc_id}"[:240]
            if not text:
                text = title
            key = hashlib.sha256(f"{source}:{doc_id}".encode()).hexdigest()
            body = {"title": title, "source": source, "mimeType": "text/plain", "content": text}
            before = time.perf_counter()
            try:
                status, result = platform_api.request(
                    "POST", "/api/v1/documents", body, {"Idempotency-Key": key})
                record = {"dataset_id": doc_id, "http_status": status,
                          "latency_ms": (time.perf_counter() - before) * 1000}
                if status == 202 and result.get("documentId") and result.get("jobId"):
                    record.update(document_id=str(result["documentId"]), job_id=str(result["jobId"]))
                    accepted.append(record)
                else:
                    record["error"] = "ingestion rejected or response missing document/job ID"
            except ConnectionError as error:
                record = {"dataset_id": doc_id, "http_status": None,
                          "latency_ms": (time.perf_counter() - before) * 1000,
                          "error": str(error)}
            events.write(json.dumps(record) + "\n")
            events.flush()
    return accepted, time.perf_counter() - start


def wait_for_index(opensearch: HttpClient, source: str, expected: int,
                   timeout: float, poll: float) -> tuple[int, float]:
    start = time.perf_counter()
    while True:
        count = indexed_count(opensearch, source)
        if count == expected:
            return count, time.perf_counter() - start
        if count > expected:
            raise RuntimeError("Indexed count exceeds accepted count; source is not isolated")
        if time.perf_counter() - start >= timeout:
            return count, time.perf_counter() - start
        time.sleep(poll)


def inspect_worker(container_id: str, project: str) -> dict[str, Any]:
    if not re.fullmatch(r"[a-f0-9]{12,64}", container_id):
        raise ValueError("Failure injection requires an explicit hexadecimal container ID")
    try:
        completed = subprocess.run(["docker", "inspect", container_id], capture_output=True,
                                   text=True, timeout=15, check=True)
        details = json.loads(completed.stdout)
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Unable to inspect failure-injection worker: {error}") from error
    if len(details) != 1:
        raise RuntimeError("Worker container ID is ambiguous")
    worker = details[0]
    labels = worker.get("Config", {}).get("Labels") or {}
    if (not worker["Id"].startswith(container_id)
            or not worker["State"]["Running"]
            or labels.get("com.docker.compose.service") != "document-worker"
            or labels.get("com.docker.compose.project") != project):
        raise RuntimeError("Container is not a running document-worker in the selected Compose project")
    return {"id": worker["Id"], "compose_project": project,
            "image": worker["Config"]["Image"]}


def docker_control(action: str, container_id: str) -> None:
    try:
        subprocess.run(["docker", action, container_id], capture_output=True,
                       text=True, timeout=30, check=True)
    except (OSError, subprocess.SubprocessError) as error:
        raise RuntimeError(f"Docker {action} failed for selected worker: {error}") from error


def interrupt_worker(worker: dict[str, Any], downtime: float) -> float:
    start = time.perf_counter()
    docker_control("kill", worker["id"])
    try:
        time.sleep(downtime)
    finally:
        docker_control("start", worker["id"])
    return start


def execute_queries(search: HttpClient, queries: list[dict[str, Any]], qrels: dict[str, Any],
                    id_map: dict[str, str], source: str, mode: str,
                    concurrency: int) -> tuple[list[dict[str, Any]], float]:
    def run(query: dict[str, Any]) -> dict[str, Any]:
        query_id = str(query["_id"])
        request = {"query": str(query["text"]), "mode": mode, "size": 100,
                   "filters": {"source": [source]}, "highlight": False}
        start = time.perf_counter()
        try:
            status, response = search.request("POST", "/api/v1/search", request)
            row: dict[str, Any] = {"query_id": query_id, "http_status": status,
                                   "latency_ms": (time.perf_counter() - start) * 1000}
            if status != 200:
                row["error"] = f"HTTP {status}"
                return row
            if response.get("mode") != mode or not isinstance(response.get("hits"), list):
                raise ValueError("Invalid search response")
            cache = response.get("cache")
            if cache not in ("HIT", "MISS", "BYPASS"):
                raise ValueError("Invalid cache status")
            hits = [str(hit["documentId"]) for hit in response["hits"]]
            if len(hits) > 100 or any(hit not in id_map for hit in hits):
                raise ValueError("Search returned an unknown or excessive document ID")
            ranking = [id_map[hit] for hit in hits]
            row.update(cache=cache, ranking=ranking,
                       metrics=relevance_metrics(ranking, qrels[query_id]))
            return row
        except (ConnectionError, ValueError, KeyError, TypeError) as error:
            return {"query_id": query_id, "http_status": None,
                    "latency_ms": (time.perf_counter() - start) * 1000,
                    "error": str(error)}

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        rows = list(executor.map(run, queries))
    return rows, time.perf_counter() - start


def summarize(rows: list[dict[str, Any]], elapsed: float) -> dict[str, Any]:
    successful = [row for row in rows if "error" not in row]
    latencies = [row["latency_ms"] for row in rows]
    cache_counts = {name: sum(row.get("cache") == name for row in successful)
                    for name in ("HIT", "MISS", "BYPASS")}
    lookups = cache_counts["HIT"] + cache_counts["MISS"]
    metric_names = ("precision_at_10", "recall_at_10", "ndcg_at_10", "mrr_at_100")
    metrics = {name: (sum(row["metrics"][name] for row in successful) / len(successful)
                      if successful else None) for name in metric_names}
    return {
        "requests": len(rows),
        "successes": len(successful),
        "errors": len(rows) - len(successful),
        "error_rate": (len(rows) - len(successful)) / len(rows) if rows else None,
        "elapsed_seconds": elapsed,
        "requests_per_second": len(rows) / elapsed if elapsed > 0 else None,
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "p99_ms": percentile(latencies, 99),
        "cache_counts": cache_counts,
        "cache_hit_rate": cache_counts["HIT"] / lookups if lookups else None,
        "cache_bypass_rate": cache_counts["BYPASS"] / len(successful) if successful else None,
        "quality_successful_queries_only": metrics,
    }


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def svg_chart(path: Path, title: str, bars: list[tuple[str, float]], suffix: str) -> None:
    width, height = 760, max(140, 80 + 45 * len(bars))
    lines = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'viewBox="0 0 {width} {height}">',
             '<rect width="100%" height="100%" fill="white"/>',
             f'<text x="20" y="30" font-family="sans-serif" font-size="17">{escape(title)}</text>']
    if not bars:
        lines.append('<text x="20" y="75" font-family="sans-serif" font-size="14">'
                     'No measured benchmark data available.</text>')
    else:
        maximum = max(value for _, value in bars) or 1
        for index, (label, value) in enumerate(bars):
            y = 55 + index * 45
            bar_width = 390 * value / maximum
            lines.extend([
                f'<text x="20" y="{y + 15}" font-family="sans-serif" font-size="12">{escape(label)}</text>',
                f'<rect x="220" y="{y}" width="{bar_width:.2f}" height="20" fill="#326ca8"/>',
                f'<text x="{230 + bar_width:.2f}" y="{y + 15}" font-family="sans-serif" '
                f'font-size="12">{value:.3f}{escape(suffix)}</text>',
            ])
    lines.append("</svg>")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def render_report(result: dict[str, Any], output: Path, report: Path) -> None:
    phases = result.get("search", {})
    latency_bars, ndcg_bars = [], []
    lines = [
        "# Benchmark report",
        "",
        f"- Run: `{result['run_id']}`; status: **{result['status']}**.",
        f"- Started: {result['environment']['timestamp_utc']}.",
        f"- Dataset: BEIR {result['dataset'].get('name', 'unspecified')} test split; "
        f"{result['dataset']['selected_documents']} sampled documents, "
        f"{result['dataset']['selected_queries']} eligible queries; seed {result['dataset']['seed']}.",
        f"- Environment: {result['environment']['os']}; "
        f"{result['environment']['logical_cpus']} logical CPUs; "
        f"Docker allocation: {result['environment']['docker_resources'] or 'unavailable'}.",
        f"- Host memory: {result['environment']['memory']}.",
        f"- Raw data: [{(output / 'run.json').name}]"
        f"({Path(os.path.relpath(output / 'run.json', report.parent)).as_posix()}).",
        "",
        "Queries are conditioned on positive judgments within the sampled corpus. "
        "nDCG uses graded gain 2^relevance-1. MRR is truncated at 100. "
        "Quality averages exclude failed requests; review coverage and errors.",
        "",
    ]
    library = result.get("educational_bm25")
    if library:
        lines += [
            "## Standalone educational BM25 smoke",
            "",
            "**Not the OpenSearch search service:** this measures the repository's in-memory "
            "educational library, without ingestion, workers, Redis, or network calls. Its scoring "
            "and title handling differ from the platform. It is not comparable to platform results.",
            "",
            f"- Indexed {library['indexed_documents']} sampled documents in "
            f"{library['index_build_seconds']:.4f} s.",
        ]
        for label, entry in library["passes"].items():
            summary, quality = entry["summary"], entry["summary"]["quality_successful_queries_only"]
            lines.append(
                f"- {label}: {summary['requests']} queries; p50/p95/p99 "
                f"{summary['p50_ms']:.3f}/{summary['p95_ms']:.3f}/{summary['p99_ms']:.3f} ms; "
                f"{summary['requests_per_second']:.2f} queries/s (summed in-process service time); "
                f"P@10 {quality['precision_at_10']:.4f}, R@10 {quality['recall_at_10']:.4f}, "
                f"nDCG@10 {quality['ndcg_at_10']:.4f}, MRR@100 {quality['mrr_at_100']:.4f}.")
        lines += [
            "",
            f"[Educational latency chart]({Path(os.path.relpath(output / 'charts' / 'library-bm25.svg', report.parent)).as_posix()}) | "
            f"[Educational quality chart]({Path(os.path.relpath(output / 'charts' / 'library-quality.svg', report.parent)).as_posix()})",
            "",
        ]
        svg_chart(output / "charts" / "library-bm25.svg", "Standalone educational BM25 latency",
                  [(name, entry["summary"]["p95_ms"]) for name, entry in library["passes"].items()],
                  " ms")
        quality = library["passes"]["first"]["summary"]["quality_successful_queries_only"]
        svg_chart(output / "charts" / "library-quality.svg", "Standalone educational BM25 quality",
                  [(name, quality[key]) for name, key in (
                      ("P@10", "precision_at_10"), ("Recall@10", "recall_at_10"),
                      ("nDCG@10", "ndcg_at_10"), ("MRR@100", "mrr_at_100"))], "")
    ingestion = result.get("ingestion")
    if ingestion:
        lines += [
            "## Ingestion and indexing",
            "",
            f"- Accepted: {ingestion['accepted']} / {ingestion['attempted']}; "
            f"acceptance rate: {ingestion['accepted_per_second']:.3f} documents/s; "
            f"error rate: {ingestion['error_rate']:.3f}.",
            f"- Search-visible documents: {ingestion.get('indexed_count', 'unavailable')}; "
            f"post-ingestion drain: {ingestion.get('drain_seconds', 'unavailable')} s; "
            f"ingestion start to visibility: {ingestion.get('ingestion_to_visible_seconds', 'unavailable')} s.",
            "The drain is not exclusive indexer execution time; indexing overlaps ingestion.",
            "",
        ]
    else:
        lines += ["## Ingestion and indexing", "",
                  "Unavailable: no platform documents were ingested or indexed.", ""]
    failure = result.get("failure_recovery")
    if failure:
        lines += ["## Worker failure experiment", "",
                  f"- Status: {failure['status']}; indexed before termination: "
                  f"{failure['indexed_before']} / {failure['accepted']}; "
                  f"recovery seconds: {failure.get('recovery_seconds', 'unavailable')}.", ""]
    if phases:
        lines += ["## Retrieval", "",
                  "| Mode / pass | Success / requests | p50 / p95 / p99 ms | QPS | Errors | Cache hit rate | P@10 | R@10 | nDCG@10 | MRR@100 |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        def fmt(value: Any) -> str:
            return "unavailable" if value is None else f"{value:.3f}"
        for label, phase in phases.items():
            summary, quality = phase["summary"], phase["summary"]["quality_successful_queries_only"]
            lines.append(f"| {label} | {summary['successes']}/{summary['requests']} | "
                         f"{fmt(summary['p50_ms'])} / {fmt(summary['p95_ms'])} / {fmt(summary['p99_ms'])} | "
                         f"{fmt(summary['requests_per_second'])} | {fmt(summary['error_rate'])} | "
                         f"{fmt(summary['cache_hit_rate'])} | {fmt(quality['precision_at_10'])} | "
                         f"{fmt(quality['recall_at_10'])} | {fmt(quality['ndcg_at_10'])} | "
                         f"{fmt(quality['mrr_at_100'])} |")
            if summary["p95_ms"] is not None:
                latency_bars.append((label, summary["p95_ms"]))
            if quality["ndcg_at_10"] is not None:
                ndcg_bars.append((label, quality["ndcg_at_10"]))
        lines += ["", "The first and repeat passes are not assumed to be uncached and cached: "
                  "inspect the recorded HIT/MISS/BYPASS counts. Hit rate is HIT/(HIT+MISS); "
                  "bypasses are reported separately in raw data.", ""]
    else:
        lines += ["## Retrieval", "", "Unavailable: no search benchmark was completed.", ""]
    lines += [
        f"[Search latency chart]({Path(os.path.relpath(output / 'charts' / 'search-p95.svg', report.parent)).as_posix()}) | "
        f"[Relevance chart]({Path(os.path.relpath(output / 'charts' / 'ndcg.svg', report.parent)).as_posix()})",
        "",
    ]
    lines += [
        "## Incomplete comparisons",
        "",
        "- One versus two versus four workers and indexing batch sizes require separate, "
        "isolated runs with the same corpus and verified operator settings.",
        "- Worker failure recovery requires an explicitly selected disposable worker and "
        "a successful failure-injection run; no recovery is inferred from configuration. "
        "A backlog test does not prove that the killed worker held an active lease.",
        "- A 100,000-document run, full-corpus MRR, and production-scale conclusions are "
        "unavailable unless separately recorded.",
        "",
        "Results reflect only this environment and workload; they are not general performance claims.",
        "",
    ]
    if result.get("error"):
        lines += [f"**Blocker:** {result['error']}", ""]
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text("\n".join(lines), encoding="utf-8")
    svg_chart(output / "charts" / "search-p95.svg", "Search p95 latency", latency_bars, " ms")
    svg_chart(output / "charts" / "ndcg.svg", "nDCG@10", ndcg_bars, "")


def run_benchmark(args: argparse.Namespace) -> int:
    dataset = load_dataset(args.dataset, args.documents, args.queries, args.seed)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    token = os.environ.get("BENCHMARK_TOKEN")
    platform_api = HttpClient(args.platform_url, token, args.request_timeout)
    search = HttpClient(args.search_url, token, args.request_timeout)
    opensearch = HttpClient(args.opensearch_url, None, args.request_timeout)
    embedding = HttpClient(args.embedding_url, None, args.request_timeout)
    run_id = uuid.uuid4().hex
    source = f"benchmark-{run_id}"
    result: dict[str, Any] = {
        "run_id": run_id, "status": "incomplete", "environment": environment(),
        "dataset": dataset["metadata"], "source": source,
        "configuration": {
            "concurrency": args.concurrency, "request_timeout_seconds": args.request_timeout,
            "index_timeout_seconds": args.index_timeout, "index_poll_seconds": args.poll_interval,
            "worker_count_operator_declared": args.workers,
            "indexer_batch_size_operator_declared": args.indexer_batch_size,
            "search_size": 100, "modes": list(MODES), "passes": ["first", "repeat"],
            "failure_injection_requested": bool(args.failure_worker_id),
        },
        "preflight": {
            "platform": probe(platform_api, "/actuator/health"),
            "search": probe(search, "/actuator/health"),
            "opensearch": probe(opensearch, "/"),
            "embedding": probe(embedding, "/v1/model"),
            "token_configured": bool(token),
        },
    }
    return_code = 1
    try:
        unavailable = [name for name, value in result["preflight"].items()
                       if isinstance(value, dict) and not value["available"]]
        blockers = []
        if not token:
            blockers.append("BENCHMARK_TOKEN is not configured")
        if unavailable:
            blockers.append("service preflight unavailable: " + ", ".join(unavailable))
        if blockers:
            raise RuntimeError("; ".join(blockers))
        if bool(args.failure_worker_id) != bool(args.failure_project):
            raise ValueError("--failure-worker-id and --failure-project must be provided together")
        worker = (inspect_worker(args.failure_worker_id, args.failure_project)
                  if args.failure_worker_id else None)
        accepted, elapsed = ingest(platform_api, dataset["documents"], source, output / "ingestion.jsonl")
        ingestion_done = time.perf_counter()
        result["ingestion"] = {
            "attempted": len(dataset["documents"]), "accepted": len(accepted),
            "errors": len(dataset["documents"]) - len(accepted),
            "error_rate": (len(dataset["documents"]) - len(accepted)) / len(dataset["documents"]),
            "acceptance_seconds": elapsed,
            "accepted_per_second": len(accepted) / elapsed if elapsed else 0.0,
        }
        write_json(output / "run.json", result)
        if len(accepted) != len(dataset["documents"]):
            raise RuntimeError("Ingestion incomplete; no retrieval quality or throughput comparison was run")
        failure_start = None
        if worker:
            before_failure = indexed_count(opensearch, source)
            result["failure_recovery"] = {"worker": worker, "indexed_before": before_failure,
                                          "accepted": len(accepted)}
            if before_failure >= len(accepted):
                result["failure_recovery"]["status"] = "not_performed_no_backlog"
                raise RuntimeError("No outstanding documents at failure-injection time")
            failure_start = interrupt_worker(worker, args.failure_downtime)
            result["failure_recovery"].update(status="worker_restarted",
                                              downtime_seconds=args.failure_downtime)
            write_json(output / "run.json", result)
        count, wait_seconds = wait_for_index(opensearch, source, len(accepted),
                                             args.index_timeout, args.poll_interval)
        drain = time.perf_counter() - ingestion_done
        result["ingestion"].update(indexed_count=count, drain_seconds=drain,
                                   index_poll_wait_seconds=wait_seconds,
                                   ingestion_to_visible_seconds=elapsed + drain)
        if failure_start is not None:
            result["failure_recovery"].update(
                indexed_after=count,
                recovery_seconds=time.perf_counter() - failure_start if count == len(accepted) else None,
                status="backlog_visible" if count == len(accepted) else "timed_out")
        write_json(output / "run.json", result)
        if count != len(accepted):
            raise RuntimeError("Index visibility timed out before all accepted documents appeared")
        id_map = {record["document_id"]: record["dataset_id"] for record in accepted}
        result["search"] = {}
        for mode in MODES:
            for pass_name in ("first", "repeat"):
                rows, wall = execute_queries(search, dataset["queries"], dataset["qrels"],
                                             id_map, source, mode, args.concurrency)
                result["search"][f"{mode} / {pass_name}"] = {
                    "summary": summarize(rows, wall), "requests": rows}
                write_json(output / "run.json", result)
        errors = sum(phase["summary"]["errors"] for phase in result["search"].values())
        result["status"] = "complete" if errors == 0 else "incomplete"
        if errors:
            result["error"] = f"{errors} search requests failed; quality excludes failures"
        else:
            return_code = 0
    except (ConnectionError, OSError, RuntimeError, ValueError) as error:
        result["error"] = str(error)
    finally:
        result["finished_utc"] = utc_now()
        write_json(output / "run.json", result)
        render_report(result, output, args.report.resolve())
    return return_code


def compare_runs(paths: list[Path], output: Path) -> None:
    if len(paths) < 2:
        raise ValueError("Provide at least two run.json files")
    runs = [json.loads(path.read_text(encoding="utf-8")) for path in paths]
    reference = runs[0]
    if any(run["status"] != "complete" for run in runs):
        raise ValueError("Only complete runs can be compared")
    dataset_keys = ("files_sha256", "seed", "document_limit", "query_limit")
    config_keys = ("concurrency", "search_size", "modes", "passes")
    env_keys = ("os", "machine", "processor", "logical_cpus", "docker_resources", "git_revision",
                "tracked_diff_sha256", "benchmark_script_sha256", "python", "java", "docker")
    for run in runs[1:]:
        if any(run["dataset"][key] != reference["dataset"][key] for key in dataset_keys):
            raise ValueError("Dataset, seed or sample size differs between runs")
        if any(run["configuration"][key] != reference["configuration"][key] for key in config_keys):
            raise ValueError("Search workload differs between runs")
        if any(run["environment"][key] != reference["environment"][key] for key in env_keys):
            raise ValueError("Recorded hardware, Docker allocation or git revision differs")
    output.mkdir(parents=True, exist_ok=False)
    comparisons = []
    for run in runs:
        config, ingestion = run["configuration"], run["ingestion"]
        comparisons.append({
            "run_id": run["run_id"],
            "workers_operator_declared": config["worker_count_operator_declared"],
            "batch_size_operator_declared": config["indexer_batch_size_operator_declared"],
            "failure_injection_requested": config["failure_injection_requested"],
            "accepted_per_second": ingestion["accepted_per_second"],
            "ingestion_to_visible_seconds": ingestion["ingestion_to_visible_seconds"],
        })
    write_json(output / "comparison.json", {"runs": comparisons,
        "warning": "Worker count, batch size, fresh isolated index, CPU contention and cache state "
                   "are operator assertions and were not automatically verified."})
    bars = [(f"{row['workers_operator_declared']} workers / batch {row['batch_size_operator_declared']}",
             row["ingestion_to_visible_seconds"]) for row in comparisons]
    svg_chart(output / "ingestion-to-visible.svg", "Ingestion to index visibility", bars, " s")
    (output / "README.md").write_text(
        "# Comparison\n\n"
        "See `comparison.json` and `ingestion-to-visible.svg`. Worker counts and batch sizes are "
        "operator-declared, not verified. Validate isolation, configuration, workload and host "
        "contention before interpreting these numbers. Failure-injected runs must not be "
        "interpreted as ordinary scaling measurements.\n", encoding="utf-8")


def run_library_smoke(dataset_path: Path, run_path: Path, report_path: Path) -> None:
    result = json.loads(run_path.read_text(encoding="utf-8"))
    if "educational_bm25" in result:
        raise ValueError("This run already contains an educational measurement; use a new run")
    metadata = result["dataset"]
    if metadata["selected_documents"] > 2000:
        raise ValueError("The in-memory educational smoke is limited to 2,000 documents")
    dataset = load_dataset(dataset_path, metadata["document_limit"], metadata["query_limit"],
                           metadata["seed"])
    if dataset["metadata"]["files_sha256"] != metadata["files_sha256"]:
        raise ValueError("Dataset files do not match the recorded smoke run")
    result["dataset"] = dataset["metadata"]

    def encode(value: str) -> str:
        return base64.b64encode(value.encode("utf-8")).decode("ascii")

    lines = []
    for doc in dataset["documents"]:
        text = f"{doc.get('title') or ''}\n{doc.get('text') or ''}"
        lines.append(f"D\t{encode(str(doc['_id']))}\t{encode(text)}")
    for query in dataset["queries"]:
        lines.append(f"Q\t{encode(str(query['_id']))}\t{encode(str(query['text']))}")
    java_sources = sorted((ROOT / "libraries" / "retrieval-algorithms" / "src" / "main" /
                           "java" / "com" / "retrieval" / "algorithms").glob("*.java"))
    if not java_sources:
        raise RuntimeError("Educational library source files are missing")
    with tempfile.TemporaryDirectory(prefix="retrieval-benchmark-") as directory:
        try:
            subprocess.run(["javac", "-encoding", "UTF-8", "-d", directory,
                            *(str(source) for source in java_sources), str(ROOT / "benchmarks" / "LibrarySmoke.java")],
                           capture_output=True, text=True, timeout=120, check=True)
            process = subprocess.run(["java", "-cp", directory, "LibrarySmoke"],
                                     input="\n".join(lines) + "\n", capture_output=True,
                                     text=True, encoding="utf-8", timeout=120, check=True)
        except (OSError, subprocess.SubprocessError) as error:
            raise RuntimeError(f"Educational Java smoke failed: {error}") from error
    passes: dict[str, list[dict[str, Any]]] = {"first": [], "repeat": []}
    indexed_documents = None
    index_build_seconds = None
    for line in process.stdout.splitlines():
        fields = line.split("\t")
        if fields[0] == "I" and len(fields) == 3:
            indexed_documents, index_build_seconds = int(fields[1]), int(fields[2]) / 1e9
        elif fields[0] == "Q" and len(fields) == 5 and fields[1] in passes:
            query_id = base64.b64decode(fields[2], validate=True).decode("utf-8")
            ranking = ([base64.b64decode(item, validate=True).decode("utf-8")
                        for item in fields[4].split(",")] if fields[4] else [])
            passes[fields[1]].append({
                "query_id": query_id, "latency_ms": int(fields[3]) / 1e6,
                "cache": "BYPASS", "ranking": ranking,
                "metrics": relevance_metrics(ranking, dataset["qrels"][query_id]),
            })
        else:
            raise ValueError("Invalid educational benchmark output")
    if indexed_documents != len(dataset["documents"]) or any(
            len(rows) != len(dataset["queries"]) for rows in passes.values()):
        raise RuntimeError("Educational benchmark did not return every document and query")
    result["educational_bm25"] = {
        "measured_utc": utc_now(), "engine": "in-memory educational Java library, not OpenSearch",
        "environment": environment(),
        "indexed_documents": indexed_documents, "index_build_seconds": index_build_seconds,
        "bm25_k1": 1.2, "bm25_b": 0.75, "cache": "not applicable",
        "passes": {name: {"summary": summarize(rows, sum(row["latency_ms"] for row in rows) / 1000),
                          "requests": rows} for name, rows in passes.items()},
    }
    write_json(run_path, result)
    render_report(result, run_path.parent, report_path)


def positive_int(value: str) -> int:
    result = int(value)
    if result <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def positive_float(value: str) -> float:
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise argparse.ArgumentTypeError("must be finite and positive")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    download = subparsers.add_parser("download", help="Download the public SciFact BEIR dataset")
    download.add_argument("--destination", type=Path, default=ROOT / "benchmarks" / "datasets" / "downloads")
    run = subparsers.add_parser("run", help="Benchmark an already-running isolated deployment")
    run.add_argument("--dataset", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True, help="New results directory")
    run.add_argument("--report", type=Path, required=True)
    run.add_argument("--documents", type=positive_int, default=250)
    run.add_argument("--queries", type=positive_int, default=30)
    run.add_argument("--seed", type=int, default=42)
    run.add_argument("--concurrency", type=positive_int, default=1)
    run.add_argument("--request-timeout", type=positive_float, default=15)
    run.add_argument("--index-timeout", type=positive_float, default=1800)
    run.add_argument("--poll-interval", type=positive_float, default=5)
    run.add_argument("--workers", type=positive_int, required=True,
                     help="Operator-declared worker count, not automatically verified")
    run.add_argument("--indexer-batch-size", type=positive_int, required=True,
                     help="Operator-declared INDEXER_BATCH_SIZE, not automatically verified")
    run.add_argument("--failure-worker-id",
                     help="Opt in to killing and restarting this exact disposable worker container ID")
    run.add_argument("--failure-project",
                     help="Required Compose project label for failure injection")
    run.add_argument("--failure-downtime", type=positive_float, default=5)
    run.add_argument("--platform-url", default="http://127.0.0.1:8080")
    run.add_argument("--search-url", default="http://127.0.0.1:8083")
    run.add_argument("--opensearch-url", default="http://127.0.0.1:9200")
    run.add_argument("--embedding-url", default="http://127.0.0.1:8081")
    compare = subparsers.add_parser("compare", help="Compare compatible completed run.json files")
    compare.add_argument("--runs", type=Path, nargs="+", required=True)
    compare.add_argument("--output", type=Path, required=True)
    library = subparsers.add_parser("library-smoke", help="Measure the standalone Java BM25 library")
    library.add_argument("--dataset", type=Path, required=True)
    library.add_argument("--run", type=Path, required=True, help="Existing preflight run.json")
    library.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "download":
            download_scifact(args.destination)
            return 0
        if args.command == "compare":
            compare_runs(args.runs, args.output)
            return 0
        if args.command == "library-smoke":
            run_library_smoke(args.dataset, args.run, args.report)
            return 0
        return run_benchmark(args)
    except (OSError, ValueError, RuntimeError, KeyError, json.JSONDecodeError) as error:
        print(f"Benchmark failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
