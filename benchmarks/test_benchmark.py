import argparse
import json
import math
import os
import shutil
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import benchmark


def fixture_dataset(root):
    root.mkdir()
    (root / "qrels").mkdir()
    (root / "corpus.jsonl").write_text(
        '\n'.join(json.dumps(value) for value in [
            {"_id": "a", "title": "First", "text": "first document"},
            {"_id": "b", "title": "Second", "text": "second document"},
        ]) + '\n', encoding="utf-8")
    (root / "queries.jsonl").write_text(
        json.dumps({"_id": "q1", "text": "first"}) + '\n', encoding="utf-8")
    (root / "qrels" / "test.tsv").write_text(
        "query-id\tcorpus-id\tscore\nq1\ta\t2\nq1\tb\t1\n", encoding="utf-8")


class FixtureServer:
    def __init__(self):
        self.documents = []
        self.cache = set()
        self.status = 200
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def reply(self, status, data):
                encoded = json.dumps(data).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def do_GET(self):
                if owner.status != 200:
                    self.reply(owner.status, {})
                elif self.path == "/v1/model":
                    self.reply(200, {"model": "fixture"})
                else:
                    self.reply(200, {"status": "ok"})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path == "/api/v1/documents":
                    identifier = f"doc-{len(owner.documents)}"
                    owner.documents.append((identifier, body))
                    self.reply(202, {"documentId": identifier, "jobId": f"job-{identifier}"})
                elif self.path == "/documents-read/_count":
                    source = body["query"]["term"]["source"]
                    self.reply(200, {"count": sum(doc["source"] == source for _, doc in owner.documents)})
                elif self.path == "/api/v1/search":
                    key = (body["mode"], body["query"], body["filters"]["source"][0])
                    cache = "HIT" if key in owner.cache else "MISS"
                    owner.cache.add(key)
                    self.reply(200, {"mode": body["mode"], "cache": cache,
                                     "hits": [{"documentId": identifier}
                                              for identifier, _ in owner.documents]})
                else:
                    self.reply(404, {})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()


class BenchmarkTests(unittest.TestCase):
    def test_quality_uses_graded_gains_and_relevant_denominator(self):
        scores = benchmark.relevance_metrics(["x", "b", "a"], {"a": 2, "b": 1})
        self.assertAlmostEqual(scores["precision_at_10"], 0.2)
        self.assertAlmostEqual(scores["recall_at_10"], 1.0)
        self.assertAlmostEqual(scores["mrr_at_100"], 0.5)
        expected = (1 / math.log2(3) + 3 / math.log2(4)) / (3 + 1 / math.log2(3))
        self.assertAlmostEqual(scores["ndcg_at_10"], expected)
        with self.assertRaises(ValueError):
            benchmark.relevance_metrics(["a", "a"], {"a": 1})

    def test_percentile_interpolation_and_empty_results(self):
        self.assertEqual(benchmark.percentile([10, 20, 30], 95), 29)
        self.assertIsNone(benchmark.percentile([], 95))
        summary = benchmark.summarize([{"latency_ms": 8, "error": "failed"}], 1)
        self.assertEqual(summary["error_rate"], 1)
        self.assertIsNone(summary["quality_successful_queries_only"]["recall_at_10"])
        bypass = benchmark.summarize([{"latency_ms": 8, "cache": "BYPASS",
                                      "metrics": {name: 0.0 for name in (
                                          "precision_at_10", "recall_at_10", "ndcg_at_10",
                                          "mrr_at_100")}}], 1)
        self.assertIsNone(bypass["cache_hit_rate"])
        self.assertEqual(bypass["cache_bypass_rate"], 1)

    def test_failure_injection_restarts_worker_even_if_interrupted(self):
        calls = []
        with patch.object(benchmark, "docker_control", side_effect=lambda action, _: calls.append(action)):
            with patch.object(benchmark.time, "sleep", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    benchmark.interrupt_worker({"id": "a" * 64}, 1)
        self.assertEqual(calls, ["kill", "start"])

    def test_failure_injection_rejects_wrong_compose_project(self):
        worker = {"Id": "a" * 64, "State": {"Running": True},
                  "Config": {"Image": "test", "Labels": {
                      "com.docker.compose.service": "document-worker",
                      "com.docker.compose.project": "other-project"}}}
        with patch.object(benchmark.subprocess, "run") as process:
            process.return_value.stdout = json.dumps([worker])
            with self.assertRaisesRegex(RuntimeError, "selected Compose project"):
                benchmark.inspect_worker("a" * 12, "benchmark-project")
        with self.assertRaises(ValueError):
            benchmark.inspect_worker("worker-name", "benchmark-project")

    def test_comparison_rejects_incompatible_dataset(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            fixture_dataset(root / "dataset")
            metadata = benchmark.load_dataset(root / "dataset", 2, 1, 42)["metadata"]
            result = {
                "status": "complete", "run_id": "first", "dataset": metadata,
                "environment": benchmark.environment(),
                "configuration": {"concurrency": 1, "search_size": 100, "modes": list(benchmark.MODES),
                                  "passes": ["first", "repeat"], "worker_count_operator_declared": 1,
                                  "indexer_batch_size_operator_declared": 10,
                                  "failure_injection_requested": False},
                "ingestion": {"accepted_per_second": 2.0, "ingestion_to_visible_seconds": 1.0},
            }
            first, second = root / "first.json", root / "second.json"
            benchmark.write_json(first, result)
            result["run_id"] = "second"
            result["configuration"]["worker_count_operator_declared"] = 2
            benchmark.write_json(second, result)
            benchmark.compare_runs([first, second], root / "comparison")
            self.assertTrue((root / "comparison" / "ingestion-to-visible.svg").exists())
            result["dataset"]["seed"] = 7
            benchmark.write_json(second, result)
            with self.assertRaisesRegex(ValueError, "Dataset"):
                benchmark.compare_runs([first, second], root / "rejected")

    def test_http_client_rejects_non_loopback_plaintext(self):
        with self.assertRaises(ValueError):
            benchmark.HttpClient("http://example.org", "token", 1)

    def test_end_to_end_fixture_and_cache_outcomes(self):
        with tempfile.TemporaryDirectory() as temp, FixtureServer() as server:
            root = Path(temp)
            fixture_dataset(root / "dataset")
            args = argparse.Namespace(
                dataset=root / "dataset", documents=2, queries=1, seed=42,
                output=root / "run", report=root / "report.md", concurrency=1,
                request_timeout=3, index_timeout=3, poll_interval=0.01,
                workers=1, indexer_batch_size=10, failure_worker_id=None,
                failure_project=None, failure_downtime=1, platform_url=server.url,
                search_url=server.url, opensearch_url=server.url, embedding_url=server.url)
            with patch.dict(os.environ, {"BENCHMARK_TOKEN": "fixture-token"}):
                self.assertEqual(benchmark.run_benchmark(args), 0)
            raw = json.loads((root / "run" / "run.json").read_text(encoding="utf-8"))
            self.assertEqual(raw["status"], "complete")
            self.assertEqual(raw["ingestion"]["indexed_count"], 2)
            for mode in benchmark.MODES:
                first = raw["search"][f"{mode} / first"]["summary"]
                repeated = raw["search"][f"{mode} / repeat"]["summary"]
                self.assertEqual(first["cache_counts"]["MISS"], 1)
                self.assertEqual(repeated["cache_counts"]["HIT"], 1)
                self.assertEqual(first["quality_successful_queries_only"]["recall_at_10"], 1)
            self.assertNotIn("fixture-token", json.dumps(raw))
            self.assertTrue((root / "run" / "charts" / "ndcg.svg").exists())

    def test_failed_preflight_creates_explicit_incomplete_result(self):
        with tempfile.TemporaryDirectory() as temp, FixtureServer() as server:
            root = Path(temp)
            fixture_dataset(root / "dataset")
            server.status = 503
            args = argparse.Namespace(
                dataset=root / "dataset", documents=2, queries=1, seed=42,
                output=root / "run", report=root / "report.md", concurrency=1,
                request_timeout=3, index_timeout=3, poll_interval=0.01,
                workers=1, indexer_batch_size=10, failure_worker_id=None,
                failure_project=None, failure_downtime=1, platform_url=server.url,
                search_url=server.url, opensearch_url=server.url, embedding_url=server.url)
            with patch.dict(os.environ, {}, clear=True):
                self.assertEqual(benchmark.run_benchmark(args), 1)
            raw = json.loads((root / "run" / "run.json").read_text(encoding="utf-8"))
            self.assertEqual(raw["status"], "incomplete")
            self.assertIn("service preflight unavailable", raw["error"])
            self.assertNotIn("search", {key: value for key, value in raw.items() if key != "preflight"})
            self.assertIn("No measured benchmark data", (root / "run" / "charts" / "ndcg.svg").read_text())

    @unittest.skipUnless(shutil.which("javac") and shutil.which("java"), "Java compiler/runtime required")
    def test_real_educational_library_on_small_fixture(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            fixture_dataset(root / "dataset")
            dataset = benchmark.load_dataset(root / "dataset", 2, 1, 42)
            output = root / "run"
            output.mkdir()
            raw_path = output / "run.json"
            benchmark.write_json(raw_path, {
                "run_id": "fixture", "status": "incomplete", "dataset": dataset["metadata"],
                "environment": benchmark.environment(), "error": "fixture has no platform",
            })
            benchmark.run_library_smoke(root / "dataset", raw_path, root / "report.md")
            result = json.loads(raw_path.read_text(encoding="utf-8"))
            self.assertEqual(result["educational_bm25"]["indexed_documents"], 2)
            self.assertEqual(result["educational_bm25"]["passes"]["first"]["summary"]["requests"], 1)
            self.assertIn("Not the OpenSearch search service",
                          (root / "report.md").read_text(encoding="utf-8"))
            with self.assertRaisesRegex(ValueError, "already contains"):
                benchmark.run_library_smoke(root / "dataset", raw_path, root / "report.md")


if __name__ == "__main__":
    unittest.main()
