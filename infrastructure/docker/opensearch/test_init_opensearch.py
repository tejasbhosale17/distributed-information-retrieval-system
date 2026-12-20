import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("init-opensearch.sh")


def shell_path(path):
    value = path.as_posix()
    return "/" + value[0].lower() + value[2:] if os.name == "nt" else value


class InitOpenSearchTest(unittest.TestCase):
    def run_initializer(self, read_status="404", write_status="404"):
        shell = os.environ.get("TEST_SH") or shutil.which("sh")
        if not shell:
            self.skipTest("POSIX shell is unavailable")
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            curl = directory / "curl"
            curl.write_text(
                "#!/bin/sh\n"
                'printf "%s\\n" "$*" >> "$CURL_LOG"\n'
                'case "$*" in *--write-out*)\n'
                '  case "$*" in */_alias/documents-read*) printf "%s" "$READ_STATUS";;\n'
                '    */_alias/documents-write*) printf "%s" "$WRITE_STATUS";;\n'
                '    *) printf "404";; esac;;\n'
                'esac\n',
                encoding="utf-8",
            )
            curl.chmod(0o755)
            log = directory / "calls"
            environment = os.environ.copy()
            environment.update(
                TEST_BIN=shell_path(directory),
                CURL_LOG=shell_path(log),
                READ_STATUS=read_status,
                WRITE_STATUS=write_status,
            )
            result = subprocess.run(
                [shell, "-c", 'PATH="$TEST_BIN:$PATH"; export PATH; . "$1"', "test", str(SCRIPT)],
                env=environment, capture_output=True, text=True,
            )
            calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
            return result, calls

    def test_new_aliases_include_filter_and_write_index(self):
        result, calls = self.run_initializer()
        self.assertEqual(result.returncode, 0, result.stderr)
        actions = [
            json.loads(call.split("--data ", 1)[1])["actions"][0]["add"]
            for call in calls
            if " --data " in call
        ]
        self.assertEqual(
            actions,
            [
                {
                    "index": "documents-indexer-v2",
                    "alias": "documents-read",
                    "filter": {"term": {"deleted": False}},
                },
                {
                    "index": "documents-indexer-v2",
                    "alias": "documents-write",
                    "is_write_index": True,
                },
            ],
        )

    def test_existing_aliases_are_not_repointed(self):
        result, calls = self.run_initializer("200", "200")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(any(" --data " in call for call in calls))

    def test_unexpected_alias_status_is_an_error(self):
        result, _ = self.run_initializer("503")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Unexpected status 503", result.stderr)


if __name__ == "__main__":
    unittest.main()
