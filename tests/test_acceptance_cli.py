import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from block_io_tag_validator.acceptance import run_acceptance
from block_io_tag_validator.cli import main as cli_main

ROOT = Path(__file__).resolve().parents[1]


class AcceptanceAndCliTests(unittest.TestCase):
    def test_acceptance_matrix_passes_for_one_seed(self) -> None:
        with tempfile.TemporaryDirectory(dir=ROOT) as temporary:
            output = Path(temporary) / "acceptance.json"
            report = run_acceptance(seeds=(7,), output_path=output)
            self.assertTrue(report["ok"])
            self.assertEqual(report["summary"]["failedChecks"], 0)
            self.assertGreaterEqual(report["summary"]["worstIopsRatio"], 0.75)
            self.assertLessEqual(report["summary"]["worstP99Ratio"], 1.15)
            loaded = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(loaded["ok"])

    def test_cli_acceptance_exit_code_and_output(self) -> None:
        with tempfile.TemporaryDirectory(dir=ROOT) as temporary:
            output = Path(temporary) / "cli-acceptance.json"
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                code = cli_main(["acceptance", "--seeds", "7", "--output", str(output)])
            self.assertEqual(code, 0)
            self.assertIn("acceptance ok=True", stdout.getvalue())
            self.assertTrue(output.exists())

    def test_module_version_command(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "block_io_tag_validator", "--version"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("1.0.0", result.stdout)

    def test_cli_run_incident_json(self) -> None:
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code = cli_main(["run", "--profile", "incident", "--json"])
        self.assertEqual(code, 0)
        report = json.loads(stdout.getvalue())
        self.assertTrue(report["ok"])
        self.assertEqual(report["statistics"]["writeback_applications"], 10)
