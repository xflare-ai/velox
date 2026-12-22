"""Tests for the local TPC-DS coverage driver."""
import json
import subprocess
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import patch

from coverage_tpcds import probe, select


class Coverage(unittest.TestCase):
    def test_selection(self):
        self.assertEqual(len(select("1-99")), 103)
        self.assertEqual(select("3,14.2,23-24"),
                         ["03.1", "14.2", "23.1", "23.2", "24.1", "24.2"])
        for bad in ("", "0", "100", "3.", "3.2", "3,3", "4-1", "2-3.1"):
            with self.assertRaises(ValueError):
                select(bad)

    @patch("coverage_tpcds.subprocess.run")
    def test_probe(self, run):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            args = Namespace(root=root, reference=root, output=root,
                             binary=root / "fake", timeout=5)
            (root / "03.1.json").write_text('{"count":38}')
            log = root / "03.1.jsonl"
            run.return_value.returncode = 1
            log.write_text('{"record":"failure","code":"no_plan"}\n')
            self.assertEqual(probe(args, "03.1")["reason"], "no_plan")
            run.return_value.returncode = 0
            record = dict(record="run", result_rows=38, inner_wall_ns=123000,
                          operators=[{}], plan_fingerprint="digest")
            log.write_text(json.dumps(record) + '\n{"record":"summary","complete":true}\n')
            result = probe(args, "03.1")
            self.assertTrue(result["supported"])
            self.assertEqual(result["inner_ms"], .123)
            self.assertEqual(result["operators"], 1)
            run.side_effect = subprocess.TimeoutExpired("cell", 5)
            self.assertEqual(probe(args, "03.1")["reason"], "timeout")


if __name__ == "__main__":
    unittest.main()
