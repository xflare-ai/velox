"""Synthetic paired cell with deliberately different families and diagnostics."""
import collections
import contextlib
import io
import unittest

from summarize_tpcds import paired_summary


class PairedSummaryTest(unittest.TestCase):
    def test_paired(self):
        records = collections.defaultdict(list)
        records["header"].append(dict(statement_id="03.1", source="fake",
                                      boundary_order=["imc", "b2cmi"]))
        records["pair"].append(dict(block=-1, repeat=0, valid=True))
        for b in range(12):
            for k in range(12):
                records["pair"].append(dict(block=b, repeat=k, valid=True))
                for mode in "ABDI":
                    records["run"].append(dict(
                        valid=True, reference_check="match", phase="primary",
                        mode=mode, repeat=k, block=b, primary_wall_ns=100,
                        imc=dict(valid=True, read_count=2, write_count=3),
                        b2cmi=dict(valid=True, read_count=4, write_count=8,
                                   full_count=6, partial_count=2),
                        policy=dict(one_in=64, certain_first=0),
                        sample_family="imc" if mode == "I" else "b2cmi",
                        selected_calls=1, valid_samples=1, call_records=1,
                        records_dropped=0, dropped_calls=0,
                        selected_read_bytes=64, selected_write_bytes=128))
        summary = dict(complete=True, call_records_complete=True,
                       d_seeds_all_distinct=True, failed_pairs=0,
                       executions=576, arms=0)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertTrue(paired_summary(records, summary))
        # 12 * (64 * 3 - 12) vs 12 * (64 * 3 - 5).
        self.assertIn("total absolute_error_D-I -84", output.getvalue())
        self.assertIn("read absolute_error_D-I -24", output.getvalue())
        self.assertIn("write absolute_error_D-I -60", output.getvalue())
        records["pair"].pop()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertFalse(paired_summary(records, summary))
        self.assertIn("incomplete pair records", output.getvalue())


if __name__ == "__main__":
    unittest.main()
