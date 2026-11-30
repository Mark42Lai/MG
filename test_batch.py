"""分批進度、額度預算、基本面快取。不打 FinMind。"""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone

import pandas as pd

import scan_state
import screen
import screen_config as cfg


SIGNAL = date(2026, 11, 30)
TAIPEI = timezone(timedelta(hours=8))


class BudgetTests(unittest.TestCase):
    def test_budget_stops_at_the_limit(self):
        budget = scan_state.RequestBudget(2)
        budget.spend()
        budget.spend()
        with self.assertRaises(scan_state.BudgetExhausted):
            budget.spend()
        self.assertEqual(budget.used, 2)

    def test_rank_only_when_most_of_the_universe_was_scanned(self):
        self.assertTrue(scan_state.ranking_allowed(0, 1000))
        self.assertTrue(scan_state.ranking_allowed(100, 1000))
        self.assertFalse(scan_state.ranking_allowed(101, 1000))
        self.assertFalse(scan_state.ranking_allowed(10, 0))


class ProgressTests(unittest.TestCase):
    def test_pending_skips_settled_and_a_new_day_starts_clean(self):
        progress = scan_state.fresh_progress(SIGNAL)
        progress["universe"] = ["1101", "1102", "1103"]
        progress["stocks"]["1101"] = {"settled": True, "kind": "not_breakout"}
        progress["stocks"]["1102"] = {"settled": False, "attempts": 1}
        self.assertEqual(scan_state.pending_ids(progress), ["1102", "1103"])
        root = self._root()
        scan_state.save_state(root, progress, {})
        reloaded = scan_state.load_progress(root, SIGNAL)
        self.assertEqual(scan_state.pending_ids(reloaded), ["1102", "1103"])
        nxt = scan_state.load_progress(root, date(2026, 12, 1))
        self.assertEqual(nxt["universe"], [])
        self.assertEqual(nxt["trade_date"], "2026-12-01")

    def test_summary_counts_missing_names(self):
        progress = scan_state.fresh_progress(SIGNAL)
        progress["universe"] = ["1101", "1102", "1103", "1104"]
        progress["stocks"] = {
            "1101": {"settled": True, "kind": "not_breakout"},
            "1102": {"settled": True, "kind": "gate_fail"},
            "1103": {"settled": True, "kind": "pass", "row": {"code": "1103"}},
        }
        scan_state.record_batch(
            progress,
            when=datetime(2026, 11, 30, 18, 30, tzinfo=TAIPEI),
            requests=10,
            status="partial",
        )
        summary = scan_state.summarize(progress)
        self.assertEqual(summary["breakouts"], 2)
        self.assertEqual(summary["failed_gate"], 1)
        self.assertEqual(summary["gate_pass"], 1)
        self.assertEqual(summary["unscanned_ids"], ["1104"])
        self.assertEqual(summary["batches"][0]["hour"], 18)
        self.assertFalse(summary["ranked"])

    def _root(self):
        import tempfile
        from pathlib import Path

        return Path(tempfile.mkdtemp())


class CacheTests(unittest.TestCase):
    def test_statement_cache_expires_and_roundtrips(self):
        frame = pd.DataFrame(
            [{"date": "2026-09-30", "type": "OrdinaryShare", "value": 100.0, "origin_name": "普通股股本"}]
        )
        fund = {}
        scan_state.store_frame(fund, "6505", "balance", SIGNAL, frame)
        restored = scan_state.frame_from_cache(fund, "6505", "balance", SIGNAL)
        self.assertEqual(float(restored.iloc[0]["value"]), 100.0)
        later = scan_state.frame_from_cache(fund, "6505", "balance", date(2027, 3, 1))
        self.assertIsNone(later)
        stale_period = {
            "6505": {
                "balance": {
                    "fetched_on": "2026-11-30",
                    "records": [{"date": "2026-03-31", "type": "OrdinaryShare", "value": 1}],
                }
            }
        }
        self.assertIsNone(scan_state.frame_from_cache(stale_period, "6505", "balance", SIGNAL))

    def test_dividend_cache_lasts_longer_than_revenue(self):
        fund = {}
        scan_state.store_frame(fund, "2330", "dividend", date(2026, 8, 1), pd.DataFrame([{"year": "114年"}]))
        scan_state.store_frame(fund, "2330", "revenue", date(2026, 10, 1), pd.DataFrame([{"revenue": 1}]))
        self.assertIsNotNone(scan_state.frame_from_cache(fund, "2330", "dividend", SIGNAL))
        self.assertIsNone(scan_state.frame_from_cache(fund, "2330", "revenue", SIGNAL))


class MessageTests(unittest.TestCase):
    def test_header_mentions_unscanned_names(self):
        counts = {
            "breakouts": 4,
            "skipped_missing": 1,
            "failed_gate": 1,
            "gate_pass": 2,
            "shown": 2,
            "scan_errors": 0,
            "unscanned": 12,
            "universe": 100,
            "ranked": True,
            "batches": [],
        }
        text = screen.build_messages(SIGNAL, counts, [])[0]
        self.assertIn("未掃描 12 檔", text)
        incomplete = screen.build_incomplete_message(SIGNAL, {**counts, "unscanned": 400, "universe": 1000, "batches": [{}, {}]})
        self.assertIn("不列前 10", incomplete[0])
        self.assertNotIn("基本面", incomplete[0])
        self.assertLessEqual(cfg.BATCH_REQUEST_BUDGET + cfg.FINALIZER_RETRY_BUDGET, cfg.FREE_TIER_HOURLY_LIMIT)


if __name__ == "__main__":
    unittest.main()
