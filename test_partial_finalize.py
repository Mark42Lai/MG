"""06:00 截止未掃完時輸出 status: partial 名單。不打 FinMind，也不送 LINE。"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import scan_state
import screen
import gsr_scanner


TAIPEI = timezone(timedelta(hours=8))
SIGNAL = date(2026, 12, 2)  # Wednesday
MORNING = date(2026, 12, 3)


def at(hour: int, minute: int = 0, day: date = SIGNAL) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=TAIPEI)


def scored_row(code: str, score: float) -> dict:
    raw = {
        "revenue_yoy_12m": 20.0,
        "revenue_yoy_3m": 30.0,
        "eps_ttm": 5.0,
        "eps_periods": 4,
        "roe": 15.0,
        "gross_margin": 30.0,
        "gross_margin_trend": 8.0,
        "debt_ratio": 30.0,
        "operating_cashflow": 1.0,
        "dividend_streak": 5,
        "per": 8.0,
        "pbr": 1.0,
        "dividend_yield": 5.0,
    }
    row = screen.make_scored_row(
        {
            "code": code,
            "name": f"測試{code}",
            "close": 100.0,
            "hc": 90.0,
            "breakout_pct": 2.0,
            "volume_ratio": 1.5,
            "avg20_lots": 800.0,
            "volume_today_lots": 1200.0,
            "capital_yi": 50.0,
            "capital_source": "OrdinaryShare",
            "capital_date": "2026-09-30",
            "shares_outstanding": 5_000_000_000.0,
            "turnover_pct": 0.2,
        },
        raw,
    )
    row["fundamentals_score"] = score
    return row


def mark_incomplete_with_passes(progress: dict, *, universe: int = 100, scanned: int = 80, passes: int = 12) -> None:
    progress["universe"] = [f"{index:04d}" for index in range(1, universe + 1)]
    progress["names"] = {stock_id: f"測試{stock_id}" for stock_id in progress["universe"]}
    for index in range(1, scanned + 1):
        stock_id = f"{index:04d}"
        if index <= passes:
            progress["stocks"][stock_id] = {
                "settled": True,
                "kind": "pass",
                "row": scored_row(stock_id, 100.0 - index),
            }
        else:
            progress["stocks"][stock_id] = {"settled": True, "kind": "not_breakout"}
    scan_state.record_batch(progress, when=at(22, 30), requests=450, status="partial")


def mark_complete_with_passes(progress: dict, *, universe: int = 20, passes: int = 12) -> None:
    progress["universe"] = [f"{index:04d}" for index in range(1, universe + 1)]
    progress["names"] = {stock_id: f"測試{stock_id}" for stock_id in progress["universe"]}
    for index in range(1, universe + 1):
        stock_id = f"{index:04d}"
        if index <= passes:
            progress["stocks"][stock_id] = {
                "settled": True,
                "kind": "pass",
                "row": scored_row(stock_id, 100.0 - index),
            }
        else:
            progress["stocks"][stock_id] = {"settled": True, "kind": "not_breakout"}
    scan_state.record_batch(progress, when=at(22, 30), requests=450, status="ok")


class PartialPlanTests(unittest.TestCase):
    def test_cap_incomplete_finalizes_as_partial(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        capped = gsr_scanner.plan_session(
            at(*gsr_scanner.SCAN_CAP, day=MORNING),
            progress,
            SIGNAL,
            started_at=at(4, 50, MORNING),
        )
        self.assertEqual(capped, {"action": "finalize", "reason": "partial"})
        self.assertFalse(
            gsr_scanner.should_send_line(
                ranked=False, dry_run=False, official=True, already_sent=False
            )
        )

    def test_partial_published_at_stops_later_runs(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        progress["partial_published_at"] = at(6, 5, MORNING).isoformat()
        later = gsr_scanner.plan_session(
            at(6, 15, MORNING),
            progress,
            SIGNAL,
            started_at=at(6, 15, MORNING),
        )
        self.assertEqual(later, {"action": "stop", "reason": "partial_published"})

    def test_before_cap_incomplete_still_batches(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        scan_state.record_batch(progress, when=at(4, 30, MORNING), requests=450, status="partial")
        decision = gsr_scanner.plan_session(
            at(5, 30, MORNING),
            progress,
            SIGNAL,
            started_at=at(4, 50, MORNING),
        )
        self.assertEqual(decision["action"], "batch")
        self.assertNotEqual(decision.get("reason"), "partial")


class CoverageHelperTests(unittest.TestCase):
    def test_coverage_fields_and_gap_reason_include_cutoff_details(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        summary = scan_state.summarize(progress)
        now = at(6, 0, MORNING)
        fields = gsr_scanner.coverage_fields(summary, status="partial", gap_reason="gap")
        self.assertEqual(fields["status"], "partial")
        self.assertEqual(fields["coverage"]["processed"], 80)
        self.assertEqual(fields["coverage"]["total"], 100)
        self.assertEqual(fields["coverage"]["scanned"], 80)
        self.assertEqual(fields["coverage"]["ratio"], 0.8)
        self.assertEqual(fields["coverage"]["pct"], 80.0)
        self.assertEqual(fields["gap_reason"], "gap")
        self.assertTrue(fields["generated_at"])
        reason = gsr_scanner.partial_gap_reason(SIGNAL, summary, now)
        self.assertIn("06:00", reason)
        self.assertIn("80/100", reason)
        self.assertIn("80.0%", reason)
        self.assertIn("未掃描 20 檔", reason)
        self.assertIn(SIGNAL.isoformat(), reason)
        self.assertIn(now.isoformat(timespec="seconds"), reason)
        self.assertIn("0081", reason)
        self.assertIn("0100", reason)


class PartialFinalizeTests(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self._tmpdir.name)
        self.json_path = self.root / "top10.json"
        self._env = patch.dict(
            os.environ,
            {
                "SCAN_STATE_DIR": str(self.root),
                "TOP10_JSON_PATH": str(self.json_path),
            },
            clear=False,
        )
        self._env.start()
        self.addCleanup(self._env.stop)
        self.addCleanup(self._tmpdir.cleanup)

    def _save(self, progress: dict) -> None:
        scan_state.save_state(self.root, progress, {})

    def _load_payload(self) -> dict:
        return json.loads(self.json_path.read_text(encoding="utf-8"))

    def _load_progress(self) -> dict:
        return scan_state.load_progress(self.root, SIGNAL)

    def test_cutoff_partial_outputs_ranked_list_without_line(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        self._save(progress)
        now = at(6, 0, MORNING)
        with (
            patch.object(gsr_scanner, "session_exists", return_value=True),
            patch.object(gsr_scanner, "scan_pending", return_value=("ok", "")),
            patch.object(gsr_scanner, "send_line") as send_line,
        ):
            gsr_scanner.run_finalize(
                client=None,
                signal=SIGNAL,
                now=now,
                dry_run=False,
                official=True,
                partial_ok=True,
            )
        payload = self._load_payload()
        saved = self._load_progress()
        self.assertEqual(payload["status"], "partial")
        self.assertEqual(payload["reason"], "partial")
        self.assertFalse(payload["ranked"])
        self.assertEqual(len(payload["stocks"]), 10)
        self.assertEqual(payload["stocks"][0]["code"], "0001")
        self.assertEqual(payload["coverage"]["processed"], 80)
        self.assertEqual(payload["coverage"]["total"], 100)
        self.assertEqual(payload["coverage"]["scanned"], 80)
        self.assertEqual(payload["coverage"]["pct"], 80.0)
        self.assertAlmostEqual(payload["coverage"]["ratio"], 0.8)
        self.assertTrue(payload["gap_reason"])
        self.assertIn("06:00", payload["gap_reason"])
        self.assertTrue(payload["generated_at"])
        self.assertEqual(payload["partial_pass_count"], 12)
        self.assertEqual(payload["unscanned_ids"][0], "0081")
        self.assertTrue(saved.get("partial_published_at"))
        self.assertFalse(saved.get("line_sent_at"))
        send_line.assert_not_called()

    def test_manual_finalize_incomplete_keeps_empty_stocks(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        self._save(progress)
        with (
            patch.object(gsr_scanner, "session_exists", return_value=True),
            patch.object(gsr_scanner, "scan_pending", return_value=("ok", "")),
            patch.object(gsr_scanner, "send_line") as send_line,
        ):
            gsr_scanner.run_finalize(
                client=None,
                signal=SIGNAL,
                now=at(23, 0),
                dry_run=False,
                official=True,
            )
        payload = self._load_payload()
        saved = self._load_progress()
        self.assertEqual(payload["reason"], "incomplete")
        self.assertEqual(payload["stocks"], [])
        self.assertFalse(payload["ranked"])
        self.assertEqual(payload["status"], "partial")
        self.assertTrue(payload["gap_reason"])
        self.assertFalse(saved.get("partial_published_at"))
        self.assertFalse(saved.get("line_sent_at"))
        send_line.assert_not_called()

    def test_complete_scan_sets_complete_status_and_sends_line(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_complete_with_passes(progress)
        self._save(progress)
        with (
            patch.object(gsr_scanner, "session_exists", return_value=True),
            patch.object(gsr_scanner, "scan_pending", return_value=("ok", "")),
            patch.object(gsr_scanner, "send_line") as send_line,
        ):
            gsr_scanner.run_finalize(
                client=None,
                signal=SIGNAL,
                now=at(23, 20),
                dry_run=False,
                official=True,
            )
        payload = self._load_payload()
        saved = self._load_progress()
        self.assertEqual(payload["status"], "complete")
        self.assertIsNone(payload["gap_reason"])
        self.assertEqual(payload["coverage"]["ratio"], 1.0)
        self.assertEqual(payload["coverage"]["pct"], 100.0)
        self.assertEqual(payload["coverage"]["processed"], 20)
        self.assertEqual(payload["coverage"]["total"], 20)
        self.assertTrue(payload["ranked"])
        self.assertEqual(len(payload["stocks"]), 10)
        self.assertTrue(saved.get("line_sent_at"))
        self.assertFalse(saved.get("partial_published_at"))
        send_line.assert_called_once()

    def test_run_session_at_0600_runs_partial_finalize(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete_with_passes(progress)
        self._save(progress)
        now = at(6, 0, MORNING)
        dummy_client = object()
        with (
            patch.object(gsr_scanner, "open_client", return_value=dummy_client),
            patch.object(gsr_scanner, "session_exists", return_value=True),
            patch.object(gsr_scanner, "scan_pending", return_value=("ok", "")),
            patch.object(gsr_scanner, "send_line") as send_line,
        ):
            gsr_scanner.run_session(
                "schedule",
                False,
                SIGNAL.isoformat(),
                sleep=lambda _seconds: None,
                now_fn=lambda: now,
            )
        payload = self._load_payload()
        saved = self._load_progress()
        self.assertEqual(payload["status"], "partial")
        self.assertEqual(payload["reason"], "partial")
        self.assertEqual(len(payload["stocks"]), 10)
        self.assertFalse(payload["ranked"])
        self.assertTrue(saved.get("partial_published_at"))
        self.assertFalse(saved.get("line_sent_at"))
        send_line.assert_not_called()

        later = at(6, 20, MORNING)
        with (
            patch.object(gsr_scanner, "open_client", return_value=dummy_client),
            patch.object(gsr_scanner, "run_finalize") as run_finalize,
            patch.object(gsr_scanner, "send_line") as send_line_again,
        ):
            gsr_scanner.run_session(
                "schedule",
                False,
                SIGNAL.isoformat(),
                sleep=lambda _seconds: None,
                now_fn=lambda: later,
            )
        run_finalize.assert_not_called()
        send_line_again.assert_not_called()
        self.assertEqual(
            gsr_scanner.plan_session(later, saved, SIGNAL, started_at=later),
            {"action": "stop", "reason": "partial_published"},
        )


if __name__ == "__main__":
    unittest.main()
