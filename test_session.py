"""晚間場次的觸發決策。不打 FinMind，也不送 LINE。"""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import scan_state
import gsr_scanner


TAIPEI = timezone(timedelta(hours=8))
SIGNAL = date(2026, 12, 2)  # Wednesday


def at(hour: int, minute: int = 0, day: date = SIGNAL) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=TAIPEI)


def mark_complete(progress: dict) -> None:
    progress["universe"] = ["1101"]
    progress["stocks"]["1101"] = {"settled": True, "kind": "not_breakout"}


def mark_incomplete(progress: dict) -> None:
    progress["universe"] = [f"{index:04d}" for index in range(1, 101)]
    for index in range(1, 81):
        progress["stocks"][f"{index:04d}"] = {"settled": True, "kind": "not_breakout"}


class SessionDateTests(unittest.TestCase):
    def test_evening_push_uses_that_trade_date(self):
        self.assertEqual(gsr_scanner.resolve_session_date(at(20, 4), "2026-12-02"), SIGNAL)

    def test_scan_starts_at_1830(self):
        self.assertIsNone(gsr_scanner.resolve_session_date(at(18, 0), ""))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(18, 29), ""))
        self.assertEqual(gsr_scanner.resolve_session_date(at(18, 30), ""), SIGNAL)

    def test_after_midnight_still_names_the_same_trade_date(self):
        thursday_one_am = at(1, 0, date(2026, 12, 3))
        self.assertEqual(gsr_scanner.resolve_session_date(thursday_one_am, ""), SIGNAL)

    def test_saturday_night_and_stale_request_do_not_scan(self):
        saturday_night = at(20, 0, date(2026, 12, 5))
        self.assertIsNone(gsr_scanner.resolve_session_date(saturday_night, ""))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(20, 0), "2026-11-30"))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(20, 0), "2026-12-03"))


class SessionPlanTests(unittest.TestCase):
    def test_new_start_is_1830_and_hourly_until_the_book_is_done(self):
        started = at(18, 30)
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete(progress)
        now = started
        actions = []
        for _ in range(12):
            decision = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
            actions.append((decision["action"], now.hour, now.minute))
            if decision["action"] != "batch":
                break
            scan_state.record_batch(progress, when=now, requests=450, status="partial")
            now = now + timedelta(hours=1)
        self.assertEqual(actions[0], ("batch", 18, 30))
        self.assertIn(("batch", 22, 30), actions)
        self.assertNotIn("finalize", [action for action, _hour, _minute in actions])

    def test_incomplete_scan_keeps_going_past_0200_and_stops_at_0600_without_finalize(self):
        started = at(18, 30)
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete(progress)
        scan_state.record_batch(progress, when=at(22, 30), requests=450, status="partial")
        at_eleven = gsr_scanner.plan_session(at(23, 0), progress, SIGNAL, started_at=started)
        self.assertIn(at_eleven["action"], {"batch", "sleep"})
        self.assertNotEqual(at_eleven["action"], "finalize")
        # 18:30 那一班會在 5 小時後交接。接上的班才走得到 02:30。
        continued = at(23, 40)
        still_open = gsr_scanner.plan_session(
            at(2, 30, date(2026, 12, 3)), progress, SIGNAL, started_at=continued
        )
        self.assertEqual(still_open["action"], "batch")
        capped = gsr_scanner.plan_session(
            at(*gsr_scanner.SCAN_CAP, day=date(2026, 12, 3)),
            progress,
            SIGNAL,
            started_at=continued,
        )
        self.assertEqual(capped, {"action": "stop", "reason": "incomplete"})
        self.assertFalse(gsr_scanner.should_send_line(
            ranked=False, dry_run=False, official=True, already_sent=False
        ))

    def test_twenty_hundred_push_continues_across_hours_until_complete(self):
        started = at(20, 4)
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete(progress)
        now = started
        saw_batch_after_2300 = False
        for _ in range(8):
            decision = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
            if decision["action"] == "batch":
                if (now.hour, now.minute) >= (23, 0):
                    saw_batch_after_2300 = True
                scan_state.record_batch(progress, when=now, requests=450, status="partial")
                now = now + timedelta(hours=1)
                continue
            break
        self.assertTrue(saw_batch_after_2300)
        self.assertNotEqual(decision["action"], "finalize")
        mark_complete(progress)
        done = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
        self.assertIn(done["action"], {"finalize", "sleep"})

    def test_complete_scan_finalizes_after_the_gap_and_may_send(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_complete(progress)
        scan_state.record_batch(progress, when=at(22, 50), requests=10, status="partial")
        waiting = gsr_scanner.plan_session(at(23, 0), progress, SIGNAL, started_at=at(18, 30))
        self.assertEqual(waiting["action"], "sleep")
        self.assertEqual(waiting["until"], at(23, 20))
        opened = gsr_scanner.plan_session(at(23, 20), progress, SIGNAL, started_at=at(18, 30))
        self.assertEqual(opened["action"], "finalize")
        self.assertTrue(gsr_scanner.should_send_line(
            ranked=True, dry_run=False, official=True, already_sent=False
        ))
        self.assertFalse(gsr_scanner.should_send_line(
            ranked=True, dry_run=True, official=True, already_sent=False
        ))
        self.assertFalse(gsr_scanner.should_send_line(
            ranked=True, dry_run=False, official=True, already_sent=True
        ))

    def test_exact_1830_start_hands_off_before_the_job_limit(self):
        started = at(18, 30)
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete(progress)
        now = started
        actions = []
        for _ in range(12):
            decision = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
            actions.append(decision["action"])
            if decision["action"] != "batch":
                break
            scan_state.record_batch(progress, when=now, requests=1, status="partial")
            now = now + timedelta(hours=1)
        self.assertEqual(actions[0], "batch")
        self.assertEqual(actions[-1], "handoff")
        self.assertNotIn("finalize", actions)

    def test_line_already_sent_never_finalizes_again(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_complete(progress)
        scan_state.record_batch(progress, when=at(22, 30), requests=10, status="partial")
        progress["line_sent_at"] = at(23, 1).isoformat()
        decision = gsr_scanner.plan_session(at(23, 10), progress, SIGNAL, started_at=at(18, 30))
        self.assertEqual(decision, {"action": "stop", "reason": "already_sent"})

    def test_probe_does_not_count_as_a_scored_batch(self):
        progress = scan_state.fresh_progress(SIGNAL)
        scan_state.record_batch(
            progress, when=at(18, 30), requests=1, status="waiting_for_close"
        )
        self.assertFalse(gsr_scanner.has_scored_batch(progress))
        self.assertFalse(gsr_scanner.scan_is_complete(progress))
        self.assertEqual(gsr_scanner.unscanned_finalize_action(True), "stop")
        self.assertEqual(gsr_scanner.unscanned_finalize_action(False), "holiday")

    def test_before_1830_and_after_the_next_noon_stop(self):
        progress = scan_state.fresh_progress(SIGNAL)
        early = gsr_scanner.plan_session(at(18, 0), progress, SIGNAL, started_at=at(18, 0))
        self.assertEqual(early["reason"], "too_early")
        later = gsr_scanner.plan_session(
            at(13, 0, date(2026, 12, 3)), progress, SIGNAL, started_at=at(13, 0, date(2026, 12, 3))
        )
        self.assertEqual(later["reason"], "window_closed")

    def test_batch_budget_stays_under_the_free_hourly_limit(self):
        self.assertEqual(gsr_scanner.cfg.BATCH_REQUEST_BUDGET, 450)
        self.assertEqual(gsr_scanner.cfg.FINALIZER_RETRY_BUDGET, 100)
        self.assertLessEqual(
            gsr_scanner.cfg.BATCH_REQUEST_BUDGET + gsr_scanner.cfg.FINALIZER_RETRY_BUDGET,
            gsr_scanner.cfg.FREE_TIER_HOURLY_LIMIT,
        )

    def test_finished_book_finalizes_at_0100_or_0200_without_waiting_for_the_cap(self):
        progress = scan_state.fresh_progress(SIGNAL)
        mark_complete(progress)
        morning = date(2026, 12, 3)
        scan_state.record_batch(progress, when=at(0, 30, morning), requests=10, status="partial")
        waiting = gsr_scanner.plan_session(
            at(0, 45, morning), progress, SIGNAL, started_at=at(23, 40)
        )
        self.assertEqual(waiting["action"], "sleep")
        self.assertEqual(waiting["until"], at(1, 0, morning))
        opened = gsr_scanner.plan_session(
            at(1, 0, morning), progress, SIGNAL, started_at=at(23, 40)
        )
        self.assertEqual(opened["action"], "finalize")
        scan_state.record_batch(progress, when=at(1, 40, morning), requests=10, status="partial")
        at_two = gsr_scanner.plan_session(
            at(2, 10, morning), progress, SIGNAL, started_at=at(23, 40)
        )
        self.assertEqual(at_two["action"], "finalize")
        self.assertLess(at(2, 10, morning), at(*gsr_scanner.SCAN_CAP, day=morning))

    def test_small_rankable_tail_still_finalizes_on_the_hour(self):
        progress = scan_state.fresh_progress(SIGNAL)
        progress["universe"] = [f"{index:04d}" for index in range(1000)]
        for index in range(40, 1000):
            progress["stocks"][f"{index:04d}"] = {"settled": True, "kind": "not_breakout"}
        self.assertTrue(gsr_scanner.scan_is_complete(progress))
        self.assertTrue(gsr_scanner.finalizer_can_finish(progress))
        morning = date(2026, 12, 3)
        scan_state.record_batch(progress, when=at(1, 30, morning), requests=450, status="partial")
        decision = gsr_scanner.plan_session(
            at(2, 0, morning), progress, SIGNAL, started_at=at(23, 40)
        )
        self.assertEqual(decision["action"], "finalize")

    def test_tail_larger_than_the_finalizer_keeps_batching_after_0200(self):
        """2026-12-10 那晚收尾只剩 100 次，補不完大約 120 檔。這種尾巴要再排整班。"""
        progress = scan_state.fresh_progress(SIGNAL)
        progress["universe"] = [f"{index:04d}" for index in range(2000)]
        pending = 150
        for index in range(pending, 2000):
            progress["stocks"][f"{index:04d}"] = {"settled": True, "kind": "not_breakout"}
        self.assertTrue(gsr_scanner.scan_is_complete(progress))
        self.assertFalse(gsr_scanner.finalizer_can_finish(progress))
        morning = date(2026, 12, 3)
        started = at(0, 10, morning)
        scan_state.record_batch(progress, when=at(1, 30, morning), requests=450, status="partial")
        before_gap = gsr_scanner.plan_session(
            at(2, 0, morning), progress, SIGNAL, started_at=started
        )
        self.assertEqual(before_gap["action"], "sleep")
        self.assertEqual(before_gap["until"], at(2, 30, morning))
        extra = gsr_scanner.plan_session(
            at(2, 30, morning), progress, SIGNAL, started_at=started
        )
        self.assertEqual(extra["action"], "batch")
        scan_state.record_batch(progress, when=at(2, 30, morning), requests=450, status="partial")
        later = gsr_scanner.plan_session(
            at(3, 30, morning), progress, SIGNAL, started_at=started
        )
        self.assertEqual(later["action"], "batch")
        for index in range(pending):
            progress["stocks"][f"{index:04d}"] = {"settled": True, "kind": "not_breakout"}
        scan_state.record_batch(progress, when=at(3, 30, morning), requests=450, status="ok")
        waiting = gsr_scanner.plan_session(
            at(3, 40, morning), progress, SIGNAL, started_at=started
        )
        self.assertEqual(waiting["action"], "sleep")
        self.assertEqual(waiting["until"], at(4, 0, morning))
        done = gsr_scanner.plan_session(
            at(4, 0, morning), progress, SIGNAL, started_at=started
        )
        self.assertEqual(done["action"], "finalize")
        self.assertLess(at(4, 0, morning), at(*gsr_scanner.SCAN_CAP, day=morning))

    def test_rankable_tail_still_finalizes_at_the_cap_so_the_report_goes_out(self):
        progress = scan_state.fresh_progress(SIGNAL)
        progress["universe"] = [f"{index:04d}" for index in range(2000)]
        for index in range(150, 2000):
            progress["stocks"][f"{index:04d}"] = {"settled": True, "kind": "not_breakout"}
        morning = date(2026, 12, 3)
        scan_state.record_batch(progress, when=at(5, 20, morning), requests=450, status="partial")
        capped = gsr_scanner.plan_session(
            at(*gsr_scanner.SCAN_CAP, day=morning),
            progress,
            SIGNAL,
            started_at=at(4, 50, morning),
        )
        self.assertEqual(capped["action"], "finalize")
        self.assertTrue(gsr_scanner.should_send_line(
            ranked=True, dry_run=False, official=True, already_sent=False
        ))

    def test_cap_and_finalize_gap_finish_before_0800_taipei(self):
        morning = date(2026, 12, 3)
        cap = at(*gsr_scanner.SCAN_CAP, day=morning)
        deadline = at(*gsr_scanner.REPORT_DEADLINE, day=morning)
        self.assertEqual((cap.hour, cap.minute), (6, 0))
        self.assertEqual((deadline.hour, deadline.minute), (8, 0))
        self.assertLess(cap + gsr_scanner.FINALIZE_GAP, deadline)
        # 週五夜的 06:00 台北仍是 UTC 週五，cron 1-5 會響；08:00 台北已是 UTC 週六。
        friday_cap = at(6, 0, date(2026, 12, 5))
        self.assertEqual(friday_cap.astimezone(timezone.utc).isoweekday(), 5)
        self.assertEqual(
            (friday_cap.astimezone(timezone.utc).hour, friday_cap.astimezone(timezone.utc).minute),
            (22, 0),
        )
        missed = at(8, 0, date(2026, 12, 5)).astimezone(timezone.utc)
        self.assertEqual(missed.isoweekday(), 6)
        self.assertEqual((missed.hour, missed.minute), (0, 0))

    def test_workflow_cron_matches_the_taipei_window(self):
        workflow = Path(__file__).resolve().parents[0] / ".github" / "workflows" / "tw_breakout_schedule.yml"
        text = workflow.read_text(encoding="utf-8")
        self.assertIn("cron: '30 10-21 * * 1-5'", text)
        self.assertIn("cron: '15 11-21 * * 1-5'", text)
        self.assertIn("cron: '0 22 * * 1-5'", text)
        self.assertNotIn("10-17", text)
        self.assertNotIn("cron: '0 18 * * 1-5'", text)


if __name__ == "__main__":
    unittest.main()
