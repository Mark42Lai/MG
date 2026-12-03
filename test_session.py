"""晚間場次的觸發決策。不打 FinMind，也不送 LINE。"""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta, timezone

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

    def test_incomplete_scan_keeps_going_past_2300_and_stops_at_0200_without_finalize(self):
        started = at(18, 30)
        progress = scan_state.fresh_progress(SIGNAL)
        mark_incomplete(progress)
        scan_state.record_batch(progress, when=at(22, 30), requests=450, status="partial")
        at_eleven = gsr_scanner.plan_session(at(23, 0), progress, SIGNAL, started_at=started)
        self.assertIn(at_eleven["action"], {"batch", "sleep"})
        self.assertNotEqual(at_eleven["action"], "finalize")
        capped = gsr_scanner.plan_session(
            at(2, 0, date(2026, 12, 3)), progress, SIGNAL, started_at=started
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
        self.assertLessEqual(
            gsr_scanner.cfg.BATCH_REQUEST_BUDGET + gsr_scanner.cfg.FINALIZER_RETRY_BUDGET,
            gsr_scanner.cfg.FREE_TIER_HOURLY_LIMIT,
        )


if __name__ == "__main__":
    unittest.main()
