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


class SessionDateTests(unittest.TestCase):
    def test_evening_push_uses_that_trade_date(self):
        self.assertEqual(gsr_scanner.resolve_session_date(at(20, 4), "2026-12-02"), SIGNAL)

    def test_clock_before_the_window_does_not_scan(self):
        self.assertIsNone(gsr_scanner.resolve_session_date(at(14, 15), ""))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(13, 0), ""))

    def test_morning_after_still_names_the_previous_weekday(self):
        thursday_morning = at(8, 15, date(2026, 12, 3))
        self.assertEqual(gsr_scanner.resolve_session_date(thursday_morning, ""), SIGNAL)

    def test_saturday_night_and_stale_request_do_not_scan(self):
        saturday_night = at(20, 0, date(2026, 12, 5))
        self.assertIsNone(gsr_scanner.resolve_session_date(saturday_night, ""))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(20, 0), "2026-11-30"))
        self.assertIsNone(gsr_scanner.resolve_session_date(at(20, 0), "2026-12-03"))


class SessionPlanTests(unittest.TestCase):
    def test_twenty_hundred_push_batches_and_waits_until_2300_to_close(self):
        started = at(20, 4)
        progress = scan_state.fresh_progress(SIGNAL)
        now = started
        actions = []
        for _ in range(8):
            decision = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
            actions.append(decision["action"])
            if decision["action"] == "batch":
                scan_state.record_batch(progress, when=now, requests=10, status="partial")
                now = now + timedelta(hours=1)
                continue
            if decision["action"] == "sleep":
                now = decision["until"]
                continue
            break
        self.assertEqual(actions[0], "batch")
        self.assertNotIn("finalize", actions[:-1])
        self.assertEqual(actions[-1], "finalize")
        self.assertGreaterEqual((now.hour, now.minute), (23, 0))

    def test_exact_1430_start_keeps_hourly_batches_then_hands_off(self):
        started = at(14, 30)
        progress = scan_state.fresh_progress(SIGNAL)
        now = started
        actions = []
        for _ in range(12):
            decision = gsr_scanner.plan_session(now, progress, SIGNAL, started_at=started)
            actions.append((decision["action"], now.hour, now.minute))
            if decision["action"] == "batch":
                scan_state.record_batch(
                    progress, when=now, requests=1, status="waiting_for_close"
                )
                now = now + timedelta(hours=1)
                continue
            break
        self.assertEqual(actions[0], ("batch", 14, 30))
        self.assertEqual(actions[-1][0], "handoff")
        self.assertTrue(all(action != "finalize" for action, _hour, _minute in actions))

    def test_finalize_waits_out_the_gap_after_a_late_batch(self):
        progress = scan_state.fresh_progress(SIGNAL)
        scan_state.record_batch(progress, when=at(22, 50), requests=10, status="partial")
        decision = gsr_scanner.plan_session(at(23, 0), progress, SIGNAL, started_at=at(20, 0))
        self.assertEqual(decision["action"], "sleep")
        self.assertEqual(decision["until"], at(23, 20))
        opened = gsr_scanner.plan_session(at(23, 20), progress, SIGNAL, started_at=at(20, 0))
        self.assertEqual(opened["action"], "finalize")

    def test_on_time_2230_batch_finalizes_at_2300(self):
        progress = scan_state.fresh_progress(SIGNAL)
        scan_state.record_batch(progress, when=at(22, 30), requests=10, status="partial")
        decision = gsr_scanner.plan_session(at(23, 0), progress, SIGNAL, started_at=at(14, 30))
        self.assertEqual(decision["action"], "finalize")

    def test_line_already_sent_never_finalizes_again(self):
        progress = scan_state.fresh_progress(SIGNAL)
        scan_state.record_batch(progress, when=at(22, 30), requests=10, status="partial")
        progress["line_sent_at"] = at(23, 1).isoformat()
        decision = gsr_scanner.plan_session(at(23, 10), progress, SIGNAL, started_at=at(23, 5))
        self.assertEqual(decision, {"action": "stop", "reason": "already_sent"})

    def test_probe_does_not_count_as_a_scored_batch(self):
        progress = scan_state.fresh_progress(SIGNAL)
        scan_state.record_batch(
            progress, when=at(16, 30), requests=1, status="waiting_for_close"
        )
        self.assertFalse(gsr_scanner.has_scored_batch(progress))
        self.assertEqual(gsr_scanner.unscanned_finalize_action(True), "stop")
        self.assertEqual(gsr_scanner.unscanned_finalize_action(False), "holiday")

    def test_before_1430_and_after_the_next_noon_stop(self):
        progress = scan_state.fresh_progress(SIGNAL)
        early = gsr_scanner.plan_session(at(10, 0), progress, SIGNAL, started_at=at(10, 0))
        self.assertEqual(early["reason"], "too_early")
        later = gsr_scanner.plan_session(
            at(13, 0, date(2026, 12, 3)), progress, SIGNAL, started_at=at(13, 0, date(2026, 12, 3))
        )
        self.assertEqual(later["reason"], "window_closed")


if __name__ == "__main__":
    unittest.main()
