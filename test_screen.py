"""離線測試：閘門、基本面分數、LINE 文案與 JSON。不打 FinMind。"""

from __future__ import annotations

import json
import unittest
from datetime import date

import pandas as pd

import screen
import screen_config as cfg


SIGNAL = date(2026, 11, 30)

# 6505 台塑化 2026-11-12 到 2026-11-30 的日線。高控應為 88.67，收盤 90.10。
BARS_6505 = [
    ("2026-11-12", 93.7, 89.9, 90.2, 13584394),
    ("2026-11-13", 94.3, 91.2, 92.5, 13378079),
    ("2026-11-16", 92.7, 89.4, 89.6, 11202676),
    ("2026-11-17", 91.9, 87.4, 89.6, 21116102),
    ("2026-11-18", 91.5, 86.7, 89.8, 14273914),
    ("2026-11-19", 89.5, 83.5, 84.3, 16881304),
    ("2026-11-20", 83.8, 79.7, 80.6, 18338122),
    ("2026-11-23", 85.6, 79.0, 81.7, 21388995),
    ("2026-11-24", 89.6, 79.6, 80.3, 82957260),
    ("2026-11-25", 83.5, 77.4, 80.6, 33553542),
    ("2026-11-26", 86.7, 80.7, 85.9, 21651917),
    ("2026-11-27", 88.7, 85.3, 86.3, 14563040),
    ("2026-11-30", 91.0, 87.5, 90.1, 11044468),
]


def prices(rows):
    return pd.DataFrame(rows, columns=["date", "max", "min", "close", "Trading_Volume"])


def statement(rows):
    return pd.DataFrame(rows, columns=["date", "type", "value", "origin_name"])


def full_raw(**overrides):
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
    raw.update(overrides)
    return raw


def sample_base(**overrides):
    base = {
        "code": "6505",
        "name": "台塑化",
        "close": 90.1,
        "hc": 88.67,
        "breakout_pct": 1.62,
        "volume_ratio": 1.35,
        "avg20_lots": 800.0,
        "volume_today_lots": 1080.0,
        "capital_yi": 952.6,
        "capital_source": "OrdinaryShare",
        "capital_date": "2026-09-30",
        "shares_outstanding": 9525959700.0,
        "turnover_pct": 0.12,
    }
    base.update(overrides)
    return base


class PriceTests(unittest.TestCase):
    def test_6505_breakout_matches_published_hc(self):
        snapshot = screen.price_snapshot(prices(BARS_6505), SIGNAL)
        self.assertIsNotNone(snapshot)
        self.assertTrue(snapshot["is_breakout"])
        self.assertEqual(round(snapshot["hc"], 2), 88.67)
        self.assertEqual(round(snapshot["close"], 2), 90.10)
        self.assertEqual(round(snapshot["breakout_pct"], 2), 1.62)
        # 這 13 根不夠 20 日均量，不可把均量當成 0。
        self.assertIsNone(snapshot["avg20_lots"])

    def test_average_includes_today(self):
        rows = []
        for index in range(19):
            day = date(2026, 10, 1) + pd.Timedelta(days=index)
            rows.append((day.isoformat(), 10, 9, 10, 1000))
        rows.append(("2026-11-30", 12, 9, 11, 21000))
        # 前面的日期可能不是交易日序列，但函式只看列數。高控需要 12 根，這裡有 20 根。
        # 為了讓最後一根真的是訊號日，直接使用最後一列的日期。
        snapshot = screen.price_snapshot(prices(rows), SIGNAL)
        self.assertIsNotNone(snapshot)
        self.assertAlmostEqual(snapshot["avg20_lots"], 2.0)
        self.assertAlmostEqual(snapshot["volume_today_lots"], 21.0)
        self.assertAlmostEqual(snapshot["volume_ratio"], 10.5)

    def test_missing_volume_column_is_fatal(self):
        frame = pd.DataFrame(
            [{"date": "2026-11-30", "max": 1, "min": 1, "close": 1}]
        )
        with self.assertRaises(screen.MarketDataError):
            screen.price_snapshot(frame, SIGNAL)


class GateTests(unittest.TestCase):
    def test_owner_reference_shape_fails_capital(self):
        # 主人提供的對照：今日 522.21 張、20 日均量 518.33 張、量比 1.01、股本 6.44 億、週轉率 0.81%。
        today_lots = 522.21
        avg_lots = 518.33
        ratio = today_lots / avg_lots
        self.assertEqual(round(ratio, 2), 1.01)
        capital = 6.44 * 1e8
        shares = capital / cfg.PAR_VALUE_TWD
        turnover = today_lots * 1000 / shares * 100
        self.assertEqual(round(turnover, 2), 0.81)
        gate = screen.judge_gate(
            avg_lots=avg_lots,
            volume_ratio=ratio,
            capital_twd=capital,
            turnover_pct=turnover,
        )
        self.assertEqual(gate.status, "fail")
        self.assertIn("capital", gate.reasons)

    def test_thresholds_are_strict_on_the_open_side(self):
        exact = screen.judge_gate(
            avg_lots=300,
            volume_ratio=1,
            capital_twd=1_000_000_000,
            turnover_pct=10,
        )
        self.assertEqual(exact.status, "fail")
        passed = screen.judge_gate(
            avg_lots=300.01,
            volume_ratio=1.01,
            capital_twd=1_000_000_001,
            turnover_pct=10,
        )
        self.assertEqual(passed.status, "pass")

    def test_missing_capital_is_skipped_not_a_crash(self):
        gate = screen.judge_gate(
            avg_lots=500,
            volume_ratio=1.2,
            capital_twd=None,
            turnover_pct=None,
        )
        self.assertEqual(gate.status, "missing")

    def test_ordinary_share_beats_percent_row_and_total_capital(self):
        frame = statement(
            [
                ("2026-09-30", "OrdinaryShare_per", 12.5, "普通股股本"),
                ("2026-09-30", "CapitalStock", 9.99e9, "股本合計"),
                ("2026-09-30", "OrdinaryShare", 6.44e8, "普通股股本"),
                ("2026-12-31", "OrdinaryShare", 9.99e10, "普通股股本"),
            ]
        )
        position = screen.capital_position(frame, SIGNAL, 522.21 * 1000)
        self.assertEqual(position["capital_source"], "OrdinaryShare")
        self.assertEqual(position["capital_date"], "2026-09-30")
        self.assertAlmostEqual(position["capital_yi"], 6.44)
        self.assertAlmostEqual(position["turnover_pct"], 0.8109, places=3)


class FundamentalTests(unittest.TestCase):
    def test_full_score_is_100_and_missing_is_zero(self):
        components, score, missing = screen.score_components(full_raw())
        self.assertEqual(missing, [])
        self.assertEqual(score, 100.0)
        self.assertEqual(round(sum(item["points"] for item in components.values()), 2), 100.0)

        components, score, missing = screen.score_components(full_raw(roe=None))
        self.assertEqual(missing, ["roe"])
        self.assertTrue(components["roe"]["missing"])
        self.assertEqual(components["roe"]["points"], 0.0)
        self.assertEqual(score, 86.0)

    def test_negative_eps_and_per_score_zero_without_missing_flag(self):
        components, score, missing = screen.score_components(full_raw(eps_ttm=-1, per=-5))
        self.assertNotIn("eps_ttm", missing)
        self.assertNotIn("per", missing)
        self.assertEqual(components["eps_ttm"]["points"], 0.0)
        self.assertEqual(components["per"]["points"], 0.0)
        self.assertEqual(score, 84.0)

    def test_revenue_yoy_and_gap(self):
        rows = []
        for offset in range(24):
            year, month = screen._shift_month(2024, 11, offset)
            revenue = 120 if offset >= 12 else 100
            rows.append(
                {
                    "date": f"{year}-{month:02d}-01",
                    "revenue": revenue,
                    "revenue_year": year,
                    "revenue_month": month,
                }
            )
        growth = screen.revenue_growth(pd.DataFrame(rows), SIGNAL)
        self.assertAlmostEqual(growth["revenue_yoy_12m"], 20.0)
        self.assertAlmostEqual(growth["revenue_yoy_3m"], 20.0)
        broken = pd.DataFrame([row for row in rows if row["revenue_month"] != 1 or row["revenue_year"] != 2026])
        self.assertIsNone(screen.revenue_growth(broken, SIGNAL)["revenue_yoy_12m"])

    def test_eps_roe_margin_and_debt(self):
        income = statement(
            [
                ("2025-12-31", "EPS", 1, "基本每股盈餘"),
                ("2026-03-31", "EPS", 1, "基本每股盈餘"),
                ("2026-06-30", "EPS", 1, "基本每股盈餘"),
                ("2026-09-30", "EPS", 1, "基本每股盈餘"),
                ("2025-09-30", "Revenue", 100, "營業收入"),
                ("2025-09-30", "GrossProfit", 10, "營業毛利（毛損）"),
                ("2026-09-30", "Revenue", 200, "營業收入"),
                ("2026-09-30", "GrossProfit", 40, "營業毛利（毛損）"),
                ("2025-12-31", "EquityAttributableToOwnersOfParent", 10, "淨利（淨損）歸屬於母公司業主"),
                ("2026-03-31", "EquityAttributableToOwnersOfParent", 10, "淨利（淨損）歸屬於母公司業主"),
                ("2026-06-30", "EquityAttributableToOwnersOfParent", 10, "淨利（淨損）歸屬於母公司業主"),
                ("2026-09-30", "EquityAttributableToOwnersOfParent", 10, "淨利（淨損）歸屬於母公司業主"),
            ]
        )
        balance = statement(
            [
                ("2026-09-30", "EquityAttributableToOwnersOfParent", 100, "歸屬於母公司業主之權益合計"),
                ("2026-09-30", "TotalAssets", 200, "資產總額"),
                ("2026-09-30", "Liabilities", 50, "負債總額"),
                ("2026-09-30", "TotalAssets_per", 100, "資產總額"),
            ]
        )
        profit = screen.profitability(income, balance, SIGNAL)
        self.assertEqual(profit["eps_ttm"], 4)
        self.assertEqual(profit["eps_periods"], 4)
        self.assertAlmostEqual(profit["roe"], 40.0)
        self.assertAlmostEqual(profit["gross_margin"], 20.0)
        self.assertAlmostEqual(profit["gross_margin_trend"], 10.0)
        self.assertAlmostEqual(screen.debt_ratio(balance, SIGNAL), 25.0)

    def test_operating_cashflow_ttm(self):
        frame = statement(
            [
                ("2025-09-30", "CashFlowsFromOperatingActivities", 50, "營業活動之淨現金流入（流出）"),
                ("2025-12-31", "CashFlowsFromOperatingActivities", 80, "營業活動之淨現金流入（流出）"),
                ("2026-09-30", "CashFlowsFromOperatingActivities", 100, "營業活動之淨現金流入（流出）"),
            ]
        )
        self.assertEqual(screen.operating_cashflow_ttm(frame, SIGNAL), 130)
        annual = statement(
            [("2025-12-31", "CashFlowsFromOperatingActivities", 80, "營業活動之淨現金流入（流出）")]
        )
        self.assertEqual(screen.operating_cashflow_ttm(annual, SIGNAL), 80)
        self.assertIsNone(screen.operating_cashflow_ttm(None, SIGNAL))

    def test_dividend_streak_uses_roc_year(self):
        self.assertEqual(screen.dividend_end_year(SIGNAL), 2025)
        self.assertEqual(screen.dividend_end_year(date(2026, 3, 1)), 2024)
        rows = []
        for roc, cash in (("110年", 1), ("111年", 0), ("112年", 0.5), ("113年", 0.8), ("114年第4季", 1.2)):
            rows.append(
                {
                    "year": roc,
                    "CashEarningsDistribution": cash,
                    "CashStatutorySurplus": 0,
                }
            )
        streak = screen.dividend_streak(pd.DataFrame(rows), SIGNAL)
        self.assertEqual(streak, 3)
        self.assertEqual(screen.dividend_streak(pd.DataFrame(), SIGNAL), 0)
        self.assertIsNone(screen.dividend_streak(None, SIGNAL))


class ReportTests(unittest.TestCase):
    def _top(self, count=2):
        rows = []
        for index in range(count):
            rows.append(
                screen.make_scored_row(
                    sample_base(code=f"{2300 + index}", name=f"測試{index}", volume_ratio=1.2 + index),
                    full_raw(revenue_yoy_12m=None) if index == 0 else full_raw(),
                )
            )
        return rows

    def test_ranking_prefers_fundamentals_over_volume_ratio(self):
        low_score = screen.make_scored_row(sample_base(code="1111", volume_ratio=9), full_raw(roe=0, eps_ttm=0))
        high_score = screen.make_scored_row(sample_base(code="2222", volume_ratio=1.1), full_raw())
        original = cfg.RANK_BY
        try:
            cfg.RANK_BY = "fundamentals_score"
            ordered = screen.select_top([low_score, high_score])
            self.assertEqual(ordered[0]["code"], "2222")
            cfg.RANK_BY = "volume_ratio"
            ordered = screen.select_top([low_score, high_score])
            self.assertEqual(ordered[0]["code"], "1111")
        finally:
            cfg.RANK_BY = original

    def test_message_is_traditional_chinese_and_splits_at_most_twice(self):
        counts = {
            "breakouts": 42,
            "skipped_missing": 7,
            "failed_gate": 17,
            "gate_pass": 18,
            "shown": 2,
            "scan_errors": 0,
        }
        messages = screen.build_messages(SIGNAL, counts, self._top(2))
        self.assertEqual(len(messages), 1)
        text = messages[0]
        self.assertIn("突破 42 檔 → 量能股本過關 18 檔", text)
        self.assertIn("資料不足排除 7 檔", text)
        self.assertIn("營收YoY", text)
        self.assertIn("EPS(近4Q)", text)
        self.assertIn("此為篩選輔助，最終判斷請人工確認", text)
        self.assertIn("※缺:營收YoY", text)
        self.assertNotIn("营收", text)

        empty = screen.build_messages(
            SIGNAL,
            {**counts, "gate_pass": 0, "shown": 0},
            [],
        )
        self.assertIn("量能股本過關 0 檔", empty[0])
        self.assertIn("沒有同時通過", empty[0])

        original = cfg.LINE_TEXT_LIMIT
        try:
            cfg.LINE_TEXT_LIMIT = 280
            parts = screen.build_messages(SIGNAL, counts, self._top(4))
        finally:
            cfg.LINE_TEXT_LIMIT = original
        self.assertEqual(len(parts), 2)
        self.assertLessEqual(len(parts[0]), 280)
        self.assertLessEqual(len(parts[1]), 280)
        self.assertIn("高控篩選", parts[0])
        self.assertIn("（續）", parts[1])
        self.assertIn("最終判斷請人工確認", parts[1])
        self.assertNotIn("最終判斷請人工確認", parts[0])

    def test_json_block_has_required_fields(self):
        top = screen.select_top(self._top(1))
        counts = {
            "breakouts": 3,
            "skipped_missing": 1,
            "failed_gate": 1,
            "gate_pass": 1,
            "shown": 1,
            "scan_errors": 0,
        }
        payload = screen.build_payload(
            SIGNAL, counts, top, dry_run=True, official=False, reason="ok"
        )
        block = screen.render_json_block(payload)
        self.assertTrue(block.startswith(cfg.JSON_BEGIN))
        self.assertTrue(block.endswith(cfg.JSON_END))
        body = block.split("\n", 1)[1].rsplit("\n", 1)[0]
        parsed = json.loads(body)
        stock = parsed["stocks"][0]
        for key in (
            "code",
            "name",
            "date",
            "close",
            "hc",
            "breakout_pct",
            "volume_ratio",
            "avg20_lots",
            "capital_yi",
            "turnover_pct",
            "fundamentals_score",
            "components",
        ):
            self.assertIn(key, stock)
        self.assertEqual(set(stock["components"]), set(cfg.WEIGHTS))
        self.assertIn("revenue_yoy_12m", stock["missing_components"])


if __name__ == "__main__":
    unittest.main()
