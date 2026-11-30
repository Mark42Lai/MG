"""高控突破之後的量化閘門、基本面分數、LINE 文案與 JSON。

這裡不打 FinMind、也不發送 LINE，方便用假資料測試。
"""

from __future__ import annotations

import calendar
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime

import pandas as pd

import screen_config as cfg


class MarketDataError(RuntimeError):
    """日線欄位整個不見。這種情況不能把全市場當成「資料不足」悄悄跳過。"""


def parse_day(value) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.date()


def _finite(value) -> float | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def prepare_prices(frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return pd.DataFrame()
    if "Trading_Volume" not in frame.columns:
        raise MarketDataError(
            "FinMind 日線缺少 Trading_Volume，停止以免把全部股票當成資料不足"
        )
    required = ["date", "close", "max", "min", "Trading_Volume"]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise MarketDataError(f"FinMind 日線缺少欄位：{missing}")

    df = frame.copy()
    df["day"] = df["date"].map(parse_day)
    for column in ("close", "max", "min", "Trading_Volume"):
        df[column] = pd.to_numeric(df[column], errors="coerce")
    df = df.dropna(subset=["day", "close", "max", "min"])
    df = df.loc[(df["close"] > 0) & (df["max"] > 0) & (df["min"] > 0)]
    df = df.sort_values("day").drop_duplicates(subset=["day"], keep="last")
    df = df.reset_index(drop=True)
    if df.empty:
        return df
    window = int(cfg.WINDOW)
    df["high_n"] = df["max"].rolling(window).max()
    df["low_n"] = df["min"].rolling(window).min()
    df["hc"] = (df["high_n"] * 2 + df["low_n"]) / 3
    return df


def price_snapshot(frame: pd.DataFrame, signal_date: date) -> dict | None:
    """當日高控、是否首日突破，以及含當日的 20 日均量。資料不夠回傳 None。"""
    df = prepare_prices(frame)
    if df.empty or len(df) < int(cfg.WINDOW) + 1:
        return None
    df = df.loc[df["day"] <= signal_date].reset_index(drop=True)
    if len(df) < int(cfg.WINDOW) + 1:
        return None
    today = df.iloc[-1]
    yesterday = df.iloc[-2]
    if today["day"] != signal_date:
        return None
    if pd.isna(today["hc"]) or pd.isna(yesterday["hc"]) or today["hc"] <= 0:
        return None

    close = float(today["close"])
    hc = float(today["hc"])
    is_breakout = bool(
        close > hc and float(yesterday["close"]) <= float(yesterday["hc"])
    )
    bars = int(cfg.VOLUME_AVG_DAYS)
    avg_lots = None
    today_lots = None
    ratio = None
    if len(df) >= bars:
        volumes = df["Trading_Volume"].tail(bars)
        if volumes.notna().all():
            avg_shares = float(volumes.mean())
            today_shares = float(today["Trading_Volume"])
            if avg_shares > 0 and today_shares >= 0:
                avg_lots = avg_shares / 1000.0
                today_lots = today_shares / 1000.0
                ratio = today_shares / avg_shares
    return {
        "close": close,
        "hc": hc,
        "breakout_pct": (close - hc) / hc * 100.0,
        "is_breakout": is_breakout,
        "avg20_lots": avg_lots,
        "volume_today_lots": today_lots,
        "volume_today_shares": None if today_lots is None else today_lots * 1000.0,
        "volume_ratio": ratio,
    }


def _statement_series(
    frame: pd.DataFrame | None,
    signal_date: date,
    *,
    types: tuple[str, ...] = (),
    origins: tuple[str, ...] = (),
) -> dict[date, float]:
    if frame is None or getattr(frame, "empty", True):
        return {}
    df = frame.copy()
    if "date" not in df.columns or "value" not in df.columns:
        return {}
    df["day"] = df["date"].map(parse_day)
    df["number"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["day", "number"])
    df = df.loc[df["day"] <= signal_date]
    if df.empty:
        return {}
    # _per 列是占資產比，origin_name 往往和金額列相同，不能拿來當股本或損益。
    if "type" in df.columns:
        df = df.loc[~df["type"].astype(str).str.endswith("_per")]
    chosen = pd.DataFrame()
    if types and "type" in df.columns:
        chosen = df.loc[df["type"].isin(types)]
    if chosen.empty and origins and "origin_name" in df.columns:
        chosen = df.loc[df["origin_name"].isin(origins)]
    if chosen.empty:
        return {}
    chosen = chosen.sort_values("day")
    series: dict[date, float] = {}
    for day, number in zip(chosen["day"], chosen["number"]):
        series[day] = float(number)
    return series


def _latest(series: dict[date, float]) -> tuple[date, float] | None:
    if not series:
        return None
    day = max(series)
    return day, series[day]


def capital_position(
    balance: pd.DataFrame | None,
    signal_date: date,
    today_shares: float | None,
) -> dict:
    """股本與週轉率。股數 = 股本 / 面額，對齊 TradingView COMMON_STOCK_PAR / 面額。"""
    empty = {
        "capital_twd": None,
        "capital_yi": None,
        "capital_source": None,
        "capital_date": None,
        "shares_outstanding": None,
        "turnover_pct": None,
    }
    ordinary = _statement_series(
        balance,
        signal_date,
        types=(cfg.CAPITAL_TYPE,),
        origins=("普通股股本",),
    )
    source = cfg.CAPITAL_TYPE
    series = ordinary
    if not series:
        series = _statement_series(
            balance,
            signal_date,
            types=(cfg.CAPITAL_FALLBACK_TYPE,),
            origins=("股本合計",),
        )
        source = cfg.CAPITAL_FALLBACK_TYPE
    latest = _latest(series)
    if latest is None or latest[1] <= 0 or cfg.PAR_VALUE_TWD <= 0:
        return empty
    capital, as_of = latest[1], latest[0]
    shares = capital / float(cfg.PAR_VALUE_TWD)
    turnover = None
    if today_shares is not None and shares > 0:
        turnover = today_shares / shares * 100.0
    return {
        "capital_twd": capital,
        "capital_yi": capital / 1e8,
        "capital_source": source,
        "capital_date": as_of.isoformat(),
        "shares_outstanding": shares,
        "turnover_pct": turnover,
    }


@dataclass
class Gate:
    status: str  # pass, fail, missing
    reasons: list[str] = field(default_factory=list)


def judge_gate(
    *,
    avg_lots: float | None,
    volume_ratio: float | None,
    capital_twd: float | None,
    turnover_pct: float | None,
) -> Gate:
    missing = []
    if avg_lots is None or volume_ratio is None:
        missing.append("volume")
    if capital_twd is None or turnover_pct is None:
        missing.append("capital")
    if missing:
        return Gate("missing", missing)
    reasons = []
    if avg_lots <= cfg.MIN_AVG_VOLUME_LOTS:
        reasons.append("avg_volume")
    if volume_ratio <= cfg.MIN_VOLUME_RATIO:
        reasons.append("volume_ratio")
    if capital_twd <= cfg.MIN_CAPITAL_TWD:
        reasons.append("capital")
    if turnover_pct > cfg.MAX_TURNOVER_PCT:
        reasons.append("turnover")
    if reasons:
        return Gate("fail", reasons)
    return Gate("pass", [])


def _shift_month(year: int, month: int, delta: int) -> tuple[int, int]:
    index = year * 12 + (month - 1) + delta
    return index // 12, index % 12 + 1


def _month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def revenue_map(frame: pd.DataFrame | None, signal_date: date) -> dict[tuple[int, int], float]:
    if frame is None or getattr(frame, "empty", True):
        return {}
    df = frame.copy()
    if "revenue" not in df.columns:
        return {}
    df["revenue"] = pd.to_numeric(df["revenue"], errors="coerce")
    rows: dict[tuple[int, int], float] = {}
    for record in df.itertuples(index=False):
        year = _finite(getattr(record, "revenue_year", None))
        month = _finite(getattr(record, "revenue_month", None))
        revenue = _finite(getattr(record, "revenue", None))
        if year is None or month is None:
            day = parse_day(getattr(record, "date", None))
            if day is None:
                continue
            # SDK 會把 date 設成營收月的次月 1 日。
            year, month = _shift_month(day.year, day.month, -1)
        else:
            year, month = int(year), int(month)
        if month < 1 or month > 12 or revenue is None:
            continue
        if (year, month) > (signal_date.year, signal_date.month):
            continue
        rows[(year, month)] = revenue
    return rows


def _window_sum(rows: dict[tuple[int, int], float], end: tuple[int, int], months: int):
    total = 0.0
    year, month = end
    for offset in range(months):
        key = _shift_month(year, month, -offset)
        if key not in rows:
            return None
        total += rows[key]
    return total


def revenue_growth(frame: pd.DataFrame | None, signal_date: date) -> dict:
    result = {"revenue_yoy_12m": None, "revenue_yoy_3m": None}
    rows = revenue_map(frame, signal_date)
    if not rows:
        return result
    end = max(rows)
    age = (signal_date - _month_end(*end)).days
    if age > cfg.REVENUE_MAX_STALE_DAYS:
        return result
    result["revenue_yoy_12m"] = _yoy(rows, end, 12)
    result["revenue_yoy_3m"] = _yoy(rows, end, 3)
    return result


def _yoy(rows, end, months: int) -> float | None:
    current = _window_sum(rows, end, months)
    base_end = _shift_month(end[0], end[1], -12)
    base = _window_sum(rows, base_end, months)
    if current is None or base is None or base <= 0:
        return None
    return (current / base - 1.0) * 100.0


def _select_ttm_dates(days: list[date]) -> list[date] | None:
    if len(days) >= 4:
        window = days[-4:]
        gaps = [(window[index] - window[index - 1]).days for index in range(1, 4)]
        span = (window[-1] - window[0]).days
        if 200 <= span <= 380 and all(60 <= gap <= 130 for gap in gaps):
            return window
    if len(days) >= 2:
        window = days[-2:]
        span = (window[-1] - window[0]).days
        if 150 <= span <= 230:
            return window
    return None


def _sum_on(series: dict[date, float], days: list[date]) -> float | None:
    if any(day not in series for day in days):
        return None
    return float(sum(series[day] for day in days))


def profitability(
    income: pd.DataFrame | None,
    balance: pd.DataFrame | None,
    signal_date: date,
) -> dict:
    """EPS、ROE、毛利率。EPS 與 ROE 用同一段近四季（或近兩期半年報）。"""
    result = {
        "eps_ttm": None,
        "eps_periods": None,
        "roe": None,
        "gross_margin": None,
        "gross_margin_trend": None,
    }
    eps = _statement_series(income, signal_date, types=("EPS",), origins=("基本每股盈餘",))
    # 綜合損益表裡這個 type 是「淨利歸屬母公司」，不是資產負債表的權益。
    parent_ni = _statement_series(
        income,
        signal_date,
        types=("EquityAttributableToOwnersOfParent",),
        origins=("淨利（淨損）歸屬於母公司業主", "本期淨利（淨損）歸屬於母公司業主"),
    )
    if not parent_ni:
        parent_ni = _statement_series(
            income, signal_date, types=("IncomeAfterTaxes",), origins=("本期淨利（淨損）",)
        )
    gross = _statement_series(
        income, signal_date, types=("GrossProfit",), origins=("營業毛利（毛損）", "營業毛利")
    )
    revenue = _statement_series(
        income, signal_date, types=("Revenue",), origins=("營業收入",)
    )
    anchor = eps or parent_ni or revenue
    ttm_days = _select_ttm_dates(sorted(anchor))
    if ttm_days is not None:
        result["eps_periods"] = len(ttm_days)
        result["eps_ttm"] = _sum_on(eps, ttm_days)
        net = _sum_on(parent_ni, ttm_days)
        equity_series = _statement_series(
            balance,
            signal_date,
            types=("EquityAttributableToOwnersOfParent",),
            origins=("歸屬於母公司業主之權益合計",),
        )
        if not equity_series:
            equity_series = _statement_series(
                balance, signal_date, types=("Equity",), origins=("權益總額", "權益總計")
            )
        equity = _latest(equity_series)
        if net is not None and equity is not None and equity[1] > 0:
            result["roe"] = net / equity[1] * 100.0

    latest_rev = _latest(revenue)
    latest_gross = _latest(gross)
    if (
        latest_rev is not None
        and latest_gross is not None
        and latest_rev[0] == latest_gross[0]
        and latest_rev[1] != 0
    ):
        result["gross_margin"] = latest_gross[1] / latest_rev[1] * 100.0
        previous = _year_ago(latest_rev[0], revenue, gross)
        if previous is not None and result["gross_margin"] is not None:
            result["gross_margin_trend"] = result["gross_margin"] - previous
    return result


def _year_ago(day: date, revenue: dict[date, float], gross: dict[date, float]) -> float | None:
    try:
        target = day.replace(year=day.year - 1)
    except ValueError:
        target = day.replace(year=day.year - 1, day=28)
    best = None
    for candidate in revenue:
        if candidate not in gross or revenue[candidate] == 0:
            continue
        distance = abs((candidate - target).days)
        if distance <= 45 and (best is None or distance < best[0]):
            best = (distance, gross[candidate] / revenue[candidate] * 100.0)
    if best is None:
        return None
    return best[1]


def debt_ratio(balance: pd.DataFrame | None, signal_date: date) -> float | None:
    assets = _statement_series(
        balance, signal_date, types=("TotalAssets", "Assets"), origins=("資產總額", "資產總計")
    )
    liabilities = _statement_series(
        balance, signal_date, types=("Liabilities", "TotalLiabilities"), origins=("負債總額", "負債總計")
    )
    asset = _latest(assets)
    debt = _latest(liabilities)
    if asset is None or debt is None or asset[0] != debt[0] or asset[1] <= 0:
        return None
    return debt[1] / asset[1] * 100.0


def _same_day_last_year(day: date) -> date:
    try:
        return day.replace(year=day.year - 1)
    except ValueError:
        return day.replace(year=day.year - 1, day=28)


def operating_cashflow_ttm(frame: pd.DataFrame | None, signal_date: date) -> float | None:
    """現金流量表是年初至該季的累計數。近四季 = 本期累計 + 去年全年 - 去年同季累計。"""
    series = _statement_series(
        frame,
        signal_date,
        types=("CashFlowsFromOperatingActivities", "NetCashInflowFromOperatingActivities"),
        origins=("營業活動之淨現金流入（流出）", "營業活動之淨現金流入"),
    )
    if not series:
        return None
    latest_day, latest_value = _latest(series)
    if (signal_date - latest_day).days > cfg.CASHFLOW_MAX_STALE_DAYS:
        return None
    if latest_day.month == 12:
        return latest_value
    prior_same = series.get(_same_day_last_year(latest_day))
    prior_year_end = series.get(date(latest_day.year - 1, 12, 31))
    if prior_same is None or prior_year_end is None:
        annuals = [day for day in series if day.month == 12]
        if not annuals:
            return None
        annual = max(annuals)
        if (signal_date - annual).days > cfg.CASHFLOW_MAX_STALE_DAYS:
            return None
        return series[annual]
    return latest_value + prior_year_end - prior_same


def _roc_year(value) -> int | None:
    # 年報是「113年」，季配是「114年第3季」。只取開頭的年度，季別不算中斷。
    matched = re.match(r"\s*(\d+)", str(value).strip())
    if not matched:
        return None
    year = int(matched.group(1))
    if year < 1911:
        year += 1911
    if year < 1980 or year > 2100:
        return None
    return year


def dividend_end_year(signal_date: date) -> int:
    if signal_date.month < cfg.DIVIDEND_ANNOUNCEMENT_MONTH:
        return signal_date.year - 2
    return signal_date.year - 1


def dividend_streak(frame: pd.DataFrame | None, signal_date: date) -> int | None:
    """從最近一個應已公告的年度往回數，最多 5 年。空表代表沒配過，回 0；讀不到才回 None。"""
    if frame is None:
        return None
    if getattr(frame, "empty", True):
        return 0
    if "year" not in frame.columns:
        return None
    paid: set[int] = set()
    parsed = False
    cash_columns = [
        column
        for column in ("CashEarningsDistribution", "CashStatutorySurplus")
        if column in frame.columns
    ]
    if not cash_columns:
        return None
    for record in frame.itertuples(index=False):
        announced = parse_day(getattr(record, "AnnouncementDate", None))
        if announced is not None and announced > signal_date:
            continue
        year = _roc_year(getattr(record, "year", None))
        if year is None:
            continue
        parsed = True
        cash = 0.0
        for column in cash_columns:
            number = _finite(getattr(record, column, None))
            if number is not None:
                cash += number
        if cash > 0:
            paid.add(year)
    if not parsed:
        return None
    end = dividend_end_year(signal_date)
    streak = 0
    for year in range(end, end - int(cfg.DIVIDEND_STREAK_YEARS), -1):
        if year in paid:
            streak += 1
        else:
            break
    return streak


def valuation(frame: pd.DataFrame | None, signal_date: date) -> dict:
    result = {"per": None, "pbr": None, "dividend_yield": None}
    if frame is None or getattr(frame, "empty", True) or "date" not in frame.columns:
        return result
    df = frame.copy()
    df["day"] = df["date"].map(parse_day)
    df = df.dropna(subset=["day"])
    df = df.loc[df["day"] <= signal_date]
    if df.empty:
        return result
    row = df.sort_values("day").iloc[-1]
    age = (signal_date - row["day"]).days
    if age > cfg.VALUATION_MAX_AGE_DAYS:
        return result
    for key, column in (("per", "PER"), ("pbr", "PBR"), ("dividend_yield", "dividend_yield")):
        if column in df.columns:
            result[key] = _finite(row[column])
    return result


def clamp_linear(value: float, low: float, high: float, invert: bool = False) -> float:
    if high == low:
        return 1.0 if value >= high else 0.0
    if invert:
        fraction = (high - value) / (high - low)
    else:
        fraction = (value - low) / (high - low)
    return max(0.0, min(1.0, fraction))


def component_fraction(key: str, raw: float | None) -> float | None:
    if raw is None or not math.isfinite(raw):
        return None
    if key in cfg.BINARY_POSITIVE_KEYS:
        return 1.0 if raw > 0 else 0.0
    if key in cfg.NONPOSITIVE_ZERO_KEYS and raw <= 0:
        return 0.0
    scale = cfg.SCALES[key]
    return clamp_linear(raw, float(scale["low"]), float(scale["high"]), bool(scale.get("invert", False)))


def score_components(raw: dict, forced_missing: set[str] | None = None) -> tuple[dict, float, list[str]]:
    forced_missing = forced_missing or set()
    total_weight = float(sum(cfg.WEIGHTS.values()))
    if total_weight <= 0:
        raise RuntimeError("WEIGHTS 合計必須大於 0")
    components = {}
    missing = []
    points = []
    for key, weight in cfg.WEIGHTS.items():
        if key in forced_missing:
            fraction = None
        else:
            fraction = component_fraction(key, raw.get(key))
        if fraction is None:
            missing.append(key)
            awarded = 0.0
        else:
            awarded = round(100.0 * (float(weight) / total_weight) * fraction, 2)
        points.append(awarded)
        components[key] = {
            "raw": None if raw.get(key) is None else round(float(raw[key]), 4),
            "points": awarded,
            "missing": fraction is None,
        }
        if key == "eps_ttm" and raw.get("eps_periods") is not None:
            components[key]["periods"] = int(raw["eps_periods"])
    score = round(sum(points), 2)
    return components, score, missing


def fundamentals_from_frames(frames: dict, signal_date: date) -> dict:
    """frames 的值可以是 DataFrame 或 None（該資料集抓取失敗）。"""
    growth = revenue_growth(frames.get("revenue"), signal_date)
    profit = profitability(frames.get("income"), frames.get("balance"), signal_date)
    valuation_row = valuation(frames.get("per"), signal_date)
    raw = {
        "revenue_yoy_12m": growth["revenue_yoy_12m"],
        "revenue_yoy_3m": growth["revenue_yoy_3m"],
        "eps_ttm": profit["eps_ttm"],
        "eps_periods": profit["eps_periods"],
        "roe": profit["roe"],
        "gross_margin": profit["gross_margin"],
        "gross_margin_trend": profit["gross_margin_trend"],
        "debt_ratio": debt_ratio(frames.get("balance"), signal_date),
        "operating_cashflow": operating_cashflow_ttm(frames.get("cashflow"), signal_date),
        "dividend_streak": dividend_streak(frames.get("dividend"), signal_date),
        "per": valuation_row["per"],
        "pbr": valuation_row["pbr"],
        "dividend_yield": valuation_row["dividend_yield"],
    }
    return raw


def rank_key(item: dict) -> tuple:
    score = float(item["fundamentals_score"])
    ratio = float(item["volume_ratio"])
    code = str(item["code"])
    if cfg.RANK_BY == "volume_ratio":
        return (-ratio, -score, code)
    if cfg.RANK_BY == "fundamentals_score":
        return (-score, -ratio, code)
    raise RuntimeError(
        f"未知 RANK_BY={cfg.RANK_BY}。請用 fundamentals_score 或 volume_ratio。"
    )


def select_top(passed: list[dict]) -> list[dict]:
    ordered = sorted(passed, key=rank_key)
    return ordered[: int(cfg.TOP_N)]


def _pct(value, signed: bool = False) -> str:
    if value is None:
        return "—"
    if signed:
        return f"{value:+.1f}%"
    return f"{value:.1f}%"


def _num(value, digits: int = 2) -> str:
    if value is None:
        return "—"
    return f"{value:.{digits}f}"


def _eps_label(item: dict) -> str:
    periods = item.get("components", {}).get("eps_ttm", {}).get("periods")
    if periods == 2:
        return "EPS(近2期)"
    return "EPS(近4Q)"


def stock_block(rank: int, item: dict) -> str:
    missing = item.get("missing_components") or []
    lines = [
        f"{rank}. {item['code']} {item['name']}｜基本面 {item['fundamentals_score']:.1f}",
        (
            f"營收YoY {_pct(item['components']['revenue_yoy_12m']['raw'], signed=True)}"
            f"｜{_eps_label(item)} {_num(item['components']['eps_ttm']['raw'])}"
            f"｜ROE {_pct(item['components']['roe']['raw'])}"
        ),
        (
            f"毛利率 {_pct(item['components']['gross_margin']['raw'])}"
            f"｜負債比 {_pct(item['components']['debt_ratio']['raw'])}"
            f"｜配息 {_streak_text(item)}"
            f"｜殖利率 {_pct(item['components']['dividend_yield']['raw'])}"
        ),
        (
            f"收 {item['close']:.2f}｜HC {item['hc']:.2f}"
            f"｜突破 {item['breakout_pct']:.2f}%"
            f"｜量比 {item['volume_ratio']:.2f}倍"
        ),
    ]
    if missing:
        names = [cfg.LABELS.get(key, key) for key in missing]
        lines.append("※缺:" + "、".join(names))
    return "\n".join(lines)


def _streak_text(item: dict) -> str:
    component = item["components"]["dividend_streak"]
    if component["missing"] or component["raw"] is None:
        return "—"
    return f"{int(round(component['raw']))}年"


def _header(signal_date: date, counts: dict, shown: int) -> str:
    passed = counts["gate_pass"]
    if passed <= 0:
        title = "量能股本過關 0 檔"
    elif shown < int(cfg.TOP_N):
        title = f"量能股本過關 {passed} 檔 → 列出 {shown} 檔"
    else:
        title = f"量能股本過關 {passed} 檔 → 前 {shown} 依基本面分數"
    lines = [
        f"📊 {signal_date.isoformat()} 高控篩選",
        f"突破 {counts['breakouts']} 檔 → {title}",
    ]
    if counts.get("skipped_missing"):
        lines.append(f"資料不足排除 {counts['skipped_missing']} 檔")
    if counts.get("unscanned"):
        lines.append(f"未掃描 {counts['unscanned']} 檔（批次未完成，名單可能缺漏）")
    return "\n".join(lines)


def build_incomplete_message(signal_date: date, counts: dict) -> list[str]:
    """缺太多時不列排名，只說明還沒掃到的數量。"""
    unscanned = int(counts.get("unscanned") or 0)
    universe = int(counts.get("universe") or 0)
    batches = counts.get("batches") or []
    return [
        "\n".join(
            [
                f"📊 {signal_date.isoformat()} 高控篩選",
                f"掃描未完成：未掃描 {unscanned}/{universe} 檔，今日不列前 10。",
                f"已記錄批次 {len(batches)} 班。",
                _footer(),
            ]
        )
    ]


def _footer() -> str:
    return "※ 此為篩選輔助，最終判斷請人工確認。"


def _fit_body(body: str, limit: int, suffix: str = "") -> str:
    tail = f"\n\n{suffix}" if suffix else ""
    if len(body) + len(tail) <= limit:
        return body + tail
    note = "\n…（內容過長已截斷）"
    room = limit - len(note) - len(tail)
    if room < 1:
        return (suffix or body)[:limit]
    return body[:room] + note + tail


def build_messages(signal_date: date, counts: dict, top: list[dict]) -> list[str]:
    header = _header(signal_date, counts, len(top))
    footer = _footer()
    if not top:
        return [
            "\n".join(
                [
                    header,
                    "今日沒有同時通過量能、股本與週轉率的標的。",
                    footer,
                ]
            )
        ]
    blocks = [stock_block(index, item) for index, item in enumerate(top, start=1)]
    limit = int(cfg.LINE_TEXT_LIMIT)
    single = header + "\n\n" + "\n\n".join(blocks) + "\n\n" + footer
    if len(single) <= limit:
        return [single]
    mid = (len(blocks) + 1) // 2
    first = header + "\n\n" + "\n\n".join(blocks[:mid])
    second = f"（續）{signal_date.isoformat()}\n\n" + "\n\n".join(blocks[mid:])
    return [_fit_body(first, limit), _fit_body(second, limit, footer)]


def build_payload(
    signal_date: date,
    counts: dict,
    top: list[dict],
    *,
    dry_run: bool,
    official: bool,
    reason: str,
) -> dict:
    stocks = []
    for item in top:
        stocks.append(
            {
                "code": item["code"],
                "name": item["name"],
                "date": signal_date.isoformat(),
                "close": round(float(item["close"]), 2),
                "hc": round(float(item["hc"]), 2),
                "breakout_pct": round(float(item["breakout_pct"]), 4),
                "volume_ratio": round(float(item["volume_ratio"]), 4),
                "avg20_lots": round(float(item["avg20_lots"]), 4),
                "volume_today_lots": round(float(item["volume_today_lots"]), 4),
                "capital_yi": round(float(item["capital_yi"]), 4),
                "capital_source": item.get("capital_source"),
                "capital_statement_date": item.get("capital_date"),
                "shares_outstanding": None
                if item.get("shares_outstanding") is None
                else round(float(item["shares_outstanding"]), 2),
                "turnover_pct": round(float(item["turnover_pct"]), 4),
                "fundamentals_score": item["fundamentals_score"],
                "components": item["components"],
                "missing_components": item["missing_components"],
            }
        )
    return {
        "schema_version": 1,
        "date": signal_date.isoformat(),
        "reason": reason,
        "dry_run": dry_run,
        "official": official,
        "rank_by": cfg.RANK_BY,
        "top_n": int(cfg.TOP_N),
        "counts": counts,
        "gate": {
            "min_avg20_lots": cfg.MIN_AVG_VOLUME_LOTS,
            "min_volume_ratio": cfg.MIN_VOLUME_RATIO,
            "min_capital_twd": cfg.MIN_CAPITAL_TWD,
            "max_turnover_pct": cfg.MAX_TURNOVER_PCT,
            "par_value_twd": cfg.PAR_VALUE_TWD,
        },
        "weights": dict(cfg.WEIGHTS),
        "units": dict(cfg.UNITS),
        "ranked": bool(counts.get("ranked", True)),
        "stocks": stocks,
    }


def render_json_block(payload: dict) -> str:
    body = json.dumps(payload, ensure_ascii=False, indent=2)
    return f"{cfg.JSON_BEGIN}\n{body}\n{cfg.JSON_END}"


def format_breakdown(item: dict) -> str:
    lines = [
        f"{item['code']} {item['name']} 基本面 {item['fundamentals_score']:.2f}"
    ]
    for key, component in item["components"].items():
        label = cfg.LABELS.get(key, key)
        if component["missing"] or component["raw"] is None:
            raw = "—"
        else:
            raw = f"{component['raw']:.4g} {cfg.UNITS.get(key, '')}".strip()
        flag = "缺" if component["missing"] else "有"
        lines.append(f"  {label} {flag} raw={raw} 分數={component['points']:.2f}")
    return "\n".join(lines)


def make_scored_row(base: dict, raw: dict) -> dict:
    components, score, missing = score_components(raw)
    row = dict(base)
    row["fundamentals_score"] = score
    row["components"] = components
    row["missing_components"] = missing
    return row
