"""分批掃描的進度與基本面快取。

進度檔和快取都放在工作目錄的 .scan-state，由 GitHub Actions cache 在各班之間傳遞。
不要把這個目錄提交到公開倉庫。
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pandas as pd

import screen_config as cfg


class BudgetExhausted(RuntimeError):
    """這一班的請求預算用完，剩下的留給下一班。"""


class RequestBudget:
    def __init__(self, limit: int):
        self.limit = max(0, int(limit))
        self.used = 0

    def can_spend(self, count: int = 1) -> bool:
        return self.used + count <= self.limit

    def spend(self, count: int = 1) -> None:
        if not self.can_spend(count):
            raise BudgetExhausted(
                f"本班請求預算 {self.limit} 已用 {self.used}，停止這一班"
            )
        self.used += count

    @property
    def remaining(self) -> int:
        return self.limit - self.used


def ranking_allowed(unscanned: int, universe: int) -> bool:
    if universe <= 0:
        return False
    if unscanned <= 0:
        return True
    return unscanned <= int(universe * float(cfg.UNSCANNED_RANK_FRACTION))


def fresh_progress(trade_date: date) -> dict:
    return {
        "trade_date": trade_date.isoformat(),
        "universe": [],
        "names": {},
        "stocks": {},
        "batches": [],
    }


def load_json(path: Path, default):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def save_json(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    temporary.replace(path)


def progress_path(root: Path) -> Path:
    return root / "progress.json"


def fundamentals_path(root: Path) -> Path:
    return root / "fundamentals.json"


def load_progress(root: Path, trade_date: date) -> dict:
    payload = load_json(progress_path(root), None)
    if not isinstance(payload, dict) or payload.get("trade_date") != trade_date.isoformat():
        return fresh_progress(trade_date)
    payload.setdefault("universe", [])
    payload.setdefault("names", {})
    payload.setdefault("stocks", {})
    payload.setdefault("batches", [])
    return payload


def load_fundamentals(root: Path) -> dict:
    payload = load_json(fundamentals_path(root), {})
    return payload if isinstance(payload, dict) else {}


def save_state(root: Path, progress: dict, fundamentals: dict) -> None:
    save_json(progress_path(root), progress)
    save_json(fundamentals_path(root), fundamentals)


def pending_ids(progress: dict) -> list[str]:
    stocks = progress.get("stocks") or {}
    pending = []
    for stock_id in progress.get("universe") or []:
        row = stocks.get(stock_id) or {}
        if not row.get("settled"):
            pending.append(stock_id)
    return pending


def record_batch(progress: dict, *, when: datetime, requests: int, status: str, note: str = "") -> None:
    taipei = when
    progress.setdefault("batches", []).append(
        {
            "at": taipei.isoformat(),
            "hour": taipei.hour,
            "minute": taipei.minute,
            "requests": int(requests),
            "status": status,
            "pending_after": len(pending_ids(progress)),
            "note": note,
        }
    )


def summarize(progress: dict) -> dict:
    universe = list(progress.get("universe") or [])
    stocks = progress.get("stocks") or {}
    breakouts = 0
    skipped = 0
    failed = 0
    passed = []
    errors = 0
    settled = 0
    for stock_id in universe:
        row = stocks.get(stock_id) or {}
        if not row.get("settled"):
            continue
        settled += 1
        kind = row.get("kind")
        if kind == "error":
            errors += 1
        elif kind == "pass":
            breakouts += 1
            item = row.get("row")
            if item:
                passed.append(item)
        elif kind == "gate_missing":
            breakouts += 1
            skipped += 1
        elif kind == "gate_fail":
            breakouts += 1
            failed += 1
        elif kind == "not_breakout":
            pass
    unscanned_ids = [stock_id for stock_id in universe if not (stocks.get(stock_id) or {}).get("settled")]
    return {
        "universe": len(universe),
        "settled": settled,
        "unscanned": len(unscanned_ids),
        "unscanned_ids": unscanned_ids,
        "breakouts": breakouts,
        "skipped_missing": skipped,
        "failed_gate": failed,
        "gate_pass": len(passed),
        "passed": passed,
        "scan_errors": errors,
        "batches": list(progress.get("batches") or []),
        "ranked": ranking_allowed(len(unscanned_ids), len(universe)),
    }


def _parsed_day(value) -> date | None:
    if not value:
        return None
    text = str(value)[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _latest_record_day(records) -> date | None:
    latest = None
    for record in records or []:
        if not isinstance(record, dict):
            continue
        day = _parsed_day(record.get("date"))
        if day is not None and (latest is None or day > latest):
            latest = day
    return latest


def cache_is_fresh(entry: dict | None, signal: date, kind: str) -> bool:
    if not entry or not entry.get("fetched_on"):
        return False
    fetched = _parsed_day(entry.get("fetched_on"))
    if fetched is None:
        return False
    age = (signal - fetched).days
    if age < 0:
        return False
    limits = {
        "balance": cfg.STATEMENT_CACHE_DAYS,
        "income": cfg.STATEMENT_CACHE_DAYS,
        "cashflow": cfg.STATEMENT_CACHE_DAYS,
        "revenue": cfg.REVENUE_CACHE_DAYS,
        "dividend": cfg.DIVIDEND_CACHE_DAYS,
    }
    if kind not in limits or age > limits[kind]:
        return False
    if kind in {"balance", "income", "cashflow"}:
        latest = _latest_record_day(entry.get("records"))
        if latest is None or (signal - latest).days > cfg.STATEMENT_MAX_PERIOD_LAG_DAYS:
            return False
    return True


def frame_from_cache(fundamentals: dict, stock_id: str, kind: str, signal: date):
    entry = (fundamentals.get(stock_id) or {}).get(kind)
    if not cache_is_fresh(entry, signal, kind):
        return None
    return pd.DataFrame(entry.get("records") or [])


def store_frame(fundamentals: dict, stock_id: str, kind: str, signal: date, frame) -> None:
    records = []
    if frame is not None and not getattr(frame, "empty", True):
        records = json.loads(frame.to_json(orient="records", date_format="iso"))
    fundamentals.setdefault(stock_id, {})[kind] = {
        "fetched_on": signal.isoformat(),
        "records": records,
    }
