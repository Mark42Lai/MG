"""台股高控突破：量化閘門後依基本面分數取前 10，晚上送一則 LINE。

資料都來自 FinMind。股本用資產負債表 OrdinaryShare（普通股股本，元）除以面額
換算股數，對應 TradingView 的 COMMON_STOCK_PAR。細節與可調參數在 screen_config.py。

環境變數：
  API_TOKEN, LINE_TOKEN, LINE_USER_ID  來自 GitHub Actions secrets
  DRY_RUN=1                            只印訊息，不發送 LINE
  SCAN_TRADE_DATE=YYYY-MM-DD           指定交易日
  SCAN_MODE=session|batch|finalize     session 從 18:30 掃到完成，最晚次日 06:00
  SCAN_REQUEST_FILE                    push 時讀 scan_request.json 的交易日
  TOP10_JSON_PATH                      結果 JSON 寫入這個路徑（不要提交到 git）
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import warnings
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

import screen
import screen_config as cfg
from screen import (
    MarketDataError,
    build_incomplete_message,
    build_messages,
    build_payload,
    capital_position,
    format_breakdown,
    fundamentals_from_frames,
    judge_gate,
    make_scored_row,
    price_snapshot,
    render_json_block,
)
import scan_state
from scan_state import BudgetExhausted, RequestBudget

warnings.filterwarnings("ignore")

TAIPEI = timezone(timedelta(hours=8))


class QuotaExceeded(RuntimeError):
    pass


def env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "y"}


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(
            f"找不到環境變數 {name}。請在 GitHub Actions 傳入對應的 Repository Secret。"
        )
    return value


class FinMindClient:
    """同一個執行裡快取重複查詢。分批時用 RequestBudget 停在免費額度以內。"""

    def __init__(self, token: str, budget: RequestBudget | None = None, quota_wait_budget: int | None = None):
        from FinMind.data import DataLoader

        self.loader = DataLoader(token=token)
        self.token = token
        self.cache: dict = {}
        self.waited = 0
        self.budget = budget
        self.quota_wait_budget = (
            cfg.QUOTA_WAIT_BUDGET_SECONDS if quota_wait_budget is None else quota_wait_budget
        )

    def call(self, method: str, **kwargs):
        key = (method, tuple(sorted((item, "" if value is None else str(value)) for item, value in kwargs.items())))
        if key in self.cache:
            cached = self.cache[key]
            return cached.copy() if isinstance(cached, pd.DataFrame) else cached
        if self.budget is not None:
            self.budget.spend()
        while True:
            try:
                frame = getattr(self.loader, method)(**kwargs)
                break
            except Exception as error:
                if not self._is_quota(error):
                    raise
                self._wait(error)
                if self.budget is not None:
                    self.budget.spend()
        if cfg.REQUEST_PAUSE_SECONDS:
            time.sleep(cfg.REQUEST_PAUSE_SECONDS)
        self.cache[key] = frame
        if isinstance(frame, pd.DataFrame):
            return frame.copy()
        return frame

    def _is_quota(self, error: Exception) -> bool:
        text = str(error).lower()
        return "upper limit" in text or "上限" in str(error) or "too many requests" in text

    def _wait(self, error: Exception) -> None:
        if self.waited >= self.quota_wait_budget:
            raise QuotaExceeded(
                f"FinMind 額度等待已達上限，這一班先停，剩下的下一班再掃：{error}"
            ) from error
        print("⏳ FinMind 額度已滿，60 秒後從同一筆查詢繼續", flush=True)
        time.sleep(cfg.QUOTA_WAIT_SECONDS)
        self.waited += cfg.QUOTA_WAIT_SECONDS


def safe_fetch(client: FinMindClient, method: str, **kwargs):
    try:
        return client.call(method, **kwargs)
    except (QuotaExceeded, MarketDataError, BudgetExhausted):
        raise
    except Exception as error:
        stock_id = kwargs.get("stock_id", "")
        print(
            f"⚠️ {method} {stock_id} 失敗：{type(error).__name__}: {error}",
            flush=True,
        )
        return None


def validate_token(token: str) -> None:
    response = requests.get(
        "https://api.web.finmindtrade.com/v2/user_info",
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    response.raise_for_status()
    info = response.json()
    if not isinstance(info, dict) or str(info.get("status", 200)) != "200":
        raise RuntimeError(
            "FinMind API_TOKEN 驗證失敗。請更新 GitHub Secret API_TOKEN；本次不掃描、不發送 LINE"
        )
    print("✅ FinMind Token 驗證成功", flush=True)


def taipei_now() -> datetime:
    return datetime.now(TAIPEI)


def scheduled_trade_date(now: datetime) -> date | None:
    """23:00 以後算當天；過了午夜、早上 8 點前算前一個日曆日（排程遲到）。"""
    # 排程若拖過午夜，中午以前仍算前一個交易日；中午以後不再補掃，避免白天重送。
    if now.hour >= 23:
        trade = now.date()
    elif now.hour < 12:
        trade = now.date() - timedelta(days=1)
    else:
        return None
    if trade.weekday() >= 5:
        return None
    return trade


# 兩班完整掃描至少隔 60 分鐘，避免和免費會員每小時 600 次重疊。
# 收尾若緊接在完整的一班之後，再等 30 分鐘，讓 450+100 仍低於 600。
BATCH_GAP = timedelta(minutes=60)
FINALIZE_GAP = timedelta(minutes=30)
# 留在 6 小時上限內，把還沒走到的班交給下一輪，而不是被 Actions 直接殺掉。
JOB_BUDGET = timedelta(minutes=300)
# 日線 17:30 更新，一小時後開掃。未掃完不在 23:00 收尾。
# 整本掃完，或剩下的檔數收尾班（100 次，先扣 1 次確認交易日）補得完，就立刻收尾送 LINE。
# 慢的晚上若 02:00 還剩一百多檔，繼續每小時一班，不要拿收尾預算硬掃。
# 硬截止是次日 06:00（台北）。收尾再加 30 分鐘間隔仍早於 08:00。
# 08:00 台北是次日 00:00 UTC，週五那班的 cron 會落在週六，所以截止放在 06:00
# （22:00 UTC，仍是週五）而不是 08:00。
SCAN_START = (18, 30)
SCAN_CAP = (6, 0)
# 報告必須在這個時間前送出。截止刻意早於它，留下收尾間隔。
REPORT_DEADLINE = (8, 0)


def as_taipei(now: datetime) -> datetime:
    if now.tzinfo is None:
        return now.replace(tzinfo=TAIPEI)
    return now.astimezone(TAIPEI)


def taipei_at(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=TAIPEI)


def parse_batch_time(batch: dict) -> datetime | None:
    text = str(batch.get("at") or "").strip()
    if not text:
        return None
    try:
        return as_taipei(datetime.fromisoformat(text))
    except ValueError:
        return None


def latest_attempt(progress: dict) -> datetime | None:
    latest = None
    for batch in progress.get("batches") or []:
        if not isinstance(batch, dict):
            continue
        parsed = parse_batch_time(batch)
        if parsed is not None and (latest is None or parsed > latest):
            latest = parsed
    return latest


def latest_scored_batch(progress: dict) -> datetime | None:
    latest = None
    for batch in progress.get("batches") or []:
        if not isinstance(batch, dict) or batch.get("status") == "waiting_for_close":
            continue
        parsed = parse_batch_time(batch)
        if parsed is not None and (latest is None or parsed > latest):
            latest = parsed
    return latest


def has_scored_batch(progress: dict) -> bool:
    return latest_scored_batch(progress) is not None


def unscanned_finalize_action(market_is_open: bool) -> str:
    """沒有真正掃過的日子：交易日停止，休市只出版本。兩種都不送 LINE。"""
    if market_is_open:
        return "stop"
    return "holiday"


def scan_is_complete(progress: dict) -> bool:
    """未掃描不超過全體 10% 才算可以排名。還沒有股票清單時不算完成。"""
    if not (progress.get("universe") or []):
        return False
    return bool(scan_state.summarize(progress)["ranked"])


def finalizer_can_finish(progress: dict) -> bool:
    """收尾先花 1 次確認交易日，剩下的預算要蓋得住未掃描檔數。

    超過就再排一整班（450 次），不要在每小時 600 次的上限裡把收尾預算加大。
    """
    pending = len(scan_state.pending_ids(progress))
    capacity = max(0, cfg.FINALIZER_RETRY_BUDGET - 1)
    return pending <= capacity


def should_send_line(*, ranked: bool, dry_run: bool, official: bool, already_sent: bool) -> bool:
    """未完成的掃描不送 LINE，也不會走到寫入 line_sent_at 的那一步。"""
    return bool(ranked and official and not dry_run and not already_sent)


def resolve_session_date(now: datetime, requested: str) -> date | None:
    now = as_taipei(now)
    if requested:
        try:
            signal = datetime.strptime(requested, "%Y-%m-%d").date()
        except ValueError:
            print(f"交易日 {requested} 格式不對，不掃描、不發送 LINE", flush=True)
            return None
    elif (now.hour, now.minute) >= SCAN_START:
        signal = now.date()
    elif now.hour < 12:
        signal = now.date() - timedelta(days=1)
    else:
        print(f"{now.isoformat()} 還不到 18:30，這班不掃描、不發送 LINE", flush=True)
        return None
    if signal.weekday() >= 5:
        print(f"{signal.isoformat()} 是週末，不掃描、不發送 LINE", flush=True)
        return None
    age = (now.date() - signal).days
    if age < 0 or age > 1:
        print(f"{signal.isoformat()} 太舊或在未來，不掃描、不發送 LINE", flush=True)
        return None
    return signal


def read_request_trade_date(path: str) -> str:
    file = Path(path)
    if not file.is_file():
        print(f"找不到 {path}，不掃描、不發送 LINE", flush=True)
        return ""
    try:
        payload = json.loads(file.read_text(encoding="utf-8"))
        trade_date = str(payload["trade_date"]).strip()
        datetime.strptime(trade_date, "%Y-%m-%d")
    except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        print(f"{path} 沒有有效交易日，不掃描、不發送 LINE", flush=True)
        return ""
    return trade_date


def _wait_action(now: datetime, until: datetime, started_at: datetime) -> dict:
    if until > started_at + JOB_BUDGET:
        return {"action": "handoff", "reason": "job_time", "until": until}
    return {"action": "sleep", "reason": "wait", "until": until}


def plan_session(now: datetime, progress: dict, signal: date, *, started_at: datetime) -> dict:
    """下一動。未掃完就每小時再掃一班。

    剩下的檔數收尾班補得完才提早收尾，所以 01:00、02:00 掃完會照常送 LINE。
    未掃描仍超過收尾預算時，02:00 之後繼續每小時一班，最晚到次日 06:00。
    到了截止，未掃描不超過 10% 仍收尾送 LINE；超過 10% 則以 status: partial 收尾且不送 LINE。
    """
    now = as_taipei(now)
    started_at = as_taipei(started_at)
    if signal.weekday() >= 5:
        return {"action": "stop", "reason": "weekend"}
    if progress.get("line_sent_at"):
        return {"action": "stop", "reason": "already_sent"}
    if progress.get("partial_published_at"):
        return {"action": "stop", "reason": "partial_published"}

    window_start = taipei_at(signal, *SCAN_START)
    cap_at = taipei_at(signal + timedelta(days=1), *SCAN_CAP)
    late_end = taipei_at(signal + timedelta(days=1), 12, 0)
    if now < window_start:
        return {"action": "stop", "reason": "too_early"}
    if now >= late_end:
        return {"action": "stop", "reason": "window_closed"}

    complete = scan_is_complete(progress)
    scored = latest_scored_batch(progress)

    def close_or_wait() -> dict:
        if scored is not None and now < scored + FINALIZE_GAP:
            return _wait_action(now, scored + FINALIZE_GAP, started_at)
        return {"action": "finalize", "reason": "complete"}

    if now >= cap_at:
        if not complete:
            return {"action": "finalize", "reason": "partial"}
        return close_or_wait()
    if complete and finalizer_can_finish(progress):
        return close_or_wait()
    if now >= started_at + JOB_BUDGET:
        return {"action": "handoff", "reason": "job_time"}
    last = latest_attempt(progress)
    allowed = now if last is None else last + BATCH_GAP
    if allowed >= cap_at:
        return _wait_action(now, cap_at, started_at)
    if now < allowed:
        return _wait_action(now, allowed, started_at)
    return {"action": "batch", "reason": "due"}


def parse_cli():
    parser = argparse.ArgumentParser(description="高控突破前 10 基本面篩選")
    parser.add_argument("--dry-run", action="store_true", help="只印出訊息，不發送 LINE")
    parser.add_argument("--date", default="", help="交易日 YYYY-MM-DD")
    parser.add_argument(
        "--mode",
        choices=("batch", "finalize", "session"),
        default="",
        help="batch 只掃一班；finalize 收尾、排名、送 LINE；session 掃到完成，最晚次日 06:00",
    )
    parser.add_argument(
        "--spot-check",
        nargs="+",
        default=[],
        help="只計算這幾檔的均量、股本、週轉率與基本面，不發送",
    )
    return parser.parse_args()


def session_exists(client: FinMindClient, day: date) -> bool:
    frame = safe_fetch(
        client,
        "taiwan_stock_daily",
        stock_id="2330",
        start_date=day.isoformat(),
        end_date=(day + timedelta(days=1)).isoformat(),
    )
    if frame is None or frame.empty or "close" not in frame.columns:
        return False
    days = frame["date"].map(screen.parse_day)
    closes = pd.to_numeric(frame["close"], errors="coerce")
    return bool(((days == day) & (closes > 0)).any())


def find_latest_session(client: FinMindClient, start: date) -> date:
    day = start
    for _ in range(12):
        if session_exists(client, day):
            return day
        day -= timedelta(days=1)
    raise RuntimeError("找不到最近的台股交易日")


def load_universe(client: FinMindClient):
    info = client.call("taiwan_stock_info")
    if info is None or info.empty:
        raise RuntimeError("FinMind 沒有回傳股票清單")
    frame = info.copy()
    frame["stock_id"] = frame["stock_id"].astype(str).str.strip()
    frame["stock_name"] = frame["stock_name"].astype(str).str.strip()
    frame = frame.loc[frame["stock_id"].str.fullmatch(r"[1-9][0-9]{3}")].copy()
    frame = frame.sort_values("stock_id").drop_duplicates("stock_id", keep="first")
    names = dict(zip(frame["stock_id"], frame["stock_name"]))
    return frame["stock_id"].tolist(), names


def price_window(signal: date):
    start = (signal - timedelta(days=cfg.LOOKBACK_DAYS)).isoformat()
    end = (signal + timedelta(days=1)).isoformat()
    return start, end


def statement_window(signal: date):
    start = (signal - timedelta(days=cfg.FUNDAMENTAL_LOOKBACK_DAYS)).isoformat()
    return start, signal.isoformat()


def fetch_balance(client: FinMindClient, stock_id: str, signal: date):
    start, end = statement_window(signal)
    return safe_fetch(
        client,
        "taiwan_stock_balance_sheet",
        stock_id=stock_id,
        start_date=start,
        end_date=end,
    )


def fetch_fundamentals(client: FinMindClient, stock_id: str, signal: date, balance):
    start, end = statement_window(signal)
    dividend_start = (signal - timedelta(days=cfg.DIVIDEND_LOOKBACK_DAYS)).isoformat()
    per_start = (signal - timedelta(days=cfg.VALUATION_MAX_AGE_DAYS + 10)).isoformat()
    return {
        "balance": balance,
        "income": safe_fetch(
            client,
            "taiwan_stock_financial_statement",
            stock_id=stock_id,
            start_date=start,
            end_date=end,
        ),
        "cashflow": safe_fetch(
            client,
            "taiwan_stock_cash_flows_statement",
            stock_id=stock_id,
            start_date=start,
            end_date=end,
        ),
        "revenue": safe_fetch(
            client,
            "taiwan_stock_month_revenue",
            stock_id=stock_id,
            start_date=start,
            end_date=end,
        ),
        "dividend": safe_fetch(
            client,
            "taiwan_stock_dividend",
            stock_id=stock_id,
            start_date=dividend_start,
            end_date=end,
        ),
        "per": safe_fetch(
            client,
            "taiwan_stock_per_pbr",
            stock_id=stock_id,
            start_date=per_start,
            end_date=end,
        ),
    }


def scan_breakouts(client, stock_ids, names, signal: date):
    start, end = price_window(signal)
    found = []
    errors = []
    for index, stock_id in enumerate(stock_ids, start=1):
        print(f"[{index}/{len(stock_ids)}] 掃描 {stock_id}", flush=True)
        try:
            frame = safe_fetch(
                client,
                "taiwan_stock_daily",
                stock_id=stock_id,
                start_date=start,
                end_date=end,
            )
            if frame is None:
                errors.append(stock_id)
                continue
            snapshot = price_snapshot(frame, signal)
        except (QuotaExceeded, MarketDataError):
            raise
        except Exception as error:
            print(f"⚠️ {stock_id} 日線失敗：{type(error).__name__}: {error}", flush=True)
            errors.append(stock_id)
            continue
        if snapshot is None or not snapshot["is_breakout"]:
            continue
        found.append((stock_id, names.get(stock_id, "未知名稱"), snapshot))
        print(f"✅ {stock_id} 今日首度突破高控", flush=True)
    return found, errors


def evaluate_breakouts(client, breakouts, signal: date):
    passed = []
    skipped = 0
    failed = 0
    for stock_id, name, snapshot in breakouts:
        balance = fetch_balance(client, stock_id, signal)
        capital = capital_position(balance, signal, snapshot["volume_today_shares"])
        gate = judge_gate(
            avg_lots=snapshot["avg20_lots"],
            volume_ratio=snapshot["volume_ratio"],
            capital_twd=capital["capital_twd"],
            turnover_pct=capital["turnover_pct"],
        )
        ratio = snapshot["volume_ratio"]
        avg_lots = snapshot["avg20_lots"]
        capital_yi = capital["capital_yi"]
        turnover = capital["turnover_pct"]
        print(
            f"突破 {stock_id} {name}"
            f" 量比 {ratio if ratio is not None else '—'}"
            f" 均量 {avg_lots if avg_lots is not None else '—'}"
            f" 股本 {capital_yi if capital_yi is not None else '—'}億"
            f" 週轉 {turnover if turnover is not None else '—'}%"
            f" → {gate.status} {' '.join(gate.reasons)}",
            flush=True,
        )
        if gate.status == "missing":
            skipped += 1
            continue
        if gate.status != "pass":
            failed += 1
            continue
        frames = fetch_fundamentals(client, stock_id, signal, balance)
        raw = fundamentals_from_frames(frames, signal)
        base = {
            "code": stock_id,
            "name": name,
            "close": snapshot["close"],
            "hc": snapshot["hc"],
            "breakout_pct": snapshot["breakout_pct"],
            "volume_ratio": snapshot["volume_ratio"],
            "avg20_lots": snapshot["avg20_lots"],
            "volume_today_lots": snapshot["volume_today_lots"],
            "capital_yi": capital["capital_yi"],
            "capital_source": capital["capital_source"],
            "capital_date": capital["capital_date"],
            "shares_outstanding": capital["shares_outstanding"],
            "turnover_pct": capital["turnover_pct"],
        }
        passed.append(make_scored_row(base, raw))
    return passed, skipped, failed


def set_github_output(key: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT", "").strip()
    if not path:
        return
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(f"{key}={value}\n")


def result_path(signal: date) -> str:
    override = os.environ.get("TOP10_JSON_PATH", "").strip()
    if override:
        return override
    directory = os.environ.get("RUNNER_TEMP") or os.environ.get("TMPDIR") or "/tmp"
    return os.path.join(directory, f"top10-{signal.strftime('%Y%m%d')}.json")


def coverage_fields(summary, *, status, gap_reason=None):
    processed = int(summary.get("settled") or 0)
    total = int(summary.get("universe") or 0)
    ratio = (processed / total) if total else 0.0
    return {
        "status": status,
        "coverage": {
            "processed": processed,
            "total": total,
            "ratio": ratio,
            "scanned": processed,
            "pct": round(ratio * 100, 2),
        },
        "gap_reason": gap_reason,
        "generated_at": taipei_now().isoformat(timespec="seconds"),
    }


def partial_gap_reason(signal, summary, now):
    processed = int(summary.get("settled") or 0)
    total = int(summary.get("universe") or 0)
    unscanned = int(summary.get("unscanned") or 0)
    ratio = (processed / total) if total else 0.0
    pct = round(ratio * 100, 2)
    sample = list(summary.get("unscanned_ids") or [])[:20]
    sample_text = "、".join(sample) if sample else "無"
    return (
        f"台北 06:00 截止時掃描未完成：已處理 {processed}/{total}（{pct}%），"
        f"未掃描 {unscanned} 檔。交易日 {signal.isoformat()}，"
        f"當時 {as_taipei(now).isoformat(timespec='seconds')}。"
        f"未掃描代號（前 20）：{sample_text}"
    )


def publish(signal: date, payload: dict, messages: list[str], *, official: bool, top: list[dict]) -> str:
    for index, message in enumerate(messages, start=1):
        print(f"\n----- LINE {index}/{len(messages)} -----", flush=True)
        print(message, flush=True)
    print("\n" + render_json_block(payload), flush=True)
    if top:
        print("\n----- 前段分數拆解 -----", flush=True)
        for item in top[:3]:
            print(format_breakdown(item), flush=True)
            print("", flush=True)
    path = result_path(signal)
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    compact = signal.strftime("%Y%m%d")
    artifact = f"top10-{compact}" if official else f"top10-{compact}-dryrun"
    set_github_output("json_path", path)
    set_github_output("trade_date", compact)
    set_github_output("artifact_name", artifact)
    set_github_output("official", "1" if official else "0")
    print(f"JSON 檔：{path}", flush=True)
    return path


def send_line(messages: list[str]) -> None:
    token = require_env("LINE_TOKEN")
    user_id = require_env("LINE_USER_ID")
    try:
        token.encode("ascii")
    except UnicodeEncodeError as error:
        raise RuntimeError("LINE_TOKEN 含有非 ASCII 字元，無法放進 Authorization") from error
    url = "https://api.line.me/v2/bot/message/push"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json; charset=UTF-8",
    }
    for index, message in enumerate(messages, start=1):
        response = requests.post(
            url,
            headers=headers,
            json={"to": user_id, "messages": [{"type": "text", "text": message}]},
            timeout=30,
        )
        if response.status_code != 200:
            print(f"❌ LINE 第 {index} 則失敗：{response.status_code} {response.text}", flush=True)
            raise RuntimeError("LINE 訊息發送失敗")
        print(f"✅ LINE 第 {index}/{len(messages)} 則已送出", flush=True)


def open_client(
    official: bool,
    budget: RequestBudget | None = None,
    quota_wait_budget: int | None = None,
) -> FinMindClient:
    token = os.environ.get("API_TOKEN", "").strip()
    if official and not token:
        raise RuntimeError("正式掃描需要 API_TOKEN")
    if token:
        print(f"✅ 已讀取 API_TOKEN（長度 {len(token)}）", flush=True)
        validate_token(token)
    else:
        print("ℹ️ 沒有 API_TOKEN，改走 FinMind 匿名額度（每小時約 300 次）", flush=True)
    return FinMindClient(token, budget=budget, quota_wait_budget=quota_wait_budget)


def run_spot_check(client: FinMindClient, stock_ids: list[str], signal: date, names: dict) -> None:
    print(f"\n抽查 {signal.isoformat()}（不發送 LINE）", flush=True)
    for stock_id in stock_ids:
        name = names.get(stock_id, "未知名稱")
        print(f"\n======== {stock_id} {name} ========", flush=True)
        start, end = price_window(signal)
        frame = safe_fetch(
            client,
            "taiwan_stock_daily",
            stock_id=stock_id,
            start_date=start,
            end_date=end,
        )
        snapshot = None if frame is None else price_snapshot(frame, signal)
        if snapshot is None:
            print("無法計算高控或 20 日均量（當日無收盤，或有效日線不足）", flush=True)
            continue
        balance = fetch_balance(client, stock_id, signal)
        capital = capital_position(balance, signal, snapshot["volume_today_shares"])
        gate = judge_gate(
            avg_lots=snapshot["avg20_lots"],
            volume_ratio=snapshot["volume_ratio"],
            capital_twd=capital["capital_twd"],
            turnover_pct=capital["turnover_pct"],
        )
        print(f"收盤 {snapshot['close']:.2f}", flush=True)
        print(f"高控 HC {snapshot['hc']:.2f}", flush=True)
        print(f"突破幅度 {snapshot['breakout_pct']:.2f}%", flush=True)
        print(f"首日突破 {'是' if snapshot['is_breakout'] else '否'}", flush=True)
        avg_lots = snapshot["avg20_lots"]
        today_lots = snapshot["volume_today_lots"]
        ratio = snapshot["volume_ratio"]
        print(
            "20日均量 "
            + ("—" if avg_lots is None else f"{avg_lots:.2f} 張")
            + "｜今日 "
            + ("—" if today_lots is None else f"{today_lots:.2f} 張")
            + "｜量比 "
            + ("—" if ratio is None else f"{ratio:.4f}"),
            flush=True,
        )
        capital_yi = capital["capital_yi"]
        print(
            "股本 "
            + ("—" if capital_yi is None else f"{capital_yi:.2f} 億")
            + f"（{capital['capital_source'] or '無'} {capital['capital_date'] or ''}）"
            + "｜週轉率 "
            + ("—" if capital["turnover_pct"] is None else f"{capital['turnover_pct']:.4f}%"),
            flush=True,
        )
        print(f"閘門 {gate.status} {' '.join(gate.reasons)}", flush=True)
        frames = fetch_fundamentals(client, stock_id, signal, balance)
        raw = fundamentals_from_frames(frames, signal)
        row = make_scored_row(
            {
                "code": stock_id,
                "name": name,
                "close": snapshot["close"],
                "hc": snapshot["hc"],
                "breakout_pct": snapshot["breakout_pct"],
                "volume_ratio": ratio if ratio is not None else 0.0,
                "avg20_lots": avg_lots if avg_lots is not None else 0.0,
                "volume_today_lots": today_lots if today_lots is not None else 0.0,
                "capital_yi": capital_yi if capital_yi is not None else 0.0,
                "capital_source": capital["capital_source"],
                "capital_date": capital["capital_date"],
                "shares_outstanding": capital["shares_outstanding"],
                "turnover_pct": capital["turnover_pct"] if capital["turnover_pct"] is not None else 0.0,
            },
            raw,
        )
        print(format_breakdown(row), flush=True)
        if gate.status != "pass" or not snapshot["is_breakout"]:
            print("（未同時通過首日突破與量化閘門，不會進入前 10）", flush=True)


def counts_dict(breakouts, skipped, failed, passed, shown, scan_errors) -> dict:
    return {
        "breakouts": breakouts,
        "skipped_missing": skipped,
        "failed_gate": failed,
        "gate_pass": passed,
        "shown": shown,
        "scan_errors": scan_errors,
    }


def run_screen(client: FinMindClient, signal: date, *, dry_run: bool, official: bool) -> None:
    if not session_exists(client, signal):
        print(f"ℹ️ {signal.isoformat()} 不是台股交易日，不發送 LINE", flush=True)
        payload = build_payload(
            signal,
            counts_dict(0, 0, 0, 0, 0, 0),
            [],
            dry_run=dry_run,
            official=official,
            reason="not_trading_day",
        )
        publish(signal, payload, [], official=official, top=[])
        return

    stock_ids, names = load_universe(client)
    print(f"📋 四碼股票 {len(stock_ids)} 檔，交易日 {signal.isoformat()}", flush=True)
    if not stock_ids:
        raise RuntimeError("股票清單為空，停止掃描")
    breakouts, errors = scan_breakouts(client, stock_ids, names, signal)
    passed, skipped, failed = evaluate_breakouts(client, breakouts, signal)
    incomplete = len(errors) > max(30, len(stock_ids) // 5)
    top = [] if incomplete else screen.select_top(passed)
    counts = counts_dict(len(breakouts), skipped, failed, len(passed), len(top), len(errors))
    reason = "incomplete" if incomplete else ("ok" if top else "no_pass")
    print(
        f"突破 {counts['breakouts']} 檔 → 資料不足 {skipped} 檔 → "
        f"閘門未過 {failed} 檔 → 通過 {len(passed)} 檔 → 列出 {len(top)} 檔"
        f"（日線錯誤 {len(errors)}）",
        flush=True,
    )
    payload = build_payload(
        signal,
        counts,
        top,
        dry_run=dry_run or incomplete,
        official=official and not incomplete,
        reason=reason,
    )
    messages = [] if incomplete else build_messages(signal, counts, top)
    publish(signal, payload, messages, official=official and not incomplete, top=top)
    if incomplete:
        raise RuntimeError(
            f"日線失敗 {len(errors)} 檔，結果不完整，不發送 LINE"
        )
    if dry_run or not official:
        print("\n不發送 LINE（dry-run 或不是正式排程）", flush=True)
        return
    send_line(messages)


def state_root() -> Path:
    return Path(os.environ.get("SCAN_STATE_DIR", ".scan-state"))


def cached_or_fetch(client, fundamentals, stock_id: str, kind: str, signal: date, method: str, **kwargs):
    cached = scan_state.frame_from_cache(fundamentals, stock_id, kind, signal)
    if cached is not None:
        return cached
    if client.budget is not None and not client.budget.can_spend(1):
        raise BudgetExhausted()
    frame = safe_fetch(client, method, stock_id=stock_id, **kwargs)
    if frame is None:
        return None
    scan_state.store_frame(fundamentals, stock_id, kind, signal, frame)
    return frame


def _fail_attempt(stock: dict) -> None:
    stock["attempts"] = int(stock.get("attempts") or 0) + 1
    if stock["attempts"] >= 2:
        stock["settled"] = True
        stock["kind"] = "error"


def process_stock(client, fundamentals, progress: dict, stock_id: str, signal: date) -> None:
    stock = progress["stocks"].setdefault(stock_id, {})
    if stock.get("settled"):
        return
    name = (progress.get("names") or {}).get(stock_id, "未知名稱")
    if "price_checked" not in stock:
        if client.budget is not None and not client.budget.can_spend(1):
            raise BudgetExhausted()
        start, end = price_window(signal)
        frame = safe_fetch(
            client,
            "taiwan_stock_daily",
            stock_id=stock_id,
            start_date=start,
            end_date=end,
        )
        if frame is None:
            _fail_attempt(stock)
            return
        stock["attempts"] = 0
        snapshot = price_snapshot(frame, signal)
        stock["price_checked"] = True
        stock["is_breakout"] = bool(snapshot and snapshot["is_breakout"])
        if not stock["is_breakout"]:
            stock["settled"] = True
            stock["kind"] = "not_breakout"
            return
        stock["snapshot"] = snapshot
    if not stock.get("is_breakout"):
        stock["settled"] = True
        stock["kind"] = "not_breakout"
        return

    snapshot = stock["snapshot"]
    start, end = statement_window(signal)
    balance = cached_or_fetch(
        client,
        fundamentals,
        stock_id,
        "balance",
        signal,
        "taiwan_stock_balance_sheet",
        start_date=start,
        end_date=end,
    )
    if balance is None:
        _fail_attempt(stock)
        return
    stock["attempts"] = 0
    capital = capital_position(balance, signal, snapshot.get("volume_today_shares"))
    gate = judge_gate(
        avg_lots=snapshot.get("avg20_lots"),
        volume_ratio=snapshot.get("volume_ratio"),
        capital_twd=capital["capital_twd"],
        turnover_pct=capital["turnover_pct"],
    )
    if gate.status != "pass":
        stock["settled"] = True
        stock["kind"] = "gate_missing" if gate.status == "missing" else "gate_fail"
        stock["gate_reasons"] = gate.reasons
        print(f"突破 {stock_id} {name} 閘門 {gate.status} {' '.join(gate.reasons)}", flush=True)
        return

    frames = {"balance": balance}
    dividend_start = (signal - timedelta(days=cfg.DIVIDEND_LOOKBACK_DAYS)).isoformat()
    per_start = (signal - timedelta(days=cfg.VALUATION_MAX_AGE_DAYS + 10)).isoformat()
    planned = (
        ("income", "taiwan_stock_financial_statement", start, end),
        ("cashflow", "taiwan_stock_cash_flows_statement", start, end),
        ("revenue", "taiwan_stock_month_revenue", start, end),
        ("dividend", "taiwan_stock_dividend", dividend_start, end),
    )
    missing_calls = 1  # 本益比每天都要重抓
    for kind, _method, _start, _end in planned:
        if scan_state.frame_from_cache(fundamentals, stock_id, kind, signal) is None:
            missing_calls += 1
    if client.budget is not None and not client.budget.can_spend(missing_calls):
        raise BudgetExhausted()
    for kind, method, kind_start, kind_end in planned:
        frames[kind] = cached_or_fetch(
            client,
            fundamentals,
            stock_id,
            kind,
            signal,
            method,
            start_date=kind_start,
            end_date=kind_end,
        )
    if client.budget is not None and not client.budget.can_spend(1):
        raise BudgetExhausted()
    frames["per"] = safe_fetch(
        client,
        "taiwan_stock_per_pbr",
        stock_id=stock_id,
        start_date=per_start,
        end_date=end,
    )
    raw = fundamentals_from_frames(frames, signal)
    stock["row"] = make_scored_row(
        {
            "code": stock_id,
            "name": name,
            "close": snapshot["close"],
            "hc": snapshot["hc"],
            "breakout_pct": snapshot["breakout_pct"],
            "volume_ratio": snapshot["volume_ratio"],
            "avg20_lots": snapshot["avg20_lots"],
            "volume_today_lots": snapshot["volume_today_lots"],
            "capital_yi": capital["capital_yi"],
            "capital_source": capital["capital_source"],
            "capital_date": capital["capital_date"],
            "shares_outstanding": capital["shares_outstanding"],
            "turnover_pct": capital["turnover_pct"],
        },
        raw,
    )
    stock["settled"] = True
    stock["kind"] = "pass"
    print(f"✅ {stock_id} {name} 過關，基本面 {stock['row']['fundamentals_score']:.1f}", flush=True)


def scan_pending(client, fundamentals, progress: dict, signal: date) -> str:
    status = "ok"
    note = ""
    try:
        for stock_id in scan_state.pending_ids(progress):
            process_stock(client, fundamentals, progress, stock_id, signal)
    except BudgetExhausted as error:
        status = "budget"
        note = str(error)
        print(f"ℹ️ {note}", flush=True)
    except QuotaExceeded as error:
        status = "quota"
        note = str(error)
        print(f"ℹ️ {note}", flush=True)
    return status if scan_state.pending_ids(progress) else "ok", note


def run_batch(client: FinMindClient, signal: date, now: datetime) -> None:
    root = state_root()
    progress = scan_state.load_progress(root, signal)
    fundamentals = scan_state.load_fundamentals(root)
    status = "ok"
    note = ""
    try:
        if not session_exists(client, signal):
            status = "waiting_for_close"
            note = "收盤價尚未進 FinMind，或不是交易日。這一班不掃描、不發送 LINE"
            print(f"ℹ️ {note}", flush=True)
            return
        if not progress["universe"]:
            stock_ids, names = load_universe(client)
            progress["universe"] = stock_ids
            progress["names"] = names
            print(f"📋 四碼股票 {len(stock_ids)} 檔", flush=True)
        pending = scan_state.pending_ids(progress)
        print(
            f"本班預算 {client.budget.limit if client.budget else '無'} 次，"
            f"待處理 {len(pending)} / {len(progress['universe'])}",
            flush=True,
        )
        status, note = scan_pending(client, fundamentals, progress, signal)
        if status == "ok" and scan_state.pending_ids(progress):
            status = "partial"
    except BudgetExhausted as error:
        status = "budget"
        note = str(error)
        print(f"ℹ️ {note}", flush=True)
    except QuotaExceeded as error:
        status = "quota"
        note = str(error)
        print(f"ℹ️ {note}", flush=True)
    finally:
        used = client.budget.used if client.budget else 0
        scan_state.record_batch(progress, when=now, requests=used, status=status, note=note)
        scan_state.save_state(root, progress, fundamentals)
        print(
            f"已存進度：待處理 {len(scan_state.pending_ids(progress))} 檔，"
            f"本班請求 {used} 次",
            flush=True,
        )


def run_finalize(client: FinMindClient, signal: date, now: datetime, *, dry_run: bool, official: bool, partial_ok: bool = False) -> None:
    root = state_root()
    if not session_exists(client, signal):
        print(f"ℹ️ {signal.isoformat()} 不是台股交易日或尚無收盤，不發送 LINE", flush=True)
        payload = build_payload(
            signal,
            counts_dict(0, 0, 0, 0, 0, 0),
            [],
            dry_run=dry_run,
            official=official,
            reason="not_trading_day",
        )
        publish(signal, payload, [], official=official, top=[])
        return
    progress = scan_state.load_progress(root, signal)
    fundamentals = scan_state.load_fundamentals(root)
    try:
        if not progress["universe"]:
            stock_ids, names = load_universe(client)
            progress["universe"] = stock_ids
            progress["names"] = names
        print(
            f"收尾前待處理 {len(scan_state.pending_ids(progress))} / {len(progress['universe'])}",
            flush=True,
        )
        scan_pending(client, fundamentals, progress, signal)
        summary = scan_state.summarize(progress)
    finally:
        scan_state.save_state(root, progress, fundamentals)
    top = screen.select_top(summary["passed"]) if summary["ranked"] else []
    counts = counts_dict(
        summary["breakouts"],
        summary["skipped_missing"],
        summary["failed_gate"],
        summary["gate_pass"],
        len(top),
        summary["scan_errors"],
    )
    counts["unscanned"] = summary["unscanned"]
    counts["universe"] = summary["universe"]
    counts["ranked"] = summary["ranked"]
    counts["batches"] = [
        {key: batch[key] for key in ("at", "hour", "minute", "requests", "status", "pending_after", "note")}
        for batch in summary["batches"]
    ]
    if not summary["ranked"]:
        if partial_ok and summary["universe"] > 0 and has_scored_batch(progress):
            top = screen.select_top(summary["passed"])
            counts["shown"] = len(top)
            counts["partial"] = True
            reason = "partial" if top else "partial_no_pass"
            messages = build_messages(signal, counts, top)
            payload = build_payload(
                signal, counts, top, dry_run=dry_run, official=False, reason=reason
            )
            payload["partial_pass_count"] = summary["gate_pass"]
            payload["unscanned_ids"] = summary["unscanned_ids"]
            payload.update(
                coverage_fields(
                    summary,
                    status="partial",
                    gap_reason=partial_gap_reason(signal, summary, now),
                )
            )
            publish(signal, payload, messages, official=not dry_run and official, top=top)
            if not dry_run:
                progress["partial_published_at"] = taipei_now().isoformat()
                scan_state.save_state(root, progress, fundamentals)
            print("\n掃描未完成，輸出 partial 名單，不發送 LINE", flush=True)
            return
        messages = build_incomplete_message(signal, counts)
        payload = build_payload(
            signal, counts, [], dry_run=True, official=False, reason="incomplete"
        )
        payload["partial_pass_count"] = summary["gate_pass"]
        payload["unscanned_ids"] = summary["unscanned_ids"]
        payload.update(
            coverage_fields(
                summary,
                status="partial",
                gap_reason=partial_gap_reason(signal, summary, now),
            )
        )
        publish(signal, payload, messages, official=False, top=[])
        print("\n掃描未完成，不發送 LINE，也不記成已送出", flush=True)
        return
    reason = "ok" if top else "no_pass"
    messages = build_messages(signal, counts, top)
    payload = build_payload(
        signal, counts, top, dry_run=dry_run, official=official, reason=reason
    )
    payload["unscanned_ids"] = summary["unscanned_ids"]
    if summary["unscanned"] > 0:
        payload.update(
            coverage_fields(
                summary,
                status="partial",
                gap_reason=partial_gap_reason(signal, summary, now),
            )
        )
    else:
        payload.update(coverage_fields(summary, status="complete", gap_reason=None))
    publish(signal, payload, messages, official=official, top=top)
    already_sent = bool(progress.get("line_sent_at"))
    if not should_send_line(
        ranked=True,
        dry_run=dry_run,
        official=official,
        already_sent=already_sent,
    ):
        print("\n不發送 LINE（dry-run 或不是正式收尾）", flush=True)
        return
    send_line(messages)
    progress["line_sent_at"] = taipei_now().isoformat()
    scan_state.save_state(root, progress, fundamentals)


def recycle_client(client: FinMindClient, limit: int) -> None:
    """換一班新預算，並清掉日線快取，避免收盤前的探測被後面的班重複使用。"""
    client.cache.clear()
    client.budget = RequestBudget(limit)
    client.waited = 0


def run_session(event: str, dry_run: bool, requested: str, *, sleep=time.sleep, now_fn=taipei_now) -> None:
    started = as_taipei(now_fn())
    signal = resolve_session_date(started, requested)
    if signal is None:
        return
    print(
        f"晚間場次 {signal.isoformat()}：18:30 起每小時一班，掃完才送 LINE，最晚次日 06:00",
        flush=True,
    )
    on_github = event in {"schedule", "workflow_dispatch", "push"}
    client: FinMindClient | None = None

    def client_for(limit: int) -> FinMindClient:
        nonlocal client
        if client is None:
            client = open_client(
                official=on_github,
                budget=RequestBudget(limit),
                quota_wait_budget=cfg.BATCH_QUOTA_WAIT_BUDGET_SECONDS,
            )
        else:
            recycle_client(client, limit)
        return client

    while True:
        now = as_taipei(now_fn())
        progress = scan_state.load_progress(state_root(), signal)
        decision = plan_session(now, progress, signal, started_at=started)
        action = decision["action"]
        until = decision.get("until")
        until_text = until.isoformat() if isinstance(until, datetime) else ""
        print(
            f"{now.isoformat()} 決策 {action} {decision.get('reason', '')} {until_text}".rstrip(),
            flush=True,
        )
        if action == "stop":
            return
        if action == "handoff":
            set_github_output("hand_off", "true")
            set_github_output("hand_off_date", signal.isoformat())
            set_github_output("dry_run", "true" if dry_run else "false")
            print("這一班剩下的時間不夠走到下一班，交給下一班接續。這班不發送 LINE。", flush=True)
            return
        if action == "sleep":
            if not isinstance(until, datetime):
                raise RuntimeError("等待沒有目標時間")
            seconds = max(1, int((until - now).total_seconds()))
            print(f"等到 {until.isoformat()}（{seconds} 秒）。等待期間不發送 LINE。", flush=True)
            sleep(seconds)
            continue
        if action == "batch":
            print(f"分批掃描 {signal.isoformat()}，這一班不發送 LINE", flush=True)
            run_batch(client_for(cfg.BATCH_REQUEST_BUDGET), signal, now)
            continue
        if action != "finalize":
            raise RuntimeError(f"未知場次決策 {action}")
        if progress.get("line_sent_at"):
            print("LINE 已送過，不再發送", flush=True)
            return
        partial_ok = decision.get("reason") == "partial"
        if partial_ok and progress.get("partial_published_at"):
            print("partial 名單已輸出，不再重複", flush=True)
            return
        if not partial_ok and not has_scored_batch(progress):
            market_open = session_exists(
                client_for(cfg.FINALIZER_RETRY_BUDGET), signal
            )
            if unscanned_finalize_action(market_open) == "stop":
                print(
                    f"{signal.isoformat()} 沒有掃描進度。不編前 10，也不補送 LINE。",
                    flush=True,
                )
                return
        run_finalize(
            client_for(cfg.FINALIZER_RETRY_BUDGET),
            signal,
            now,
            dry_run=dry_run or event == "",
            official=not dry_run and event != "",
            partial_ok=partial_ok,
        )
        return


def trade_date_for_mode(now: datetime, mode: str, requested: str) -> date | None:
    if requested:
        return datetime.strptime(requested, "%Y-%m-%d").date()
    if mode == "batch":
        trade = now.date() - timedelta(days=1) if now.hour < 12 else now.date()
    else:
        trade = scheduled_trade_date(now)
        if trade is None:
            print(f"{now.isoformat()} 不是 23:00 收尾時段", flush=True)
            return None
    if trade.weekday() >= 5:
        print(f"{trade.isoformat()} 是週末，不掃描、不發送", flush=True)
        return None
    return trade


def resolve_signal(client, args, now: datetime, event: str, dry_run: bool) -> date | None:
    requested = (args.date or os.environ.get("SCAN_TRADE_DATE", "")).strip()
    if event == "schedule" and not requested:
        scheduled = scheduled_trade_date(now)
        if scheduled is None:
            print(f"{now.isoformat()} 不在台灣交易日 23:00 掃描窗口，不掃描、不發送", flush=True)
            return None
        requested_date = scheduled
    elif requested:
        requested_date = datetime.strptime(requested, "%Y-%m-%d").date()
    else:
        requested_date = find_latest_session(client, now.date())
    if not dry_run and event in {"schedule", "workflow_dispatch"}:
        age = (now.date() - requested_date).days
        limit = 4 if event == "workflow_dispatch" else 1
        if age < 0 or age > limit:
            raise RuntimeError(
                "交易日太舊或在未來，停止以免誤送舊訊號。重算請設 DRY_RUN=1"
            )
    return requested_date


def main() -> None:
    args = parse_cli()
    event = os.environ.get("GITHUB_EVENT_NAME", "")
    dry_run = bool(args.dry_run or env_flag("DRY_RUN") or args.spot_check)
    now = taipei_now()
    if args.spot_check:
        client = open_client(official=False)
        signal = resolve_signal(client, args, now, event, dry_run=True)
        if signal is None:
            return
        _, names = load_universe(client)
        run_spot_check(client, args.spot_check, signal, names)
        return
    mode = (args.mode or os.environ.get("SCAN_MODE", "")).strip().lower() or "finalize"
    # push 只能走進晚間場次。未掃完不會收尾，因此不會提早送 LINE。
    if event == "push":
        mode = "session"
    if mode not in {"batch", "finalize", "session"}:
        raise RuntimeError("SCAN_MODE 只能是 batch、finalize 或 session")
    requested = (args.date or os.environ.get("SCAN_TRADE_DATE", "")).strip()
    if mode == "session":
        if not requested and event == "push":
            request_file = os.environ.get("SCAN_REQUEST_FILE", "scan_request.json")
            requested = read_request_trade_date(request_file)
            if not requested:
                return
        run_session(event, dry_run, requested)
        return
    signal = trade_date_for_mode(now, mode, requested)
    if signal is None:
        return
    official = (
        mode == "finalize"
        and event in {"schedule", "workflow_dispatch"}
        and not dry_run
    )
    if official:
        age = (now.date() - signal).days
        if age < 0 or age > 1:
            raise RuntimeError("交易日太舊或在未來，停止以免誤送舊訊號。重算請設 DRY_RUN=1")
    on_github = event in {"schedule", "workflow_dispatch"}
    budget_limit = cfg.FINALIZER_RETRY_BUDGET if mode == "finalize" else cfg.BATCH_REQUEST_BUDGET
    client = open_client(
        official=on_github,
        budget=RequestBudget(budget_limit),
        quota_wait_budget=cfg.BATCH_QUOTA_WAIT_BUDGET_SECONDS,
    )
    if mode == "batch":
        print(f"分批掃描 {signal.isoformat()}，這一班不發送 LINE", flush=True)
        run_batch(client, signal, now)
        return
    run_finalize(
        client,
        signal,
        now,
        dry_run=dry_run or event == "",
        official=official,
    )


if __name__ == "__main__":
    try:
        main()
    except (QuotaExceeded, MarketDataError, RuntimeError) as error:
        print(f"❌ {error}", flush=True)
        sys.exit(1)
