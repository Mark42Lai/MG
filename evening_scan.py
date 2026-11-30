"""已停用。

舊版會在 17:15 起分批掃描，而且每一批直接推 LINE。
現在每晚只由 gsr_scanner.py 送出一則前 10 名訊息。
留下這個檔案是為了讓舊的呼叫不會再推第二份清單。
"""

from __future__ import annotations


def main() -> int:
    print(
        "evening_scan.py 已停用，不再分批發送 LINE。"
        "請執行 gsr_scanner.py；正式排程是每週一至週五 15:00 UTC。",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
