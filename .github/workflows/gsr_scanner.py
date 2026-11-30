"""此檔不是 GitHub Actions workflow，也不會被排程執行。

正式掃描程式是倉庫根目錄的 gsr_scanner.py。
這裡以前有一份舊掃描器，已停用，避免和每晚一則 LINE 重複發送。
"""


def main() -> None:
    raise SystemExit("這個舊掃描器已停用。請執行倉庫根目錄的 gsr_scanner.py。")


if __name__ == "__main__":
    main()
