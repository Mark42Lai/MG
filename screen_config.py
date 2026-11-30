"""每晚高控篩選的門檻、排名與基本面分數。

改數字後不用動其他程式。權重不必剛好等於 100，程式會按權重比例縮放到 0–100 分。
分數用固定刻度，不用「當天通過者的百分位」，這樣同一檔股票在不同日子的分數可以比較。
"""

# --- 高控（與原本掃描相同：12 日高低，含當日）---
WINDOW = 12
LOOKBACK_DAYS = 450

# --- 量化閘門（沒過就不進基本面排名）---
# 20 日均量用「有成交價的最近 20 根日 K，含今天」，單位是張（股數 / 1000）。
VOLUME_AVG_DAYS = 20
MIN_AVG_VOLUME_LOTS = 300          # 必須大於
MIN_VOLUME_RATIO = 1.0             # 今日張數 / 20 日均量，必須大於
MIN_CAPITAL_TWD = 1_000_000_000    # 股本（元）必須大於 10 億
MAX_TURNOVER_PCT = 10.0            # 週轉率（%）必須小於等於
# 台股普通股面額。流通股數近似 = 普通股股本 / 面額。
PAR_VALUE_TWD = 10

# 股本取 FinMind 資產負債表 OrdinaryShare（普通股股本，新台幣元）。
# 沒有普通股股本時才退回 CapitalStock（股本合計）。
CAPITAL_TYPE = "OrdinaryShare"
CAPITAL_FALLBACK_TYPE = "CapitalStock"

# --- 排名 ---
# fundamentals_score：基本面分數（預設）。volume_ratio：改回量比，僅供對照。
RANK_BY = "fundamentals_score"
TOP_N = 10

# --- 基本面權重（5 年持有的篩選分數，不是買賣建議）---
WEIGHTS = {
    "revenue_yoy_12m": 16,       # 近 12 個月營收年增率
    "revenue_yoy_3m": 8,         # 近 3 個月營收年增率
    "eps_ttm": 14,               # 近四季 EPS 合計；<=0 這項是 0 分，但不因此淘汰
    "roe": 14,                   # 近四季歸屬母公司淨利 / 最新母公司權益
    "gross_margin": 8,           # 最新一期毛利率
    "gross_margin_trend": 6,     # 毛利率相對約一年前的變化（百分點）
    "debt_ratio": 10,            # 負債總額 / 資產總額，越低越好
    "operating_cashflow": 8,     # 近四季營業現金流 > 0 才得分
    "dividend_streak": 10,       # 最近 5 個完整年度的連續現金股利
    "per": 2,                    # 本益比，越低越好；<=0 這項是 0 分
    "pbr": 2,                    # 股價淨值比，越低越好；<=0 這項是 0 分
    "dividend_yield": 2,         # 殖利率
}

# 線性刻度：raw <= low 得 0，raw >= high 得滿分，中間直線，超出兩端會夾住。
# invert=True 代表數字越高分越低。單位見 LABELS / UNITS。
SCALES = {
    "revenue_yoy_12m": {"low": -10.0, "high": 20.0},
    "revenue_yoy_3m": {"low": -10.0, "high": 30.0},
    "eps_ttm": {"low": 0.0, "high": 5.0},
    "roe": {"low": 0.0, "high": 15.0},
    "gross_margin": {"low": 0.0, "high": 30.0},
    "gross_margin_trend": {"low": -5.0, "high": 8.0},
    "debt_ratio": {"low": 30.0, "high": 70.0, "invert": True},
    "dividend_streak": {"low": 0.0, "high": 5.0},
    "per": {"low": 8.0, "high": 25.0, "invert": True},
    "pbr": {"low": 1.0, "high": 4.0, "invert": True},
    "dividend_yield": {"low": 0.0, "high": 5.0},
}

# 這些項目不用線性刻度：正數得滿分，否則 0 分。
BINARY_POSITIVE_KEYS = ("operating_cashflow",)
# 本益比、股淨比 <= 0 時不當成「很便宜」。
NONPOSITIVE_ZERO_KEYS = ("per", "pbr")

# 7 月以前，上一年度的現金股利常常還沒公告，連續配息改看再前一個年度。
DIVIDEND_ANNOUNCEMENT_MONTH = 7
DIVIDEND_STREAK_YEARS = 5

# 月營收若比訊號日舊超過這個天數，營收分數當缺資料。
REVENUE_MAX_STALE_DAYS = 75
# 本益比 / 股淨比 / 殖利率允許的最大資料年齡。
VALUATION_MAX_AGE_DAYS = 14
# 最新全年營業現金流若比訊號日舊超過這個天數，且無法拼出近四季，就當缺資料。
CASHFLOW_MAX_STALE_DAYS = 550

# 財報往回抓的日曆天數（要涵蓋近四季與去年同季）。
FUNDAMENTAL_LOOKBACK_DAYS = 1200
DIVIDEND_LOOKBACK_DAYS = 365 * 8

LABELS = {
    "revenue_yoy_12m": "營收YoY",
    "revenue_yoy_3m": "近3月營收",
    "eps_ttm": "EPS",
    "roe": "ROE",
    "gross_margin": "毛利率",
    "gross_margin_trend": "毛利率趨勢",
    "debt_ratio": "負債比",
    "operating_cashflow": "營運現金流",
    "dividend_streak": "連續配息",
    "per": "本益比",
    "pbr": "股淨比",
    "dividend_yield": "殖利率",
}

# JSON raw 與 LINE 使用的單位。FinMind 殖利率是百分比數值（1.33 表示 1.33%）。
UNITS = {
    "revenue_yoy_12m": "percent",
    "revenue_yoy_3m": "percent",
    "eps_ttm": "TWD_per_share",
    "roe": "percent",
    "gross_margin": "percent",
    "gross_margin_trend": "percentage_points",
    "debt_ratio": "percent",
    "operating_cashflow": "TWD",
    "dividend_streak": "years",
    "per": "times",
    "pbr": "times",
    "dividend_yield": "percent",
}

# FinMind 免費會員（有 token）每小時 600 次。沒有 token 約 300 次。
# 文件：https://finmind.github.io/  （600/hour free registered token）
FREE_TIER_HOURLY_LIMIT = 600
# 每班整點半只用這麼多，把餘額留給 30 分鐘後的 23:00 收尾，也留給清單與重試。
# 22:30 用完 450 次時，23:00 若仍落在同一個 60 分鐘視窗，最多再花 FINALIZER_RETRY_BUDGET。
# 450 + 100 = 550，低於 600。想加大單班，先確認不會和下一班重疊。
BATCH_REQUEST_BUDGET = 450
FINALIZER_RETRY_BUDGET = 100
# 未掃描超過全體的這個比例，23:00 只報告缺了多少，不把不完整名單當成前 10。
UNSCANNED_RANK_FRACTION = 0.10
# 同一筆資料隔夜可沿用，不必每晚重抓。本益比每天變，不進這個快取。
STATEMENT_CACHE_DAYS = 75          # 資產負債表、損益、現金流量
STATEMENT_MAX_PERIOD_LAG_DAYS = 140  # 最新一季比訊號日舊超過這個天數就重抓
REVENUE_CACHE_DAYS = 28            # 月營收大約一個月抓一次
DIVIDEND_CACHE_DAYS = 300          # 股利政策大約一年抓一次
REQUEST_PAUSE_SECONDS = 0.15
QUOTA_WAIT_SECONDS = 60
# 分批時不要在同一班裡空等額度恢復，否則會擋住下一班和 23:00 收尾。
BATCH_QUOTA_WAIT_BUDGET_SECONDS = 0
QUOTA_WAIT_BUDGET_SECONDS = 60

# LINE 單則文字上限 5000，留一點餘裕。超過就拆成兩則，不再拆第三則。
LINE_TEXT_LIMIT = 4800

JSON_BEGIN = "=== TOP10_JSON_BEGIN ==="
JSON_END = "=== TOP10_JSON_END ==="
