"""GitHub Actions 全量版：自动采集 A 股停更指标自建/代理数据并生成静态看板 (dist/index.html + dist/data.json).

覆盖模块:
1. ETF 盘中真实 IOPV 折溢价（指数差兜底）+ 盘后精确份额变动与机构脉冲 (AKShare fund_etf_scale_sse/szse)
2. 中国版 VIX (上交所 50ETF 期权平值隐含波动率 ATM IV) + 6只宽基ETF日内Parkinson年化波动率
3. 增量资金情绪合成（折溢价 + 港股实时中国ETF + 两市成交活跃度）+ 沪深两融 + 央行M1/M2月度数据 + 央行非银存款基线
4. 北向资金代理（海外中国ETF港股实时/美股隔夜分列 + 港交所盘后沪深股通成交总额）
5. 公募基金盘中实时估值引擎（AKShare fund_portfolio_hold_em 自动同步最新季报前十大重仓 + 腾讯实时行情）
6. 上市券商景气度代理（沪深两市实时总成交额 + 券商ETF/龙头实时景气度）
7. 上交所月度新增开户数 & 中基协私募证券行业月度存续规模（月度基准数据兜底展示）
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
import math
import re
import subprocess
import tempfile
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; Google-Agent; "
        "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
    )
}

CORE_ETFS = [
    {"code": "sh510300", "short": "510300", "name": "沪深300ETF", "index_code": "sh000300", "category": "宽基", "url": "https://data.eastmoney.com/zjlx/510300.html"},
    {"code": "sh510050", "short": "510050", "name": "上证50ETF", "index_code": "sh000016", "category": "宽基", "url": "https://data.eastmoney.com/zjlx/510050.html"},
    {"code": "sh510500", "short": "510500", "name": "中证500ETF", "index_code": "sh000905", "category": "宽基", "url": "https://data.eastmoney.com/zjlx/510500.html"},
    {"code": "sh512100", "short": "512100", "name": "中证1000ETF", "index_code": "sh000852", "category": "宽基", "url": "https://quote.eastmoney.com/sh512100.html?jump_to_web=true"},
    {"code": "sz159915", "short": "159915", "name": "创业板ETF", "index_code": "sz399006", "category": "宽基", "url": "https://data.eastmoney.com/zjlx/159915.html"},
    {"code": "sh588000", "short": "588000", "name": "科创50ETF", "index_code": "sh000688", "category": "宽基", "url": "https://data.eastmoney.com/zjlx/588000.html"},
    {"code": "sh511990", "short": "511990", "name": "华宝添益(货基)", "index_code": "", "category": "场内货基", "url": "https://fundf10.eastmoney.com/jbgk_511990.html"},
    {"code": "sh511880", "short": "511880", "name": "银华日利(货基)", "index_code": "", "category": "场内货基", "url": "https://fundf10.eastmoney.com/511880.html"},
]

OVERSEAS_ETFS = [
    {"code": "hk02823", "name": "安硕A50(2823.HK)", "market": "HK"},
    {"code": "hk03188", "name": "华夏沪深300(3188.HK)", "market": "HK"},
    {"code": "hk02800", "name": "盈富基金(2800.HK)", "market": "HK"},
    {"code": "hk03033", "name": "恒生科技ETF(3033.HK)", "market": "HK"},
    {"code": "usASHR", "name": "嘉实沪深300(ASHR)", "market": "US"},
    {"code": "usFXI", "name": "中国大盘股(FXI)", "market": "US"},
    {"code": "usKWEB", "name": "中概互联(KWEB)", "market": "US"},
    {"code": "usMCHI", "name": "MSCI中国(MCHI)", "market": "US"},
    {"code": "usYINN", "name": "3倍做多中国(YINN)", "market": "US"},
]

BROKER_PROXIES = [
    {"code": "sh000001", "name": "上证指数(沪市总成交)"},
    {"code": "sz399001", "name": "深证成指(深市总成交)"},
    {"code": "sh512880", "name": "证券ETF(512880)"},
    {"code": "sh512000", "name": "券商ETF(512000)"},
    {"code": "sh600030", "name": "中信证券(600030)"},
    {"code": "sz300059", "name": "东方财富(300059)"},
    {"code": "sh601211", "name": "国泰海通(601211)"},
    {"code": "sh601688", "name": "华泰证券(601688)"},
    {"code": "sh601995", "name": "中金公司(601995)"},
    {"code": "sh601066", "name": "中信建投(601066)"},
]

# 月度低频基线数据（上交所2026年1-10月A股新开户 & 中基协2026年10月私募证券规模，云端无新月报时兜底展示）
MONTHLY_BASELINES = {
    "sse_new_accounts": {
        "latest_month": "2026.10",
        "a_share_wan": 150.06,
        "ytd_a_share_wan": 2862.66,
        "source_url": "https://www.sse.com.cn/aboutus/publication/monthly/investor/",
    },
    "amac_private_securities": {
        "latest_month": "2026.10",
        "total_trillion": 25.22,
        "securities_trillion": 8.26,
        "mom_securities_trillion": -0.87,
        "new_filed_count": 651,
        "new_filed_yi": 152.21,
        "source_url": "https://wap.eastmoney.com/a/202611253939516385.html",
        "history": [
            ["2024-11", 5.23, 19.9, None, 492, 111.55],
            ["2024-12", 5.21, 19.91, -0.02, 763, 211.14],
            ["2025-02", 5.24, 19.93, 0.03, 561, 152.11],
            ["2025-03", 5.25, 19.97, 0.01, 1072, 329.78],
            ["2025-04", 5.51, 20.22, 0.26, 1189, 366.95],
            ["2025-05", 5.54, 20.27, 0.03, 880, 438.91],
            ["2025-06", 5.56, 20.26, 0.02, 1131, 299.83],
            ["2025-07", 5.88, 20.68, 0.32, 1313, 792.81],
            ["2025-08", 5.93, 20.73, 0.05, 1171, 428.54],
            ["2025-09", 5.97, 20.74, 0.04, 1048, 368.21],
            ["2025-10", 7.01, 22.05, 1.04, 995, 429.2],
            ["2025-11", 7.04, 22.09, 0.03, 1285, 477.26],
            ["2025-12", 7.08, 22.15, 0.04, 1397, 541.74],
            ["2026-01", 7.26, 22.44, 0.18, 687, 276.86],
            ["2026-02", 7.35, 22.6, 0.09, 1371, 618.97],
            ["2026-03", 7.46, 22.72, 0.11, 1686, 822.51],
            ["2026-04", 7.85, 23.46, 0.39, 1683, 644.51],
            ["2026-05", 7.92, 23.53, 0.07, 1101, 377.89],
            ["2026-06", 8.03, 23.66, 0.11, 1466, 719.35],
            ["2026-07", 9.1, 25.73, 1.07, 1763, 728.09],
            ["2026-08", 9.08, 25.75, -0.02, 1205, 350.61],
            ["2026-09", 9.13, 25.83, 0.05, 1058, 245.97],
            ["2026-10", 8.26, 25.22, -0.87, 651, 152.21],
        ],
    },
    "pboc_nonbank_deposit": {
        "period": "2026年1-10月累计",
        "nonbank_deposit_trillion": 5.99,
        "household_deposit_trillion": 8.47,
        "source_url": "https://wap.eastmoney.com/a/202611133930962366.html",
        "history": [
            ["2024-05", 144.12, 6.37, 293.26, 13.62],
            ["2024-06", 146.26, 5.55, 295.72, -12.86],
            ["2024-07", 145.93, 6.2, 294.92, 11.63],
            ["2024-08", 146.64, 6.75, 297.14, 9.02],
            ["2024-09", 148.84, 6.52, 300.88, -3.49],
            ["2024-10", 148.27, 7.11, 301.48, 9.15],
            ["2024-11", 149.06, 7.26, 303.65, 1.98],
            ["2024-12", 151.25, 5.58, 302.25, -23.08],
            ["2025-01", 156.77, 5.96, 306.55, 6.72],
            ["2025-02", 157.38, 7.21, 310.97, 21.08],
            ["2025-03", 160.47, 6.44, 315.22, -10.66],
            ["2025-04", 159.08, 6.81, 314.78, 5.7],
            ["2025-05", 159.55, 7.69, 316.96, 12.98],
            ["2025-06", 162.03, 6.88, 320.17, -10.61],
            ["2025-07", 160.91, 7.65, 320.67, 11.16],
            ["2025-08", 161.02, 7.83, 322.73, 2.48],
            ["2025-09", 163.98, 6.99, 324.94, -10.77],
            ["2025-10", 162.64, 7.71, 325.55, 10.33],
            ["2025-11", 163.31, 7.67, 326.96, -0.6],
            ["2025-12", 165.89, 6.28, 328.64, -18.06],
            ["2026-01", 168.04, 7.87, 336.77, 25.31],
            ["2026-02", 171.15, 7.52, 337.94, -4.46],
            ["2026-03", 173.59, 6.78, 342.41, -9.82],
            ["2026-04", 171.65, 7.52, 342.68, 10.86],
            ["2026-05", 171.54, 8.23, 344.45, 9.46],
            ["2026-06", 173.48, 7.29, 346.44, -11.38],
            ["2026-07", 172.86, 8.28, 346.47, 13.47],
            ["2026-08", 172.89, 8.38, 347.67, 1.32],
            ["2026-09", 175.3, 7.95, 349.45, -5.2],
            ["2026-10", 174.38, 9.35, 350.65, 17.68],
        ],
    },
}


def _safe_float(val: Any, default: float | None = None) -> float | None:
    try:
        num = float(val)
        return num if math.isfinite(num) else default
    except (ValueError, TypeError):
        return default


def _quarter_sort_key(label: str) -> tuple[int, int]:
    m = re.search(r"(\d{4})年(\d)季度", str(label))
    if m:
        return (int(m.group(1)), int(m.group(2)))
    return (0, 0)


def _format_stock_code(raw_code: str) -> str:
    code = str(raw_code).strip().split(".")[0]
    if len(code) == 5 and code.isdigit():
        return f"hk{code}"
    padded = code.zfill(6)
    if padded.startswith(("6", "900")):
        return f"sh{padded}"
    if padded.startswith(("8", "4", "92")):
        return f"bj{padded}"
    return f"sz{padded}"


def fetch_tencent_quotes(codes: list[str], timeout: int = 10) -> dict[str, dict[str, Any]]:
    clean = sorted({c for c in codes if c})
    if not clean:
        return {}
    url = f"https://qt.gtimg.cn/q={','.join(clean)}"
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        text = resp.read().decode("gbk", errors="ignore")

    out: dict[str, dict[str, Any]] = {}
    for line in text.strip().splitlines():
        if "=" not in line or "~" not in line:
            continue
        left, right = line.split("=", 1)
        code = left.replace("v_", "").strip()
        f = right.strip().strip('";').split("~")
        if len(f) < 38:
            continue
        price = _safe_float(f[3], 0.0) or 0.0
        prev_close = _safe_float(f[4], 0.0) or 0.0
        pct = _safe_float(f[32])
        if pct is None:
            pct = ((price - prev_close) / prev_close * 100.0) if (price > 0 and prev_close > 0) else 0.0
        high = _safe_float(f[33], price) or price
        low = _safe_float(f[34], price) or price
        turnover_raw = _safe_float(f[37], 0.0) or 0.0
        # A 股/ETF 腾讯 f[37] 单位为万元；港股/美股为元(港元/美元)
        if code.startswith(("hk", "us")):
            turnover_yi = round(turnover_raw / 1e8, 2)
        else:
            turnover_yi = round(turnover_raw / 10000.0, 2)

        iopv = _safe_float(f[78]) if len(f) > 78 and f[78] else None
        iopv_premium_pct = _safe_float(f[77]) if len(f) > 77 and f[77] else None
        prev_nav = _safe_float(f[81]) if len(f) > 81 and f[81] else None
        outer_vol = _safe_float(f[7], 0.0) or 0.0
        inner_vol = _safe_float(f[8], 0.0) or 0.0
        tot_io = outer_vol + inner_vol
        active_buy_ratio_pct = round((outer_vol - inner_vol) / tot_io * 100.0, 1) if tot_io > 0 else None
        out[code] = {
            "price": round(price, 4),
            "prev_close": round(prev_close, 4),
            "prev_nav": round(prev_nav, 4) if (prev_nav is not None and prev_nav > 0) else None,
            "pct_chg": round(pct, 2),
            "high": round(high, 4),
            "low": round(low, 4),
            "turnover_yi": turnover_yi,
            "active_buy_ratio_pct": active_buy_ratio_pct,
            "iopv": round(iopv, 4) if (iopv is not None and iopv > 0) else None,
            "iopv_premium_pct": round(iopv_premium_pct, 2) if iopv_premium_pct is not None else None,
            "quote_time": f[30] if len(f) > 30 else "",
        }
    return out


def _fetch_sse_50etf_atm_iv(date_str_yyyymmdd: str, timeout: int = 8) -> tuple[str, float] | None:
    """直连上交所 HTTPS 期权风险指标接口，计算当日50ETF近次月平值认购/认沽平均IV."""
    try:
        url = (
            "https://query.sse.com.cn/commonQuery.do"
            f"?isPagination=false&trade_date={date_str_yyyymmdd}"
            "&sqlId=SSE_ZQPZ_YSP_GGQQZSXT_YSHQ_QQFXZB_DATE_L&contractSymbol="
        )
        hdrs = {**HEADERS, "Referer": "https://www.sse.com.cn/"}
        with urllib.request.urlopen(urllib.request.Request(url, headers=hdrs), timeout=timeout) as resp:
            rows = json.loads(resp.read().decode("utf-8")).get("result") or []
        if not rows:
            return None

        by_ym: dict[str, tuple[list[tuple[float, float]], list[tuple[float, float]]]] = {}
        for r in rows:
            cid = str(r.get("CONTRACT_ID", ""))
            if not cid.startswith("510050") or len(cid) < 11:
                continue
            iv = _safe_float(r.get("IMPLC_VOLATLTY"))
            delta = _safe_float(r.get("DELTA_VALUE"))
            if iv is None or iv <= 0 or delta is None:
                continue
            ym = cid[7:11]
            calls, puts = by_ym.setdefault(ym, ([], []))
            if delta > 0:
                calls.append((abs(delta - 0.5), iv))
            elif delta < 0:
                puts.append((abs(abs(delta) - 0.5), iv))

        month_ivs: list[float] = []
        for ym in sorted(by_ym)[:2]:
            calls, puts = by_ym[ym]
            if not calls or not puts:
                continue
            c_iv = min(calls, key=lambda x: x[0])[1]
            p_iv = min(puts, key=lambda x: x[0])[1]
            month_ivs.append((c_iv + p_iv) / 2.0 * 100.0)
        if not month_ivs:
            return None
        fmt_d = f"{date_str_yyyymmdd[:4]}-{date_str_yyyymmdd[4:6]}-{date_str_yyyymmdd[6:8]}"
        return (fmt_d, round(sum(month_ivs) / len(month_ivs), 2))
    except Exception:
        return None


QVIX_CACHE_PATH = Path(__file__).resolve().parent / "qvix_sse_history.json"


def fetch_qvix_akshare(years: int = 10) -> dict[str, Any]:
    """固定单一数据源拉取 50ETF 期权波动率(上交所官方 50ETF 平值期权隐含波动率 ATM IV)."""
    now_cst = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    cutoff = (now_cst - dt.timedelta(days=365 * years)).strftime("%Y-%m-%d")
    hist_map: dict[str, float] = {}

    if QVIX_CACHE_PATH.exists():
        try:
            cached = json.loads(QVIX_CACHE_PATH.read_text(encoding="utf-8"))
            for item in (cached.get("history") or []):
                if isinstance(item, list) and len(item) >= 2:
                    d_str = str(item[0])
                    val = _safe_float(item[1])
                    if val is not None and val > 0 and d_str >= cutoff:
                        hist_map[d_str] = round(val, 2)
        except Exception:
            pass

    last_cached_date = max(hist_map) if hist_map else ""
    try:
        today_d = now_cst.date()
        if last_cached_date:
            start_d = dt.date.fromisoformat(last_cached_date) + dt.timedelta(days=1)
        else:
            start_d = today_d - dt.timedelta(days=60)
        cand_dates: list[str] = []
        cur_d = start_d
        while cur_d <= today_d:
            if cur_d.weekday() < 5:
                cand_dates.append(cur_d.strftime("%Y%m%d"))
            cur_d += dt.timedelta(days=1)
        if cand_dates:
            with ThreadPoolExecutor(max_workers=8) as pool:
                for res in pool.map(_fetch_sse_50etf_atm_iv, cand_dates):
                    if res:
                        d_iso, iv_val = res
                        if d_iso >= cutoff:
                            hist_map[d_iso] = iv_val
    except Exception:
        pass

    if not hist_map:
        return {"status": "degraded", "message": "上交所50ETF期权ATM IV未同步到数据", "latest": None, "history": []}

    history = [[d, hist_map[d]] for d in sorted(hist_map)]
    latest_d, latest_v = history[-1]
    return {
        "status": "ok",
        "source": "上交所50ETF期权平值隐含波动率(ATM IV)",
        "latest": {"date": latest_d, "close": latest_v},
        "history": history,
    }


def _fetch_margin_history_em(pages: int = 6, timeout: int = 10) -> list[list[Any]]:
    """从东财两融账户统计接口并行拉取近10年两融余额与融资买入额历史 [[date, total_yi, rz_buy_yi], ...]."""
    def _one_page(page: int) -> list[dict[str, Any]]:
        qs = urllib.parse.urlencode({
            "reportName": "RPTA_WEB_MARGIN_DAILYTRADE",
            "columns": "STATISTICS_DATE,FIN_BALANCE,LOAN_BALANCE,FIN_BUY_AMT",
            "pageNumber": str(page),
            "pageSize": "500",
            "sortColumns": "STATISTICS_DATE",
            "sortTypes": "-1",
        })
        url = f"https://datacenter-web.eastmoney.com/api/data/v1/get?{qs}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        return ((payload.get("result") or {}).get("data")) or []

    rows_by_date: dict[str, list[Any]] = {}
    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            for page_rows in pool.map(_one_page, range(1, pages + 1)):
                for r in page_rows:
                    raw_d = str(r.get("STATISTICS_DATE") or "")[:10]
                    fin_bal = _safe_float(r.get("FIN_BALANCE"))
                    loan_bal = _safe_float(r.get("LOAN_BALANCE"), 0.0) or 0.0
                    fin_buy = _safe_float(r.get("FIN_BUY_AMT"))
                    if not raw_d or fin_bal is None:
                        continue
                    tot_yi = round(fin_bal + loan_bal, 2)
                    buy_yi = round(fin_buy, 2) if fin_buy is not None else None
                    rows_by_date[raw_d] = [raw_d, tot_yi, buy_yi]
    except Exception:
        pass
    return [rows_by_date[d] for d in sorted(rows_by_date)]


def fetch_margin_akshare() -> dict[str, Any]:
    try:
        import akshare as ak  # type: ignore

        now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
        end_d = now.strftime("%Y%m%d")
        start_d = (now - dt.timedelta(days=20)).strftime("%Y%m%d")

        sse_latest: dict[str, Any] = {}
        try:
            sse = ak.stock_margin_sse(start_date=start_d, end_date=end_d)
            if sse is not None and not sse.empty:
                sse = sse.sort_values("信用交易日期").reset_index(drop=True)
                cur = sse.iloc[-1]
                prev = sse.iloc[-2] if len(sse) >= 2 else None
                cur_total = round((_safe_float(cur.get("融资融券余额"), 0.0) or 0.0) / 1e8, 2)
                cur_rz = round((_safe_float(cur.get("融资余额"), 0.0) or 0.0) / 1e8, 2)
                cur_rq = round(max(0.0, cur_total - cur_rz), 2)
                cur_buy = round((_safe_float(cur.get("融资买入额"), 0.0) or 0.0) / 1e8, 2)
                prev_total = round((_safe_float(prev.get("融资融券余额"), 0.0) or 0.0) / 1e8, 2) if prev is not None else None
                sse_latest = {
                    "date": str(cur.get("信用交易日期", "")),
                    "rz_balance_yi": cur_rz,
                    "rq_balance_yi": cur_rq,
                    "total_balance_yi": cur_total,
                    "rz_buy_yi": cur_buy,
                    "delta_total_yi": round(cur_total - prev_total, 2) if prev_total is not None else None,
                }
        except Exception:
            sse_latest = {}

        szse_latest: dict[str, Any] = {}
        szse_rows: list[tuple[str, Any]] = []
        for off in range(14):
            d = (now - dt.timedelta(days=off)).strftime("%Y%m%d")
            try:
                szse = ak.stock_margin_szse(date=d)
                if szse is not None and not szse.empty:
                    szse_rows.append((d, szse.iloc[-1]))
                    if len(szse_rows) >= 2:
                        break
            except Exception:
                continue
        if szse_rows:
            cur_d, cur = szse_rows[0]
            cur_total = round(_safe_float(cur.get("融资融券余额"), 0.0) or 0.0, 2)
            cur_rz = round(_safe_float(cur.get("融资余额"), 0.0) or 0.0, 2)
            cur_rq = round(_safe_float(cur.get("融券余额"), 0.0) or 0.0, 2)
            cur_buy = round(_safe_float(cur.get("融资买入额"), 0.0) or 0.0, 2)
            prev_total = round(_safe_float(szse_rows[1][1].get("融资融券余额"), 0.0) or 0.0, 2) if len(szse_rows) >= 2 else None
            szse_latest = {
                "date": cur_d,
                "rz_balance_yi": cur_rz,
                "rq_balance_yi": cur_rq,
                "total_balance_yi": cur_total,
                "rz_buy_yi": cur_buy,
                "delta_total_yi": round(cur_total - prev_total, 2) if prev_total is not None else None,
            }

        history_raw = _fetch_margin_history_em(pages=6)
        ok = bool(sse_latest or szse_latest or history_raw)
        combined_total_yi = round(
            (sse_latest.get("total_balance_yi") or 0.0) + (szse_latest.get("total_balance_yi") or 0.0), 2
        ) if (sse_latest or szse_latest) else (history_raw[-1][1] if history_raw else None)
        combined_delta_yi = (
            round((sse_latest.get("delta_total_yi") or 0.0) + (szse_latest.get("delta_total_yi") or 0.0), 2)
            if (sse_latest.get("delta_total_yi") is not None and szse_latest.get("delta_total_yi") is not None)
            else (round(history_raw[-1][1] - history_raw[-2][1], 2) if len(history_raw) >= 2 else None)
        )
        return {
            "status": "ok" if ok else "degraded",
            "combined_total_yi": combined_total_yi,
            "combined_delta_yi": combined_delta_yi,
            "sse_latest": sse_latest,
            "szse_latest": szse_latest,
            "history_raw": history_raw,
            "history": [],
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "combined_total_yi": None, "combined_delta_yi": None, "sse_latest": {}, "szse_latest": {}, "history": []}


def _fetch_etf_holder_structure(short_code: str, timeout: int = 8) -> dict[str, Any] | None:
    """拉取天天基金 ETF 定期报告持有人结构（机构/个人/内部持有比例及较上期变化）."""
    try:
        url = f"https://fundf10.eastmoney.com/FundArchivesDatas.aspx?type=cyrjg&code={short_code}&rt=0.123"
        req = urllib.request.Request(
            url, headers={**HEADERS, "Referer": f"https://fundf10.eastmoney.com/cyrjg_{short_code}.html"}
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            txt = resp.read().decode("utf-8", errors="ignore")
        rows = re.findall(
            r"<tr><td>([^<]+)</td><td[^>]*>([^<]+)</td><td[^>]*>([^<]+)</td><td[^>]*>([^<]+)</td><td[^>]*>([^<]+)</td></tr>",
            txt,
        )
        if not rows:
            return None

        def _pct(s: str) -> float | None:
            return _safe_float(s.replace("%", "").replace("---", "").strip())

        cur = rows[0]
        prev = rows[1] if len(rows) >= 2 else None
        inst = _pct(cur[1])
        prev_inst = _pct(prev[1]) if prev else None
        return {
            "report_date": cur[0].strip(),
            "inst_pct": inst,
            "retail_pct": _pct(cur[2]),
            "internal_pct": _pct(cur[3]),
            "delta_inst_pct": round(inst - prev_inst, 2) if (inst is not None and prev_inst is not None) else None,
        }
    except Exception:
        return None


def fetch_etf_scale_and_pulse() -> dict[str, Any]:
    """模块补齐：AKShare 拉取沪深交易所最新 ETF 份额与日增减(含深交所日频)，并同步 ETF 持有人结构."""
    broad_etfs = [e for e in CORE_ETFS if e["category"] == "宽基"]
    target_shorts = {e["short"]: e["name"] for e in broad_etfs}
    rows: list[dict[str, Any]] = []
    sse_stat_date = ""
    szse_stat_date = ""
    try:
        import akshare as ak  # type: ignore

        now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
        sse_snapshots: list[tuple[str, dict[str, float]]] = []
        for off in range(15):
            d = (now - dt.timedelta(days=off)).strftime("%Y%m%d")
            try:
                df = ak.fund_etf_scale_sse(date=d)
                if df is not None and not df.empty:
                    code_col = next((c for c in df.columns if "代码" in str(c)), df.columns[0])
                    scale_col = next((c for c in df.columns if "份额" in str(c)), df.columns[-1])
                    snap: dict[str, float] = {}
                    for _, r in df.iterrows():
                        code = str(r[code_col]).strip().zfill(6)
                        if code in target_shorts:
                            val = _safe_float(r[scale_col])
                            if val is not None:
                                snap[code] = round(val / 1e8, 2)
                    if snap:
                        sse_snapshots.append((d, snap))
                        if len(sse_snapshots) >= 2:
                            break
            except Exception:
                continue

        if sse_snapshots:
            sse_stat_date, latest_sse = sse_snapshots[0]
            prev_sse = sse_snapshots[1][1] if len(sse_snapshots) >= 2 else {}
            for code, name in target_shorts.items():
                if code in latest_sse:
                    cur_val = latest_sse[code]
                    prev_val = prev_sse.get(code)
                    delta = round(cur_val - prev_val, 2) if prev_val is not None else None
                    rows.append({
                        "code": code,
                        "name": name,
                        "shares_yi": cur_val,
                        "delta_shares_yi": delta,
                        "stat_date": sse_stat_date,
                    })

        # 深交所日频份额数据（补齐创业板ETF 159915 日净申赎变化）
        sz_daily_map: dict[str, list[tuple[str, float]]] = {}
        try:
            start_sz = (now - dt.timedelta(days=14)).strftime("%Y%m%d")
            end_sz = now.strftime("%Y%m%d")
            sz_daily = ak.fund_scale_daily_szse(start_date=start_sz, end_date=end_sz, symbol="ETF")
            if sz_daily is not None and not sz_daily.empty:
                for _, r in sz_daily.iterrows():
                    code = str(r.get("基金代码", "")).strip().zfill(6)
                    if code in target_shorts:
                        val = _safe_float(r.get("基金份额"))
                        d_val = str(r.get("日期", ""))[:10]
                        if val is not None and d_val:
                            sz_daily_map.setdefault(code, []).append((d_val, round(val / 1e8, 2)))
                for code in sz_daily_map:
                    sz_daily_map[code].sort(key=lambda x: x[0])
        except Exception:
            sz_daily_map = {}

        for code, name in target_shorts.items():
            if any(x["code"] == code for x in rows):
                continue
            pts = sz_daily_map.get(code) or []
            if pts:
                szse_stat_date = pts[-1][0]
                cur_val = pts[-1][1]
                prev_val = pts[-2][1] if len(pts) >= 2 else None
                delta = round(cur_val - prev_val, 2) if prev_val is not None else None
                rows.append({
                    "code": code,
                    "name": name,
                    "shares_yi": cur_val,
                    "delta_shares_yi": delta,
                    "stat_date": szse_stat_date,
                })

        # 回退 snapshot 接口
        if any(e["code"].startswith("sz") and all(x["code"] != e["short"] for x in rows) for e in broad_etfs):
            try:
                sz_df = ak.fund_etf_scale_szse()
                if sz_df is not None and not sz_df.empty:
                    code_col = next((c for c in sz_df.columns if "代码" in str(c)), sz_df.columns[0])
                    scale_col = next((c for c in sz_df.columns if "份额" in str(c)), sz_df.columns[-1])
                    for _, r in sz_df.iterrows():
                        code = str(r[code_col]).strip().zfill(6)
                        if code in target_shorts and all(x["code"] != code for x in rows):
                            val = _safe_float(r[scale_col])
                            rows.append({
                                "code": code,
                                "name": target_shorts[code],
                                "shares_yi": round(val / 1e8, 2) if val is not None else None,
                                "delta_shares_yi": None,
                                "stat_date": "最新",
                            })
            except Exception:
                pass

        # 持有人结构（机构/个人/内部比例）
        holders: list[dict[str, Any]] = []
        for e in broad_etfs:
            h = _fetch_etf_holder_structure(e["short"])
            if h:
                holders.append({"code": e["short"], "name": e["name"], **h})

        return {
            "status": "ok" if rows else "degraded",
            "sse_stat_date": sse_stat_date,
            "szse_stat_date": szse_stat_date,
            "items": rows,
            "holders": holders,
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "sse_stat_date": "", "szse_stat_date": "", "items": [], "holders": []}


def fetch_hsgt_postmarket(years: int = 10, timeout: int = 12) -> dict[str, Any]:
    """模块补齐：直接查询东财沪深股通最新明细与近10年历史每日成交额/停更前净买额."""
    try:
        latest_url = (
            "https://datacenter-web.eastmoney.com/api/data/v1/get"
            "?reportName=RPT_MUTUAL_DEAL_HISTORY"
            "&columns=TRADE_DATE,MUTUAL_TYPE,DEAL_AMT,DEAL_NUM,LEAD_STOCKS_NAME"
            "&pageSize=12&pageNumber=1&sortColumns=TRADE_DATE&sortTypes=-1"
            "&filter=(MUTUAL_TYPE%20in%20(%22001%22,%22003%22,%22005%22))"
        )
        req = urllib.request.Request(latest_url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            latest_rows = (json.loads(resp.read().decode("utf-8")).get("result") or {}).get("data") or []

        def pick(mtype: str) -> dict[str, Any]:
            matched = [r for r in latest_rows if r.get("MUTUAL_TYPE") == mtype and _safe_float(r.get("DEAL_AMT")) is not None]
            if not matched:
                return {}
            cur = matched[0]
            prev = matched[1] if len(matched) >= 2 else None
            cur_amt = round((_safe_float(cur.get("DEAL_AMT"), 0.0) or 0.0) / 100.0, 2)
            prev_amt = round((_safe_float(prev.get("DEAL_AMT"), 0.0) or 0.0) / 100.0, 2) if prev else None
            return {
                "date": str(cur.get("TRADE_DATE", ""))[:10],
                "deal_amt_yi": cur_amt,
                "delta_amt_yi": round(cur_amt - prev_amt, 2) if prev_amt is not None else None,
                "deal_num": int(cur.get("DEAL_NUM") or 0),
                "lead_stock": str(cur.get("LEAD_STOCKS_NAME") or ""),
            }

        cutoff = (dt.datetime.now(dt.timezone(dt.timedelta(hours=8))) - dt.timedelta(days=365 * years)).strftime("%Y-%m-%d")
        hist_map: dict[str, list[Any]] = {}
        for page in (1, 2, 3):
            hist_url = (
                "https://datacenter-web.eastmoney.com/api/data/v1/get"
                "?reportName=RPT_MUTUAL_DEAL_HISTORY"
                "&columns=TRADE_DATE,DEAL_AMT,NET_DEAL_AMT"
                f"&pageSize=1000&pageNumber={page}&sortColumns=TRADE_DATE&sortTypes=-1"
                "&filter=(MUTUAL_TYPE=%22005%22)"
            )
            with urllib.request.urlopen(urllib.request.Request(hist_url, headers=HEADERS), timeout=timeout) as resp:
                rows = (json.loads(resp.read().decode("utf-8")).get("result") or {}).get("data") or []
            if not rows:
                break
            reached_cutoff = False
            for r in rows:
                d = str(r.get("TRADE_DATE", ""))[:10]
                if d < cutoff:
                    reached_cutoff = True
                    continue
                deal_amt = _safe_float(r.get("DEAL_AMT"))
                net_amt = _safe_float(r.get("NET_DEAL_AMT"))
                hist_map[d] = [
                    d,
                    round(deal_amt / 100.0, 2) if deal_amt is not None else None,
                    round(net_amt / 100.0, 2) if net_amt is not None else None,
                ]
            if reached_cutoff:
                break

        history = [hist_map[k] for k in sorted(hist_map)]
        hgt = pick("001")
        sgt = pick("003")
        north = pick("005")
        ok = bool(hgt or sgt or north or history)
        return {
            "status": "ok" if ok else "degraded",
            "hgt_latest": hgt,
            "sgt_latest": sgt,
            "north_latest": north,
            "history": history,
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "hgt_latest": {}, "sgt_latest": {}, "north_latest": {}, "history": []}


def fetch_macro_money_supply(timeout: int = 10) -> dict[str, Any]:
    """直连东方财富数据中心拉取央行 M1/M2 月度数据及近10年历史序列（规避 AKShare 版本更名）."""
    try:
        qs = urllib.parse.urlencode({
            "columns": "REPORT_DATE,TIME,BASIC_CURRENCY,BASIC_CURRENCY_SAME,CURRENCY,CURRENCY_SAME",
            "pageNumber": "1",
            "pageSize": "500",
            "sortColumns": "REPORT_DATE",
            "sortTypes": "-1",
            "source": "WEB",
            "client": "WEB",
            "reportName": "RPT_ECONOMY_CURRENCY_SUPPLY",
        })
        url = f"https://datacenter-web.eastmoney.com/api/data/v1/get?{qs}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        rows = ((payload.get("result") or {}).get("data")) or []
        if not rows:
            return {"status": "degraded", "message": "货币供应量返回为空", "latest": {}, "history": []}

        rows_hist: list[list[Any]] = []
        for r in rows:
            raw_m = str(r.get("TIME", ""))
            m_match = re.search(r"(\d{4})\D+(\d{1,2})", raw_m)
            if not m_match:
                continue
            m_iso = f"{m_match.group(1)}-{int(m_match.group(2)):02d}"
            m2_yi = _safe_float(r.get("BASIC_CURRENCY"))
            m1_yi = _safe_float(r.get("CURRENCY"))
            m2_yoy = _safe_float(r.get("BASIC_CURRENCY_SAME"))
            m1_yoy = _safe_float(r.get("CURRENCY_SAME"))
            if m2_yi is None or m1_yi is None:
                continue
            scissors = round(m1_yoy - m2_yoy, 2) if (m1_yoy is not None and m2_yoy is not None) else None
            rows_hist.append([
                m_iso,
                round(m2_yoy, 2) if m2_yoy is not None else None,
                round(m1_yoy, 2) if m1_yoy is not None else None,
                scissors,
                round(m2_yi / 10000.0, 2),
                round(m1_yi / 10000.0, 2),
            ])
        rows_hist.sort(key=lambda x: x[0])
        rows_hist = rows_hist[-120:]  # 近10年月度

        row = rows[0]
        m2_yi = _safe_float(row.get("BASIC_CURRENCY"), 0.0) or 0.0
        m1_yi = _safe_float(row.get("CURRENCY"), 0.0) or 0.0
        m2_yoy = _safe_float(row.get("BASIC_CURRENCY_SAME"))
        m1_yoy = _safe_float(row.get("CURRENCY_SAME"))
        scissors = round(m1_yoy - m2_yoy, 2) if (m1_yoy is not None and m2_yoy is not None) else None
        return {
            "status": "ok",
            "latest": {
                "month": str(row.get("TIME", "")),
                "m2_trillion": round(m2_yi / 10000.0, 2),
                "m2_yoy": round(m2_yoy, 2) if m2_yoy is not None else None,
                "m1_trillion": round(m1_yi / 10000.0, 2),
                "m1_yoy": round(m1_yoy, 2) if m1_yoy is not None else None,
                "m1_m2_scissors": scissors,
            },
            "history": rows_hist,
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "latest": {}, "history": []}


def fetch_sse_new_accounts(timeout: int = 10) -> dict[str, Any]:
    """直连上交所统计月报接口拉取多年及最新月度新开A股账户数(含个人/机构拆分)，失败时回退基准数据."""
    baseline = MONTHLY_BASELINES["sse_new_accounts"]
    try:
        now_year = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).year
        mdates = [f"{y}12" for y in range(2020, now_year)] + [""]
        hdrs = {**HEADERS, "Referer": "https://www.sse.com.cn/"}

        def _fetch_one(md: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            u1 = f"https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_SSE_TZZ_M_ALL_ACCT_C&isPagination=false&MDATE={md}"
            u2 = f"https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_SSE_TZZ_M_STOCK_ACCT_C&isPagination=false&MDATE={md}"
            r1 = []
            r2 = []
            try:
                with urllib.request.urlopen(urllib.request.Request(u1, headers=hdrs), timeout=timeout) as resp:
                    r1 = json.loads(resp.read().decode("utf-8")).get("result") or []
            except Exception:
                pass
            try:
                with urllib.request.urlopen(urllib.request.Request(u2, headers=hdrs), timeout=timeout) as resp2:
                    r2 = json.loads(resp2.read().decode("utf-8")).get("result") or []
            except Exception:
                pass
            return r1, r2

        all_rows: list[dict[str, Any]] = []
        cur_split_rows: list[dict[str, Any]] = []
        split_map: dict[str, tuple[float | None, float | None]] = {}
        monthly_map: dict[str, tuple[float, float | None]] = {}
        ytd_a_wan = None
        ytd_person_wan = None
        ytd_org_wan = None

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(_fetch_one, mdates))

        for md, (r1, r2) in zip(mdates, results):
            for r in r2:
                term = str(r.get("TERM", "")).strip()
                ap = _safe_float(r.get("A_PERSON"))
                ao = _safe_float(r.get("A_ORG"))
                if re.fullmatch(r"\d{4}\.\d{2}", term) and ap is not None and ap > 0:
                    split_map[term] = (round(ap, 2), round(ao, 2) if ao is not None else None)
                elif md == "" and "年合计" in term:
                    ytd_person_wan = round(ap, 2) if ap is not None else None
                    ytd_org_wan = round(ao, 2) if ao is not None else None
            for r in r1:
                term = str(r.get("TERM", "")).strip()
                a_acct = _safe_float(r.get("A_ACCT"))
                if re.fullmatch(r"\d{4}\.\d{2}", term) and a_acct is not None and a_acct > 0:
                    monthly_map[term] = (round(a_acct, 2), _safe_float(r.get("TOTAL")))
                elif md == "" and "年合计" in term and a_acct is not None and a_acct > 0:
                    ytd_a_wan = round(a_acct, 2)
            all_rows.extend(r1)
            if md == "":
                cur_split_rows = r2

        if monthly_map:
            sorted_months = sorted(monthly_map)
            latest_month = sorted_months[-1]
            latest_a_wan, latest_total_wan = monthly_map[latest_month]
            if ytd_a_wan is None:
                year_prefix = latest_month[:4]
                ytd_a_wan = round(sum(monthly_map[m][0] for m in sorted_months if m.startswith(year_prefix)), 2)
            a_person_wan, a_org_wan = split_map.get(latest_month, (None, None))
            history = []
            for m in sorted_months:
                ap, ao = split_map.get(m, (None, None))
                history.append([m.replace(".", "-"), monthly_map[m][0], ap, ao])
            return {
                "status": "ok",
                "source": "上交所官网实时同步",
                "latest_month": latest_month,
                "a_share_wan": latest_a_wan,
                "a_person_wan": a_person_wan,
                "a_org_wan": a_org_wan,
                "total_wan": round(latest_total_wan, 2) if latest_total_wan is not None else None,
                "ytd_a_share_wan": ytd_a_wan,
                "ytd_person_wan": ytd_person_wan,
                "ytd_org_wan": ytd_org_wan,
                "source_url": baseline["source_url"],
                "history": history,
            }
    except Exception:
        pass
    return {**baseline, "status": "baseline", "source": "静态基线兜底", "total_wan": None, "a_person_wan": None, "a_org_wan": None, "history": []}


def fetch_futures_history_akshare() -> dict[str, dict[str, float]]:
    """通过 AKShare futures_zh_daily_sina 拉取四大股指期货连续主力日收盘价."""
    symbols = {"IF": "IF0", "IH": "IH0", "IC": "IC0", "IM": "IM0"}

    def _one(item: tuple[str, str]) -> tuple[str, dict[str, float]]:
        key, sym = item
        try:
            import akshare as ak  # type: ignore

            df = ak.futures_zh_daily_sina(symbol=sym)
            if df is None or df.empty:
                return key, {}
            mp: dict[str, float] = {}
            for _, r in df.iterrows():
                d = str(r.get("date", ""))[:10]
                c = _safe_float(r.get("close"))
                if d and c is not None and c > 0:
                    mp[d] = round(c, 2)
            return key, mp
        except Exception:
            return key, {}

    out: dict[str, dict[str, float]] = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        for k, mp in pool.map(_one, symbols.items()):
            out[k] = mp
    return out


def fetch_futures_basis(
    quotes: dict[str, dict[str, Any]],
    fut_hist_raw: dict[str, dict[str, float]] | None = None,
    idx_klines: dict[str, list[list[Any]]] | None = None,
    timeout: int = 8,
) -> dict[str, Any]:
    """拉取新浪股指期货连续主力(IF/IH/IC/IM)实时与历史基差/贴水率，代理量化私募对冲成本."""
    specs = [
        {"key": "IF", "fut": "CFF_RE_IF0", "label": "IF 沪深300", "spot": "sh000300"},
        {"key": "IH", "fut": "CFF_RE_IH0", "label": "IH 上证50", "spot": "sh000016"},
        {"key": "IC", "fut": "CFF_RE_IC0", "label": "IC 中证500", "spot": "sh000905"},
        {"key": "IM", "fut": "CFF_RE_IM0", "label": "IM 中证1000", "spot": "sh000852"},
    ]
    items = []
    parsed: dict[str, tuple[float, str]] = {}
    try:
        url = "https://hq.sinajs.cn/list=" + ",".join(s["fut"] for s in specs)
        req = urllib.request.Request(url, headers={**HEADERS, "Referer": "https://finance.sina.com.cn/"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            txt = resp.read().decode("gbk", errors="ignore")
        for line in txt.strip().splitlines():
            if "=" not in line:
                continue
            left, right = line.split("=", 1)
            sym = left.replace("var hq_str_", "").strip()
            vals = right.strip().strip('";').split(",")
            if len(vals) > 37:
                f_price = _safe_float(vals[3])
                f_date = vals[36].strip() if len(vals) > 36 else ""
                if f_price and f_price > 0:
                    parsed[sym] = (f_price, f_date)

        for s in specs:
            spot_q = quotes.get(s["spot"])
            fut_info = parsed.get(s["fut"])
            if not spot_q or not fut_info or spot_q["price"] <= 0:
                continue
            f_price, f_date = fut_info
            s_price = spot_q["price"]
            basis_pts = round(f_price - s_price, 2)
            basis_pct = round((f_price - s_price) / s_price * 100.0, 2)
            items.append({
                "key": s["key"],
                "label": s["label"],
                "futures_price": round(f_price, 2),
                "spot_price": round(s_price, 2),
                "basis_pts": basis_pts,
                "basis_pct": basis_pct,
                "date": f_date,
            })
    except Exception:
        items = []

    history: dict[str, list[list[Any]]] = {}
    if fut_hist_raw and idx_klines:
        item_map = {it["key"]: it for it in items}
        for s in specs:
            key = s["key"]
            f_map = fut_hist_raw.get(key) or {}
            spot_bars = idx_klines.get(s["spot"]) or []
            s_map = {b[0]: b[2] for b in spot_bars if b[2] > 0}
            series: list[list[Any]] = []
            for d in sorted(set(f_map) & set(s_map)):
                fc = f_map[d]
                sc = s_map[d]
                b_pts = round(fc - sc, 2)
                b_pct = round((fc - sc) / sc * 100.0, 2)
                series.append([d, b_pts, b_pct, fc, round(sc, 2)])
            live_it = item_map.get(key)
            if live_it and live_it.get("date"):
                ld = live_it["date"]
                pt = [ld, live_it["basis_pts"], live_it["basis_pct"], live_it["futures_price"], live_it["spot_price"]]
                if series and series[-1][0] == ld:
                    series[-1] = pt
                elif not series or ld > series[-1][0]:
                    series.append(pt)
            history[key] = series

    return {"status": "ok" if (items or any(history.values())) else "degraded", "items": items, "history": history}


def fetch_sohu_index_turnover_10y(sohu_code: str, years: int = 10, timeout: int = 12) -> dict[str, float]:
    """拉取近10年指数每日成交额(亿元): 优先搜狐历史行情，失败时回退中证/国证指数官方接口."""
    import time

    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    start_str = (now - dt.timedelta(days=365 * years)).strftime("%Y%m%d")
    end_str = now.strftime("%Y%m%d")
    hdr = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Referer": "https://q.stock.sohu.com/",
    }
    url = f"https://q.stock.sohu.com/hisHq?code={sohu_code}&start={start_str}&end={end_str}"
    for attempt in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr), timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("gbk", errors="ignore"))
            hq = payload[0].get("hq") if (isinstance(payload, list) and payload) else []
            out: dict[str, float] = {}
            for row in hq:
                if len(row) < 9:
                    continue
                d = str(row[0])
                amt_wan = _safe_float(row[8])
                if amt_wan is not None and amt_wan > 0:
                    out[d] = round(amt_wan / 10000.0, 2)
            if out:
                return out
        except Exception:
            if attempt == 0:
                time.sleep(0.5)

    # 回退：沪市用中证指数官网 000001，深市用 AKShare 国证指数 399106
    if sohu_code == "zs_000001":
        try:
            u_csi = f"https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=000001&startDate={start_str}&endDate={end_str}"
            d_csi = json.loads(urllib.request.urlopen(urllib.request.Request(u_csi, headers=hdr), timeout=timeout).read().decode("utf-8"))
            out = {}
            for r in d_csi.get("data") or []:
                td = str(r.get("tradeDate", ""))
                val = _safe_float(r.get("tradingValue"))
                if len(td) == 8 and val is not None and val > 0:
                    out[f"{td[:4]}-{td[4:6]}-{td[6:8]}"] = round(val, 2)
            if out:
                return out
        except Exception:
            pass
    elif sohu_code == "zs_399106":
        try:
            import akshare as ak  # type: ignore

            df = ak.index_hist_cni(symbol="399106", start_date=start_str, end_date=end_str)
            if df is not None and not df.empty:
                out = {}
                for _, r in df.iterrows():
                    d = str(r.get("日期", ""))[:10]
                    val = _safe_float(r.get("成交额"))
                    if d and val is not None and val > 0:
                        out[d] = round(val, 2)
                if out:
                    return out
        except Exception:
            pass
    return {}


def _extract_pdf_text(pdf_bytes: bytes) -> str:
    """优先使用 pypdf 提取 PDF 文本，不可用时回退 pdftotext."""
    try:
        from pypdf import PdfReader  # type: ignore

        reader = PdfReader(io.BytesIO(pdf_bytes))
        return "\n".join((p.extract_text() or "") for p in reader.pages)
    except Exception:
        pass
    try:
        with tempfile.NamedTemporaryFile(suffix=".pdf") as tf:
            tf.write(pdf_bytes)
            tf.flush()
            return subprocess.check_output(["pdftotext", tf.name, "-"], timeout=10).decode("utf-8", errors="ignore")
    except Exception:
        return ""


def fetch_amac_private_securities(max_months: int = 24, timeout: int = 6) -> dict[str, Any]:
    """直连中基协官网抓取私募基金管理人登记及产品备案月报 PDF，构建最新及多年度私募证券规模序列."""
    baseline = MONTHLY_BASELINES["amac_private_securities"]
    base_url = "https://www.amac.org.cn/sjtj/tjbg/smjj/"
    try:
        pdf_links: list[tuple[str, str]] = []
        seen_urls: set[str] = set()
        for page in ("index.html", "index_1.html"):
            try:
                with urllib.request.urlopen(urllib.request.Request(base_url + page, headers=HEADERS), timeout=timeout) as resp:
                    html = resp.read().decode("utf-8", errors="ignore")
                for rel_url, title in re.findall(
                    r'href="(\./[^"]+\.pdf)"[^>]*>\s*(私募基金管理人登记及私募基金产品备案月报[^<]+)', html
                ):
                    abs_url = urllib.parse.urljoin(base_url, rel_url)
                    if abs_url in seen_urls:
                        continue
                    seen_urls.add(abs_url)
                    pdf_links.append((abs_url, title.strip()))
            except Exception:
                continue

        if not pdf_links:
            raise RuntimeError("未找到中基协月报链接")

        def _parse_one(item: tuple[str, str]) -> dict[str, Any] | None:
            url, title = item
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=timeout) as resp:
                    pdf_bytes = resp.read()
                txt = _extract_pdf_text(pdf_bytes)
                if not txt:
                    return None
                flat = re.sub(r"\s+", "", txt)
                m_ym = re.search(r"（(\d{4})年(\d{1,2})月）", flat)
                if not m_ym:
                    m_ym = re.search(r"(\d{4})年第(\d{1,2})期", title)
                if not m_ym:
                    return None
                ym_iso = f"{int(m_ym.group(1)):04d}-{int(m_ym.group(2)):02d}"
                m_tot = re.search(r"存续私募基金[\d,]+只，存续基金规模([\d.]+)万亿元", flat)
                m_sec = re.search(r"存续私募证券投资基金[\d,]+只，存续规模([\d.]+)万亿元", flat)
                if not m_sec:
                    return None
                m_new = re.search(r"新备案私募基金.*?私募证券投资基金([\d,]+)只，新备案规模([\d.]+)亿元", flat)
                sec_tril = round(float(m_sec.group(1)), 2)
                tot_tril = round(float(m_tot.group(1)), 2) if m_tot else None
                new_cnt = int(m_new.group(1).replace(",", "")) if m_new else None
                new_yi = round(float(m_new.group(2)), 2) if m_new else None
                return {
                    "month": ym_iso,
                    "securities_trillion": sec_tril,
                    "total_trillion": tot_tril,
                    "new_filed_count": new_cnt,
                    "new_filed_yi": new_yi,
                    "url": url,
                }
            except Exception:
                return None

        by_month: dict[str, dict[str, Any]] = {}
        with ThreadPoolExecutor(max_workers=8) as pool:
            for rec in pool.map(_parse_one, pdf_links[:max_months]):
                if rec:
                    by_month[rec["month"]] = rec

        if not by_month:
            raise RuntimeError("中基协月报 PDF 解析为空")

        months = sorted(by_month)
        history: list[list[Any]] = []
        prev_sec: float | None = None
        for m in months:
            r = by_month[m]
            mom = round(r["securities_trillion"] - prev_sec, 2) if prev_sec is not None else None
            r["mom_securities_trillion"] = mom
            prev_sec = r["securities_trillion"]
            history.append([
                m,
                r["securities_trillion"],
                r["total_trillion"],
                mom,
                r["new_filed_count"],
                r["new_filed_yi"],
            ])

        latest = by_month[months[-1]]
        return {
            "status": "ok",
            "source": "中基协月报PDF自动同步",
            "latest_month": latest["month"].replace("-", "."),
            "total_trillion": latest["total_trillion"] or baseline["total_trillion"],
            "securities_trillion": latest["securities_trillion"],
            "mom_securities_trillion": latest.get("mom_securities_trillion"),
            "new_filed_count": latest.get("new_filed_count"),
            "new_filed_yi": latest.get("new_filed_yi"),
            "source_url": latest["url"],
            "history": history,
        }
    except Exception:
        return {**baseline, "status": "baseline", "source": "静态基线兜底"}


def fetch_pboc_deposit() -> dict[str, Any]:
    """AKShare macro_rmb_deposit 自动拉取央行月度人民币存款（住户储蓄与含非银其他存款）及历史序列."""
    baseline = MONTHLY_BASELINES["pboc_nonbank_deposit"]
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_rmb_deposit()
        if df is None or df.empty:
            return {"status": "baseline", "source": "静态基线兜底", "baseline_nonbank": baseline, "history": baseline.get("history", [])}
        df = df.sort_values("月份").reset_index(drop=True)
        history: list[list[Any]] = []
        for _, r in df.iterrows():
            m = str(r.get("月份", ""))
            tot = _safe_float(r.get("新增存款-数量"))
            hh = _safe_float(r.get("新增储蓄存款-数量"))
            oth = _safe_float(r.get("新增其他存款-数量"))
            mom_pct = _safe_float(str(r.get("新增其他存款-环比", "")).replace("%", ""))
            if not m or hh is None or oth is None:
                continue
            history.append([
                m,
                round(hh / 10000.0, 2),
                round(oth / 10000.0, 2),
                round((tot or 0.0) / 10000.0, 2),
                round(mom_pct, 2) if mom_pct is not None else None,
            ])

        cur = df.iloc[-1]
        prev = df.iloc[-2] if len(df) >= 2 else None
        cur_month = str(cur.get("月份", ""))
        cur_year = cur_month[:4]
        prev_year_end = df[df["月份"].astype(str) == f"{int(cur_year) - 1}-12"] if cur_year.isdigit() else df.iloc[0:0]

        total_yi = _safe_float(cur.get("新增存款-数量"), 0.0) or 0.0
        hh_yi = _safe_float(cur.get("新增储蓄存款-数量"), 0.0) or 0.0
        other_yi = _safe_float(cur.get("新增其他存款-数量"), 0.0) or 0.0
        prev_other_yi = _safe_float(prev.get("新增其他存款-数量")) if prev is not None else None

        hh_ytd_trillion = None
        if not prev_year_end.empty:
            base_hh_yi = _safe_float(prev_year_end.iloc[-1].get("新增储蓄存款-数量"))
            if base_hh_yi is not None:
                hh_ytd_trillion = round((hh_yi - base_hh_yi) / 10000.0, 2)

        return {
            "status": "ok",
            "source": "AKShare自动同步(macro_rmb_deposit)",
            "month": cur_month,
            "total_deposit_trillion": round(total_yi / 10000.0, 2),
            "household_deposit_trillion": round(hh_yi / 10000.0, 2),
            "household_ytd_delta_trillion": hh_ytd_trillion,
            "other_deposit_trillion": round(other_yi / 10000.0, 2),
            "other_mom_delta_trillion": round((other_yi - prev_other_yi) / 10000.0, 2) if prev_other_yi is not None else None,
            "other_mom_pct": str(cur.get("新增其他存款-环比", "")),
            "other_yoy_pct": str(cur.get("新增其他存款-同比", "")),
            "baseline_nonbank": baseline,
            "history": history,
        }
    except Exception:
        pass
    return {"status": "baseline", "source": "静态基线兜底", "baseline_nonbank": baseline, "history": baseline.get("history", [])}


def fetch_tencent_kline_10y(code: str, live_quote: dict[str, Any] | None = None, years: int = 10, timeout: int = 8) -> list[list[Any]]:
    """分段拉取腾讯前复权日K线(最长10年), 返回 [[date, open, close, high, low, vol_wan_lots], ...]."""
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    start_str = (now - dt.timedelta(days=365 * years)).strftime("%Y-%m-%d")
    end_str = now.strftime("%Y-%m-%d")
    merged: dict[str, list[Any]] = {}
    for _ in range(5):
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,{start_str},{end_str},640,qfq"
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
        except Exception:
            break
        node = payload.get("data")
        if not isinstance(node, dict) or code not in node:
            break
        bars = node[code].get("qfqday") or node[code].get("day") or []
        if not bars:
            break
        for b in bars:
            if len(b) < 6:
                continue
            d_str = str(b[0])
            o, c, h, l = _safe_float(b[1]), _safe_float(b[2]), _safe_float(b[3]), _safe_float(b[4])
            vol = _safe_float(b[5], 0.0) or 0.0
            if o and c and h and l and o > 0 and c > 0 and h >= l > 0:
                merged[d_str] = [d_str, round(o, 4), round(c, 4), round(h, 4), round(l, 4), round(vol / 10000.0, 2)]
        first_d = str(bars[0][0])
        if first_d <= start_str or first_d >= end_str or len(bars) < 600:
            break
        end_str = first_d

    out = [merged[k] for k in sorted(merged)]
    if out and live_quote and live_quote.get("price", 0) > 0 and live_quote.get("high", 0) >= live_quote.get("low", 0) > 0:
        qt_raw = str(live_quote.get("quote_time", ""))
        if len(qt_raw) >= 8 and qt_raw[:8].isdigit():
            qt_date = f"{qt_raw[:4]}-{qt_raw[4:6]}-{qt_raw[6:8]}"
            if out[-1][0] == qt_date:
                out[-1][2] = round(live_quote["price"], 4)
                out[-1][3] = round(live_quote["high"], 4)
                out[-1][4] = round(live_quote["low"], 4)
    return out


def fetch_tencent_minute(code: str, timeout: int = 8) -> dict[str, Any]:
    """拉取腾讯当日分时数据, 返回 {date, bars: [[hhmm, price, avg_price, delta_amt_wan], ...]}."""
    try:
        url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={code}"
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        node = ((payload.get("data") or {}).get(code) or {}).get("data") or {}
        raw_date = str(node.get("date", ""))
        fmt_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}" if len(raw_date) == 8 else raw_date
        lines = node.get("data") or []
        bars: list[list[Any]] = []
        prev_amt = 0.0
        for row in lines:
            parts = str(row).split()
            if len(parts) < 4:
                continue
            hhmm = f"{parts[0][:2]}:{parts[0][2:4]}" if len(parts[0]) >= 4 else parts[0]
            price = _safe_float(parts[1])
            cum_vol = _safe_float(parts[2], 0.0) or 0.0
            cum_amt = _safe_float(parts[3], 0.0) or 0.0
            if price is None or price <= 0:
                continue
            avg_p = round(cum_amt / (cum_vol * 100.0), 4) if cum_vol > 0 else round(price, 4)
            delta_wan = round(max(0.0, cum_amt - prev_amt) / 10000.0, 2)
            prev_amt = cum_amt
            bars.append([hhmm, round(price, 4), avg_p, delta_wan])
        return {"date": fmt_date, "bars": bars}
    except Exception:
        return {"date": "", "bars": []}


def _attach_minute_iopv(
    etf_min: dict[str, Any],
    idx_min: dict[str, Any] | None,
    prev_nav: float | None,
    idx_prev_close: float | None,
    live_iopv: float | None,
) -> dict[str, Any]:
    """将对应跟踪指数分时折算并校准到实时 IOPV，为 ETF 分时每分钟附带 [iopv, spread_bps]."""
    bars = [list(b[:4]) for b in (etf_min.get("bars") or [])]
    if not bars or not idx_min or not prev_nav or prev_nav <= 0 or not idx_prev_close or idx_prev_close <= 0:
        return {"date": etf_min.get("date", ""), "bars": bars}
    if etf_min.get("date") and idx_min.get("date") and etf_min["date"] != idx_min["date"]:
        return {"date": etf_min.get("date", ""), "bars": bars}
    idx_map = {b[0]: b[1] for b in (idx_min.get("bars") or []) if len(b) >= 2 and b[1] > 0}
    raw_iopvs: list[float | None] = []
    last_raw: float | None = None
    last_ip: float | None = None
    for b in bars:
        ip = idx_map.get(b[0])
        if ip and ip > 0:
            last_ip = ip
        elif last_ip and last_ip > 0:
            ip = last_ip
        if ip and ip > 0:
            val = prev_nav * (ip / idx_prev_close)
            raw_iopvs.append(val)
            last_raw = val
        else:
            raw_iopvs.append(None)

    drift_ratio = 1.0
    if live_iopv and live_iopv > 0 and last_raw and last_raw > 0:
        cand = live_iopv / last_raw
        if abs(cand - 1.0) < 0.03:
            drift_ratio = cand

    n = len(bars)
    out_bars: list[list[Any]] = []
    for i, b in enumerate(bars):
        raw_v = raw_iopvs[i]
        if raw_v is not None and raw_v > 0:
            factor = 1.0 + (drift_ratio - 1.0) * (i / max(1, n - 1))
            iopv_v = round(raw_v * factor, 4)
            spread_bp = round((b[1] - iopv_v) / iopv_v * 10000.0, 1)
            out_bars.append([b[0], b[1], b[2], b[3], iopv_v, spread_bp])
        else:
            out_bars.append(b)
    return {"date": etf_min.get("date", ""), "bars": out_bars}


def fetch_us_etf_10y(symbol: str, years: int = 10) -> list[list[Any]]:
    """通过 AKShare stock_us_daily 拉取美股 ETF 近10年收盘价 [[date, close], ...]."""
    try:
        import akshare as ak  # type: ignore

        clean = symbol[2:] if symbol.startswith("us") else symbol
        df = ak.stock_us_daily(symbol=clean, adjust="qfq")
        if df is None or df.empty:
            return []
        cutoff = (dt.datetime.now(dt.timezone(dt.timedelta(hours=8))) - dt.timedelta(days=365 * years)).strftime("%Y-%m-%d")
        df["d"] = df["date"].astype(str).str[:10]
        df = df[df["d"] >= cutoff].sort_values("d")
        out: list[list[Any]] = []
        for _, r in df.iterrows():
            c = _safe_float(r["close"])
            if c and c > 0:
                out.append([str(r["d"]), round(c, 3)])
        return out
    except Exception:
        return []


def compute_rolling_vol_series(bars: list[list[Any]], window: int = 20) -> list[list[Any]]:
    """从日K线 [[date, o, c, h, l, vol], ...] 计算全历史滚动 HV20 与 Parkinson20 年化波动率."""
    n = len(bars)
    if n < window + 1:
        return []
    log_rets: list[float] = [0.0] * n
    park_vars: list[float] = [0.0] * n
    ln2_4 = 4.0 * math.log(2.0)
    for i in range(n):
        c = bars[i][2]
        h = bars[i][3]
        l = bars[i][4]
        if i > 0 and bars[i - 1][2] > 0 and c > 0:
            log_rets[i] = math.log(c / bars[i - 1][2])
        if h >= l > 0:
            park_vars[i] = (math.log(h / l) ** 2) / ln2_4

    out: list[list[Any]] = []
    for i in range(window, n):
        r_win = log_rets[i - window + 1 : i + 1]
        mean_r = sum(r_win) / window
        var_r = sum((r - mean_r) ** 2 for r in r_win) / (window - 1)
        hv = round(math.sqrt(var_r * 252.0) * 100.0, 2)
        p_win = park_vars[i - window + 1 : i + 1]
        pv = round(math.sqrt(sum(p_win) / window * 252.0) * 100.0, 2)
        out.append([bars[i][0], hv, pv])
    return out


class _FundHoldingsHTMLParser(HTMLParser):
    """解析天天基金持仓页面 HTML 中的季度标题与表格行."""

    def __init__(self) -> None:
        super().__init__()
        self.sections: list[tuple[str, list[list[str]]]] = []
        self._in_h4 = False
        self._h4_buf: list[str] = []
        self._cur_title = ""
        self._in_table = False
        self._cur_rows: list[list[str]] = []
        self._in_tr = False
        self._cur_row: list[str] = []
        self._in_cell = False
        self._cell_buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "h4":
            self._in_h4 = True
            self._h4_buf = []
        elif tag == "table":
            self._in_table = True
            self._cur_rows = []
        elif tag == "tr" and self._in_table:
            self._in_tr = True
            self._cur_row = []
        elif tag in ("th", "td") and self._in_tr:
            self._in_cell = True
            self._cell_buf = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "h4" and self._in_h4:
            self._in_h4 = False
            self._cur_title = "".join(self._h4_buf).strip()
        elif tag in ("th", "td") and self._in_cell:
            self._in_cell = False
            self._cur_row.append("".join(self._cell_buf).strip())
        elif tag == "tr" and self._in_tr:
            self._in_tr = False
            if self._cur_row:
                self._cur_rows.append(self._cur_row)
        elif tag == "table" and self._in_table:
            self._in_table = False
            if self._cur_rows:
                self.sections.append((self._cur_title, self._cur_rows))

    def handle_data(self, data: str) -> None:
        if self._in_h4:
            self._h4_buf.append(data)
        if self._in_cell:
            self._cell_buf.append(data)


def _fetch_fund_holdings_eastmoney(fund_code: str, year: int, timeout: int = 10) -> tuple[list[dict[str, Any]], str] | None:
    """直连天天基金重仓接口并容错解析 JS 内容（规避 AKShare demjson 切片兼容问题）."""
    url = f"https://fundf10.eastmoney.com/FundArchivesDatas.aspx?type=jjcc&code={fund_code}&topline=10&year={year}&month="
    req = urllib.request.Request(url, headers={**HEADERS, "Referer": f"https://fundf10.eastmoney.com/ccmx_{fund_code}.html"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        text = resp.read().decode("utf-8", errors="ignore")
    m = re.search(r'content:"(.*?)",\s*arryear:', text, re.S)
    if not m:
        return None
    html = m.group(1).replace('\\"', '"').replace("\\/", "/")
    parser = _FundHoldingsHTMLParser()
    parser.feed(html)
    if not parser.sections:
        return None

    best_key = (-1, -1)
    best_q = ""
    best_holdings: list[dict[str, Any]] = []
    for title, rows in parser.sections:
        qm = re.search(r"(\d{4}年\d季度[^\s]*)", title)
        q_label = qm.group(1) if qm else title
        q_key = _quarter_sort_key(q_label)
        if q_key <= best_key or len(rows) < 2:
            continue
        header = [h.replace(" ", "") for h in rows[0]]
        code_idx = next((i for i, h in enumerate(header) if "股票代码" in h), None)
        name_idx = next((i for i, h in enumerate(header) if "股票名称" in h), None)
        weight_idx = next((i for i, h in enumerate(header) if "占净值比例" in h), None)
        if code_idx is None or name_idx is None or weight_idx is None:
            continue
        holdings = []
        for r in rows[1:11]:
            if max(code_idx, name_idx, weight_idx) >= len(r):
                continue
            raw_code = r[code_idx].strip()
            w_pct = _safe_float(r[weight_idx].replace("%", "").strip())
            if not raw_code or w_pct is None or w_pct <= 0:
                continue
            holdings.append({
                "code": _format_stock_code(raw_code),
                "name": r[name_idx].strip(),
                "weight": round(w_pct / 100.0, 6),
            })
        if holdings:
            best_key = q_key
            best_q = q_label
            best_holdings = holdings

    if best_holdings:
        return best_holdings, f"天天基金自动同步({best_q})"
    return None


def auto_load_fund_holdings(fund_code: str, fallback_holdings: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str]:
    """优先通过 AKShare fund_portfolio_hold_em 自动拉取最新季报前十大重仓，失败则直连天天基金，最后回退 watchlist.json."""
    cur_year = dt.datetime.now().year
    try:
        import akshare as ak  # type: ignore

        df = ak.fund_portfolio_hold_em(symbol=fund_code, date=str(cur_year))
        if df is None or df.empty:
            df = ak.fund_portfolio_hold_em(symbol=fund_code, date=str(cur_year - 1))
        if df is not None and not df.empty:
            quarters = sorted({str(q) for q in df["季度"].dropna()}, key=_quarter_sort_key, reverse=True)
            if quarters:
                latest_q = quarters[0]
                sub = df[df["季度"].astype(str) == latest_q].head(10)
                holdings = []
                for _, r in sub.iterrows():
                    raw_code = str(r["股票代码"]).strip()
                    w_pct = _safe_float(r["占净值比例"])
                    if not raw_code or w_pct is None or w_pct <= 0:
                        continue
                    holdings.append({
                        "code": _format_stock_code(raw_code),
                        "name": str(r["股票名称"]).strip(),
                        "weight": round(w_pct / 100.0, 6),
                    })
                if holdings:
                    return holdings, f"AKShare自动同步({latest_q})"
    except Exception:
        pass

    for yr in (cur_year, cur_year - 1):
        try:
            res = _fetch_fund_holdings_eastmoney(fund_code, yr)
            if res:
                return res
        except Exception:
            continue

    return fallback_holdings, "watchlist.json本地持仓"


def _daily_return_map(bars: list[list[Any]]) -> dict[str, float]:
    out: dict[str, float] = {}
    for i in range(1, len(bars)):
        prev_c = bars[i - 1][2]
        cur_c = bars[i][2]
        if prev_c > 0 and cur_c > 0:
            out[bars[i][0]] = (cur_c - prev_c) / prev_c * 100.0
    return out


def _percentile_rank(series: list[float], val: float) -> float | None:
    if not series:
        return None
    le_cnt = sum(1 for x in series if x <= val)
    return round(le_cnt / len(series) * 100.0, 1)


def build_historical_series(
    etf_klines: dict[str, list[list[Any]]],
    idx_klines: dict[str, list[list[Any]]],
    hk_klines: dict[str, list[list[Any]]],
    sh_turnover_10y: dict[str, float],
    sz_turnover_10y: dict[str, float],
    sh_bars: list[list[Any]],
    broker_etf_bars: list[list[Any]],
    live_sentiment_score: float | None,
    live_date: str,
    live_total_turnover_yi: float,
) -> dict[str, Any]:
    """基于10年日K线与搜狐10年成交额构建波动率序列、历史情绪代理序列与券商/成交额趋势."""
    broad_etfs = [e for e in CORE_ETFS if e["category"] == "宽基"]

    # 1. 宽基10年滚动波动率 (HV20 & Parkinson20)
    vol_by_code: dict[str, list[list[Any]]] = {}
    vol_date_bucket: dict[str, list[tuple[float, float]]] = {}
    for e in broad_etfs:
        bars = etf_klines.get(e["code"]) or []
        series = compute_rolling_vol_series(bars, window=20)
        vol_by_code[e["code"]] = series
        for d, hv, pv in series:
            vol_date_bucket.setdefault(d, []).append((hv, pv))

    vol_avg: list[list[Any]] = []
    for d in sorted(vol_date_bucket):
        items = vol_date_bucket[d]
        vol_avg.append([
            d,
            round(sum(x[0] for x in items) / len(items), 2),
            round(sum(x[1] for x in items) / len(items), 2),
        ])

    # 2. 两市成交额(亿元) & 证券ETF 10年趋势 + 成交额历史分位数
    brk_map = {b[0]: b[2] for b in broker_etf_bars}
    amt_dates = sorted(set(sh_turnover_10y) & set(sz_turnover_10y))
    market_dates = amt_dates if amt_dates else [b[0] for b in sh_bars]
    turnover_map: dict[str, float] = {}
    market_history: list[list[Any]] = []
    tot_amts: list[float] = []
    for d in market_dates:
        amt = round(sh_turnover_10y[d] + sz_turnover_10y[d], 2) if (d in sh_turnover_10y and d in sz_turnover_10y) else 0.0
        if d == live_date and live_total_turnover_yi > 0:
            amt = live_total_turnover_yi
        turnover_map[d] = amt
        tot_amts.append(amt)
        market_history.append([d, amt, brk_map.get(d)])

    latest_amt = tot_amts[-1] if tot_amts else live_total_turnover_yi
    turnover_pctiles = {
        "pctile_1y": _percentile_rank(tot_amts[-250:], latest_amt) if tot_amts else None,
        "pctile_3y": _percentile_rank(tot_amts[-750:], latest_amt) if tot_amts else None,
        "pctile_10y": _percentile_rank(tot_amts, latest_amt) if tot_amts else None,
    }

    # 3. 10年日频情绪代理序列 (50% 宽基相对指数差 + 30% 港股中国ETF涨跌 + 20% 成交额相对250日中位数)
    etf_ret_maps = {e["code"]: _daily_return_map(etf_klines.get(e["code"]) or []) for e in broad_etfs}
    idx_ret_maps = {e["index_code"]: _daily_return_map(idx_klines.get(e["index_code"]) or []) for e in broad_etfs if e["index_code"]}
    hk_ret_maps = {c: _daily_return_map(bars) for c, bars in hk_klines.items()}

    sentiment_history: list[list[Any]] = []
    for i, d in enumerate(market_dates):
        spreads_d = []
        for e in broad_etfs:
            er = etf_ret_maps.get(e["code"], {}).get(d)
            ir = idx_ret_maps.get(e["index_code"], {}).get(d)
            if er is not None and ir is not None:
                spreads_d.append((er - ir) * 100.0)
        hk_d = [m[d] for m in hk_ret_maps.values() if d in m]
        parts: list[tuple[float, float]] = []
        avg_sp = round(sum(spreads_d) / len(spreads_d), 1) if spreads_d else None
        avg_hk = round(sum(hk_d) / len(hk_d), 2) if hk_d else None
        if avg_sp is not None:
            parts.append((0.50, max(0.0, min(100.0, 50.0 + avg_sp * 1.5))))
        if avg_hk is not None:
            parts.append((0.30, max(0.0, min(100.0, 50.0 + avg_hk * 15.0))))
        if i >= 20 and tot_amts[i] > 0:
            win = sorted(tot_amts[max(0, i - 250) : i + 1])
            med = win[len(win) // 2]
            if med > 0:
                parts.append((0.20, max(0.0, min(100.0, 50.0 + (tot_amts[i] / med - 1.0) * 50.0))))
        if parts:
            tw = sum(w for w, _ in parts)
            sc = round(sum(w * v for w, v in parts) / tw, 1)
            sentiment_history.append([d, sc, avg_sp, avg_hk, tot_amts[i]])

    if sentiment_history and live_sentiment_score is not None and sentiment_history[-1][0] == live_date:
        sentiment_history[-1][1] = live_sentiment_score

    # 4. 场内货基(511990+511880) 10年日频成交额(亿元)
    money_codes = [e["code"] for e in CORE_ETFS if e["category"] != "宽基"]
    money_by_code: dict[str, dict[str, float]] = {}
    money_dates: set[str] = set()
    for mc in money_codes:
        m_map: dict[str, float] = {}
        for b in (etf_klines.get(mc) or []):
            amt_yi = round(b[5] * b[2] / 100.0, 2)
            m_map[b[0]] = amt_yi
            money_dates.add(b[0])
        money_by_code[mc] = m_map
    money_etf_history: list[list[Any]] = []
    for d in sorted(money_dates):
        hb = money_by_code.get("sh511990", {}).get(d, 0.0)
        yh = money_by_code.get("sh511880", {}).get(d, 0.0)
        money_etf_history.append([d, round(hb + yh, 2), hb, yh])

    # 5. 港股4只中国ETF等权净值指数(基期100) + 日涨跌幅均值
    hk_dates = sorted({d for m in hk_ret_maps.values() for d in m})
    hk_index_history: list[list[Any]] = []
    hk_idx_val = 100.0
    for d in hk_dates:
        rets = [m[d] for m in hk_ret_maps.values() if d in m]
        if not rets:
            continue
        avg_r = sum(rets) / len(rets)
        hk_idx_val *= (1.0 + avg_r / 100.0)
        hk_index_history.append([d, round(hk_idx_val, 2), round(avg_r, 2)])

    return {
        "vol_history": {"avg": vol_avg, "by_code": vol_by_code},
        "market_history": market_history,
        "turnover_map": turnover_map,
        "turnover_pctiles": turnover_pctiles,
        "sentiment_history": sentiment_history,
        "money_etf_history": money_etf_history,
        "hk_index_history": hk_index_history,
    }


def collect_data(base_dir: Path) -> dict[str, Any]:
    watchlist_path = base_dir / "watchlist.json"
    funds_cfg = json.loads(watchlist_path.read_text(encoding="utf-8")).get("funds", [])

    with ThreadPoolExecutor(max_workers=8) as pool:
        fund_futures = [pool.submit(auto_load_fund_holdings, f["fund_code"], f.get("holdings", [])) for f in funds_cfg]
        resolved_funds = []
        for f, fut in zip(funds_cfg, fund_futures):
            holdings, h_src = fut.result()
            resolved_funds.append({**f, "holdings": holdings, "holdings_source": h_src})

        codes = []
        for e in CORE_ETFS:
            codes.append(e["code"])
            if e["index_code"]:
                codes.append(e["index_code"])
        for o in OVERSEAS_ETFS:
            codes.append(o["code"])
        for b in BROKER_PROXIES:
            codes.append(b["code"])
        for f in resolved_funds:
            for h in f["holdings"]:
                codes.append(h["code"])

        quotes = fetch_tencent_quotes(codes)

        # 并行拉取：8只ETF分时与10年K线、6只宽基指数10年K线、搜狐两市10年成交额、证券ETF10年K线、海外ETF10年历史、及全部扩展模块
        etf_kline_futs = {e["code"]: pool.submit(fetch_tencent_kline_10y, e["code"], quotes.get(e["code"])) for e in CORE_ETFS}
        etf_min_futs = {e["code"]: pool.submit(fetch_tencent_minute, e["code"]) for e in CORE_ETFS}
        idx_min_futs = {e["index_code"]: pool.submit(fetch_tencent_minute, e["index_code"]) for e in CORE_ETFS if e["index_code"]}
        idx_kline_futs = {e["index_code"]: pool.submit(fetch_tencent_kline_10y, e["index_code"], quotes.get(e["index_code"])) for e in CORE_ETFS if e["index_code"]}
        sh_fut = pool.submit(fetch_tencent_kline_10y, "sh000001", quotes.get("sh000001"))
        sh_amt_fut = pool.submit(fetch_sohu_index_turnover_10y, "zs_000001")
        sz_amt_fut = pool.submit(fetch_sohu_index_turnover_10y, "zs_399106")
        brk_fut = pool.submit(fetch_tencent_kline_10y, "sh512880", quotes.get("sh512880"))
        hk_futs = {o["code"]: pool.submit(fetch_tencent_kline_10y, o["code"], quotes.get(o["code"])) for o in OVERSEAS_ETFS if o["market"] == "HK"}
        us_futs = {o["code"]: pool.submit(fetch_us_etf_10y, o["code"]) for o in OVERSEAS_ETFS if o["market"] == "US" and o["code"] != "usYINN"}

        qvix_fut = pool.submit(fetch_qvix_akshare)
        margin_fut = pool.submit(fetch_margin_akshare)
        scale_fut = pool.submit(fetch_etf_scale_and_pulse)
        hsgt_fut = pool.submit(fetch_hsgt_postmarket)
        macro_fut = pool.submit(fetch_macro_money_supply)
        sse_acc_fut = pool.submit(fetch_sse_new_accounts)
        pboc_fut = pool.submit(fetch_pboc_deposit)
        fut_basis_fut = pool.submit(fetch_futures_basis, quotes)
        fut_hist_fut = pool.submit(fetch_futures_history_akshare)
        amac_fut = pool.submit(fetch_amac_private_securities)

        etf_klines = {c: f.result() for c, f in etf_kline_futs.items()}
        etf_minutes = {c: f.result() for c, f in etf_min_futs.items()}
        idx_minutes = {c: f.result() for c, f in idx_min_futs.items()}
        idx_klines = {c: f.result() for c, f in idx_kline_futs.items()}
        sh_bars = sh_fut.result()
        sh_turnover_10y = sh_amt_fut.result()
        sz_turnover_10y = sz_amt_fut.result()
        broker_etf_bars = brk_fut.result()
        hk_klines = {c: f.result() for c, f in hk_futs.items()}
        us_histories = {c: f.result() for c, f in us_futs.items()}

        qvix_res = qvix_fut.result()
        margin_res = margin_fut.result()
        scale_res = scale_fut.result()
        hsgt_res = hsgt_fut.result()
        macro_res = macro_fut.result()
        sse_acc_res = sse_acc_fut.result()
        pboc_res = pboc_fut.result()
        fut_basis_res = fut_basis_fut.result()
        fut_hist_raw = fut_hist_fut.result()
        amac_res = amac_fut.result()

    # 补齐股指期货近10年历史基差/贴水率序列
    if fut_hist_raw and idx_klines:
        fut_specs = [
            {"key": "IF", "spot": "sh000300"},
            {"key": "IH", "spot": "sh000016"},
            {"key": "IC", "spot": "sh000905"},
            {"key": "IM", "spot": "sh000852"},
        ]
        item_map = {it.get("key"): it for it in fut_basis_res.get("items", []) if it.get("key")}
        fut_history: dict[str, list[list[Any]]] = {}
        for s in fut_specs:
            key = s["key"]
            f_map = fut_hist_raw.get(key) or {}
            s_map = {b[0]: b[2] for b in (idx_klines.get(s["spot"]) or []) if b[2] > 0}
            series: list[list[Any]] = []
            for d in sorted(set(f_map) & set(s_map)):
                fc = f_map[d]
                sc = s_map[d]
                series.append([d, round(fc - sc, 2), round((fc - sc) / sc * 100.0, 2), fc, round(sc, 2)])
            live_it = item_map.get(key)
            if live_it and live_it.get("date"):
                ld = live_it["date"]
                pt = [ld, live_it["basis_pts"], live_it["basis_pct"], live_it["futures_price"], live_it["spot_price"]]
                if series and series[-1][0] == ld:
                    series[-1] = pt
                elif not series or ld > series[-1][0]:
                    series.append(pt)
            fut_history[key] = series
        fut_basis_res["history"] = fut_history
        if any(fut_history.values()):
            fut_basis_res["status"] = "ok"

    # 构建最新ETF与波动率表
    etf_rows, vol_rows = [], []
    etf_charts: dict[str, Any] = {}
    broad_turnover, money_turnover = 0.0, 0.0
    spreads = []

    for e in CORE_ETFS:
        q = quotes.get(e["code"])
        if not q:
            continue
        idx_q = quotes.get(e["index_code"]) if e["index_code"] else None
        prev_nav = q.get("prev_nav") or q["prev_close"]
        idx_prev_close = idx_q["prev_close"] if idx_q else None
        minute_pack = _attach_minute_iopv(
            etf_minutes.get(e["code"], {"date": "", "bars": []}),
            idx_minutes.get(e["index_code"]) if e["index_code"] else None,
            prev_nav=prev_nav,
            idx_prev_close=idx_prev_close,
            live_iopv=q.get("iopv"),
        )
        etf_charts[e["code"]] = {
            "name": e["name"],
            "index_code": e["index_code"],
            "prev_close": q["prev_close"],
            "prev_nav": prev_nav,
            "live_iopv": q.get("iopv"),
            "idx_prev_close": idx_prev_close,
            "minute": minute_pack,
            "daily": etf_klines.get(e["code"], []),
        }
        spread_bps = None
        spread_method = ""
        hint = "中性"
        if e["category"] == "宽基":
            if q.get("iopv") and q["price"] > 0:
                spread_bps = round((q["price"] - q["iopv"]) / q["iopv"] * 10000.0, 1)
                spread_method = "IOPV折溢价"
            elif q.get("iopv_premium_pct") is not None:
                spread_bps = round(q["iopv_premium_pct"] * 100.0, 1)
                spread_method = "IOPV折溢价"
            elif idx_q:
                spread_bps = round((q["pct_chg"] - idx_q["pct_chg"]) * 100.0, 1)
                spread_method = "指数差代理"

            if spread_bps is not None:
                spreads.append(spread_bps)
                if spread_bps >= 15:
                    hint = "偏溢价(疑似申购)"
                elif spread_bps <= -15:
                    hint = "偏折价(疑似赎回)"

            broad_turnover += q["turnover_yi"]
            if q["high"] > 0 and q["low"] > 0 and q["high"] >= q["low"] and q["prev_close"] > 0:
                amp = round((q["high"] - q["low"]) / q["prev_close"] * 100.0, 2)
                park = round(
                    math.log(q["high"] / q["low"]) / math.sqrt(4.0 * math.log(2.0)) * math.sqrt(252.0) * 100.0,
                    2,
                )
                roll_series = compute_rolling_vol_series(etf_klines.get(e["code"]) or [], window=20)
                latest_hv20 = roll_series[-1][1] if roll_series else None
                latest_park20 = roll_series[-1][2] if roll_series else None
                vol_rows.append(
                    {
                        "code": e["code"],
                        "name": e["name"],
                        "high": q["high"],
                        "low": q["low"],
                        "amplitude_pct": amp,
                        "parkinson_vol_pct": park,
                        "hv20_pct": latest_hv20,
                        "parkinson20_pct": latest_park20,
                    }
                )
        else:
            money_turnover += q["turnover_yi"]
            hint = "场内闲置资金蓄水池"

        etf_rows.append(
            {
                "code": e["code"],
                "name": e["name"],
                "category": e["category"],
                "price": q["price"],
                "iopv": q.get("iopv"),
                "pct_chg": q["pct_chg"],
                "spread_bps": spread_bps,
                "spread_method": spread_method,
                "active_buy_ratio_pct": q.get("active_buy_ratio_pct"),
                "turnover_yi": q["turnover_yi"],
                "flow_hint": hint,
                "url": e["url"],
            }
        )

    overseas_rows, ov_pcts, hk_pcts, us_pcts = [], [], [], []
    overseas_history: dict[str, list[list[Any]]] = {}
    for o in OVERSEAS_ETFS:
        q = quotes.get(o["code"])
        if not q:
            continue
        ov_pcts.append(q["pct_chg"])
        if o["market"] == "HK":
            hk_pcts.append(q["pct_chg"])
            session = "港股实时"
            bars = hk_klines.get(o["code"]) or []
            if bars:
                overseas_history[o["code"]] = [[b[0], b[2]] for b in bars]
        else:
            us_pcts.append(q["pct_chg"])
            session = "美股隔夜"
            if o["code"] in us_histories and us_histories[o["code"]]:
                overseas_history[o["code"]] = us_histories[o["code"]]
        overseas_rows.append(
            {
                "code": o["code"],
                "name": o["name"],
                "market": o["market"],
                "session": session,
                "price": q["price"],
                "pct_chg": q["pct_chg"],
                "quote_time": q.get("quote_time", ""),
            }
        )

    # 上市券商景气度代理：沪深两市实时总成交额 + 8只券商ETF/龙头
    sh_amt = round(quotes.get("sh000001", {}).get("turnover_yi", 0.0), 2)
    sz_amt = round(quotes.get("sz399001", {}).get("turnover_yi", 0.0), 2)
    total_a_turnover_yi = round(sh_amt + sz_amt, 2)
    broker_rows = []
    for b in BROKER_PROXIES[2:]:
        q = quotes.get(b["code"])
        if q:
            broker_rows.append({"code": b["code"], "name": b["name"], "price": q["price"], "pct_chg": q["pct_chg"], "turnover_yi": q["turnover_yi"]})
    broker_avg_pct = round(sum(x["pct_chg"] for x in broker_rows) / len(broker_rows), 2) if broker_rows else None
    hs300_pct = quotes.get("sh000300", {}).get("pct_chg")
    broker_alpha = round(broker_avg_pct - hs300_pct, 2) if (broker_avg_pct is not None and hs300_pct is not None) else None

    fund_rows = []
    for f in resolved_funds:
        w_sum, known_w, detail = 0.0, 0.0, []
        for h in f["holdings"]:
            q = quotes.get(h["code"])
            if not q:
                continue
            w_sum += q["pct_chg"] * h["weight"]
            known_w += h["weight"]
            detail.append({"name": h["name"], "weight_pct": round(h["weight"] * 100, 1), "pct_chg": q["pct_chg"]})
        equity_ratio = float(f.get("equity_ratio", 0.9))
        est_pct = round((w_sum / known_w) * equity_ratio, 2) if known_w >= 0.05 else None
        fund_rows.append(
            {
                "fund_code": f["fund_code"],
                "name": f["name"],
                "style": f.get("style", ""),
                "est_pct_chg": est_pct,
                "coverage_pct": round(known_w * 100.0, 1),
                "holdings_source": f["holdings_source"],
                "holdings": detail,
            }
        )

    avg_spread = round(sum(spreads) / len(spreads), 1) if spreads else None
    ov_avg = round(sum(ov_pcts) / len(ov_pcts), 2) if ov_pcts else None
    hk_avg = round(sum(hk_pcts) / len(hk_pcts), 2) if hk_pcts else None
    us_avg = round(sum(us_pcts) / len(us_pcts), 2) if us_pcts else None

    # 情绪合成：仅对有效分量加权归一化
    score_parts: list[tuple[float, float]] = []
    if avg_spread is not None:
        score_parts.append((0.50, max(0.0, min(100.0, 50.0 + avg_spread * 1.5))))
    if hk_avg is not None:
        score_parts.append((0.30, max(0.0, min(100.0, 50.0 + hk_avg * 15.0))))
    if total_a_turnover_yi > 0:
        score_parts.append((0.20, max(0.0, min(100.0, 50.0 + (total_a_turnover_yi - 15000.0) / 10000.0 * 50.0))))

    if score_parts:
        total_w = sum(w for w, _ in score_parts)
        sentiment_score = round(sum(w * v for w, v in score_parts) / total_w, 1)
        sentiment_label = "偏暖/增量特征" if sentiment_score >= 60 else ("偏冷/存量流出" if sentiment_score <= 40 else "中性震荡")
    else:
        sentiment_score = None
        sentiment_label = "行情缺失"

    avg_parkinson = round(sum(v["parkinson_vol_pct"] for v in vol_rows) / len(vol_rows), 2) if vol_rows else 0.0
    hv20_vals = [v["hv20_pct"] for v in vol_rows if v.get("hv20_pct") is not None]
    p20_vals = [v["parkinson20_pct"] for v in vol_rows if v.get("parkinson20_pct") is not None]
    avg_hv20 = round(sum(hv20_vals) / len(hv20_vals), 2) if hv20_vals else None
    avg_parkinson20 = round(sum(p20_vals) / len(p20_vals), 2) if p20_vals else None
    now_dt = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    now_cst = now_dt.strftime("%Y-%m-%d %H:%M:%S CST")

    hist_bundle = build_historical_series(
        etf_klines=etf_klines,
        idx_klines=idx_klines,
        hk_klines=hk_klines,
        sh_turnover_10y=sh_turnover_10y,
        sz_turnover_10y=sz_turnover_10y,
        sh_bars=sh_bars,
        broker_etf_bars=broker_etf_bars,
        live_sentiment_score=sentiment_score,
        live_date=now_dt.strftime("%Y-%m-%d"),
        live_total_turnover_yi=total_a_turnover_yi,
    )

    # 融资买入占两市成交比（用两融最新日期同日成交额严格对齐） + 近10年两融历史曲线
    raw_margin_hist = margin_res.pop("history_raw", []) if isinstance(margin_res, dict) else []
    if margin_res.get("status") == "ok":
        sse_rz_buy = margin_res["sse_latest"].get("rz_buy_yi") or 0.0
        szse_rz_buy = margin_res["szse_latest"].get("rz_buy_yi") or 0.0
        rz_buy_total_yi = round(sse_rz_buy + szse_rz_buy, 2)
        m_raw_d = str(margin_res["sse_latest"].get("date") or margin_res["szse_latest"].get("date") or "")
        m_fmt_d = f"{m_raw_d[:4]}-{m_raw_d[4:6]}-{m_raw_d[6:8]}" if len(m_raw_d) == 8 else m_raw_d
        ref_amt_yi = hist_bundle["turnover_map"].get(m_fmt_d) or total_a_turnover_yi
        rz_buy_ratio_pct = round(rz_buy_total_yi / ref_amt_yi * 100.0, 2) if ref_amt_yi > 0 else None
        margin_res["rz_buy_total_yi"] = rz_buy_total_yi
        margin_res["rz_buy_ratio_pct"] = rz_buy_ratio_pct
        margin_res["rz_buy_ratio_date"] = m_fmt_d
        margin_res["ref_turnover_yi"] = ref_amt_yi
        margin_hist: list[list[Any]] = []
        for d, tot_yi, buy_yi in raw_margin_hist:
            amt_d = hist_bundle["turnover_map"].get(d)
            ratio_d = round(buy_yi / amt_d * 100.0, 2) if (buy_yi is not None and amt_d and amt_d > 0) else None
            margin_hist.append([d, tot_yi, ratio_d])
        if m_fmt_d and margin_res.get("combined_total_yi") is not None:
            pt = [m_fmt_d, margin_res["combined_total_yi"], rz_buy_ratio_pct]
            if margin_hist and margin_hist[-1][0] == m_fmt_d:
                margin_hist[-1] = pt
            elif not margin_hist or m_fmt_d > margin_hist[-1][0]:
                margin_hist.append(pt)
        margin_res["history"] = margin_hist

    # 用实时货基成交补齐今日点
    live_d_iso = now_dt.strftime("%Y-%m-%d")
    money_hist = hist_bundle["money_etf_history"]
    if money_turnover > 0:
        hb_today = round(quotes.get("sh511990", {}).get("turnover_yi", 0.0), 2)
        yh_today = round(quotes.get("sh511880", {}).get("turnover_yi", 0.0), 2)
        m_pt = [live_d_iso, round(money_turnover, 2), hb_today, yh_today]
        if money_hist and money_hist[-1][0] == live_d_iso:
            money_hist[-1] = m_pt
        elif not money_hist or live_d_iso > money_hist[-1][0]:
            money_hist.append(m_pt)

    return {
        "updated_at": now_cst,
        "summary": {
            "sentiment_score": sentiment_score,
            "sentiment_label": sentiment_label,
            "total_a_turnover_yi": total_a_turnover_yi,
            "sh_turnover_yi": sh_amt,
            "sz_turnover_yi": sz_amt,
            "broad_etf_turnover_yi": round(broad_turnover, 2),
            "money_etf_turnover_yi": round(money_turnover, 2),
            "avg_spread_bps": avg_spread,
            "overseas_avg_pct": ov_avg,
            "hk_overseas_avg_pct": hk_avg,
            "us_overseas_avg_pct": us_avg,
            "avg_parkinson_vol_pct": avg_parkinson,
            "avg_hv20_pct": avg_hv20,
            "avg_parkinson20_pct": avg_parkinson20,
        },
        "etf_rows": etf_rows,
        "etf_charts": etf_charts,
        "vol_rows": vol_rows,
        "vol_history": hist_bundle["vol_history"],
        "sentiment_history": hist_bundle["sentiment_history"],
        "money_etf_history": money_hist,
        "hk_index_history": hist_bundle["hk_index_history"],
        "overseas_rows": overseas_rows,
        "overseas_history": overseas_history,
        "broker_proxy": {
            "total_a_turnover_yi": total_a_turnover_yi,
            "sh_turnover_yi": sh_amt,
            "sz_turnover_yi": sz_amt,
            "avg_pct_chg": broker_avg_pct,
            "alpha_vs_hs300_pct": broker_alpha,
            "rz_buy_ratio_pct": margin_res.get("rz_buy_ratio_pct"),
            "rz_buy_ratio_date": margin_res.get("rz_buy_ratio_date"),
            "turnover_pctiles": hist_bundle["turnover_pctiles"],
            "history": hist_bundle["market_history"],
            "items": broker_rows,
        },
        "fund_rows": fund_rows,
        "qvix": qvix_res,
        "margin": margin_res,
        "etf_scale": scale_res,
        "hsgt_postmarket": hsgt_res,
        "macro_money": macro_res,
        "sse_accounts": sse_acc_res,
        "pboc_deposit": pboc_res,
        "amac_private": amac_res,
        "futures_basis": fut_basis_res,
        "monthly_baselines": MONTHLY_BASELINES,
        "live_config": {
            "core_etfs": [
                {
                    "code": e["code"],
                    "name": e["name"],
                    "index_code": e["index_code"],
                    "category": e["category"],
                    "url": e["url"],
                }
                for e in CORE_ETFS
            ],
            "overseas_etfs": [
                {"code": o["code"], "name": o["name"], "market": o["market"]}
                for o in OVERSEAS_ETFS
            ],
            "broker_proxies": [
                {"code": b["code"], "name": b["name"]}
                for b in BROKER_PROXIES
            ],
            "funds": [
                {
                    "fund_code": f["fund_code"],
                    "name": f["name"],
                    "style": f.get("style", ""),
                    "equity_ratio": float(f.get("equity_ratio", 0.9)),
                    "holdings_source": f["holdings_source"],
                    "holdings": [
                        {"code": h["code"], "name": h["name"], "weight": float(h["weight"])}
                        for h in f["holdings"]
                    ],
                }
                for f in resolved_funds
            ],
        },
    }


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>A股停更指标全量云端监控台</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen font-sans">
  <div class="max-w-7xl mx-auto px-4 py-6">
    <div class="flex flex-wrap items-center justify-between gap-4 border-b border-slate-800 pb-4 mb-6">
      <div>
        <h1 class="text-2xl font-bold text-white">A股停更指标全量云端监控台</h1>
        <p class="text-sm text-slate-400 mt-1 flex flex-wrap items-center gap-x-3 gap-y-1">
          <span>底包构建：<span id="updatedAt" class="text-slate-300 font-mono"></span></span>
          <span>盘中实时：<span id="liveUpdatedAt" class="text-emerald-400 font-mono">同步中...</span></span>
          <a href="./data.json" target="_blank" class="text-indigo-400 hover:underline">原始 JSON 接口</a>
        </p>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <div class="flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-slate-900 border border-slate-700 text-xs">
          <span id="liveStatusDot" class="w-2 h-2 rounded-full bg-amber-400 animate-pulse"></span>
          <span class="text-slate-300">自动刷新</span>
          <select id="refreshIntervalSelect" class="bg-slate-950 border border-slate-700 rounded px-1.5 py-0.5 text-[11px] text-slate-200 focus:outline-none">
            <option value="30000">30秒</option>
            <option value="60000" selected>1分钟</option>
            <option value="180000">3分钟</option>
            <option value="300000">5分钟</option>
            <option value="0">暂停</option>
          </select>
          <button type="button" id="btnRefreshNow" class="px-2 py-0.5 rounded bg-indigo-600 hover:bg-indigo-500 text-white text-[11px] transition">立即刷新</button>
        </div>
        <span class="px-3 py-1 rounded-full bg-emerald-500/10 border border-emerald-500/30 text-emerald-300 text-xs">
          前端直连盘中实时 + 盘后全量底包 · 全图支持10年历史拉伸
        </span>
      </div>
    </div>

    <div class="grid grid-cols-2 lg:grid-cols-6 gap-3 mb-6" id="kpiCards"></div>

    <div class="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
      <!-- 1. ETF 盘中折溢价 & 分时/K线量价 -->
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col">
        <div class="flex items-start justify-between gap-2 mb-1">
          <h2 class="text-base font-semibold">1. ETF 盘中 IOPV 折溢价 & 盘后份额追踪</h2>
          <button type="button" data-info="sec1" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0">?</button>
        </div>
        <p class="text-xs text-slate-500 mb-3">点击表格行可切换下方分时/K线量价图（最长支持 10 年拉伸）</p>
        <div class="overflow-x-auto">
          <table class="w-full text-sm text-left">
            <thead class="text-xs text-slate-400 border-b border-slate-800">
              <tr>
                <th class="py-2">标的</th>
                <th class="py-2 text-right">现价</th>
                <th class="py-2 text-right">涨跌幅</th>
                <th class="py-2 text-right">折溢价(bp)</th>
                <th class="py-2 text-right">主动净买</th>
                <th class="py-2 text-right">成交(亿)</th>
                <th class="py-2 pl-2">信号</th>
              </tr>
            </thead>
            <tbody id="etfBody" class="divide-y divide-slate-800/60"></tbody>
          </table>
        </div>
        <div id="scaleBox" class="mt-3 pt-3 border-t border-slate-800 text-xs text-slate-400"></div>
        <div id="holderBox" class="mt-2 pt-2 border-t border-slate-800/60 text-xs text-slate-400"></div>

        <div class="mt-4 pt-3 border-t border-slate-800">
          <div class="flex flex-wrap items-center justify-between gap-2 mb-2">
            <div class="flex items-center gap-1.5 text-xs">
              <span id="etfChartTitle" class="font-semibold text-indigo-300"></span>
              <button type="button" id="btnEtfMin" class="px-2 py-0.5 rounded bg-indigo-600 text-white">分时(现价+IOPV+折溢价)</button>
              <button type="button" id="btnEtfDay" class="px-2 py-0.5 rounded bg-slate-800 text-slate-300 hover:bg-slate-700">日K线(涨跌+净值)</button>
            </div>
            <div class="flex flex-wrap gap-1 text-[11px]" id="etfRangeBtns"></div>
          </div>
          <div id="etfChart" class="w-full h-96"></div>
        </div>
      </div>

      <!-- 2. 中国版 VIX 与宽基滚动波动率 -->
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col">
        <div class="flex items-start justify-between gap-2 mb-1">
          <h2 class="text-base font-semibold">2. 中国版 VIX (50ETF QVIX) 与宽基滚动波动率</h2>
          <button type="button" data-info="sec2" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0">?</button>
        </div>
        <p class="text-xs text-slate-500 mb-3">QVIX 叠加 20日滚动 HV20 / Parkinson20 连续口径，支持切换标的与最长 10 年时间范围拉伸</p>
        <div class="flex flex-wrap items-center justify-between gap-2 mb-2">
          <select id="volTargetSelect" class="bg-slate-950 border border-slate-700 rounded px-2 py-1 text-xs text-slate-200"></select>
          <div class="flex flex-wrap gap-1 text-[11px]" id="volRangeBtns"></div>
        </div>
        <div id="qvixChart" class="w-full h-60 mb-4"></div>
        <table class="w-full text-sm text-left">
          <thead class="text-xs text-slate-400 border-b border-slate-800">
            <tr>
              <th class="py-1.5">宽基ETF</th>
              <th class="py-1.5 text-right">最高 / 最低</th>
              <th class="py-1.5 text-right">日内Parkinson</th>
              <th class="py-1.5 text-right">20日Parkinson</th>
              <th class="py-1.5 text-right">HV20</th>
            </tr>
          </thead>
          <tbody id="volBody" class="divide-y divide-slate-800/60"></tbody>
        </table>
      </div>
    </div>

    <div class="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
      <!-- 3. 北向日频代理 -->
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col">
        <div class="flex items-start justify-between gap-2 mb-1">
          <h2 class="text-base font-semibold">3. 北向日频代理（海外中国 ETF + 港交所盘后成交）</h2>
          <button type="button" data-info="sec3" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0">?</button>
        </div>
        <p class="text-xs text-slate-500 mb-3">覆盖 4 只港股实时 + 5 只美股隔夜中国资产 ETF；下方趋势支持最长 10 年拉伸</p>
        <div class="overflow-x-auto mb-3">
          <table class="w-full text-sm text-left">
            <thead class="text-xs text-slate-400 border-b border-slate-800">
              <tr>
                <th class="py-1.5">标的</th>
                <th class="py-1.5">时段</th>
                <th class="py-1.5 text-right">最新价</th>
                <th class="py-1.5 text-right">涨跌幅</th>
              </tr>
            </thead>
            <tbody id="ovBody" class="divide-y divide-slate-800/60"></tbody>
          </table>
        </div>
        <div id="hsgtBox" class="p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs text-slate-300 mb-3"></div>
        <div class="pt-2 border-t border-slate-800">
          <div class="flex flex-wrap items-center justify-between gap-2 mb-2">
            <div class="flex items-center gap-1.5 text-xs">
              <button type="button" id="btnNorthAmt" class="px-2 py-0.5 rounded bg-indigo-600 text-white">北向成交额/历史净买</button>
              <button type="button" id="btnNorthOv" class="px-2 py-0.5 rounded bg-slate-800 text-slate-300 hover:bg-slate-700">海外ETF归一化走势</button>
            </div>
            <div class="flex flex-wrap gap-1 text-[11px]" id="northRangeBtns"></div>
          </div>
          <div id="northChart" class="w-full h-56"></div>
        </div>
      </div>

      <!-- 4. 上市券商景气度代理 & 公募基金盘中实时估值 -->
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5 flex flex-col">
        <div class="flex items-start justify-between gap-2 mb-2">
          <h2 class="text-base font-semibold">4. 上市券商景气度代理 & 公募基金盘中实时估值</h2>
          <button type="button" data-info="sec4" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0">?</button>
        </div>
        <div class="mb-4">
          <div id="brokerSummary" class="text-xs text-slate-300 bg-slate-950 border border-slate-800 rounded-lg p-2.5 mb-2"></div>
          <div class="overflow-x-auto mb-3">
            <table class="w-full text-sm text-left">
              <thead class="text-xs text-slate-400 border-b border-slate-800">
                <tr><th class="py-1.5">券商代表标的</th><th class="py-1.5 text-right">现价</th><th class="py-1.5 text-right">涨跌幅</th><th class="py-1.5 text-right">成交(亿)</th></tr>
              </thead>
              <tbody id="brokerBody" class="divide-y divide-slate-800/60"></tbody>
            </table>
          </div>
          <div class="flex items-center justify-between gap-2 mb-1.5">
            <span class="text-xs text-slate-400">两市成交额(亿元) vs 证券ETF(512880) 趋势</span>
            <div class="flex gap-1 text-[11px]" id="brokerRangeBtns"></div>
          </div>
          <div id="brokerChart" class="w-full h-44 mb-3"></div>
        </div>
        <div class="border-t border-slate-800 pt-3">
          <div class="flex items-center justify-between mb-2">
            <span class="text-xs font-semibold text-slate-200">公募基金盘中估值追踪（共 <span id="fundCount">0</span> 只）</span>
            <button type="button" data-info="fund" class="info-btn w-4 h-4 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
          </div>
          <div id="fundBox" class="space-y-2 max-h-96 overflow-y-auto pr-1"></div>
        </div>
      </div>
    </div>

    <!-- 5. 宏观低频与盘后口径 -->
    <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
      <div class="flex items-start justify-between gap-2 mb-3">
        <h2 class="text-base font-semibold">5. 宏观低频、期指贴水与盘后口径（两融 / M1-M2 / 开户拆分 / 期指贴水 / 私募 / 存款）</h2>
        <button type="button" data-info="sec5" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0">?</button>
      </div>
      <div id="macroGrid" class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4 text-xs"></div>
    </div>
  </div>

  <!-- 解释弹窗 Modal -->
  <div id="infoModal" class="fixed inset-0 bg-black/70 hidden items-center justify-center z-[60] p-4">
    <div class="bg-slate-900 border border-slate-700 rounded-xl max-w-lg w-full p-5 shadow-2xl">
      <div class="flex items-center justify-between border-b border-slate-800 pb-2.5 mb-3">
        <h3 id="infoModalTitle" class="text-base font-semibold text-white"></h3>
        <button type="button" id="infoModalClose" class="text-slate-400 hover:text-white text-lg leading-none">&times;</button>
      </div>
      <div id="infoModalBody" class="text-sm text-slate-300 space-y-2 leading-relaxed"></div>
    </div>
  </div>

  <!-- 通用历史趋势弹窗 Modal (KPI + 宏观/盘后指标共用) -->
  <div id="trendModal" class="fixed inset-0 bg-black/70 hidden items-center justify-center z-50 p-4">
    <div class="bg-slate-900 border border-slate-700 rounded-xl max-w-4xl w-full p-5 shadow-2xl">
      <div class="flex flex-wrap items-start justify-between gap-2 border-b border-slate-800 pb-3 mb-3">
        <div>
          <div class="flex items-center gap-2">
            <h3 id="trendModalTitle" class="text-base font-semibold text-white"></h3>
            <button type="button" id="trendModalInfoBtn" data-info="" class="info-btn w-5 h-5 rounded-full border border-slate-600 text-slate-300 hover:border-indigo-400 hover:text-indigo-300 text-xs flex items-center justify-center shrink-0" title="指标说明">?</button>
          </div>
          <p id="trendModalSub" class="text-xs text-slate-400 mt-0.5"></p>
        </div>
        <div class="flex flex-wrap items-center gap-2">
          <div class="flex flex-wrap gap-1 text-xs" id="trendSubBtns"></div>
          <div class="flex flex-wrap gap-1 text-xs" id="trendRangeBtns"></div>
          <button type="button" id="trendModalClose" class="ml-2 text-slate-400 hover:text-white text-xl leading-none">&times;</button>
        </div>
      </div>
      <div id="trendChart" class="w-full h-80"></div>
    </div>
  </div>

  <script>
    const DATA = __DATA_JSON__;
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    const cls = (v) => (v === null || v === undefined) ? 'text-slate-400' : (v > 0 ? 'text-rose-400' : (v < 0 ? 'text-emerald-400' : 'text-slate-300'));
    const fmtPct = (v) => (v === null || v === undefined) ? '--' : `${v > 0 ? '+' : ''}${v}%`;
    const fmtSigned = (v, unit = '') => (v === null || v === undefined) ? '--' : `${v > 0 ? '+' : ''}${v}${unit}`;

    const INFO_TEXTS = {
      kpi_sent: {
        title: '增量资金情绪合成（0–100分）',
        body: '<p><b>替代指标：</b>停更的银证转账净流入 & 工行银证转账指数。</p><p><b>计算公式：</b>50% × 宽基ETF实时IOPV折溢价得分 + 30% × 港股中国ETF实时涨跌得分 + 20% × 沪深两市总成交活跃度得分（相对1.5万亿基准）。</p><p><b>信号解读：</b>≥60 偏暖/增量特征；40~60 中性震荡；≤40 偏冷/存量流出。点击卡片可查看最长10年趋势。</p>'
      },
      kpi_turnover: {
        title: '沪深两市总成交额',
        body: '<p><b>替代指标：</b>停更的上市券商月度经营快报核心代理。</p><p><b>计算口径：</b>上证指数成交额(sh000001) + 深证成指成交额(sz399001)，单位亿元（不含北交所）。</p><p><b>解读：</b>直接反映券商经纪业务与市场风险偏好弹性。</p>'
      },
      kpi_spread: {
        title: '宽基平均折溢价(bp)',
        body: '<p><b>替代指标：</b>盘中ETF实时申赎与机构资金流向。</p><p><b>计算公式：</b>优先取 (ETF现价 - 实时IOPV) / IOPV × 10000（1% = 100bp）；IOPV缺失时回退 ETF与对应指数涨跌幅差。</p><p><b>解读：</b>≥ +15bp 常伴随买盘强劲与套利申购；≤ -15bp 常对应抛压与折价赎回。</p>'
      },
      kpi_money: {
        title: '场内货基成交额',
        body: '<p><b>含义：</b>华宝添益(511990) 与 银华日利(511880) 两只场内最大现金蓄水池的总成交额。</p><p><b>解读：</b>放量下跌或大幅折价往往意味着资金流出货基抄底股票；放量溢价则常见于避险或休市前闲置资金停泊。</p>'
      },
      kpi_overseas: {
        title: '港股/美股中国ETF均值',
        body: '<p><b>替代指标：</b>停更的盘中北向资金实时净流入。</p><p><b>口径分离：</b>主值取 4 只港股中国ETF（当日实时交易），副标题标示 5 只美股中国ETF（上一交易日隔夜收盘），避免跨时区混淆。</p>'
      },
      kpi_vol: {
        title: '50ETF QVIX / HV20 / Parkinson20 怎么看',
        body: '<p>三者都用来衡量<b>市场波动有多大 / 有多恐慌</b>（单位都是年化波动率 %，一般 12%~25% 属常态，&gt;30% 偏恐慌）：</p><p><b>1. 50ETF QVIX（看未来预期）：</b>固定采用<b>上交所官方 50ETF 近次月平值期权隐含波动率 (ATM IV)</b> 连续十年口径，反映期权市场的恐慌溢价（替代停更的 iVIX）。抢着买期权避险时它会飙升。</p><p><b>2. HV20（看过去收盘涨跌）：</b>最近 20 个交易日每天<b>收盘价涨跌幅</b>的年化标准差，反映连续收盘趋势有多颠簸，但抓不到盘中深V震荡。</p><p><b>3. Parkinson20（看过去盘中振幅）：</b>最近 20 个交易日每天<b>最高价/最低价</b>估算的年化波动率，专抓盘中冲高回落、长上下影线与日内多空博弈。</p><p><b>组合解读：</b>QVIX 远高于 HV20/Parkinson20 说明期权避险情绪重；Parkinson20 明显高于 HV20 说明盘中扫盘剧烈；三者齐降到低位常对应变盘前的安静期。</p>'
      },
      sec1: {
        title: '1. ETF IOPV 折溢价、主动买卖与持有人结构',
        body: '<p>盘中监控 6 只核心宽基 + 2 只场内货基的实时折溢价(bp)、外盘主动净买占比与成交额；盘后同步上交所与深交所(159915)每日真实份额增减(Δ亿份)，并自动抓取最新定期报告的机构/个人/内部(含联接基金)持有比例。</p><p>下方分时图将<b>ETF 现价（蓝线）</b>与<b>实际参考净值 IOPV（粉线，按跟踪指数分时折算并校准到实时IOPV）</b>同屏叠加，并在中层子图实时绘制每分钟<b>IOPV 折溢价(bp)</b>（红溢绿折），一眼识别盘中申赎套利与机构脉冲；日K线支持最长 10 年拉伸。</p>'
      },
      sec2: {
        title: '2. 中国版 VIX 与宽基滚动波动率',
        body: '<p>固定采用<b>上交所官方 50ETF 期权近次月平值隐含波动率(ATM IV)</b>作为十年连续波动率基准，并与 6 只宽基 ETF 的 <b>HV20</b>（近20日收盘对数收益年化波动率）、<b>Parkinson20</b>（近20日每日最高/最低极值年化波动率）叠加展示，支持 1月~10年 时间轴拉伸。</p><p><b>怎么理解区别：</b>QVIX 反映期权市场对<b>未来</b>的恐慌溢价；HV20 只看最近 20 天<b>收盘价</b>有多颠簸；Parkinson20 只看最近 20 天<b>盘中最高/最低振幅</b>有多猛（收盘平盘但盘中剧震时 Parkinson20 会明显高于 HV20）。</p><p>表内“日内Parkinson”只用今天从开盘以来的高低点估算，盘初会偏低，收盘后才是完整日频口径。</p>'
      },
      sec3: {
        title: '3. 北向日频代理（海外中国ETF + 港交所盘后）',
        body: '<p>涵盖 4 只港股实时 ETF 与 5 只美股隔夜 ETF，并拉取港交所盘后沪股通/深股通成交总额（亿元）及近10年历史轨迹（2024年8月前含官方历史净买额）。</p>'
      },
      sec4: {
        title: '4. 上市券商景气度代理',
        body: '<p>通过沪深两市实时成交额、两市日成交额近1/3/10年历史分位数、T-1 融资买入占两市成交比、以及 2 只券商ETF + 6 只头部券商股的实时涨跌与相对沪深300超额收益，替代停更的上市券商月报。</p>'
      },
      fund: {
        title: '公募基金盘中实时估值',
        body: '<p>通过天天基金自动同步各基金最新季报前十大重仓股（支持 A 股与港股），结合腾讯实时行情按重仓权重归一化后乘以预设股票仓位估算当日净值涨跌幅。</p><p>“覆盖 XX%”表示命中的前十大重仓股占基金净值比例，覆盖越高估值越接近真实持仓。</p>'
      },
      sec5: {
        title: '5. 宏观低频、期指贴水与盘后口径',
        body: '<p>聚合盘后/月度资金面硬口径：沪深两融余额与融资买入占比、央行 M1/M2 与剪刀差、上交所个人/机构月度新开户拆分、四大股指期货实时基差/贴水率（量化私募对冲成本代理）、中基协私募规模基线及央行月度存款变动。</p>'
      },
      m_margin: { title: '沪深两融余额与融资买入占比', body: '<p>取自上交所(stock_margin_sse)与深交所(stock_margin_szse)最新交易日融资融券余额合计（亿元）及较上日增减，并计算同日两市融资买入额占两市总成交额比例，反映杠杆买盘活跃度。</p>' },
      m_money: { title: '央行 M1 / M2 货币供应量', body: '<p>取自央行月度货币供应量统计（macro_china_money_supply）。M1-M2 剪刀差回升通常意味企业活期资金活化、市场流动性预期改善。</p>' },
      m_sse: { title: '上交所月度 A 股新开户（个人/机构拆分）', body: '<p>直连上交所统计月报接口自动同步最新月度 A 股新开户数，并拆分为个人（散户）新开户与机构新开户及年内累计。</p>' },
      m_fut: { title: '股指期货主力贴水率（量化私募生态代理）', body: '<p>通过新浪股指期货连续主力(IF/IH/IC/IM)与现货指数计算基差点数及贴水率（负数表示期货贴水）。其中 IC(中证500) 与 IM(中证1000) 贴水率直接决定量化私募中性策略的对冲成本与指增环境。</p>' },
      m_amac: { title: '私募证券月度规模(AMAC)', body: '<p>直接抓取中基协官网发布的《私募基金管理人登记及私募基金产品备案月报》PDF，提取私募证券投资基金月度存续规模、环比增减及新备案数量/规模（官网暂无新月报时回退基线）。点击卡片可查看历史规模曲线。</p>' },
      m_pboc: { title: '央行住户/其他存款', body: '<p>通过 AKShare macro_rmb_deposit 自动同步最新央行月度人民币存款余额（住户储蓄存款年内累计变化 + 其他存款月度环比），并保留官方金融统计非银存款基线作对照。</p>' },
    };

    const modalEl = document.getElementById('infoModal');
    const openInfo = (key) => {
      const item = INFO_TEXTS[key];
      if (!item) return;
      document.getElementById('infoModalTitle').textContent = item.title;
      document.getElementById('infoModalBody').innerHTML = item.body;
      modalEl.classList.remove('hidden');
      modalEl.classList.add('flex');
    };
    document.getElementById('infoModalClose').onclick = () => { modalEl.classList.add('hidden'); modalEl.classList.remove('flex'); };
    modalEl.onclick = (e) => { if (e.target === modalEl) document.getElementById('infoModalClose').click(); };

    document.addEventListener('click', (e) => {
      const btn = e.target.closest('.info-btn');
      if (btn) {
        e.preventDefault();
        e.stopPropagation();
        if (btn.dataset.info) openInfo(btn.dataset.info);
      }
    }, true);

    const RANGE_OPTS = [
      { id: '1m', label: '1月', days: 22 },
      { id: '3m', label: '3月', days: 66 },
      { id: '1y', label: '1年', days: 250 },
      { id: '3y', label: '3年', days: 750 },
      { id: '5y', label: '5年', days: 1250 },
      { id: '10y', label: '10年', days: 99999 },
    ];
    const MONTHLY_RANGE_OPTS = [
      { id: '1y', label: '1年', days: 12 },
      { id: '3y', label: '3年', days: 36 },
      { id: '5y', label: '5年', days: 60 },
      { id: '10y', label: '全部', days: 99999 },
    ];
    const sliceByDays = (arr, days) => (!arr || !arr.length || days >= arr.length) ? (arr || []) : arr.slice(-days);
    const calcZoomStartPct = (len, days) => (len <= 0 || days >= len) ? 0 : Math.max(0, Math.round((1 - days / len) * 1000) / 10);
    const renderRangeBtns = (containerId, activeId, onPick, opts = RANGE_OPTS) => {
      const el = document.getElementById(containerId);
      el.innerHTML = opts.map(o => `<button type="button" data-r="${o.id}" class="px-1.5 py-0.5 rounded ${o.id === activeId ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-400 hover:text-white'}">${o.label}</button>`).join('');
      el.querySelectorAll('button').forEach(b => b.onclick = () => onPick(b.dataset.r));
    };

    document.getElementById('updatedAt').textContent = DATA.updated_at;
    const liveUpdatedEl = document.getElementById('liveUpdatedAt');
    const liveDotEl = document.getElementById('liveStatusDot');
    liveUpdatedEl.textContent = `${DATA.updated_at} (底包)`;

    const trendModal = document.getElementById('trendModal');
    let trendChartInst = null;
    let activeTrendKey = null;
    let activeTrendRange = '1y';
    let activeTrendSub = 'compare';

    const renderTrendModalChart = () => {
      if (!activeTrendKey || !window.echarts) return;
      if (!trendChartInst) trendChartInst = echarts.init(document.getElementById('trendChart'));
      const titleEl = document.getElementById('trendModalTitle');
      const subEl = document.getElementById('trendModalSub');
      const subBtnsEl = document.getElementById('trendSubBtns');
      const infoBtn = document.getElementById('trendModalInfoBtn');
      if (infoBtn) {
        const hasInfo = Boolean(INFO_TEXTS[activeTrendKey]);
        infoBtn.dataset.info = hasInfo ? activeTrendKey : '';
        infoBtn.classList.toggle('hidden', !hasInfo);
      }
      subBtnsEl.innerHTML = '';

      let rangeOpts = RANGE_OPTS;
      let option = null;

      if (activeTrendKey === 'kpi_sent') {
        titleEl.textContent = '增量资金情绪合成 — 历史变化趋势';
        subEl.textContent = '基于宽基相对指数差 + 港股中国ETF日收益 + 两市量能活跃度重构（当日锚定实时 IOPV 评分）';
        const arr = DATA.sentiment_history || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            grid: { left: 42, right: 16, top: 20, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', min: 0, max: 100, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [{
              name: '情绪合成得分', type: 'line', showSymbol: false, data: arr.map(x => x[1]),
              lineStyle: { color: '#fbbf24', width: 2 }, areaStyle: { color: 'rgba(251,191,36,0.12)' },
              markLine: { silent: true, symbol: 'none', data: [{ yAxis: 60, lineStyle: { color: '#fb7185', type: 'dashed' } }, { yAxis: 40, lineStyle: { color: '#34d399', type: 'dashed' } }] }
            }]
          };
        }
      } else if (activeTrendKey === 'kpi_turnover') {
        titleEl.textContent = '沪深两市总成交额 — 历史趋势';
        subEl.textContent = '沪市 + 深市日成交总额（亿元），当日实时动态更新';
        const arr = (DATA.broker_proxy && DATA.broker_proxy.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            grid: { left: 52, right: 16, top: 24, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v) => v >= 10000 ? (v / 10000).toFixed(1) + '万亿' : v + '亿' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [{ name: '两市总成交(亿)', type: 'bar', data: arr.map(x => x[1]), itemStyle: { color: 'rgba(56,189,248,0.72)' } }]
          };
        }
      } else if (activeTrendKey === 'kpi_spread') {
        titleEl.textContent = '宽基平均折溢价(bp) — 历史代理趋势';
        subEl.textContent = '历史按6只宽基ETF与对应指数日涨跌幅差(bp)重构，当日锚定实时 IOPV 折溢价';
        const arr = (DATA.sentiment_history || []).filter(x => x[2] !== null && x[2] !== undefined);
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            grid: { left: 46, right: 16, top: 24, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value} bp' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [{
              name: '平均折溢价(bp)', type: 'line', showSymbol: false, data: arr.map(x => x[2]),
              lineStyle: { color: '#38bdf8', width: 1.6 },
              markLine: { silent: true, symbol: 'none', data: [{ yAxis: 15, lineStyle: { color: '#fb7185', type: 'dashed' } }, { yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }, { yAxis: -15, lineStyle: { color: '#34d399', type: 'dashed' } }] }
            }]
          };
        }
      } else if (activeTrendKey === 'kpi_money') {
        titleEl.textContent = '场内货基成交额 — 历史趋势';
        subEl.textContent = '华宝添益(511990) + 银华日利(511880) 合计日成交额（亿元），当日实时更新';
        const arr = DATA.money_etf_history || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 48, right: 16, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}亿' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '华宝添益(511990)', type: 'bar', stack: 'm', data: arr.map(x => x[2]), itemStyle: { color: 'rgba(129,140,248,0.75)' } },
              { name: '银华日利(511880)', type: 'bar', stack: 'm', data: arr.map(x => x[3]), itemStyle: { color: 'rgba(56,189,248,0.75)' } }
            ]
          };
        }
      } else if (activeTrendKey === 'kpi_overseas') {
        titleEl.textContent = '港股中国ETF等权趋势 — 北向日频代理';
        subEl.textContent = '4只港股中国ETF(2823/3188/2800/3033.HK)等权净值指数(基期100) 与 日涨跌幅(%)';
        const arr = DATA.hk_index_history || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 46, right: 44, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: [
              { type: 'value', scale: true, name: '等权指数', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { type: 'value', name: '日涨跌%', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}%' }, splitLine: { show: false } }
            ],
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '等权净值指数(基期100)', type: 'line', showSymbol: false, data: arr.map(x => x[1]), lineStyle: { color: '#38bdf8', width: 1.8 } },
              { name: '日均涨跌(%)', type: 'bar', yAxisIndex: 1, data: arr.map(x => ({ value: x[2], itemStyle: { color: x[2] >= 0 ? 'rgba(251,113,133,0.55)' : 'rgba(52,211,153,0.55)' } })) }
            ]
          };
        }
      } else if (activeTrendKey === 'm_margin') {
        titleEl.textContent = '沪深两融余额与融资买入占比 — 历史趋势';
        subEl.textContent = '左轴：两融余额合计（亿元） | 右轴：融资买入额占同日两市成交额比例（%）';
        const arr = (DATA.margin && DATA.margin.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 54, right: 44, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: [
              { type: 'value', scale: true, axisLabel: { color: '#fbbf24', fontSize: 10, formatter: (v) => v >= 10000 ? (v / 10000).toFixed(1) + '万亿' : v + '亿' }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { type: 'value', scale: true, axisLabel: { color: '#38bdf8', fontSize: 10, formatter: '{value}%' }, splitLine: { show: false } }
            ],
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '两融余额(亿元)', type: 'line', showSymbol: false, data: arr.map(x => x[1]), lineStyle: { color: '#fbbf24', width: 1.8 } },
              { name: '融资买入占成交比(%)', type: 'line', yAxisIndex: 1, showSymbol: false, connectNulls: true, data: arr.map(x => x[2]), lineStyle: { color: '#38bdf8', width: 1.3 } }
            ]
          };
        }
      } else if (activeTrendKey === 'm_fut') {
        titleEl.textContent = '股指期货连续主力基差 / 贴水率 — 历史趋势';
        subEl.textContent = '期货连续主力收盘价 - 现货指数（负数代表贴水；IC/IM 贴水率反映量化私募中性对冲成本）';
        const fbHist = (DATA.futures_basis && DATA.futures_basis.history) || {};
        const futKeys = ['compare', 'IF', 'IH', 'IC', 'IM'];
        const futLabels = { compare: '四合约对比(%)', IF: 'IF 沪深300', IH: 'IH 上证50', IC: 'IC 中证500', IM: 'IM 中证1000' };
        subBtnsEl.innerHTML = futKeys.map(k => `<button type="button" data-sub="${k}" class="px-1.5 py-0.5 rounded ${k === activeTrendSub ? 'bg-amber-600 text-white' : 'bg-slate-800 text-slate-400 hover:text-white'}">${futLabels[k]}</button>`).join('');
        subBtnsEl.querySelectorAll('button').forEach(b => b.onclick = () => { activeTrendSub = b.dataset.sub; renderTrendModalChart(); });
        if (activeTrendSub === 'compare') {
          const allDates = Array.from(new Set(['IF', 'IH', 'IC', 'IM'].flatMap(k => (fbHist[k] || []).map(x => x[0])))).sort();
          if (allDates.length) {
            const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
            const startPct = calcZoomStartPct(allDates.length, opt.days);
            const colors = { IF: '#38bdf8', IH: '#a78bfa', IC: '#fbbf24', IM: '#fb7185' };
            option = {
              animation: false,
              tooltip: { trigger: 'axis' },
              legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
              grid: { left: 46, right: 16, top: 28, bottom: 48 },
              xAxis: { type: 'category', data: allDates, axisLabel: { color: '#94a3b8', fontSize: 10 } },
              yAxis: { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
              dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
              series: ['IF', 'IH', 'IC', 'IM'].map(k => {
                const mp = Object.fromEntries((fbHist[k] || []).map(x => [x[0], x[2]]));
                return {
                  name: futLabels[k] + ' 贴水率%', type: 'line', showSymbol: false, connectNulls: true,
                  data: allDates.map(d => mp[d] ?? null), lineStyle: { color: colors[k], width: 1.5 },
                  markLine: k === 'IF' ? { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }] } : undefined
                };
              })
            };
          }
        } else {
          const arr = fbHist[activeTrendSub] || [];
          if (arr.length) {
            const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
            const startPct = calcZoomStartPct(arr.length, opt.days);
            option = {
              animation: false,
              tooltip: { trigger: 'axis' },
              legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
              grid: { left: 48, right: 44, top: 28, bottom: 48 },
              xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
              yAxis: [
                { type: 'value', axisLabel: { color: '#fbbf24', fontSize: 10, formatter: '{value}点' }, splitLine: { lineStyle: { color: '#1e293b' } } },
                { type: 'value', axisLabel: { color: '#38bdf8', fontSize: 10, formatter: '{value}%' }, splitLine: { show: false } }
              ],
              dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
              series: [
                { name: '基差(点)', type: 'bar', data: arr.map(x => ({ value: x[1], itemStyle: { color: x[1] >= 0 ? 'rgba(251,113,133,0.6)' : 'rgba(52,211,153,0.6)' } })) },
                { name: '贴水率(%)', type: 'line', yAxisIndex: 1, showSymbol: false, data: arr.map(x => x[2]), lineStyle: { color: '#38bdf8', width: 1.5 }, markLine: { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }] } }
              ]
            };
          }
        }
      } else if (activeTrendKey === 'm_money') {
        rangeOpts = MONTHLY_RANGE_OPTS;
        titleEl.textContent = '央行货币供应量 (M1 / M2 同比与剪刀差) — 月度趋势';
        subEl.textContent = 'M1-M2 剪刀差回升通常意味企业活期资金活化、风险偏好改善';
        const arr = (DATA.macro_money && DATA.macro_money.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[1];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 44, right: 16, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: 'M2 同比(%)', type: 'line', showSymbol: false, data: arr.map(x => x[1]), lineStyle: { color: '#38bdf8', width: 1.8 } },
              { name: 'M1 同比(%)', type: 'line', showSymbol: false, data: arr.map(x => x[2]), lineStyle: { color: '#fbbf24', width: 1.8 } },
              { name: 'M1-M2 剪刀差(%)', type: 'bar', data: arr.map(x => ({ value: x[3], itemStyle: { color: (x[3] ?? 0) >= 0 ? 'rgba(251,113,133,0.5)' : 'rgba(52,211,153,0.5)' } })) }
            ]
          };
        }
      } else if (activeTrendKey === 'm_sse') {
        rangeOpts = MONTHLY_RANGE_OPTS;
        titleEl.textContent = '上交所月度 A 股新开户 — 个人/机构拆分趋势';
        subEl.textContent = '个人投资者新开户（散户入场温度）与机构新开户（万户）月度轨迹';
        const arr = (DATA.sse_accounts && DATA.sse_accounts.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[3];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 46, right: 44, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: [
              { type: 'value', name: '个人/总计(万户)', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { type: 'value', name: '机构(万户)', nameTextStyle: { color: '#fb7185', fontSize: 9 }, axisLabel: { color: '#fb7185', fontSize: 10 }, splitLine: { show: false } }
            ],
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: 'A股总开户(万户)', type: 'bar', data: arr.map(x => x[1]), itemStyle: { color: 'rgba(56,189,248,0.55)' } },
              { name: '个人新开户(万户)', type: 'line', showSymbol: false, connectNulls: true, data: arr.map(x => x[2]), lineStyle: { color: '#fbbf24', width: 1.5 } },
              { name: '机构新开户(万户)', type: 'line', yAxisIndex: 1, showSymbol: false, connectNulls: true, data: arr.map(x => x[3]), lineStyle: { color: '#fb7185', width: 1.6 } }
            ]
          };
        }
      } else if (activeTrendKey === 'm_amac') {
        rangeOpts = MONTHLY_RANGE_OPTS;
        titleEl.textContent = '中基协私募证券投资基金月度规模 — 历史趋势';
        subEl.textContent = '左轴：存续私募证券规模（万亿元） | 右轴：当月新备案规模（亿元）';
        const arr = (DATA.amac_private && DATA.amac_private.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[3];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 48, right: 48, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: [
              { type: 'value', scale: true, name: '存续规模(万亿)', nameTextStyle: { color: '#38bdf8', fontSize: 9 }, axisLabel: { color: '#38bdf8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { type: 'value', name: '新备案(亿元)', nameTextStyle: { color: '#fbbf24', fontSize: 9 }, axisLabel: { color: '#fbbf24', fontSize: 10 }, splitLine: { show: false } }
            ],
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '私募证券存续(万亿)', type: 'line', showSymbol: true, data: arr.map(x => x[1]), lineStyle: { color: '#38bdf8', width: 2 }, areaStyle: { color: 'rgba(56,189,248,0.12)' } },
              { name: '月度新备案(亿元)', type: 'bar', yAxisIndex: 1, data: arr.map(x => x[5]), itemStyle: { color: 'rgba(251,191,36,0.65)' } }
            ]
          };
        }
      } else if (activeTrendKey === 'm_pboc') {
        rangeOpts = MONTHLY_RANGE_OPTS;
        titleEl.textContent = '央行人民币住户存款 / 其他存款 — 月度趋势';
        subEl.textContent = '左轴：住户储蓄存款余额（万亿元） | 右轴：含非银其他存款余额（万亿元）';
        const arr = (DATA.pboc_deposit && DATA.pboc_deposit.history) || [];
        if (arr.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[3];
          const startPct = calcZoomStartPct(arr.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 48, right: 48, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: [
              { type: 'value', scale: true, name: '住户存款(万亿)', nameTextStyle: { color: '#34d399', fontSize: 9 }, axisLabel: { color: '#34d399', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { type: 'value', scale: true, name: '其他存款(万亿)', nameTextStyle: { color: '#fbbf24', fontSize: 9 }, axisLabel: { color: '#fbbf24', fontSize: 10 }, splitLine: { show: false } }
            ],
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '住户存款(万亿)', type: 'line', showSymbol: true, data: arr.map(x => x[1]), lineStyle: { color: '#34d399', width: 2 } },
              { name: '其他存款(含非银,万亿)', type: 'line', yAxisIndex: 1, showSymbol: true, data: arr.map(x => x[2]), lineStyle: { color: '#fbbf24', width: 2 } }
            ]
          };
        }
      } else if (activeTrendKey === 'kpi_vol') {
        titleEl.textContent = '50ETF QVIX (SSE ATM IV) 与宽基滚动波动率 — 历史趋势';
        subEl.textContent = '固定单一数据源：上交所 50ETF 近次月平值期权隐含波动率(ATM IV) vs 6只宽基ETF均值 HV20 / Parkinson20';
        const qArr = (DATA.qvix && DATA.qvix.history) || [];
        const rollArr = (DATA.vol_history && DATA.vol_history.avg) || [];
        const qMap = Object.fromEntries(qArr.map(x => [x[0], x[1]]));
        const rMap = Object.fromEntries(rollArr.map(x => [x[0], [x[1], x[2]]]));
        const dates = Array.from(new Set([...qArr.map(x => x[0]), ...rollArr.map(x => x[0])])).sort();
        if (dates.length) {
          const opt = rangeOpts.find(o => o.id === activeTrendRange) || rangeOpts[2];
          const startPct = calcZoomStartPct(dates.length, opt.days);
          option = {
            animation: false,
            tooltip: { trigger: 'axis' },
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 } },
            grid: { left: 42, right: 16, top: 28, bottom: 48 },
            xAxis: { type: 'category', data: dates, axisLabel: { color: '#94a3b8', fontSize: 10 } },
            yAxis: { type: 'value', scale: true, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            dataZoom: [{ type: 'inside', start: startPct, end: 100 }, { type: 'slider', bottom: 4, height: 20, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 10 } }],
            series: [
              { name: '50ETF QVIX (SSE ATM IV)', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => qMap[d] ?? null), lineStyle: { color: '#fb7185', width: 1.8 } },
              { name: '宽基均值 HV20', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => rMap[d] ? rMap[d][0] : null), lineStyle: { color: '#38bdf8', width: 1.5 } },
              { name: '宽基均值 Parkinson20', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => rMap[d] ? rMap[d][1] : null), lineStyle: { color: '#fbbf24', width: 1.3, type: 'dashed' } }
            ]
          };
        }
      }

      if (option) {
        trendChartInst.setOption(option, true);
      } else {
        trendChartInst.clear();
        trendChartInst.setOption({
          title: { text: '暂无该指标历史序列（等待下一次构建同步）', left: 'center', top: 'middle', textStyle: { color: '#64748b', fontSize: 13 } }
        }, true);
      }
      renderRangeBtns('trendRangeBtns', activeTrendRange, (r) => { activeTrendRange = r; renderTrendModalChart(); }, rangeOpts);
    };

    const openTrendModal = (key, defaultRange = '1y') => {
      activeTrendKey = key;
      activeTrendRange = defaultRange;
      if (key === 'm_fut') activeTrendSub = 'compare';
      trendModal.classList.remove('hidden');
      trendModal.classList.add('flex');
      setTimeout(() => {
        renderTrendModalChart();
        trendChartInst && trendChartInst.resize();
      }, 20);
    };

    const renderKpis = () => {
      const s = DATA.summary;
      const qvixText = DATA.qvix.latest ? DATA.qvix.latest.close : '待同步';
      const hv20Text = s.avg_hv20_pct !== null && s.avg_hv20_pct !== undefined ? `${s.avg_hv20_pct}%` : '--';
      const qvixSub = DATA.qvix.latest ? `QVIX(${DATA.qvix.latest.date}) · P20 ${s.avg_parkinson20_pct ?? '--'}%` : '20日滚动波动率代理';
      const kpiDefs = [
        { title: '增量资金情绪合成', val: s.sentiment_score ?? '--', sub: `${s.sentiment_label} · 点击看趋势 ↗`, color: 'text-amber-400', info: 'kpi_sent', trendKey: 'kpi_sent', trendRange: '3m', accent: 'border-amber-500/40 hover:border-amber-400' },
        { title: '沪深两市总成交', val: `${s.total_a_turnover_yi}亿`, sub: `沪 ${s.sh_turnover_yi} · 深 ${s.sz_turnover_yi} · 趋势 ↗`, color: 'text-white', info: 'kpi_turnover', trendKey: 'kpi_turnover', trendRange: '1y', accent: 'border-slate-800 hover:border-indigo-400/70' },
        { title: '宽基平均折溢价', val: s.avg_spread_bps !== null ? `${s.avg_spread_bps} bp` : '--', sub: `宽基 ${s.broad_etf_turnover_yi} 亿 · 趋势 ↗`, color: cls(s.avg_spread_bps), info: 'kpi_spread', trendKey: 'kpi_spread', trendRange: '3m', accent: 'border-slate-800 hover:border-indigo-400/70' },
        { title: '场内货基成交', val: `${s.money_etf_turnover_yi}亿`, sub: '蓄水池资金 · 点击看趋势 ↗', color: 'text-indigo-400', info: 'kpi_money', trendKey: 'kpi_money', trendRange: '1y', accent: 'border-slate-800 hover:border-indigo-400/70' },
        { title: '港股中国ETF实时', val: fmtPct(s.hk_overseas_avg_pct), sub: `美股隔夜 ${fmtPct(s.us_overseas_avg_pct)} · 趋势 ↗`, color: cls(s.hk_overseas_avg_pct), info: 'kpi_overseas', trendKey: 'kpi_overseas', trendRange: '1y', accent: 'border-slate-800 hover:border-indigo-400/70' },
        { title: 'QVIX / 宽基HV20', val: `${qvixText} / ${hv20Text}`, sub: `${qvixSub} · 趋势 ↗`, color: 'text-rose-400', info: 'kpi_vol', trendKey: 'kpi_vol', trendRange: '1y', accent: 'border-slate-800 hover:border-indigo-400/70' },
      ];
      document.getElementById('kpiCards').innerHTML = kpiDefs.map(c => `
        <div ${c.trendKey ? `data-trend="${c.trendKey}" data-range="${c.trendRange}"` : ''} class="kpi-card relative bg-slate-900 border ${c.accent} ${c.trendKey ? 'cursor-pointer transition' : ''} rounded-xl p-3.5">
          <button type="button" data-info="${c.info}" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
          <div class="text-xs text-slate-400 pr-5">${esc(c.title)}</div>
          <div class="text-xl font-bold mt-1 font-mono ${c.color}">${esc(c.val)}</div>
          <div class="text-[11px] text-slate-400 mt-1 leading-tight">${esc(c.sub)}</div>
        </div>
      `).join('');
      document.querySelectorAll('#kpiCards .kpi-card[data-trend]').forEach(el => {
        el.onclick = (e) => {
          if (e.target.closest('.info-btn, a, button')) return;
          openTrendModal(el.dataset.trend, el.dataset.range || '1y');
        };
      });
    };
    renderKpis();

    // 1. ETF 表格 + 分时/K线量价图
    let activeEtfCode = DATA.etf_rows.length ? DATA.etf_rows[0].code : 'sh510300';
    let activeEtfMode = 'minute'; // 'minute' | 'day'
    let activeEtfRange = '1y';
    const etfChartInst = window.echarts ? echarts.init(document.getElementById('etfChart')) : null;
    const minuteFetchedAt = {};

    const renderEtfTable = () => {
      document.getElementById('etfBody').innerHTML = DATA.etf_rows.map(r => `
        <tr data-code="${esc(r.code)}" class="cursor-pointer transition ${r.code === activeEtfCode ? 'bg-indigo-950/50' : 'hover:bg-slate-800/40'}">
          <td class="py-1.5"><span class="text-indigo-300 font-medium">${esc(r.name)}</span> <a href="${esc(r.url)}" target="_blank" onclick="event.stopPropagation()" class="text-[10px] text-slate-500 hover:text-indigo-400">↗</a></td>
          <td class="py-1.5 text-right font-mono">${r.price}</td>
          <td class="py-1.5 text-right font-mono ${cls(r.pct_chg)}">${fmtPct(r.pct_chg)}</td>
          <td class="py-1.5 text-right font-mono ${cls(r.spread_bps)}" title="${esc(r.spread_method)}">${r.spread_bps ?? '--'}</td>
          <td class="py-1.5 text-right font-mono ${cls(r.active_buy_ratio_pct)}">${fmtPct(r.active_buy_ratio_pct)}</td>
          <td class="py-1.5 text-right font-mono">${r.turnover_yi}</td>
          <td class="py-1.5 pl-2 text-xs text-slate-400">${esc(r.flow_hint)}</td>
        </tr>
      `).join('');
      document.querySelectorAll('#etfBody tr').forEach(tr => {
        tr.onclick = () => {
          activeEtfCode = tr.dataset.code;
          renderEtfTable();
          renderEtfChart();
          if (activeEtfMode === 'minute' && Date.now() - (minuteFetchedAt[activeEtfCode] || 0) > 25000) {
            refreshActiveEtfMinute().catch(() => {});
          }
        };
      });
    };

    let dayBaseClose = 1;
    let dayBarsRef = [];
    let isUpdatingEtfZoom = false;

    const calcDayAxes = (bars, sIdx, eIdx) => {
      const s0 = Math.max(0, Math.min(bars.length - 1, sIdx));
      const e0 = Math.max(s0, Math.min(bars.length - 1, eIdx));
      const baseClose = s0 > 0 ? bars[s0 - 1][2] : bars[s0][1];
      let lo = Infinity, hi = -Infinity;
      for (let i = s0; i <= e0; i++) {
        if (bars[i][4] < lo) lo = bars[i][4];
        if (bars[i][3] > hi) hi = bars[i][3];
      }
      const pad = Math.max((hi - lo) * 0.08, hi * 0.005);
      const vMin = +(Math.max(0.0001, lo - pad)).toFixed(4);
      const vMax = +(hi + pad).toFixed(4);
      const pMin = +((vMin / baseClose - 1) * 100).toFixed(2);
      const pMax = +((vMax / baseClose - 1) * 100).toFixed(2);
      return { baseClose, vMin, vMax, pMin, pMax };
    };

    if (etfChartInst) {
      etfChartInst.on('datazoom', () => {
        if (activeEtfMode !== 'day' || !dayBarsRef.length || isUpdatingEtfZoom) return;
        const opt = etfChartInst.getOption();
        const dz = (opt.dataZoom && opt.dataZoom[0]) || {};
        const n = dayBarsRef.length;
        const sIdx = dz.startValue !== undefined ? dz.startValue : Math.floor(((dz.start ?? 0) / 100) * (n - 1));
        const eIdx = dz.endValue !== undefined ? dz.endValue : Math.ceil(((dz.end ?? 100) / 100) * (n - 1));
        const ax = calcDayAxes(dayBarsRef, sIdx, eIdx);
        dayBaseClose = ax.baseClose;
        isUpdatingEtfZoom = true;
        etfChartInst.setOption({
          yAxis: [{ min: ax.pMin, max: ax.pMax }, { min: ax.vMin, max: ax.vMax }],
          series: [{ data: dayBarsRef.map(b => +((b[2] / ax.baseClose - 1) * 100).toFixed(2)) }]
        });
        isUpdatingEtfZoom = false;
      });
    }

    const renderEtfChart = () => {
      if (!etfChartInst) return;
      const pack = (DATA.etf_charts || {})[activeEtfCode];
      if (!pack) return;
      document.getElementById('etfChartTitle').textContent = pack.name;
      document.getElementById('btnEtfMin').className = `px-2 py-0.5 rounded ${activeEtfMode === 'minute' ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-300 hover:bg-slate-700'}`;
      document.getElementById('btnEtfDay').className = `px-2 py-0.5 rounded ${activeEtfMode === 'day' ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-300 hover:bg-slate-700'}`;
      document.getElementById('etfRangeBtns').style.display = activeEtfMode === 'day' ? 'flex' : 'none';

      if (activeEtfMode === 'minute') {
        const bars = (pack.minute && pack.minute.bars) || [];
        if (!bars.length) {
          etfChartInst.clear();
          return;
        }
        const prevClose = pack.prev_close > 0 ? pack.prev_close : bars[0][1];
        const pcts = bars.map(b => +((b[1] - prevClose) / prevClose * 100).toFixed(2));
        const avgPcts = bars.map(b => +((b[2] - prevClose) / prevClose * 100).toFixed(2));
        const hasIopv = bars.some(b => b.length >= 6 && b[4] !== null && b[4] !== undefined);
        const iopvPcts = hasIopv ? bars.map(b => (b.length >= 6 && b[4] != null) ? +((b[4] - prevClose) / prevClose * 100).toFixed(2) : null) : [];
        const allP = pcts.concat(avgPcts).concat(iopvPcts.filter(x => x !== null));
        const rawMin = Math.min(...allP, -0.05);
        const rawMax = Math.max(...allP, 0.05);
        const pad = Math.max((rawMax - rawMin) * 0.12, 0.05);
        const pMin = +(rawMin - pad).toFixed(2);
        const pMax = +(rawMax + pad).toFixed(2);
        const vMin = +(prevClose * (1 + pMin / 100)).toFixed(4);
        const vMax = +(prevClose * (1 + pMax / 100)).toFixed(4);
        const times = bars.map(b => b[0]);

        const tooltipFmt = (params) => {
          const idx = params[0]?.dataIndex ?? 0;
          const b = bars[idx];
          if (!b) return '';
          const iopvLine = (b.length >= 6 && b[4] != null)
            ? `<br/>实际净值(IOPV): <b style="color:#f472b6">${b[4]}</b> (${iopvPcts[idx] >= 0 ? '+' : ''}${iopvPcts[idx]}%)<br/>盘中折溢价: <b style="color:${b[5] >= 0 ? '#fb7185' : '#34d399'}">${b[5] >= 0 ? '+' : ''}${b[5]} bp</b>`
            : '';
          return `${b[0]}<br/>现价: <b>${b[1]}</b> (<span style="color:${pcts[idx] >= 0 ? '#fb7185' : '#34d399'}">${pcts[idx] >= 0 ? '+' : ''}${pcts[idx]}%</span>)${iopvLine}<br/>均价: ${b[2]} (${avgPcts[idx] >= 0 ? '+' : ''}${avgPcts[idx]}%)<br/>分钟成交: ${b[3]}万`;
        };

        if (hasIopv) {
          const spreadsBp = bars.map(b => (b.length >= 6 && b[5] != null) ? b[5] : null);
          const spreadData = spreadsBp.map(v => v === null ? null : ({ value: v, itemStyle: { color: v >= 0 ? 'rgba(251,113,133,0.78)' : 'rgba(52,211,153,0.78)' } }));
          etfChartInst.setOption({
            animation: false,
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 12, itemHeight: 8 },
            tooltip: { trigger: 'axis', axisPointer: { type: 'cross' }, formatter: tooltipFmt },
            axisPointer: { link: [{ xAxisIndex: 'all' }] },
            grid: [
              { left: 50, right: 50, top: 26, height: '42%' },
              { left: 50, right: 50, top: '54%', height: '20%' },
              { left: 50, right: 50, top: '80%', height: '13%' }
            ],
            xAxis: [
              { type: 'category', data: times, axisLabel: { show: false }, axisLine: { lineStyle: { color: '#334155' } } },
              { type: 'category', gridIndex: 1, data: times, axisLabel: { show: false }, axisLine: { lineStyle: { color: '#334155' } } },
              { type: 'category', gridIndex: 2, data: times, axisLabel: { color: '#94a3b8', fontSize: 10 }, axisLine: { lineStyle: { color: '#334155' } } }
            ],
            yAxis: [
              { name: '涨跌%', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, min: pMin, max: pMax, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v) => v.toFixed(2) + '%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { name: '净值/价', nameTextStyle: { color: '#38bdf8', fontSize: 9 }, min: vMin, max: vMax, axisLabel: { color: '#38bdf8', fontSize: 10, formatter: (v) => v.toFixed(3) }, splitLine: { show: false } },
              { gridIndex: 1, splitNumber: 2, name: '折溢价bp', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 9 }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { gridIndex: 2, splitNumber: 2, axisLabel: { color: '#64748b', fontSize: 9, formatter: '{value}万' }, splitLine: { show: false } }
            ],
            series: [
              { name: 'ETF现价', type: 'line', yAxisIndex: 0, showSymbol: false, data: pcts, lineStyle: { color: '#38bdf8', width: 1.6 }, markLine: { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }] } },
              { name: '实际净值(IOPV)', type: 'line', yAxisIndex: 0, showSymbol: false, connectNulls: true, data: iopvPcts, lineStyle: { color: '#f472b6', width: 1.6 } },
              { name: '分时均价', type: 'line', yAxisIndex: 0, showSymbol: false, data: avgPcts, lineStyle: { color: '#fbbf24', width: 1, type: 'dashed' } },
              { name: '折溢价(bp)', type: 'bar', xAxisIndex: 1, yAxisIndex: 2, data: spreadData, markLine: { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }] } },
              { name: '成交额(万)', type: 'bar', xAxisIndex: 2, yAxisIndex: 3, data: bars.map(b => b[3]), itemStyle: { color: '#6366f1' } }
            ]
          }, true);
        } else {
          etfChartInst.setOption({
            animation: false,
            legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 12, itemHeight: 8 },
            tooltip: { trigger: 'axis', axisPointer: { type: 'cross' }, formatter: tooltipFmt },
            axisPointer: { link: [{ xAxisIndex: 'all' }] },
            grid: [{ left: 50, right: 50, top: 26, height: '52%' }, { left: 50, right: 50, top: '80%', height: '14%' }],
            xAxis: [
              { type: 'category', data: times, axisLabel: { show: false }, axisLine: { lineStyle: { color: '#334155' } } },
              { type: 'category', gridIndex: 1, data: times, axisLabel: { color: '#94a3b8', fontSize: 10 }, axisLine: { lineStyle: { color: '#334155' } } }
            ],
            yAxis: [
              { name: '涨跌%', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, min: pMin, max: pMax, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v) => v.toFixed(2) + '%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
              { name: '净值/价', nameTextStyle: { color: '#38bdf8', fontSize: 9 }, min: vMin, max: vMax, axisLabel: { color: '#38bdf8', fontSize: 10, formatter: (v) => v.toFixed(3) }, splitLine: { show: false } },
              { gridIndex: 1, splitNumber: 2, axisLabel: { color: '#64748b', fontSize: 9, formatter: '{value}万' }, splitLine: { show: false } }
            ],
            series: [
              { name: 'ETF现价', type: 'line', yAxisIndex: 0, showSymbol: false, data: pcts, lineStyle: { color: '#38bdf8', width: 1.6 }, markLine: { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#64748b', type: 'dashed' } }] } },
              { name: '分时均价', type: 'line', yAxisIndex: 0, showSymbol: false, data: avgPcts, lineStyle: { color: '#fbbf24', width: 1, type: 'dashed' } },
              { name: '成交额(万)', type: 'bar', xAxisIndex: 1, yAxisIndex: 2, data: bars.map(b => b[3]), itemStyle: { color: '#6366f1' } }
            ]
          }, true);
        }
      } else {
        const bars = pack.daily || [];
        dayBarsRef = bars;
        if (!bars.length) {
          etfChartInst.clear();
          return;
        }
        const opt = RANGE_OPTS.find(o => o.id === activeEtfRange) || RANGE_OPTS[2];
        const startPct = calcZoomStartPct(bars.length, opt.days);
        const sIdx = Math.max(0, bars.length - opt.days);
        const ax = calcDayAxes(bars, sIdx, bars.length - 1);
        dayBaseClose = ax.baseClose;

        const dates = bars.map(b => b[0]);
        const kdata = bars.map(b => [b[1], b[2], b[4], b[3]]); // [open, close, low, high]
        const vols = bars.map((b) => ({ value: b[5], itemStyle: { color: b[2] >= b[1] ? '#fb7185' : '#34d399' } }));
        etfChartInst.setOption({
          animation: false,
          tooltip: {
            trigger: 'axis',
            axisPointer: { type: 'cross' },
            formatter: (params) => {
              const idx = params[0]?.dataIndex ?? 0;
              const b = bars[idx];
              if (!b) return '';
              const prevC = idx > 0 ? bars[idx - 1][2] : b[1];
              const dayPct = prevC > 0 ? ((b[2] - prevC) / prevC * 100).toFixed(2) : '0.00';
              const cumPct = dayBaseClose > 0 ? ((b[2] / dayBaseClose - 1) * 100).toFixed(2) : '0.00';
              return `${b[0]}<br/>收盘净值: <b>${b[2]}</b> (日涨跌 ${dayPct >= 0 ? '+' : ''}${dayPct}%)<br/>区间累计: <b style="color:${cumPct >= 0 ? '#fb7185' : '#34d399'}">${cumPct >= 0 ? '+' : ''}${cumPct}%</b><br/>开/高/低: ${b[1]} / ${b[3]} / ${b[4]}<br/>成交量: ${b[5]} 万手`;
            }
          },
          axisPointer: { link: [{ xAxisIndex: 'all' }] },
          grid: [{ left: 50, right: 50, top: 22, height: '46%' }, { left: 50, right: 50, top: '70%', height: '13%' }],
          xAxis: [
            { type: 'category', data: dates, axisLabel: { show: false }, axisLine: { lineStyle: { color: '#334155' } } },
            { type: 'category', gridIndex: 1, data: dates, axisLabel: { color: '#94a3b8', fontSize: 10 }, axisLine: { lineStyle: { color: '#334155' } } }
          ],
          yAxis: [
            { name: '区间涨跌%', nameTextStyle: { color: '#94a3b8', fontSize: 9 }, min: ax.pMin, max: ax.pMax, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: (v) => v.toFixed(1) + '%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
            { name: '净值/价', nameTextStyle: { color: '#fbbf24', fontSize: 9 }, min: ax.vMin, max: ax.vMax, axisLabel: { color: '#fbbf24', fontSize: 10, formatter: (v) => v.toFixed(3) }, splitLine: { show: false } },
            { gridIndex: 1, splitNumber: 2, axisLabel: { color: '#64748b', fontSize: 9, formatter: '{value}万手' }, splitLine: { show: false } }
          ],
          dataZoom: [
            { type: 'inside', xAxisIndex: [0, 1], start: startPct, end: 100 },
            { type: 'slider', xAxisIndex: [0, 1], bottom: 2, height: 18, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 9 } }
          ],
          series: [
            { name: '区间涨跌%', type: 'line', yAxisIndex: 0, showSymbol: false, lineStyle: { opacity: 0 }, data: bars.map(b => +((b[2] / ax.baseClose - 1) * 100).toFixed(2)), markLine: { silent: true, symbol: 'none', data: [{ yAxis: 0, lineStyle: { color: '#475569', type: 'dashed' } }] } },
            { name: '日K(前复权)', type: 'candlestick', yAxisIndex: 1, data: kdata, itemStyle: { color: '#fb7185', color0: '#34d399', borderColor: '#fb7185', borderColor0: '#34d399' } },
            { name: '成交量(万手)', type: 'bar', xAxisIndex: 1, yAxisIndex: 2, data: vols }
          ]
        }, true);
      }
      renderRangeBtns('etfRangeBtns', activeEtfRange, (r) => { activeEtfRange = r; renderEtfChart(); });
    };

    document.getElementById('btnEtfMin').onclick = () => { activeEtfMode = 'minute'; renderEtfChart(); };
    document.getElementById('btnEtfDay').onclick = () => { activeEtfMode = 'day'; renderEtfChart(); };
    renderEtfTable();
    renderEtfChart();

    document.getElementById('scaleBox').innerHTML = DATA.etf_scale.status === 'ok'
      ? `最新交易所份额(亿份${DATA.etf_scale.sse_stat_date ? ' · 沪 ' + esc(DATA.etf_scale.sse_stat_date) : ''}${DATA.etf_scale.szse_stat_date ? ' / 深 ' + esc(DATA.etf_scale.szse_stat_date) : ''})：` + DATA.etf_scale.items.map(x => {
          const deltaHtml = x.delta_shares_yi !== null && x.delta_shares_yi !== undefined
            ? ` <span class="${cls(x.delta_shares_yi)}">(${fmtSigned(x.delta_shares_yi)})</span>`
            : '';
          return `<span class="mr-3 inline-block text-slate-200">${esc(x.name)} <b class="font-mono">${x.shares_yi ?? '--'}</b>${deltaHtml}</span>`;
        }).join('')
      : '盘后 ETF 精确份额待 AKShare 同步。';

    const holders = (DATA.etf_scale && DATA.etf_scale.holders) || [];
    document.getElementById('holderBox').innerHTML = holders.length
      ? `定期报告持有人结构(机构占比 · 较上期变化)：` + holders.map(h => {
          const dHtml = h.delta_inst_pct !== null && h.delta_inst_pct !== undefined
            ? ` <span class="${cls(h.delta_inst_pct)}">(${fmtSigned(h.delta_inst_pct, '%')})</span>`
            : '';
          return `<span class="mr-3 inline-block text-slate-300" title="报告期 ${esc(h.report_date)} | 个人 ${h.retail_pct ?? '--'}% | 内部/联接 ${h.internal_pct ?? '--'}%">${esc(h.name)} <b class="font-mono text-sky-300">${h.inst_pct ?? '--'}%</b>${dHtml}</span>`;
        }).join('')
      : '定期报告持有人结构待同步。';

    // 2. QVIX + 10年滚动波动率图表
    let activeVolTarget = 'avg';
    let activeVolRange = '1y';
    const volChartInst = window.echarts ? echarts.init(document.getElementById('qvixChart')) : null;
    const volSelectEl = document.getElementById('volTargetSelect');
    volSelectEl.innerHTML = `<option value="avg">6只宽基ETF均值 (vs 50ETF QVIX)</option>` +
      DATA.vol_rows.map(v => `<option value="${esc(v.code)}">${esc(v.name)} (vs 50ETF QVIX)</option>`).join('');
    volSelectEl.onchange = () => { activeVolTarget = volSelectEl.value; renderVolChart(); };

    const renderVolChart = () => {
      if (!volChartInst) return;
      const vh = DATA.vol_history || {};
      const rollArr = activeVolTarget === 'avg' ? (vh.avg || []) : ((vh.by_code || {})[activeVolTarget] || []);
      const qArr = (DATA.qvix && DATA.qvix.history) || [];
      const qMap = Object.fromEntries(qArr.map(x => [x[0], x[1]]));
      const rMap = Object.fromEntries(rollArr.map(x => [x[0], [x[1], x[2]]]));
      const dates = Array.from(new Set([...qArr.map(x => x[0]), ...rollArr.map(x => x[0])])).sort();
      if (!dates.length) return;
      const opt = RANGE_OPTS.find(o => o.id === activeVolRange) || RANGE_OPTS[2];
      const startPct = calcZoomStartPct(dates.length, opt.days);
      volChartInst.setOption({
        animation: false,
        tooltip: { trigger: 'axis' },
        legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 12, itemHeight: 8 },
        grid: { left: 40, right: 14, top: 26, bottom: 44 },
        xAxis: { type: 'category', data: dates, axisLabel: { color: '#94a3b8', fontSize: 10 } },
        yAxis: { type: 'value', scale: true, axisLabel: { color: '#94a3b8', fontSize: 10, formatter: '{value}%' }, splitLine: { lineStyle: { color: '#1e293b' } } },
        dataZoom: [
          { type: 'inside', start: startPct, end: 100 },
          { type: 'slider', bottom: 4, height: 18, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 9 } }
        ],
        series: [
          { name: '50ETF QVIX', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => qMap[d] ?? null), lineStyle: { color: '#fb7185', width: 1.8 } },
          { name: 'HV20', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => rMap[d] ? rMap[d][0] : null), lineStyle: { color: '#38bdf8', width: 1.5 } },
          { name: 'Parkinson20', type: 'line', showSymbol: false, connectNulls: true, data: dates.map(d => rMap[d] ? rMap[d][1] : null), lineStyle: { color: '#fbbf24', width: 1.3, type: 'dashed' } },
        ]
      }, true);
      renderRangeBtns('volRangeBtns', activeVolRange, (r) => { activeVolRange = r; renderVolChart(); });
    };
    renderVolChart();

    const renderVolTable = () => {
      document.getElementById('volBody').innerHTML = DATA.vol_rows.map(v => `
        <tr>
          <td class="py-1.5 font-medium">${esc(v.name)}</td>
          <td class="py-1.5 text-right font-mono text-xs text-slate-300">${v.high} / ${v.low}</td>
          <td class="py-1.5 text-right font-mono">${v.parkinson_vol_pct}%</td>
          <td class="py-1.5 text-right font-mono text-amber-300">${v.parkinson20_pct !== null && v.parkinson20_pct !== undefined ? v.parkinson20_pct + '%' : '--'}</td>
          <td class="py-1.5 text-right font-mono text-rose-300">${v.hv20_pct !== null && v.hv20_pct !== undefined ? v.hv20_pct + '%' : '--'}</td>
        </tr>
      `).join('');
    };
    renderVolTable();

    // 3. 北向日频代理 + 10年趋势
    const renderOverseasTable = () => {
      document.getElementById('ovBody').innerHTML = DATA.overseas_rows.map(o => `
        <tr>
          <td class="py-1.5 font-medium">${esc(o.name)}</td>
          <td class="py-1.5 text-xs ${o.market === 'HK' ? 'text-sky-400' : 'text-slate-400'}">${esc(o.session)}</td>
          <td class="py-1.5 text-right font-mono">${o.price}</td>
          <td class="py-1.5 text-right font-mono ${cls(o.pct_chg)}">${fmtPct(o.pct_chg)}</td>
        </tr>
      `).join('');
    };
    renderOverseasTable();

    const hsgt = DATA.hsgt_postmarket;
    if (hsgt.status === 'ok') {
      const n = hsgt.north_latest || {};
      const h = hsgt.hgt_latest || {};
      const sz = hsgt.sgt_latest || {};
      document.getElementById('hsgtBox').innerHTML = `
        <div class="font-semibold text-slate-200 mb-1">港交所盘后沪深股通成交总额（${esc(n.date || h.date || '')}）</div>
        <div>北向总成交：<b class="text-amber-300 font-mono">${n.deal_amt_yi ?? '--'} 亿</b>（较上日 <span class="${cls(n.delta_amt_yi)} font-mono">${fmtSigned(n.delta_amt_yi, '亿')}</span>）</div>
        <div class="text-slate-400 mt-0.5">沪股通 ${h.deal_amt_yi ?? '--'} 亿（领涨: ${esc(h.lead_stock || '--')}） | 深股通 ${sz.deal_amt_yi ?? '--'} 亿（领涨: ${esc(sz.lead_stock || '--')}）</div>
      `;
    } else {
      document.getElementById('hsgtBox').innerHTML = `<b>港交所官方月报：</b><a href="https://www.hkex.com.hk/mutual-market/stock-connect/statistics/historical-monthly?sc_lang=zh-HK" target="_blank" class="text-indigo-400 underline">查看 HKEX 沪深股通统计</a>（当前盘后接口降级）。`;
    }

    let activeNorthMode = 'amt'; // 'amt' | 'ov'
    let activeNorthRange = '1y';
    const northChartInst = window.echarts ? echarts.init(document.getElementById('northChart')) : null;
    const renderNorthChart = () => {
      if (!northChartInst) return;
      document.getElementById('btnNorthAmt').className = `px-2 py-0.5 rounded ${activeNorthMode === 'amt' ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-300 hover:bg-slate-700'}`;
      document.getElementById('btnNorthOv').className = `px-2 py-0.5 rounded ${activeNorthMode === 'ov' ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-300 hover:bg-slate-700'}`;

      if (activeNorthMode === 'amt') {
        const arr = (hsgt && hsgt.history) || [];
        if (!arr.length) return;
        const opt = RANGE_OPTS.find(o => o.id === activeNorthRange) || RANGE_OPTS[2];
        const startPct = calcZoomStartPct(arr.length, opt.days);
        northChartInst.setOption({
          animation: false,
          tooltip: { trigger: 'axis' },
          legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 12, itemHeight: 8 },
          grid: { left: 48, right: 44, top: 26, bottom: 44 },
          xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 10 } },
          yAxis: [
            { type: 'value', name: '成交(亿)', nameTextStyle: { color: '#64748b', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
            { type: 'value', name: '净买(亿)', nameTextStyle: { color: '#64748b', fontSize: 9 }, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { show: false } }
          ],
          dataZoom: [
            { type: 'inside', start: startPct, end: 100 },
            { type: 'slider', bottom: 4, height: 18, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 9 } }
          ],
          series: [
            { name: '北向成交额(亿)', type: 'bar', data: arr.map(x => x[1]), itemStyle: { color: 'rgba(56,189,248,0.65)' } },
            { name: '历史净买额(24.08前)', type: 'line', yAxisIndex: 1, showSymbol: false, data: arr.map(x => x[2]), lineStyle: { color: '#fbbf24', width: 1.5 } }
          ]
        }, true);
      } else {
        const ovHist = DATA.overseas_history || {};
        const pickCodes = ['hk02823', 'hk03188', 'hk03033', 'usASHR', 'usKWEB'].filter(c => (ovHist[c] || []).length > 0);
        if (!pickCodes.length) return;
        const opt = RANGE_OPTS.find(o => o.id === activeNorthRange) || RANGE_OPTS[2];
        const dates = Array.from(new Set(pickCodes.flatMap(c => ovHist[c].map(x => x[0])))).sort();
        const slicedDates = sliceByDays(dates, opt.days);
        const baseDate = slicedDates[0] || dates[0];
        const nameMap = Object.fromEntries(DATA.overseas_rows.map(o => [o.code, o.name]));
        const colors = ['#38bdf8', '#fbbf24', '#c084fc', '#fb7185', '#34d399'];
        const series = pickCodes.map((code, idx) => {
          const mp = Object.fromEntries(ovHist[code].map(x => [x[0], x[1]]));
          const baseVal = mp[baseDate] || ovHist[code].find(x => x[0] >= baseDate)?.[1] || ovHist[code][0][1];
          return {
            name: nameMap[code] || code,
            type: 'line',
            showSymbol: false,
            connectNulls: true,
            data: dates.map(d => (mp[d] && baseVal) ? Math.round((mp[d] / baseVal) * 1000) / 10 : null),
            lineStyle: { color: colors[idx % colors.length], width: 1.5 }
          };
        });
        const startPct = calcZoomStartPct(dates.length, opt.days);
        northChartInst.setOption({
          animation: false,
          tooltip: { trigger: 'axis' },
          legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 10, itemHeight: 8 },
          grid: { left: 44, right: 14, top: 28, bottom: 44 },
          xAxis: { type: 'category', data: dates, axisLabel: { color: '#94a3b8', fontSize: 10 } },
          yAxis: { type: 'value', scale: true, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
          dataZoom: [
            { type: 'inside', start: startPct, end: 100 },
            { type: 'slider', bottom: 4, height: 18, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 9 } }
          ],
          series
        }, true);
      }
      renderRangeBtns('northRangeBtns', activeNorthRange, (r) => { activeNorthRange = r; renderNorthChart(); });
    };
    document.getElementById('btnNorthAmt').onclick = () => { activeNorthMode = 'amt'; renderNorthChart(); };
    document.getElementById('btnNorthOv').onclick = () => { activeNorthMode = 'ov'; renderNorthChart(); };
    renderNorthChart();

    // 4. 上市券商代理 + 趋势 + 7只公募基金
    const renderBrokerSection = () => {
      const bp = DATA.broker_proxy;
      const pctiles = bp.turnover_pctiles || {};
      const rzRatioTxt = bp.rz_buy_ratio_pct !== null && bp.rz_buy_ratio_pct !== undefined
        ? ` · 融资买入占比 <b class="text-amber-300 font-mono">${bp.rz_buy_ratio_pct}%</b>(${esc(bp.rz_buy_ratio_date || '')})`
        : '';
      document.getElementById('brokerSummary').innerHTML = `
        <div>两市实时成交：<b class="text-amber-300 font-mono">${bp.total_a_turnover_yi} 亿</b>（沪 ${bp.sh_turnover_yi}亿 / 深 ${bp.sz_turnover_yi}亿）${rzRatioTxt}</div>
        <div class="text-slate-400 mt-0.5">
          券商8标的均值 <b class="${cls(bp.avg_pct_chg)} font-mono">${fmtPct(bp.avg_pct_chg)}</b> · 相对沪深300 <b class="${cls(bp.alpha_vs_hs300_pct)} font-mono">${fmtPct(bp.alpha_vs_hs300_pct)}</b>
          · 成交额分位：近1年 <b class="text-sky-300">${pctiles.pctile_1y ?? '--'}%</b> / 近3年 <b class="text-sky-300">${pctiles.pctile_3y ?? '--'}%</b> / 近10年 <b class="text-sky-300">${pctiles.pctile_10y ?? '--'}%</b>
        </div>
      `;
      document.getElementById('brokerBody').innerHTML = bp.items.map(b => `
        <tr>
          <td class="py-1 font-medium">${esc(b.name)}</td>
          <td class="py-1 text-right font-mono">${b.price}</td>
          <td class="py-1 text-right font-mono ${cls(b.pct_chg)}">${fmtPct(b.pct_chg)}</td>
          <td class="py-1 text-right font-mono">${b.turnover_yi}</td>
        </tr>
      `).join('');
    };
    renderBrokerSection();

    let activeBrokerRange = '3y';
    const brokerChartInst = window.echarts ? echarts.init(document.getElementById('brokerChart')) : null;
    const renderBrokerChart = () => {
      if (!brokerChartInst) return;
      const arr = (DATA.broker_proxy && DATA.broker_proxy.history) || [];
      if (!arr.length) return;
      const opt = RANGE_OPTS.find(o => o.id === activeBrokerRange) || RANGE_OPTS[3];
      const startPct = calcZoomStartPct(arr.length, opt.days);
      brokerChartInst.setOption({
        animation: false,
        tooltip: { trigger: 'axis' },
        legend: { top: 0, textStyle: { color: '#cbd5e1', fontSize: 10 }, itemWidth: 10, itemHeight: 8 },
        grid: { left: 48, right: 38, top: 24, bottom: 40 },
        xAxis: { type: 'category', data: arr.map(x => x[0]), axisLabel: { color: '#94a3b8', fontSize: 9 } },
        yAxis: [
          { type: 'value', axisLabel: { color: '#94a3b8', fontSize: 9, formatter: (v) => v >= 10000 ? (v / 10000).toFixed(1) + '万亿' : v + '亿' }, splitLine: { lineStyle: { color: '#1e293b' } } },
          { type: 'value', scale: true, axisLabel: { color: '#fb7185', fontSize: 9 }, splitLine: { show: false } }
        ],
        dataZoom: [
          { type: 'inside', start: startPct, end: 100 },
          { type: 'slider', bottom: 2, height: 16, start: startPct, end: 100, textStyle: { color: '#94a3b8', fontSize: 9 } }
        ],
        series: [
          { name: '两市成交额(亿元)', type: 'bar', data: arr.map(x => x[1]), itemStyle: { color: 'rgba(56,189,248,0.45)' } },
          { name: '证券ETF(512880)', type: 'line', yAxisIndex: 1, showSymbol: false, data: arr.map(x => x[2]), lineStyle: { color: '#fb7185', width: 1.5 } }
        ]
      }, true);
      renderRangeBtns('brokerRangeBtns', activeBrokerRange, (r) => { activeBrokerRange = r; renderBrokerChart(); });
    };
    renderBrokerChart();

    const renderFunds = () => {
      document.getElementById('fundCount').textContent = DATA.fund_rows.length;
      document.getElementById('fundBox').innerHTML = DATA.fund_rows.map(f => `
        <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
          <div class="flex justify-between items-center gap-2">
            <div>
              <span class="font-medium text-sm">${esc(f.name)} (${esc(f.fund_code)})</span>
              ${f.style ? `<span class="ml-1.5 px-1.5 py-0.5 rounded bg-slate-800 text-[10px] text-indigo-300">${esc(f.style)}</span>` : ''}
              <div class="text-[11px] text-slate-500 mt-0.5">${esc(f.holdings_source)} · 前十重仓覆盖 ${f.coverage_pct}%</div>
            </div>
            <span class="text-lg font-bold font-mono ${cls(f.est_pct_chg)} shrink-0">${fmtPct(f.est_pct_chg)}</span>
          </div>
          <div class="text-[11px] text-slate-400 mt-1.5 flex flex-wrap gap-x-2 gap-y-1">
            ${f.holdings.map(h => `<span>${esc(h.name)}(${h.weight_pct}%) <b class="${cls(h.pct_chg)}">${fmtPct(h.pct_chg)}</b></span>`).join(' · ')}
          </div>
        </div>
      `).join('');
    };
    renderFunds();

    // 5. 宏观低频与盘后口径（每卡带 ? 解释 + 点击看历史曲线）
    const b = DATA.monthly_baselines;
    const mg = DATA.margin;
    const mm = DATA.macro_money;
    const sseAcc = DATA.sse_accounts || b.sse_new_accounts;
    const pboc = DATA.pboc_deposit || {};
    const pbocBase = pboc.baseline_nonbank || b.pboc_nonbank_deposit;
    const amac = DATA.amac_private || b.amac_private_securities;
    const fb = DATA.futures_basis || {};
    const marginHtml = mg.status === 'ok'
      ? `<div>最新合计：<b class="text-amber-300 font-mono">${mg.combined_total_yi ?? '--'} 亿</b>（<span class="${cls(mg.combined_delta_yi)} font-mono">${fmtSigned(mg.combined_delta_yi, '亿')}</span>）</div>
         <div class="text-slate-400 mt-0.5">沪 ${mg.sse_latest.total_balance_yi ?? '--'}亿(${esc(mg.sse_latest.date || '')}) · 深 ${mg.szse_latest.total_balance_yi ?? '--'}亿(${esc(mg.szse_latest.date || '')})</div>
         <div class="text-slate-400 mt-0.5">两市融资买入：<b class="text-sky-300 font-mono">${mg.rz_buy_total_yi ?? '--'}亿</b>（占同日成交 <b class="text-amber-300">${mg.rz_buy_ratio_pct ?? '--'}%</b>）</div>`
      : `<div>暂未同步到最新两融数据</div>`;
    const moneyHtml = (mm.status === 'ok' && mm.latest)
      ? `<div>${esc(mm.latest.month)}: M2 <b class="text-sky-300 font-mono">${mm.latest.m2_trillion} 万亿</b>（同比 ${fmtPct(mm.latest.m2_yoy)}）</div>
         <div class="text-slate-400 mt-0.5">M1 ${mm.latest.m1_trillion} 万亿（同比 ${fmtPct(mm.latest.m1_yoy)} · 剪刀差 <span class="${cls(mm.latest.m1_m2_scissors)}">${fmtSigned(mm.latest.m1_m2_scissors, '%')}</span>）</div>`
      : `<div>暂未同步到央行 M1/M2 数据</div>`;
    const sseSplitHtml = (sseAcc.a_person_wan !== null && sseAcc.a_person_wan !== undefined)
      ? `<div class="text-slate-400 mt-0.5">拆分：个人 <b class="text-sky-300 font-mono">${sseAcc.a_person_wan}万</b>（年内 ${sseAcc.ytd_person_wan ?? '--'}万） · 机构 <b class="text-rose-300 font-mono">${sseAcc.a_org_wan ?? '--'}万</b>（年内 ${sseAcc.ytd_org_wan ?? '--'}万）</div>`
      : '';
    const futHtml = (fb.status === 'ok' && fb.items && fb.items.length)
      ? fb.items.map(it => `<div class="flex justify-between"><span>${esc(it.label)} (${it.futures_price})</span><span class="font-mono ${cls(it.basis_pct)}">${fmtSigned(it.basis_pts, '点')} (${fmtPct(it.basis_pct)})</span></div>`).join('')
      : `<div>暂未同步期指连续主力基差</div>`;
    const pbocHtml = pboc.status === 'ok'
      ? `<div>${esc(pboc.month)} 住户存款 <b class="text-emerald-300 font-mono">${pboc.household_deposit_trillion} 万亿</b>（年内 <span class="font-mono">${fmtSigned(pboc.household_ytd_delta_trillion, '万亿')}</span>）</div>
         <div class="text-slate-400 mt-0.5">其他存款 ${pboc.other_deposit_trillion} 万亿（环比 <span class="${cls(pboc.other_mom_delta_trillion)}">${fmtSigned(pboc.other_mom_delta_trillion, '万亿')}</span> · ${esc(pboc.other_mom_pct)}） · 非银基线 +${pbocBase.nonbank_deposit_trillion}万亿</div>`
      : `<div>${esc(pbocBase.period)}: 非银新增 <b class="text-emerald-300">+${pbocBase.nonbank_deposit_trillion} 万亿</b>（住户 +${pbocBase.household_deposit_trillion} 万亿）</div>`;
    const amacMomTxt = (amac.mom_securities_trillion !== null && amac.mom_securities_trillion !== undefined) ? `环比 ${fmtSigned(amac.mom_securities_trillion, ' 万亿')}` : '';
    const amacNewTxt = (amac.new_filed_count !== null && amac.new_filed_count !== undefined) ? `新备案 ${amac.new_filed_count} 只` : '';
    const amacMeta = [amacMomTxt, amacNewTxt].filter(Boolean).join('，');

    document.getElementById('macroGrid').innerHTML = `
      <div data-macro-trend="m_margin" data-range="1y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_margin" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">沪深两融余额与融资占比 <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        ${marginHtml}
        <a href="https://data.eastmoney.com/rzrq/" target="_blank" onclick="event.stopPropagation()" class="text-indigo-400 underline mt-1 inline-block">东方财富两融</a>
      </div>
      <div data-macro-trend="m_money" data-range="3y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_money" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">央行货币供应量(M1 / M2) <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        ${moneyHtml}
        <a href="https://data.eastmoney.com/cjsj/hbgyl.html" target="_blank" onclick="event.stopPropagation()" class="text-indigo-400 underline mt-1 inline-block">央行货币供应</a>
      </div>
      <div data-macro-trend="m_sse" data-range="10y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_sse" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">上交所月度 A 股新开户 <span class="text-[10px] text-emerald-400 font-normal">[${esc(sseAcc.source || '基线')}]</span> <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        <div>${esc(sseAcc.latest_month)}: <b class="text-amber-300">${sseAcc.a_share_wan} 万户</b>（年内累计 ${sseAcc.ytd_a_share_wan} 万户）</div>
        ${sseSplitHtml}
        <a href="${esc(sseAcc.source_url)}" target="_blank" onclick="event.stopPropagation()" class="text-indigo-400 underline mt-1 inline-block">上交所月报</a>
      </div>
      <div data-macro-trend="m_fut" data-range="1y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_fut" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">股指期货基差/贴水率(量化代理) <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        <div class="space-y-0.5">${futHtml}</div>
      </div>
      <div data-macro-trend="m_amac" data-range="10y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_amac" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">私募证券月度规模 <span class="text-[10px] text-emerald-400 font-normal">[${esc(amac.source || '基线')}]</span> <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        <div>${esc(amac.latest_month)}: <b class="text-sky-300">${amac.securities_trillion} 万亿</b>${amacMeta ? `（${esc(amacMeta)}）` : ''}</div>
        <a href="${esc(amac.source_url)}" target="_blank" onclick="event.stopPropagation()" class="text-indigo-400 underline mt-1 inline-block">中基协月报</a>
      </div>
      <div data-macro-trend="m_pboc" data-range="10y" class="macro-card cursor-pointer hover:border-indigo-400/70 transition relative p-3 rounded-lg bg-slate-950 border border-slate-800">
        <button type="button" data-info="m_pboc" class="info-btn absolute top-2.5 right-2.5 w-4 h-4 rounded-full border border-slate-600 text-slate-400 hover:border-indigo-400 hover:text-indigo-300 text-[10px] flex items-center justify-center">?</button>
        <div class="font-semibold text-slate-200 mb-1 pr-5">央行住户/其他存款 <span class="text-[10px] text-emerald-400 font-normal">[${esc(pboc.status === 'ok' ? '自动同步' : '基线')}]</span> <span class="text-[10px] text-indigo-300 font-normal">· 曲线 ↗</span></div>
        ${pbocHtml}
        <a href="${esc(pbocBase.source_url)}" target="_blank" onclick="event.stopPropagation()" class="text-indigo-400 underline mt-1 inline-block">央行金融统计报告</a>
      </div>
    `;

    document.querySelectorAll('#macroGrid .macro-card[data-macro-trend]').forEach(el => {
      el.onclick = (e) => {
        if (e.target.closest('.info-btn, a, button')) return;
        openTrendModal(el.dataset.macroTrend, el.dataset.range || '1y');
      };
    });

    // 通用趋势弹窗事件绑定
    document.getElementById('trendModalClose').onclick = () => { trendModal.classList.add('hidden'); trendModal.classList.remove('flex'); };
    trendModal.onclick = (e) => { if (e.target === trendModal) document.getElementById('trendModalClose').click(); };

    window.addEventListener('resize', () => {
      [etfChartInst, volChartInst, northChartInst, brokerChartInst, trendChartInst].forEach(c => c && c.resize());
    });

    // =========================================================================
    // 前端盘中实时自动刷新引擎（直连腾讯行情 qt.gtimg.cn + 分时 web.ifzq.gtimg.cn）
    // =========================================================================
    const safeFloat = (val, def = null) => {
      if (val === null || val === undefined || val === '') return def;
      const n = Number(val);
      return Number.isFinite(n) ? n : def;
    };

    const parseQuoteDate = (qtStr) => {
      const s = String(qtStr || '').trim();
      let m = s.match(/^(\\d{4})(\\d{2})(\\d{2})/);
      if (m) return `${m[1]}-${m[2]}-${m[3]}`;
      m = s.match(/^(\\d{4})[-/](\\d{2})[-/](\\d{2})/);
      if (m) return `${m[1]}-${m[2]}-${m[3]}`;
      return '';
    };

    const decodeGBK = (buf) => {
      try {
        return new TextDecoder('gbk').decode(buf);
      } catch (_) {
        return new TextDecoder('utf-8').decode(buf);
      }
    };

    const calcLatestRolling20 = (bars) => {
      const w = 20;
      const n = bars.length;
      if (n < w + 1) return [null, null];
      const ln2_4 = 4 * Math.log(2);
      const start = n - w;
      const rets = [];
      let pSum = 0;
      for (let i = start; i < n; i++) {
        const prevC = bars[i - 1][2];
        const c = bars[i][2];
        const h = bars[i][3];
        const l = bars[i][4];
        rets.push((prevC > 0 && c > 0) ? Math.log(c / prevC) : 0);
        if (h >= l && l > 0) {
          const lr = Math.log(h / l);
          pSum += (lr * lr) / ln2_4;
        }
      }
      const meanR = rets.reduce((a, b) => a + b, 0) / w;
      const varR = rets.reduce((a, r) => a + (r - meanR) * (r - meanR), 0) / (w - 1);
      const hv20 = +(Math.sqrt(varR * 252) * 100).toFixed(2);
      const park20 = +(Math.sqrt((pSum / w) * 252) * 100).toFixed(2);
      return [hv20, park20];
    };

    const upsertDailySeries = (arr, dateStr, item) => {
      if (!dateStr || !Array.isArray(arr)) return;
      if (arr.length && arr[arr.length - 1][0] === dateStr) {
        arr[arr.length - 1] = item;
      } else if (!arr.length || dateStr > arr[arr.length - 1][0]) {
        arr.push(item);
      }
    };

    const fetchTencentQuotesJS = async (codes) => {
      const clean = Array.from(new Set(codes.filter(Boolean)));
      const out = {};
      const chunks = [];
      for (let i = 0; i < clean.length; i += 40) chunks.push(clean.slice(i, i + 40));
      const texts = await Promise.all(chunks.map(async (chunk) => {
        const resp = await fetch(`https://qt.gtimg.cn/q=${chunk.join(',')}&_=${Date.now()}`, { cache: 'no-store' });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        return decodeGBK(await resp.arrayBuffer());
      }));
      for (const text of texts) {
        for (const line of text.trim().split(/\\r?\\n/)) {
          const eqIdx = line.indexOf('=');
          if (eqIdx < 0 || !line.includes('~')) continue;
          const code = line.slice(0, eqIdx).replace(/^v_/, '').trim();
          const raw = line.slice(eqIdx + 1).trim().replace(/^"+|";?$/g, '').replace(/"+$/, '');
          const f = raw.split('~');
          if (f.length < 38) continue;
          const price = safeFloat(f[3], 0) ?? 0;
          const prevClose = safeFloat(f[4], 0) ?? 0;
          const open = safeFloat(f[5], price) ?? price;
          const volLots = safeFloat(f[6], 0) ?? 0;
          let pct = safeFloat(f[32], null);
          if (pct === null) {
            pct = (price > 0 && prevClose > 0) ? ((price - prevClose) / prevClose) * 100 : 0;
          }
          const high = safeFloat(f[33], price) ?? price;
          const low = safeFloat(f[34], price) ?? price;
          const turnoverRaw = safeFloat(f[37], 0) ?? 0;
          const isOverseas = code.startsWith('hk') || code.startsWith('us');
          const turnoverYi = isOverseas ? +(turnoverRaw / 1e8).toFixed(2) : +(turnoverRaw / 10000).toFixed(2);
          const iopvRaw = f.length > 78 && f[78] ? safeFloat(f[78], null) : null;
          const iopvPremRaw = f.length > 77 && f[77] ? safeFloat(f[77], null) : null;
          const prevNavRaw = f.length > 81 && f[81] ? safeFloat(f[81], null) : null;
          const outerVol = safeFloat(f[7], 0) ?? 0;
          const innerVol = safeFloat(f[8], 0) ?? 0;
          const totIo = outerVol + innerVol;
          const activeBuyRatioPct = totIo > 0 ? +(((outerVol - innerVol) / totIo) * 100).toFixed(1) : null;
          out[code] = {
            price: +price.toFixed(4),
            prev_close: +prevClose.toFixed(4),
            prev_nav: (prevNavRaw !== null && prevNavRaw > 0) ? +prevNavRaw.toFixed(4) : null,
            open: +open.toFixed(4),
            vol_wan_lots: +(volLots / 10000).toFixed(2),
            pct_chg: +pct.toFixed(2),
            high: +high.toFixed(4),
            low: +low.toFixed(4),
            turnover_yi: turnoverYi,
            active_buy_ratio_pct: activeBuyRatioPct,
            iopv: (iopvRaw !== null && iopvRaw > 0) ? +iopvRaw.toFixed(4) : null,
            iopv_premium_pct: iopvPremRaw !== null ? +iopvPremRaw.toFixed(2) : null,
            quote_time: f[30] || '',
          };
        }
      }
      return out;
    };

    const fetchTencentMinuteJS = async (code) => {
      const resp = await fetch(`https://web.ifzq.gtimg.cn/appstock/app/minute/query?code=${encodeURIComponent(code)}&_=${Date.now()}`, { cache: 'no-store' });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const payload = await resp.json();
      const node = ((payload.data || {})[code] || {}).data || {};
      const rawDate = String(node.date || '');
      const fmtDate = rawDate.length === 8 ? `${rawDate.slice(0, 4)}-${rawDate.slice(4, 6)}-${rawDate.slice(6, 8)}` : rawDate;
      const bars = [];
      let prevAmt = 0;
      for (const row of (node.data || [])) {
        const parts = String(row).trim().split(/\\s+/);
        if (parts.length < 4) continue;
        const hhmm = parts[0].length >= 4 ? `${parts[0].slice(0, 2)}:${parts[0].slice(2, 4)}` : parts[0];
        const price = safeFloat(parts[1], null);
        const cumVol = safeFloat(parts[2], 0) ?? 0;
        const cumAmt = safeFloat(parts[3], 0) ?? 0;
        if (price === null || price <= 0) continue;
        const avgP = cumVol > 0 ? +(cumAmt / (cumVol * 100)).toFixed(4) : +price.toFixed(4);
        const deltaWan = +(Math.max(0, cumAmt - prevAmt) / 10000).toFixed(2);
        prevAmt = cumAmt;
        bars.push([hhmm, +price.toFixed(4), avgP, deltaWan]);
      }
      return { date: fmtDate, bars };
    };

    const attachMinuteIopvJS = (etfMin, idxMin, prevNav, idxPrevClose, liveIopv) => {
      const bars = (etfMin?.bars || []).map(b => b.slice(0, 4));
      if (!bars.length || !idxMin || !prevNav || prevNav <= 0 || !idxPrevClose || idxPrevClose <= 0) {
        return { date: etfMin?.date || '', bars };
      }
      if (etfMin?.date && idxMin?.date && etfMin.date !== idxMin.date) {
        return { date: etfMin.date, bars };
      }
      const idxMap = {};
      for (const b of (idxMin.bars || [])) {
        if (b.length >= 2 && b[1] > 0) idxMap[b[0]] = b[1];
      }
      const rawIopvs = [];
      let lastRaw = null;
      let lastIp = null;
      for (const b of bars) {
        let ip = idxMap[b[0]];
        if (ip && ip > 0) {
          lastIp = ip;
        } else if (lastIp && lastIp > 0) {
          ip = lastIp;
        }
        if (ip && ip > 0) {
          const v = prevNav * (ip / idxPrevClose);
          rawIopvs.push(v);
          lastRaw = v;
        } else {
          rawIopvs.push(null);
        }
      }
      let driftRatio = 1.0;
      if (liveIopv && liveIopv > 0 && lastRaw && lastRaw > 0) {
        const cand = liveIopv / lastRaw;
        if (Math.abs(cand - 1.0) < 0.03) driftRatio = cand;
      }
      const n = bars.length;
      const outBars = bars.map((b, i) => {
        const rv = rawIopvs[i];
        if (rv && rv > 0) {
          const factor = 1.0 + (driftRatio - 1.0) * (i / Math.max(1, n - 1));
          const iopvV = +(rv * factor).toFixed(4);
          const spreadBp = +(((b[1] - iopvV) / iopvV) * 10000).toFixed(1);
          return [b[0], b[1], b[2], b[3], iopvV, spreadBp];
        }
        return b;
      });
      return { date: etfMin?.date || '', bars: outBars };
    };

    const fetchEtfMinutePackJS = async (code) => {
      const pack = (DATA.etf_charts || {})[code];
      const idxCode = pack?.index_code || '';
      const [minData, idxMinData] = await Promise.all([
        fetchTencentMinuteJS(code),
        idxCode ? fetchTencentMinuteJS(idxCode).catch(() => null) : Promise.resolve(null),
      ]);
      return { minData, idxMinData };
    };

    const refreshActiveEtfMinute = async () => {
      if (!activeEtfCode) return;
      const { minData, idxMinData } = await fetchEtfMinutePackJS(activeEtfCode);
      const pack = (DATA.etf_charts || {})[activeEtfCode];
      if (minData.bars && minData.bars.length && pack) {
        pack.minute = attachMinuteIopvJS(minData, idxMinData, pack.prev_nav || pack.prev_close, pack.idx_prev_close, pack.live_iopv);
        minuteFetchedAt[activeEtfCode] = Date.now();
        if (activeEtfMode === 'minute') renderEtfChart();
      }
    };

    const applyLiveQuotes = (quotes) => {
      const cfg = DATA.live_config;
      if (!cfg) return;

      const etfRows = [];
      const volRows = [];
      let broadTurnover = 0;
      let moneyTurnover = 0;
      const spreads = [];
      const ln2_4 = 4 * Math.log(2);
      const hv20Vals = [];
      const p20Vals = [];
      let latestADate = '';

      for (const e of (cfg.core_etfs || [])) {
        const q = quotes[e.code];
        if (!q || q.price <= 0) continue;
        const qtDate = parseQuoteDate(q.quote_time);
        if (qtDate && qtDate > latestADate) latestADate = qtDate;

        const idxQ = e.index_code ? quotes[e.index_code] : null;
        const chartPack = (DATA.etf_charts || {})[e.code];
        if (chartPack) {
          if (q.prev_close > 0) chartPack.prev_close = q.prev_close;
          if (q.prev_nav && q.prev_nav > 0) chartPack.prev_nav = q.prev_nav;
          if (q.iopv && q.iopv > 0) chartPack.live_iopv = q.iopv;
          if (idxQ && idxQ.prev_close > 0) chartPack.idx_prev_close = idxQ.prev_close;
          if (qtDate && q.open > 0 && q.high >= q.low && q.low > 0) {
            upsertDailySeries(chartPack.daily, qtDate, [qtDate, q.open, q.price, q.high, q.low, q.vol_wan_lots]);
          }
        }
        let spreadBps = null;
        let spreadMethod = '';
        let hint = '中性';
        if (e.category === '宽基') {
          if (q.iopv && q.price > 0) {
            spreadBps = +(((q.price - q.iopv) / q.iopv) * 10000).toFixed(1);
            spreadMethod = 'IOPV折溢价';
          } else if (q.iopv_premium_pct !== null) {
            spreadBps = +(q.iopv_premium_pct * 100).toFixed(1);
            spreadMethod = 'IOPV折溢价';
          } else if (idxQ) {
            spreadBps = +((q.pct_chg - idxQ.pct_chg) * 100).toFixed(1);
            spreadMethod = '指数差代理';
          }
          if (spreadBps !== null) {
            spreads.push(spreadBps);
            if (spreadBps >= 15) hint = '偏溢价(疑似申购)';
            else if (spreadBps <= -15) hint = '偏折价(疑似赎回)';
          }
          broadTurnover += q.turnover_yi;
          if (q.high > 0 && q.low > 0 && q.high >= q.low && q.prev_close > 0) {
            const amp = +(((q.high - q.low) / q.prev_close) * 100).toFixed(2);
            const park = +((Math.log(q.high / q.low) / Math.sqrt(ln2_4)) * Math.sqrt(252) * 100).toFixed(2);
            const [hv20, park20] = chartPack ? calcLatestRolling20(chartPack.daily || []) : [null, null];
            if (hv20 !== null) hv20Vals.push(hv20);
            if (park20 !== null) p20Vals.push(park20);
            if (qtDate && hv20 !== null && park20 !== null && DATA.vol_history && DATA.vol_history.by_code) {
              DATA.vol_history.by_code[e.code] = DATA.vol_history.by_code[e.code] || [];
              upsertDailySeries(DATA.vol_history.by_code[e.code], qtDate, [qtDate, hv20, park20]);
            }
            volRows.push({
              code: e.code,
              name: e.name,
              high: q.high,
              low: q.low,
              amplitude_pct: amp,
              parkinson_vol_pct: park,
              hv20_pct: hv20,
              parkinson20_pct: park20,
            });
          }
        } else {
          moneyTurnover += q.turnover_yi;
          hint = '场内闲置资金蓄水池';
        }

        etfRows.push({
          code: e.code,
          name: e.name,
          category: e.category,
          price: q.price,
          iopv: q.iopv,
          pct_chg: q.pct_chg,
          spread_bps: spreadBps,
          spread_method: spreadMethod,
          active_buy_ratio_pct: q.active_buy_ratio_pct,
          turnover_yi: q.turnover_yi,
          flow_hint: hint,
          url: e.url,
        });
      }

      if (etfRows.length) DATA.etf_rows = etfRows;
      if (volRows.length) DATA.vol_rows = volRows;

      const avgHv20 = hv20Vals.length ? +(hv20Vals.reduce((a, b) => a + b, 0) / hv20Vals.length).toFixed(2) : DATA.summary.avg_hv20_pct;
      const avgPark20 = p20Vals.length ? +(p20Vals.reduce((a, b) => a + b, 0) / p20Vals.length).toFixed(2) : DATA.summary.avg_parkinson20_pct;
      if (latestADate && avgHv20 !== null && avgPark20 !== null && DATA.vol_history && Array.isArray(DATA.vol_history.avg)) {
        upsertDailySeries(DATA.vol_history.avg, latestADate, [latestADate, avgHv20, avgPark20]);
      }

      const overseasRows = [];
      const ovPcts = [];
      const hkPcts = [];
      const usPcts = [];
      for (const o of (cfg.overseas_etfs || [])) {
        const q = quotes[o.code];
        if (!q || q.price <= 0) continue;
        ovPcts.push(q.pct_chg);
        if (o.market === 'HK') {
          hkPcts.push(q.pct_chg);
          const hkDate = parseQuoteDate(q.quote_time);
          if (hkDate && DATA.overseas_history && Array.isArray(DATA.overseas_history[o.code])) {
            upsertDailySeries(DATA.overseas_history[o.code], hkDate, [hkDate, q.price]);
          }
        } else {
          usPcts.push(q.pct_chg);
        }
        overseasRows.push({
          code: o.code,
          name: o.name,
          market: o.market,
          session: o.market === 'HK' ? '港股实时' : '美股隔夜',
          price: q.price,
          pct_chg: q.pct_chg,
          quote_time: q.quote_time,
        });
      }
      if (overseasRows.length) DATA.overseas_rows = overseasRows;

      const shQ = quotes['sh000001'];
      const szQ = quotes['sz399001'];
      const shAmt = shQ ? +shQ.turnover_yi.toFixed(2) : DATA.summary.sh_turnover_yi;
      const szAmt = szQ ? +szQ.turnover_yi.toFixed(2) : DATA.summary.sz_turnover_yi;
      const totalATurnoverYi = +(shAmt + szAmt).toFixed(2);
      const mktDate = parseQuoteDate(shQ?.quote_time) || latestADate;

      const brokerRows = [];
      for (const b of (cfg.broker_proxies || []).slice(2)) {
        const q = quotes[b.code];
        if (q && q.price > 0) {
          brokerRows.push({ code: b.code, name: b.name, price: q.price, pct_chg: q.pct_chg, turnover_yi: q.turnover_yi });
        }
      }
      const brokerAvgPct = brokerRows.length ? +(brokerRows.reduce((a, x) => a + x.pct_chg, 0) / brokerRows.length).toFixed(2) : DATA.broker_proxy.avg_pct_chg;
      const hs300Pct = quotes['sh000300']?.pct_chg;
      const brokerAlpha = (brokerAvgPct !== null && hs300Pct !== undefined) ? +(brokerAvgPct - hs300Pct).toFixed(2) : DATA.broker_proxy.alpha_vs_hs300_pct;

      DATA.broker_proxy.sh_turnover_yi = shAmt;
      DATA.broker_proxy.sz_turnover_yi = szAmt;
      DATA.broker_proxy.total_a_turnover_yi = totalATurnoverYi;
      DATA.broker_proxy.avg_pct_chg = brokerAvgPct;
      DATA.broker_proxy.alpha_vs_hs300_pct = brokerAlpha;
      if (brokerRows.length) DATA.broker_proxy.items = brokerRows;
      if (mktDate && totalATurnoverYi > 0 && Array.isArray(DATA.broker_proxy.history)) {
        const brkPrice = quotes['sh512880']?.price ?? null;
        upsertDailySeries(DATA.broker_proxy.history, mktDate, [mktDate, totalATurnoverYi, brkPrice]);
        const amts = DATA.broker_proxy.history.map(x => x[1]).filter(v => v > 0);
        const pctRank = (arr, val) => arr.length ? +((arr.filter(x => x <= val).length / arr.length) * 100).toFixed(1) : null;
        DATA.broker_proxy.turnover_pctiles = {
          pctile_1y: pctRank(amts.slice(-250), totalATurnoverYi),
          pctile_3y: pctRank(amts.slice(-750), totalATurnoverYi),
          pctile_10y: pctRank(amts, totalATurnoverYi),
        };
      }

      const fundRows = [];
      for (const f of (cfg.funds || [])) {
        let wSum = 0;
        let knownW = 0;
        const detail = [];
        for (const h of (f.holdings || [])) {
          const q = quotes[h.code];
          if (!q) continue;
          wSum += q.pct_chg * h.weight;
          knownW += h.weight;
          detail.push({ name: h.name, weight_pct: +(h.weight * 100).toFixed(1), pct_chg: q.pct_chg });
        }
        const eqRatio = safeFloat(f.equity_ratio, 0.9) ?? 0.9;
        const estPct = knownW >= 0.05 ? +((wSum / knownW) * eqRatio).toFixed(2) : null;
        fundRows.push({
          fund_code: f.fund_code,
          name: f.name,
          style: f.style || '',
          est_pct_chg: estPct,
          coverage_pct: +(knownW * 100).toFixed(1),
          holdings_source: f.holdings_source,
          holdings: detail,
        });
      }
      if (fundRows.length) DATA.fund_rows = fundRows;

      const avgSpread = spreads.length ? +(spreads.reduce((a, b) => a + b, 0) / spreads.length).toFixed(1) : null;
      const ovAvg = ovPcts.length ? +(ovPcts.reduce((a, b) => a + b, 0) / ovPcts.length).toFixed(2) : null;
      const hkAvg = hkPcts.length ? +(hkPcts.reduce((a, b) => a + b, 0) / hkPcts.length).toFixed(2) : null;
      const usAvg = usPcts.length ? +(usPcts.reduce((a, b) => a + b, 0) / usPcts.length).toFixed(2) : null;

      const scoreParts = [];
      if (avgSpread !== null) scoreParts.push([0.50, Math.max(0, Math.min(100, 50 + avgSpread * 1.5))]);
      if (hkAvg !== null) scoreParts.push([0.30, Math.max(0, Math.min(100, 50 + hkAvg * 15))]);
      if (totalATurnoverYi > 0) scoreParts.push([0.20, Math.max(0, Math.min(100, 50 + ((totalATurnoverYi - 15000) / 10000) * 50))]);
      let sentimentScore = DATA.summary.sentiment_score;
      let sentimentLabel = DATA.summary.sentiment_label;
      if (scoreParts.length) {
        const totW = scoreParts.reduce((a, [w]) => a + w, 0);
        sentimentScore = +(scoreParts.reduce((a, [w, v]) => a + w * v, 0) / totW).toFixed(1);
        sentimentLabel = sentimentScore >= 60 ? '偏暖/增量特征' : (sentimentScore <= 40 ? '偏冷/存量流出' : '中性震荡');
      }

      if (mktDate && sentimentScore !== null && Array.isArray(DATA.sentiment_history)) {
        upsertDailySeries(DATA.sentiment_history, mktDate, [mktDate, sentimentScore, avgSpread, hkAvg, totalATurnoverYi]);
      }
      if (latestADate && moneyTurnover > 0 && Array.isArray(DATA.money_etf_history)) {
        const hbAmt = +(quotes['sh511990']?.turnover_yi ?? 0).toFixed(2);
        const yhAmt = +(quotes['sh511880']?.turnover_yi ?? 0).toFixed(2);
        upsertDailySeries(DATA.money_etf_history, latestADate, [latestADate, +moneyTurnover.toFixed(2), hbAmt, yhAmt]);
      }
      if (hkAvg !== null && Array.isArray(DATA.hk_index_history) && DATA.hk_index_history.length) {
        const hkDatesLive = (cfg.overseas_etfs || []).filter(o => o.market === 'HK').map(o => parseQuoteDate(quotes[o.code]?.quote_time)).filter(Boolean);
        const hkLiveDate = hkDatesLive.length ? hkDatesLive.sort().slice(-1)[0] : '';
        if (hkLiveDate) {
          const hist = DATA.hk_index_history;
          const prevBase = hist.length >= 2 && hist[hist.length - 1][0] === hkLiveDate ? hist[hist.length - 2][1] : hist[hist.length - 1][1];
          const newIdx = +(prevBase * (1 + hkAvg / 100)).toFixed(2);
          upsertDailySeries(hist, hkLiveDate, [hkLiveDate, newIdx, hkAvg]);
        }
      }

      const avgParkinson = volRows.length ? +(volRows.reduce((a, v) => a + v.parkinson_vol_pct, 0) / volRows.length).toFixed(2) : DATA.summary.avg_parkinson_vol_pct;
      Object.assign(DATA.summary, {
        sentiment_score: sentimentScore,
        sentiment_label: sentimentLabel,
        total_a_turnover_yi: totalATurnoverYi,
        sh_turnover_yi: shAmt,
        sz_turnover_yi: szAmt,
        broad_etf_turnover_yi: +broadTurnover.toFixed(2),
        money_etf_turnover_yi: +moneyTurnover.toFixed(2),
        avg_spread_bps: avgSpread,
        overseas_avg_pct: ovAvg,
        hk_overseas_avg_pct: hkAvg,
        us_overseas_avg_pct: usAvg,
        avg_parkinson_vol_pct: avgParkinson,
        avg_hv20_pct: avgHv20,
        avg_parkinson20_pct: avgPark20,
      });

      renderKpis();
      renderEtfTable();
      renderVolTable();
      renderOverseasTable();
      renderBrokerSection();
      renderFunds();
      if (activeEtfMode === 'day') renderEtfChart();
      renderVolChart();
      if (activeNorthMode === 'ov') renderNorthChart();
      renderBrokerChart();
      if (!trendModal.classList.contains('hidden')) renderTrendModalChart();
    };

    const collectAllLiveCodes = () => {
      const cfg = DATA.live_config;
      if (!cfg) return [];
      const codes = [];
      for (const e of (cfg.core_etfs || [])) {
        codes.push(e.code);
        if (e.index_code) codes.push(e.index_code);
      }
      for (const o of (cfg.overseas_etfs || [])) codes.push(o.code);
      for (const b of (cfg.broker_proxies || [])) codes.push(b.code);
      for (const f of (cfg.funds || [])) {
        for (const h of (f.holdings || [])) codes.push(h.code);
      }
      return codes;
    };

    let isRefreshing = false;
    let lastRefreshMs = 0;
    let refreshTimerId = null;
    const intervalSelectEl = document.getElementById('refreshIntervalSelect');
    const btnRefreshNowEl = document.getElementById('btnRefreshNow');

    const formatNowCST = () => {
      const d = new Date(Date.now() + (new Date().getTimezoneOffset() + 480) * 60000);
      const pad = (n) => String(n).padStart(2, '0');
      return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())} CST`;
    };

    const refreshLiveData = async () => {
      if (isRefreshing || !DATA.live_config) return;
      isRefreshing = true;
      liveDotEl.className = 'w-2 h-2 rounded-full bg-amber-400 animate-pulse';
      btnRefreshNowEl.disabled = true;
      btnRefreshNowEl.textContent = '刷新中...';
      try {
        const codes = collectAllLiveCodes();
        const [quotes, minPack] = await Promise.all([
          fetchTencentQuotesJS(codes),
          activeEtfCode ? fetchEtfMinutePackJS(activeEtfCode).catch(() => null) : Promise.resolve(null),
        ]);
        applyLiveQuotes(quotes);
        const activePack = (DATA.etf_charts || {})[activeEtfCode];
        if (minPack && minPack.minData && minPack.minData.bars && minPack.minData.bars.length && activePack) {
          activePack.minute = attachMinuteIopvJS(
            minPack.minData,
            minPack.idxMinData,
            activePack.prev_nav || activePack.prev_close,
            activePack.idx_prev_close,
            activePack.live_iopv
          );
          minuteFetchedAt[activeEtfCode] = Date.now();
        }
        if (activeEtfMode === 'minute') renderEtfChart();
        lastRefreshMs = Date.now();
        liveUpdatedEl.textContent = formatNowCST();
        liveUpdatedEl.className = 'text-emerald-400 font-mono';
        liveDotEl.className = 'w-2 h-2 rounded-full bg-emerald-400';
      } catch (err) {
        liveUpdatedEl.textContent = `${DATA.updated_at} (实时连接失败，已保留底包)`;
        liveUpdatedEl.className = 'text-rose-400 font-mono';
        liveDotEl.className = 'w-2 h-2 rounded-full bg-rose-400';
      } finally {
        isRefreshing = false;
        btnRefreshNowEl.disabled = false;
        btnRefreshNowEl.textContent = '立即刷新';
      }
    };

    const resetRefreshTimer = () => {
      if (refreshTimerId) {
        clearInterval(refreshTimerId);
        refreshTimerId = null;
      }
      const ms = Number(intervalSelectEl.value || 0);
      try { localStorage.setItem('ashare_refresh_ms', String(ms)); } catch (_) {}
      if (ms > 0) {
        refreshTimerId = setInterval(() => {
          if (!document.hidden) refreshLiveData();
        }, ms);
      } else {
        liveDotEl.className = 'w-2 h-2 rounded-full bg-slate-500';
      }
    };

    try {
      const savedMs = localStorage.getItem('ashare_refresh_ms');
      if (savedMs !== null && Array.from(intervalSelectEl.options).some(o => o.value === savedMs)) {
        intervalSelectEl.value = savedMs;
      }
    } catch (_) {}

    intervalSelectEl.onchange = resetRefreshTimer;
    btnRefreshNowEl.onclick = () => refreshLiveData();
    document.addEventListener('visibilitychange', () => {
      const ms = Number(intervalSelectEl.value || 0);
      if (!document.hidden && ms > 0 && Date.now() - lastRefreshMs >= Math.min(ms, 30000)) {
        refreshLiveData();
      }
    });

    resetRefreshTimer();
    refreshLiveData();
  </script>
</body>
</html>
"""


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    dist_dir = base_dir / "dist"
    dist_dir.mkdir(parents=True, exist_ok=True)

    data = collect_data(base_dir)
    (dist_dir / "data.json").write_text(
        json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    html = HTML_TEMPLATE.replace("__DATA_JSON__", json.dumps(data, ensure_ascii=False, allow_nan=False))
    (dist_dir / "index.html").write_text(html, encoding="utf-8")
    print(f"Built v2 full dashboard at {data['updated_at']} | total_a_turnover={data['summary']['total_a_turnover_yi']}yi")


if __name__ == "__main__":
    main()
