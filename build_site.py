"""GitHub Actions 全量版：自动采集 A 股停更指标自建/代理数据并生成静态看板 (dist/index.html + dist/data.json).

覆盖模块:
1. ETF 盘中真实 IOPV 折溢价（指数差兜底）+ 盘后精确份额变动与机构脉冲 (AKShare fund_etf_scale_sse/szse)
2. 中国版 VIX (AKShare index_option_50etf_qvix) + 6只宽基ETF日内Parkinson年化波动率
3. 增量资金情绪合成（折溢价 + 港股实时中国ETF + 两市成交活跃度）+ 沪深两融 + 央行M1/M2月度数据 + 央行非银存款基线
4. 北向资金代理（海外中国ETF港股实时/美股隔夜分列 + 港交所盘后沪深股通成交总额）
5. 公募基金盘中实时估值引擎（AKShare fund_portfolio_hold_em 自动同步最新季报前十大重仓 + 腾讯实时行情）
6. 上市券商景气度代理（沪深两市实时总成交额 + 券商ETF/龙头实时景气度）
7. 上交所月度新增开户数 & 中基协私募证券行业月度存续规模（月度基准数据兜底展示）
"""

from __future__ import annotations

import datetime as dt
import json
import math
import re
import urllib.request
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
    {"code": "usASHR", "name": "嘉实沪深300(ASHR)", "market": "US"},
    {"code": "usFXI", "name": "中国大盘股(FXI)", "market": "US"},
    {"code": "usKWEB", "name": "中概互联(KWEB)", "market": "US"},
]

BROKER_PROXIES = [
    {"code": "sh000001", "name": "上证指数(沪市总成交)"},
    {"code": "sz399001", "name": "深证成指(深市总成交)"},
    {"code": "sh512880", "name": "证券ETF(512880)"},
    {"code": "sh600030", "name": "中信证券(600030)"},
    {"code": "sz300059", "name": "东方财富(300059)"},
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
    },
    "pboc_nonbank_deposit": {
        "period": "2026年1-10月累计",
        "nonbank_deposit_trillion": 5.99,
        "household_deposit_trillion": 8.47,
        "source_url": "https://wap.eastmoney.com/a/202611133930962366.html",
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
        out[code] = {
            "price": round(price, 4),
            "prev_close": round(prev_close, 4),
            "pct_chg": round(pct, 2),
            "high": round(high, 4),
            "low": round(low, 4),
            "turnover_yi": turnover_yi,
            "iopv": round(iopv, 4) if (iopv is not None and iopv > 0) else None,
            "iopv_premium_pct": round(iopv_premium_pct, 2) if iopv_premium_pct is not None else None,
            "quote_time": f[30] if len(f) > 30 else "",
        }
    return out


def fetch_qvix_akshare() -> dict[str, Any]:
    try:
        import akshare as ak  # type: ignore

        df = ak.index_option_50etf_qvix()
        if df is None or df.empty:
            return {"status": "degraded", "message": "QVIX 返回为空", "latest": None, "history": []}
        df = df.dropna(subset=["date", "close"]).copy()
        df["close"] = df["close"].apply(lambda x: _safe_float(x))
        df = df.dropna(subset=["close"]).sort_values("date")
        if df.empty:
            return {"status": "degraded", "message": "QVIX 无有效收盘数据", "latest": None, "history": []}
        tail = df.tail(30)
        latest = tail.iloc[-1]
        return {
            "status": "ok",
            "latest": {"date": str(latest["date"]), "close": round(float(latest["close"]), 2)},
            "history": [{"date": str(r["date"]), "close": round(float(r["close"]), 2)} for _, r in tail.iterrows()],
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "latest": None, "history": []}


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

        ok = bool(sse_latest or szse_latest)
        combined_total_yi = round(
            (sse_latest.get("total_balance_yi") or 0.0) + (szse_latest.get("total_balance_yi") or 0.0), 2
        ) if ok else None
        combined_delta_yi = (
            round((sse_latest.get("delta_total_yi") or 0.0) + (szse_latest.get("delta_total_yi") or 0.0), 2)
            if (sse_latest.get("delta_total_yi") is not None and szse_latest.get("delta_total_yi") is not None)
            else None
        )
        return {
            "status": "ok" if ok else "degraded",
            "combined_total_yi": combined_total_yi,
            "combined_delta_yi": combined_delta_yi,
            "sse_latest": sse_latest,
            "szse_latest": szse_latest,
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "combined_total_yi": None, "combined_delta_yi": None, "sse_latest": {}, "szse_latest": {}}


def fetch_etf_scale_and_pulse() -> dict[str, Any]:
    """模块补齐：AKShare 拉取沪深交易所最新 ETF 份额，并计算上交所宽基 ETF 日份额变动(机构脉冲)."""
    target_shorts = {e["short"]: e["name"] for e in CORE_ETFS if e["category"] == "宽基"}
    rows: list[dict[str, Any]] = []
    sse_stat_date = ""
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

        return {"status": "ok" if rows else "degraded", "sse_stat_date": sse_stat_date, "items": rows}
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "sse_stat_date": "", "items": []}


def fetch_hsgt_postmarket(timeout: int = 10) -> dict[str, Any]:
    """模块补齐：直接查询东财沪深股通盘后成交总额(仅取最近数日，避免全量翻页)."""
    try:
        url = (
            "https://datacenter-web.eastmoney.com/api/data/v1/get"
            "?reportName=RPT_MUTUAL_DEAL_HISTORY"
            "&columns=TRADE_DATE,MUTUAL_TYPE,DEAL_AMT,DEAL_NUM,LEAD_STOCKS_NAME,LEAD_STOCKS_CODE,LS_CHANGE_RATE"
            "&pageSize=12&pageNumber=1&sortColumns=TRADE_DATE&sortTypes=-1"
            "&filter=(MUTUAL_TYPE%20in%20(%22001%22,%22003%22,%22005%22))"
        )
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        data_rows = (payload.get("result") or {}).get("data") or []

        def pick(mtype: str) -> dict[str, Any]:
            matched = [r for r in data_rows if r.get("MUTUAL_TYPE") == mtype and _safe_float(r.get("DEAL_AMT")) is not None]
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

        hgt = pick("001")
        sgt = pick("003")
        north = pick("005")
        ok = bool(hgt or sgt or north)
        return {
            "status": "ok" if ok else "degraded",
            "hgt_latest": hgt,
            "sgt_latest": sgt,
            "north_latest": north,
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "hgt_latest": {}, "sgt_latest": {}, "north_latest": {}}


def fetch_macro_money_supply() -> dict[str, Any]:
    """模块补齐：AKShare macro_china_money_supply 拉取央行最新 M1/M2 月度数据."""
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_china_money_supply()
        if df is None or df.empty:
            return {"status": "degraded", "message": "货币供应量返回为空", "latest": {}}
        row = df.iloc[0]
        m2_yi = _safe_float(row.get("货币和准货币(M2)-数量(亿元)"), 0.0) or 0.0
        m1_yi = _safe_float(row.get("货币(M1)-数量(亿元)"), 0.0) or 0.0
        m2_yoy = _safe_float(row.get("货币和准货币(M2)-同比增长"))
        m1_yoy = _safe_float(row.get("货币(M1)-同比增长"))
        scissors = round(m1_yoy - m2_yoy, 2) if (m1_yoy is not None and m2_yoy is not None) else None
        return {
            "status": "ok",
            "latest": {
                "month": str(row.get("月份", "")),
                "m2_trillion": round(m2_yi / 10000.0, 2),
                "m2_yoy": round(m2_yoy, 2) if m2_yoy is not None else None,
                "m1_trillion": round(m1_yi / 10000.0, 2),
                "m1_yoy": round(m1_yoy, 2) if m1_yoy is not None else None,
                "m1_m2_scissors": scissors,
            },
        }
    except Exception as exc:
        return {"status": "degraded", "message": str(exc), "latest": {}}


def fetch_sse_new_accounts(timeout: int = 10) -> dict[str, Any]:
    """直连上交所统计月报接口自动拉取最新月度新开A股账户数，失败时回退基准数据."""
    baseline = MONTHLY_BASELINES["sse_new_accounts"]
    try:
        url = "https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_SSE_TZZ_M_ALL_ACCT_C&isPagination=false&MDATE="
        req = urllib.request.Request(url, headers={**HEADERS, "Referer": "https://www.sse.com.cn/"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            rows = json.loads(resp.read().decode("utf-8")).get("result") or []

        monthly_rows = []
        ytd_a_wan = None
        for r in rows:
            term = str(r.get("TERM", "")).strip()
            a_acct = _safe_float(r.get("A_ACCT"))
            if re.fullmatch(r"\d{4}\.\d{2}", term) and a_acct is not None and a_acct > 0:
                monthly_rows.append((term, a_acct, _safe_float(r.get("TOTAL"))))
            elif "年合计" in term and a_acct is not None and a_acct > 0:
                ytd_a_wan = round(a_acct, 2)

        if monthly_rows:
            monthly_rows.sort(key=lambda x: x[0])
            latest_month, latest_a_wan, latest_total_wan = monthly_rows[-1]
            if ytd_a_wan is None:
                year_prefix = latest_month[:4]
                ytd_a_wan = round(sum(x[1] for x in monthly_rows if x[0].startswith(year_prefix)), 2)
            return {
                "status": "ok",
                "source": "上交所官网实时同步",
                "latest_month": latest_month,
                "a_share_wan": round(latest_a_wan, 2),
                "total_wan": round(latest_total_wan, 2) if latest_total_wan is not None else None,
                "ytd_a_share_wan": ytd_a_wan,
                "source_url": baseline["source_url"],
            }
    except Exception:
        pass
    return {**baseline, "status": "baseline", "source": "静态基线兜底", "total_wan": None}


def fetch_pboc_deposit() -> dict[str, Any]:
    """AKShare macro_rmb_deposit 自动拉取央行月度人民币存款（住户储蓄与含非银其他存款）."""
    baseline = MONTHLY_BASELINES["pboc_nonbank_deposit"]
    try:
        import akshare as ak  # type: ignore

        df = ak.macro_rmb_deposit()
        if df is not None and not df.empty:
            df = df.sort_values("月份").reset_index(drop=True)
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
            }
    except Exception:
        pass
    return {"status": "baseline", "source": "静态基线兜底", "baseline_nonbank": baseline}


def fetch_etf_rolling_vol(code: str, live_quote: dict[str, Any] | None, timeout: int = 8) -> dict[str, float | None]:
    """拉取腾讯近30日K线计算20日滚动历史波动率(HV20)与20日滚动Parkinson波动率，弥补QVIX停更/滞后."""
    try:
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,,,30,qfq"
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        node = (payload.get("data") or {}).get(code) or {}
        bars = node.get("qfqday") or node.get("day") or []
        parsed: list[tuple[str, float, float, float]] = []
        for b in bars:
            if len(b) < 5:
                continue
            d_str = str(b[0])
            c = _safe_float(b[2])
            h = _safe_float(b[3])
            l = _safe_float(b[4])
            if c and h and l and c > 0 and h >= l > 0:
                parsed.append((d_str, c, h, l))

        if parsed and live_quote and live_quote.get("price", 0) > 0 and live_quote.get("high", 0) >= live_quote.get("low", 0) > 0:
            qt_raw = str(live_quote.get("quote_time", ""))
            if len(qt_raw) >= 8 and qt_raw[:8].isdigit():
                qt_date = f"{qt_raw[:4]}-{qt_raw[4:6]}-{qt_raw[6:8]}"
                if parsed[-1][0] == qt_date:
                    parsed[-1] = (qt_date, live_quote["price"], live_quote["high"], live_quote["low"])

        hv20 = None
        closes = [p[1] for p in parsed[-21:]]
        if len(closes) >= 10:
            rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes)) if closes[i - 1] > 0]
            if len(rets) >= 5:
                mean_r = sum(rets) / len(rets)
                var_r = sum((r - mean_r) ** 2 for r in rets) / (len(rets) - 1)
                hv20 = round(math.sqrt(var_r * 252.0) * 100.0, 2)

        park20 = None
        hl_bars = parsed[-20:]
        if len(hl_bars) >= 5:
            p_vars = [(math.log(p[2] / p[3]) ** 2) / (4.0 * math.log(2.0)) for p in hl_bars if p[2] >= p[3] > 0]
            if p_vars:
                park20 = round(math.sqrt(sum(p_vars) / len(p_vars) * 252.0) * 100.0, 2)

        return {"hv20_pct": hv20, "parkinson20_pct": park20}
    except Exception:
        return {"hv20_pct": None, "parkinson20_pct": None}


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


def collect_data(base_dir: Path) -> dict[str, Any]:
    watchlist_path = base_dir / "watchlist.json"
    funds_cfg = json.loads(watchlist_path.read_text(encoding="utf-8")).get("funds", [])

    resolved_funds = []
    for f in funds_cfg:
        holdings, h_src = auto_load_fund_holdings(f["fund_code"], f.get("holdings", []))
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

    etf_rows, vol_rows = [], []
    broad_turnover, money_turnover = 0.0, 0.0
    spreads = []

    for e in CORE_ETFS:
        q = quotes.get(e["code"])
        if not q:
            continue
        idx_q = quotes.get(e["index_code"]) if e["index_code"] else None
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
                roll_vol = fetch_etf_rolling_vol(e["code"], q)
                vol_rows.append(
                    {
                        "code": e["code"],
                        "name": e["name"],
                        "high": q["high"],
                        "low": q["low"],
                        "amplitude_pct": amp,
                        "parkinson_vol_pct": park,
                        "hv20_pct": roll_vol["hv20_pct"],
                        "parkinson20_pct": roll_vol["parkinson20_pct"],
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
                "turnover_yi": q["turnover_yi"],
                "flow_hint": hint,
                "url": e["url"],
            }
        )

    overseas_rows, ov_pcts, hk_pcts, us_pcts = [], [], [], []
    for o in OVERSEAS_ETFS:
        q = quotes.get(o["code"])
        if not q:
            continue
        ov_pcts.append(q["pct_chg"])
        if o["market"] == "HK":
            hk_pcts.append(q["pct_chg"])
            session = "港股实时"
        else:
            us_pcts.append(q["pct_chg"])
            session = "美股隔夜"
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

    # 上市券商景气度代理：沪深两市实时总成交额 + 券商ETF/龙头
    sh_amt = quotes.get("sh000001", {}).get("turnover_yi", 0.0)
    sz_amt = quotes.get("sz399001", {}).get("turnover_yi", 0.0)
    total_a_turnover_yi = round(sh_amt + sz_amt, 2)
    broker_rows = []
    for b in BROKER_PROXIES[2:]:
        q = quotes.get(b["code"])
        if q:
            broker_rows.append({"code": b["code"], "name": b["name"], "price": q["price"], "pct_chg": q["pct_chg"], "turnover_yi": q["turnover_yi"]})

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

    # 情绪合成：仅对有效分量加权归一化，避免缺失项伪装为50分；并用港股实时+成交额替换隔夜美股滞后项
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
    now_cst = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S CST")

    return {
        "updated_at": now_cst,
        "summary": {
            "sentiment_score": sentiment_score,
            "sentiment_label": sentiment_label,
            "total_a_turnover_yi": total_a_turnover_yi,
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
        "vol_rows": vol_rows,
        "overseas_rows": overseas_rows,
        "broker_proxy": {"total_a_turnover_yi": total_a_turnover_yi, "items": broker_rows},
        "fund_rows": fund_rows,
        "qvix": fetch_qvix_akshare(),
        "margin": fetch_margin_akshare(),
        "etf_scale": fetch_etf_scale_and_pulse(),
        "hsgt_postmarket": fetch_hsgt_postmarket(),
        "macro_money": fetch_macro_money_supply(),
        "sse_accounts": fetch_sse_new_accounts(),
        "pboc_deposit": fetch_pboc_deposit(),
        "monthly_baselines": MONTHLY_BASELINES,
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
        <p class="text-sm text-slate-400 mt-1">
          GitHub Actions 自动构建：<span id="updatedAt" class="text-emerald-400 font-mono"></span>
          <a href="./data.json" target="_blank" class="ml-3 text-indigo-400 hover:underline">原始 JSON 接口</a>
        </p>
      </div>
      <span class="px-3 py-1 rounded-full bg-emerald-500/10 border border-emerald-500/30 text-emerald-300 text-xs">
        交易时段每10分钟 + 盘后全量自动更新
      </span>
    </div>

    <div class="grid grid-cols-2 lg:grid-cols-6 gap-3 mb-6" id="kpiCards"></div>

    <div class="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <h2 class="text-base font-semibold mb-1">1. ETF 盘中 IOPV 折溢价 & 盘后份额追踪</h2>
        <p class="text-xs text-slate-500 mb-3">优先采用实时 IOPV 折溢价（缺失时回退指数差代理），盘后追踪交易所份额变动</p>
        <div class="overflow-x-auto">
          <table class="w-full text-sm text-left">
            <thead class="text-xs text-slate-400 border-b border-slate-800">
              <tr>
                <th class="py-2">标的</th>
                <th class="py-2 text-right">现价</th>
                <th class="py-2 text-right">涨跌幅</th>
                <th class="py-2 text-right">折溢价(bp)</th>
                <th class="py-2 text-right">成交(亿)</th>
                <th class="py-2 pl-2">信号</th>
              </tr>
            </thead>
            <tbody id="etfBody" class="divide-y divide-slate-800/60"></tbody>
          </table>
        </div>
        <div id="scaleBox" class="mt-3 pt-3 border-t border-slate-800 text-xs text-slate-400"></div>
      </div>

      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <h2 class="text-base font-semibold mb-1">2. 中国版 VIX (50ETF QVIX) 与宽基滚动波动率</h2>
        <p class="text-xs text-slate-500 mb-3">提供 20日滚动 HV20 / Parkinson20 连续口径，弥补 QVIX 上游停更/滞后；日内列为开盘以来极值估算</p>
        <div id="qvixChart" class="w-full h-44 mb-4"></div>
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
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <h2 class="text-base font-semibold mb-1">3. 北向日频代理（海外中国 ETF + 港交所盘后成交）</h2>
        <p class="text-xs text-slate-500 mb-3">港股标的为当日实时，美股标的为上一交易日收盘（隔夜映射），两者已分开标示</p>
        <table class="w-full text-sm text-left mb-3">
          <thead class="text-xs text-slate-400 border-b border-slate-800">
            <tr>
              <th class="py-2">标的</th>
              <th class="py-2">时段</th>
              <th class="py-2 text-right">最新价</th>
              <th class="py-2 text-right">涨跌幅</th>
            </tr>
          </thead>
          <tbody id="ovBody" class="divide-y divide-slate-800/60"></tbody>
        </table>
        <div id="hsgtBox" class="p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs text-slate-300"></div>
      </div>

      <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
        <h2 class="text-base font-semibold mb-3">4. 上市券商景气度代理 & 公募基金盘中实时估值</h2>
        <div class="mb-4">
          <div class="text-xs text-slate-400 mb-2">沪深两市实时总成交额：<b id="totalATurnover" class="text-amber-300 font-mono"></b> 亿元（经纪业务核心代理，不含北交所）</div>
          <table class="w-full text-sm text-left">
            <thead class="text-xs text-slate-400 border-b border-slate-800">
              <tr><th class="py-1.5">券商代表标的</th><th class="py-1.5 text-right">现价</th><th class="py-1.5 text-right">涨跌幅</th><th class="py-1.5 text-right">成交(亿)</th></tr>
            </thead>
            <tbody id="brokerBody" class="divide-y divide-slate-800/60"></tbody>
          </table>
        </div>
        <div id="fundBox" class="space-y-2.5"></div>
      </div>
    </div>

    <div class="bg-slate-900 border border-slate-800 rounded-xl p-5">
      <h2 class="text-base font-semibold mb-3">5. 宏观低频与盘后口径（两融 / M1-M2 / 开户数 / 私募规模 / 非银存款）</h2>
      <div id="macroGrid" class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-5 gap-4 text-xs"></div>
    </div>
  </div>

  <script>
    const DATA = __DATA_JSON__;
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    const cls = (v) => (v === null || v === undefined) ? 'text-slate-400' : (v > 0 ? 'text-rose-400' : (v < 0 ? 'text-emerald-400' : 'text-slate-300'));
    const fmtPct = (v) => (v === null || v === undefined) ? '--' : `${v > 0 ? '+' : ''}${v}%`;
    const fmtSigned = (v, unit = '') => (v === null || v === undefined) ? '--' : `${v > 0 ? '+' : ''}${v}${unit}`;

    document.getElementById('updatedAt').textContent = DATA.updated_at;
    document.getElementById('totalATurnover').textContent = DATA.broker_proxy.total_a_turnover_yi;

    const s = DATA.summary;
    const qvixText = DATA.qvix.latest ? DATA.qvix.latest.close : '待同步';
    const hv20Text = s.avg_hv20_pct !== null && s.avg_hv20_pct !== undefined ? `${s.avg_hv20_pct}%` : '--';
    const qvixSub = DATA.qvix.latest ? `QVIX截至 ${DATA.qvix.latest.date} · 20日P ${s.avg_parkinson20_pct ?? '--'}%` : '20日滚动波动率代理';
    document.getElementById('kpiCards').innerHTML = [
      { title: '增量资金情绪合成', val: s.sentiment_score ?? '--', sub: s.sentiment_label, color: 'text-amber-400' },
      { title: '沪深两市总成交', val: `${s.total_a_turnover_yi}亿`, sub: '券商经纪代理', color: 'text-white' },
      { title: '宽基平均折溢价', val: s.avg_spread_bps !== null ? `${s.avg_spread_bps} bp` : '--', sub: `宽基成交 ${s.broad_etf_turnover_yi} 亿`, color: cls(s.avg_spread_bps) },
      { title: '场内货基成交', val: `${s.money_etf_turnover_yi}亿`, sub: '蓄水池资金异动', color: 'text-indigo-400' },
      { title: '港股中国ETF实时', val: fmtPct(s.hk_overseas_avg_pct), sub: `美股隔夜 ${fmtPct(s.us_overseas_avg_pct)}`, color: cls(s.hk_overseas_avg_pct) },
      { title: 'QVIX / 宽基HV20', val: `${qvixText} / ${hv20Text}`, sub: qvixSub, color: 'text-rose-400' },
    ].map(c => `
      <div class="bg-slate-900 border border-slate-800 rounded-xl p-3.5">
        <div class="text-xs text-slate-400">${esc(c.title)}</div>
        <div class="text-xl font-bold mt-1 font-mono ${c.color}">${esc(c.val)}</div>
        <div class="text-xs text-slate-500 mt-1">${esc(c.sub)}</div>
      </div>
    `).join('');

    document.getElementById('etfBody').innerHTML = DATA.etf_rows.map(r => `
      <tr>
        <td class="py-1.5"><a href="${esc(r.url)}" target="_blank" class="text-indigo-300 hover:underline font-medium">${esc(r.name)}</a></td>
        <td class="py-1.5 text-right font-mono">${r.price}</td>
        <td class="py-1.5 text-right font-mono ${cls(r.pct_chg)}">${fmtPct(r.pct_chg)}</td>
        <td class="py-1.5 text-right font-mono ${cls(r.spread_bps)}" title="${esc(r.spread_method)}">${r.spread_bps ?? '--'}</td>
        <td class="py-1.5 text-right font-mono">${r.turnover_yi}</td>
        <td class="py-1.5 pl-2 text-xs text-slate-400">${esc(r.flow_hint)}</td>
      </tr>
    `).join('');

    document.getElementById('scaleBox').innerHTML = DATA.etf_scale.status === 'ok'
      ? `最新交易所份额(亿份${DATA.etf_scale.sse_stat_date ? ' · 沪市日期 ' + esc(DATA.etf_scale.sse_stat_date) : ''})：` + DATA.etf_scale.items.map(x => {
          const deltaHtml = x.delta_shares_yi !== null && x.delta_shares_yi !== undefined
            ? ` <span class="${cls(x.delta_shares_yi)}">(${fmtSigned(x.delta_shares_yi)})</span>`
            : '';
          return `<span class="mr-3 inline-block text-slate-200">${esc(x.name)} <b class="font-mono">${x.shares_yi ?? '--'}</b>${deltaHtml}</span>`;
        }).join('')
      : '盘后 ETF 精确份额待 AKShare 同步（fund_etf_scale_sse / fund_etf_scale_szse）。';

    document.getElementById('volBody').innerHTML = DATA.vol_rows.map(v => `
      <tr>
        <td class="py-1.5 font-medium">${esc(v.name)}</td>
        <td class="py-1.5 text-right font-mono text-xs text-slate-300">${v.high} / ${v.low}</td>
        <td class="py-1.5 text-right font-mono">${v.parkinson_vol_pct}%</td>
        <td class="py-1.5 text-right font-mono text-amber-300">${v.parkinson20_pct !== null && v.parkinson20_pct !== undefined ? v.parkinson20_pct + '%' : '--'}</td>
        <td class="py-1.5 text-right font-mono text-rose-300">${v.hv20_pct !== null && v.hv20_pct !== undefined ? v.hv20_pct + '%' : '--'}</td>
      </tr>
    `).join('');

    document.getElementById('ovBody').innerHTML = DATA.overseas_rows.map(o => `
      <tr>
        <td class="py-1.5 font-medium">${esc(o.name)}</td>
        <td class="py-1.5 text-xs text-slate-400">${esc(o.session)}</td>
        <td class="py-1.5 text-right font-mono">${o.price}</td>
        <td class="py-1.5 text-right font-mono ${cls(o.pct_chg)}">${fmtPct(o.pct_chg)}</td>
      </tr>
    `).join('');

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

    document.getElementById('brokerBody').innerHTML = DATA.broker_proxy.items.map(b => `
      <tr>
        <td class="py-1.5 font-medium">${esc(b.name)}</td>
        <td class="py-1.5 text-right font-mono">${b.price}</td>
        <td class="py-1.5 text-right font-mono ${cls(b.pct_chg)}">${fmtPct(b.pct_chg)}</td>
        <td class="py-1.5 text-right font-mono">${b.turnover_yi}</td>
      </tr>
    `).join('');

    document.getElementById('fundBox').innerHTML = DATA.fund_rows.map(f => `
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="flex justify-between items-center gap-2">
          <span class="font-medium text-sm">${esc(f.name)} (${esc(f.fund_code)}) <span class="text-xs text-slate-500">[${esc(f.holdings_source)} · 覆盖 ${f.coverage_pct}%]</span></span>
          <span class="text-lg font-bold font-mono ${cls(f.est_pct_chg)}">${fmtPct(f.est_pct_chg)}</span>
        </div>
        <div class="text-xs text-slate-400 mt-1 flex flex-wrap gap-x-2 gap-y-1">
          ${f.holdings.map(h => `<span>${esc(h.name)}(${h.weight_pct}%) <b class="${cls(h.pct_chg)}">${fmtPct(h.pct_chg)}</b></span>`).join(' · ')}
        </div>
      </div>
    `).join('');

    const b = DATA.monthly_baselines;
    const mg = DATA.margin;
    const mm = DATA.macro_money;
    const sseAcc = DATA.sse_accounts || b.sse_new_accounts;
    const pboc = DATA.pboc_deposit || {};
    const pbocBase = pboc.baseline_nonbank || b.pboc_nonbank_deposit;
    const marginHtml = mg.status === 'ok'
      ? `<div>最新合计：<b class="text-amber-300 font-mono">${mg.combined_total_yi ?? '--'} 亿</b>（<span class="${cls(mg.combined_delta_yi)} font-mono">${fmtSigned(mg.combined_delta_yi, '亿')}</span>）</div>
         <div class="text-slate-400 mt-0.5">沪市 ${mg.sse_latest.total_balance_yi ?? '--'} 亿(${esc(mg.sse_latest.date || '')}) · 深市 ${mg.szse_latest.total_balance_yi ?? '--'} 亿(${esc(mg.szse_latest.date || '')})</div>`
      : `<div>暂未同步到最新两融数据</div>`;
    const moneyHtml = (mm.status === 'ok' && mm.latest)
      ? `<div>${esc(mm.latest.month)}: M2 <b class="text-sky-300 font-mono">${mm.latest.m2_trillion} 万亿</b>（同比 ${fmtPct(mm.latest.m2_yoy)}）</div>
         <div class="text-slate-400 mt-0.5">M1 ${mm.latest.m1_trillion} 万亿（同比 ${fmtPct(mm.latest.m1_yoy)} · 剪刀差 <span class="${cls(mm.latest.m1_m2_scissors)}">${fmtSigned(mm.latest.m1_m2_scissors, '%')}</span>）</div>`
      : `<div>暂未同步到央行 M1/M2 数据</div>`;
    const pbocHtml = pboc.status === 'ok'
      ? `<div>${esc(pboc.month)} 住户存款 <b class="text-emerald-300 font-mono">${pboc.household_deposit_trillion} 万亿</b>（年内 <span class="font-mono">${fmtSigned(pboc.household_ytd_delta_trillion, '万亿')}</span>）</div>
         <div class="text-slate-400 mt-0.5">其他存款 ${pboc.other_deposit_trillion} 万亿（环比 <span class="${cls(pboc.other_mom_delta_trillion)}">${fmtSigned(pboc.other_mom_delta_trillion, '万亿')}</span> · ${esc(pboc.other_mom_pct)}） · 非银基线 +${pbocBase.nonbank_deposit_trillion}万亿</div>`
      : `<div>${esc(pbocBase.period)}: 非银新增 <b class="text-emerald-300">+${pbocBase.nonbank_deposit_trillion} 万亿</b>（住户 +${pbocBase.household_deposit_trillion} 万亿）</div>`;

    document.getElementById('macroGrid').innerHTML = `
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="font-semibold text-slate-200 mb-1">沪深两融余额(杠杆代理)</div>
        ${marginHtml}
        <a href="https://data.eastmoney.com/rzrq/" target="_blank" class="text-indigo-400 underline mt-1 inline-block">东方财富两融</a>
      </div>
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="font-semibold text-slate-200 mb-1">央行货币供应量(M1 / M2)</div>
        ${moneyHtml}
        <a href="https://data.eastmoney.com/cjsj/hbgyl.html" target="_blank" class="text-indigo-400 underline mt-1 inline-block">央行货币供应</a>
      </div>
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="font-semibold text-slate-200 mb-1">上交所月度 A 股新开户 <span class="text-[10px] text-emerald-400 font-normal">[${esc(sseAcc.source || '基线')}]</span></div>
        <div>${esc(sseAcc.latest_month)}: <b class="text-amber-300">${sseAcc.a_share_wan} 万户</b>（年内累计 ${sseAcc.ytd_a_share_wan} 万户）</div>
        <a href="${esc(sseAcc.source_url)}" target="_blank" class="text-indigo-400 underline mt-1 inline-block">上交所月报</a>
      </div>
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="font-semibold text-slate-200 mb-1">私募证券月度规模(AMAC基线)</div>
        <div>${esc(b.amac_private_securities.latest_month)}: <b class="text-sky-300">${b.amac_private_securities.securities_trillion} 万亿</b>（环比 ${b.amac_private_securities.mom_securities_trillion} 万亿，新备案 ${b.amac_private_securities.new_filed_count} 只）</div>
        <a href="${esc(b.amac_private_securities.source_url)}" target="_blank" class="text-indigo-400 underline mt-1 inline-block">东方财富私募月报</a>
      </div>
      <div class="p-3 rounded-lg bg-slate-950 border border-slate-800">
        <div class="font-semibold text-slate-200 mb-1">央行住户/其他存款 <span class="text-[10px] text-emerald-400 font-normal">[${esc(pboc.status === 'ok' ? '自动同步' : '基线')}]</span></div>
        ${pbocHtml}
        <a href="${esc(pbocBase.source_url)}" target="_blank" class="text-indigo-400 underline mt-1 inline-block">央行金融统计报告</a>
      </div>
    `;

    if (DATA.qvix.history && DATA.qvix.history.length > 0 && window.echarts) {
      const chart = echarts.init(document.getElementById('qvixChart'));
      chart.setOption({
        grid: { left: 36, right: 12, top: 14, bottom: 24 },
        tooltip: { trigger: 'axis' },
        xAxis: { type: 'category', data: DATA.qvix.history.map(x => x.date), axisLabel: { color: '#94a3b8', fontSize: 10 } },
        yAxis: { type: 'value', scale: true, axisLabel: { color: '#94a3b8', fontSize: 10 }, splitLine: { lineStyle: { color: '#1e293b' } } },
        series: [{ type: 'line', smooth: true, data: DATA.qvix.history.map(x => x.close), lineStyle: { color: '#fb7185', width: 2 }, areaStyle: { color: 'rgba(251,113,133,0.12)' } }]
      });
    } else {
      document.getElementById('qvixChart').innerHTML = '<div class="h-full flex items-center justify-center text-xs text-slate-500 border border-dashed border-slate-800 rounded-lg">QVIX 数据暂未加载（将在云端或网络恢复后自动渲染近 30 日走势图）</div>';
    }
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
