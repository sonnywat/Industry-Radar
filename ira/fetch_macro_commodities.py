"""Fetch public read-only macro & commodity futures series into `data/macro_commodities.json`.

Sources (zero API key, zero CAPTCHA, read-only):
  - Sina Finance continuous domestic futures daily K-lines
  - Eastmoney datacenter public macro endpoints (PMI, M1/M2, CPI, PPI, Retail, Industrial, Customs, CGB 10Y/2Y)

Custom futures specifications may be placed in `data/futures_specs.json`.
Respectful pacing; records any failed series without halting the pipeline.
"""
from __future__ import annotations

import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

from ira import config

CN = timezone(timedelta(hours=8))
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

DEFAULT_FUTURES_SPECS = [
    ("CU0", "沪铜连续", "元/吨", [], []),
    ("AL0", "沪铝连续", "元/吨", [], []),
    ("AU0", "沪金连续", "元/克", [], []),
    ("AG0", "沪银连续", "元/千克", [], []),
    ("EC0", "欧线集运期货", "点", [], []),
    ("LC0", "碳酸锂连续", "元/吨", [], []),
    ("SI0", "工业硅连续", "元/吨", [], []),
    ("PS0", "多晶硅连续", "元/吨", [], []),
    ("SC0", "上海原油连续", "元/桶", [], []),
    ("UR0", "尿素连续", "元/吨", [], []),
    ("TA0", "PTA连续", "元/吨", [], []),
    ("V0", "PVC连续", "元/吨", [], []),
    ("JM0", "焦煤连续", "元/吨", [], []),
    ("RB0", "螺纹钢连续", "元/吨", [], []),
]


def _require_requests():
    try:
        import requests
        return requests
    except ImportError as exc:
        raise RuntimeError(
            "The `requests` package is required for online macro fetching. Install it via `pip install requests`."
        ) from exc


def load_futures_specs():
    spec_path = config.DATA_DIR / "futures_specs.json"
    if not spec_path.exists():
        return list(DEFAULT_FUTURES_SPECS)
    raw = json.loads(spec_path.read_text(encoding="utf-8"))
    return [
        (it["symbol"], it["name"], it.get("unit", ""), it.get("industries", []), it.get("themes", []))
        for it in raw.get("futures", [])
    ]


def pct_chg(arr: np.ndarray, idx: int, lag: int) -> float | None:
    if idx < lag or arr[idx - lag] <= 0:
        return None
    return round(float((arr[idx] / arr[idx - lag] - 1.0) * 100.0), 2)


def fetch_sina_future(sym: str) -> list[dict]:
    requests = _require_requests()
    url = f"https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20_{sym}=/InnerFuturesNewService.getDailyKLine?symbol={sym}"
    r = requests.get(url, headers=HEADERS, timeout=15)
    r.raise_for_status()
    m = re.search(r"\((\[.*\])\)", r.text, flags=re.S)
    if not m:
        raise ValueError(f"Unparseable JSONP for {sym}")
    rows = json.loads(m.group(1))
    out = []
    for row in rows:
        d = row.get("d", "")
        c_raw = row.get("c")
        if not d or c_raw is None:
            continue
        try:
            c = float(c_raw)
        except (TypeError, ValueError):
            continue
        if c > 0:
            out.append({"d": d[:10], "c": c})
    out.sort(key=lambda x: x["d"])
    return out


def summarize_future(spec) -> dict:
    sym, name, unit, inds, themes = spec
    try:
        rows = fetch_sina_future(sym)
        if len(rows) < 30:
            raise ValueError(f"Too few rows: {len(rows)}")
        dates = [x["d"] for x in rows]
        closes = np.array([x["c"] for x in rows], dtype=np.float64)
        n = len(closes) - 1
        latest_d = dates[n]
        latest_c = float(closes[n])

        yr_prefix = latest_d[:4]
        prev_yr = [i for i, d in enumerate(dates) if d < f"{yr_prefix}-01-01"]
        ytd = round(float((latest_c / closes[prev_yr[-1]] - 1.0) * 100.0), 2) if prev_yr else None

        win3 = closes[max(0, len(closes) - 756):]
        pct_3y = round(float(np.mean(win3 <= latest_c) * 100.0), 1)
        win18 = np.array([x["c"] for x in rows if x["d"] >= "2018-01-01"], dtype=np.float64)
        pct_since_18 = round(float(np.mean(win18 <= latest_c) * 100.0), 1) if len(win18) >= 30 else pct_3y

        m_last = {}
        for x in rows:
            if x["d"] >= "2018-01-01":
                m_last[x["d"][:7]] = x
        monthly = [{"ym": k, "d": m_last[k]["d"], "c": round(m_last[k]["c"], 2)} for k in sorted(m_last)]
        recent_90 = [{"d": x["d"], "c": round(x["c"], 2)} for x in rows[-90:]]

        print(f"[FUT] {sym:4s} {name}: {latest_c:.2f} {unit} ({latest_d}) 60d={pct_chg(closes, n, 60)}%", flush=True)
        return {
            "symbol": sym,
            "name": name,
            "unit": unit,
            "status": "ok",
            "asof": latest_d,
            "start": dates[0],
            "close": round(latest_c, 2),
            "chg_20d": pct_chg(closes, n, 20),
            "chg_60d": pct_chg(closes, n, 60),
            "chg_120d": pct_chg(closes, n, 120),
            "chg_250d": pct_chg(closes, n, 250),
            "chg_ytd": ytd,
            "pct_3y": pct_3y,
            "pct_since_2018": pct_since_18,
            "industries": inds,
            "themes": themes,
            "monthly": monthly,
            "recent_90": recent_90,
        }
    except Exception as exc:
        print(f"[FUT ERR] {sym}: {exc}", flush=True)
        return {"symbol": sym, "name": name, "unit": unit, "status": f"err_{type(exc).__name__}", "error": str(exc)[:120], "industries": inds, "themes": themes, "monthly": [], "recent_90": []}


def em_macro_get(report: str, columns: str, sort_col: str, page_size: int = 120, host: str = "datacenter-web.eastmoney.com") -> list[dict]:
    requests = _require_requests()
    url = (
        f"https://{host}/api/data/v1/get"
        f"?reportName={report}&columns={columns}&pageNumber=1&pageSize={page_size}"
        f"&sortColumns={sort_col}&sortTypes=-1"
    )
    r = requests.get(url, headers=HEADERS, timeout=15)
    r.raise_for_status()
    payload = r.json()
    if not payload.get("success") or not payload.get("result"):
        raise ValueError(f"EM error: {payload.get('message')}")
    return payload["result"].get("data") or []


def fnum(v) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
        return round(x, 4) if np.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def fetch_macro() -> dict:
    macro = {}
    try:
        rows = em_macro_get(
            "RPTA_WEB_TREASURYYIELD",
            "SOLAR_DATE,EMM00166466,EMM00588704",
            "SOLAR_DATE",
            page_size=2600,
            host="datacenter.eastmoney.com",
        )
        daily = []
        for r in reversed(rows):
            d = str(r.get("SOLAR_DATE", ""))[:10]
            y10 = fnum(r.get("EMM00166466"))
            y2 = fnum(r.get("EMM00588704"))
            if d >= "2018-01-01" and y10 is not None:
                daily.append({"d": d, "y10": round(y10, 4), "y2": round(y2, 4) if y2 is not None else None, "spread": round(y10 - y2, 4) if y2 is not None else None})
        m_last = {x["d"][:7]: x for x in daily}
        monthly = [{"ym": k, **m_last[k]} for k in sorted(m_last)]
        last = daily[-1]
        y10_arr = np.array([x["y10"] for x in daily], dtype=np.float64)
        macro["cgb_yield"] = {
            "name": "中国国债收益率 (10Y / 2Y)",
            "unit": "%",
            "status": "ok",
            "asof": last["d"],
            "latest_10y": round(last["y10"], 3),
            "latest_2y": round(last["y2"], 3) if last["y2"] is not None else None,
            "spread_10_2": round(last["spread"], 3) if last["spread"] is not None else None,
            "chg_60d_bp": round((daily[-1]["y10"] - daily[-61]["y10"]) * 100, 1) if len(daily) > 60 else None,
            "pct_since_2018": round(float(np.mean(y10_arr <= last["y10"]) * 100.0), 1),
            "monthly": monthly,
            "recent_90": daily[-90:],
        }
    except Exception as exc:
        macro["cgb_yield"] = {"name": "中国国债收益率 (10Y / 2Y)", "status": f"err_{type(exc).__name__}", "error": str(exc)[:120]}

    specs = [
        ("pmi", "RPT_ECONOMY_PMI", "REPORT_DATE,MAKE_INDEX,NMAKE_INDEX", "制造业 / 非制造业 PMI",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "mfg": fnum(r.get("MAKE_INDEX")), "non_mfg": fnum(r.get("NMAKE_INDEX"))}),
        ("money", "RPT_ECONOMY_CURRENCY_SUPPLY", "REPORT_DATE,BASIC_CURRENCY_SAME,CURRENCY_SAME", "M2 / M1 同比与剪刀差",
         lambda r: {
             "ym": str(r["REPORT_DATE"])[:7],
             "m2_yoy": fnum(r.get("BASIC_CURRENCY_SAME")),
             "m1_yoy": fnum(r.get("CURRENCY_SAME")),
             "m1_minus_m2": round(fnum(r.get("CURRENCY_SAME")) - fnum(r.get("BASIC_CURRENCY_SAME")), 2)
             if fnum(r.get("CURRENCY_SAME")) is not None and fnum(r.get("BASIC_CURRENCY_SAME")) is not None else None,
         }),
        ("cpi", "RPT_ECONOMY_CPI", "REPORT_DATE,NATIONAL_SAME,NATIONAL_SEQUENTIAL", "CPI 同比/环比",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "yoy": fnum(r.get("NATIONAL_SAME")), "mom": fnum(r.get("NATIONAL_SEQUENTIAL"))}),
        ("ppi", "RPT_ECONOMY_PPI", "REPORT_DATE,BASE_SAME", "PPI 当月同比",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "yoy": fnum(r.get("BASE_SAME"))}),
        ("retail", "RPT_ECONOMY_TOTAL_RETAIL", "REPORT_DATE,RETAIL_TOTAL_SAME", "社零总额同比",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "yoy": fnum(r.get("RETAIL_TOTAL_SAME"))}),
        ("industrial", "RPT_ECONOMY_INDUS_GROW", "REPORT_DATE,BASE_SAME", "工业增加值同比",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "yoy": fnum(r.get("BASE_SAME"))}),
        ("customs", "RPT_ECONOMY_CUSTOMS", "REPORT_DATE,EXIT_BASE_SAME,IMPORT_BASE_SAME", "海关出口/进口同比",
         lambda r: {"ym": str(r["REPORT_DATE"])[:7], "export_yoy": fnum(r.get("EXIT_BASE_SAME")), "import_yoy": fnum(r.get("IMPORT_BASE_SAME"))}),
    ]
    for key, report, cols, label, mapper in specs:
        try:
            rows = em_macro_get(report, cols, "REPORT_DATE", page_size=120)
            series = [mapper(r) for r in reversed(rows) if mapper(r)["ym"] >= "2018-01"]
            macro[key] = {
                "name": label,
                "status": "ok",
                "asof": series[-1]["ym"] if series else "",
                "latest": series[-1] if series else None,
                "prev": series[-2] if len(series) >= 2 else None,
                "monthly": series,
            }
        except Exception as exc:
            macro[key] = {"name": label, "status": f"err_{type(exc).__name__}", "error": str(exc)[:120], "monthly": []}
        time.sleep(0.15)

    if macro.get("ppi", {}).get("status") == "ok" and macro.get("cpi", {}).get("status") == "ok":
        cpi_m = {x["ym"]: x["yoy"] for x in macro["cpi"]["monthly"] if x["yoy"] is not None}
        scissors = []
        for x in macro["ppi"]["monthly"]:
            if x["yoy"] is not None and x["ym"] in cpi_m:
                scissors.append({"ym": x["ym"], "ppi": x["yoy"], "cpi": cpi_m[x["ym"]], "diff": round(x["yoy"] - cpi_m[x["ym"]], 2)})
        macro["ppi_cpi"] = {
            "name": "PPI-CPI 剪刀差",
            "status": "ok",
            "asof": scissors[-1]["ym"] if scissors else "",
            "latest": scissors[-1] if scissors else None,
            "monthly": scissors,
        }
    return macro


def main():
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    futures_specs = load_futures_specs()
    futures = []
    for spec in futures_specs:
        futures.append(summarize_future(spec))
        time.sleep(0.2)
    macro = fetch_macro()
    out = {
        "fetched_at": datetime.now(CN).isoformat(timespec="seconds"),
        "note": "Public read-only commodity futures & macro statistics (zero API key / CAPTCHA).",
        "commodities": futures,
        "macro": macro,
    }
    config.MACRO_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    n_ok = sum(1 for x in futures if x["status"] == "ok")
    m_ok = sum(1 for v in macro.values() if v.get("status") == "ok")
    print(f"DONE: {config.MACRO_JSON} (futures={n_ok}/{len(futures)}, macro={m_ok}/{len(macro)})", flush=True)


if __name__ == "__main__":
    main()
