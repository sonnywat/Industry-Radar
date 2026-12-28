"""Optional commercial data adapter for MyQuant / GM (`gm.api`, strictly read-only).

Configuration via environment variables / `.env` (see `.env.example`):
  - `GM_PYTHON`: path to a Python interpreter that has `gm` installed (e.g. conda env).
  - `GM_TOKEN`: optional API token read from environment (recommended over source hardcoding),
    OR `GM_CRED_TARGET`: optional Windows Credential Manager generic target name.
  - `BASE_MARKET_DB` / `EXTRA_LEADERS_DB` / `INCREMENTAL_MARKET_DB`: SQLite paths.

This module only imports stdlib at import time so offline pipelines, unit tests, and `--demo`
never require `gm.api` or Windows Credential Manager.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ira import config  # noqa: E402

CN = timezone(timedelta(hours=8))
INITIAL_OVERLAP_START = "2026-12-01"
ETF_FULL_START = "2018-01-02"
OVERLAP_CALENDAR_DAYS = 21

# Optional user-supplied ETF benchmark specs loaded from data/etf_specs.json when present.
DEFAULT_ETF_SPECS: list[tuple[str, str, str, list[str], list[str]]] = []
INDEX_SYMBOLS = ["SHSE.000300"]

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_daily (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    adj_close REAL,
    volume REAL,
    suspended INTEGER NOT NULL DEFAULT 0,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS index_daily (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    close REAL NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS valuation_daily (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    pe_ttm REAL,
    pb_mrq REAL,
    dy_ttm REAL,
    ps_ttm REAL,
    tot_mv REAL,
    a_mv_ex_ltd REAL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS report (
    symbol TEXT NOT NULL,
    rpt_date TEXT NOT NULL,
    version INTEGER NOT NULL,
    rpt_type INTEGER,
    available TEXT,
    inc_oper REAL,
    net_prof_pcom_cut REAL,
    net_prof_pcom REAL,
    cost_oper REAL,
    invt REAL,
    acct_rcv REAL,
    net_cf_oper REAL,
    contr_liab REAL,
    roe_weight_avg REAL,
    roic REAL,
    mny_cptl REAL,
    sht_ln REAL,
    lt_ln REAL,
    bnd_pay REAL,
    gw REAL,
    exp_rd REAL,
    pur_fix_intg_ast REAL,
    ttl_eqy_pcom REAL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, rpt_date, version)
);

CREATE TABLE IF NOT EXISTS etf_daily (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    adj_close REAL NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS contr_liab_base (
    symbol TEXT NOT NULL,
    rpt_date TEXT NOT NULL,
    available TEXT NOT NULL DEFAULT '',
    contr_liab REAL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY(symbol, rpt_date)
);

CREATE TABLE IF NOT EXISTS fetch_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    latest_trade_date TEXT NOT NULL,
    new_market_rows INTEGER NOT NULL DEFAULT 0,
    new_index_rows INTEGER NOT NULL DEFAULT 0,
    new_valuation_rows INTEGER NOT NULL DEFAULT 0,
    new_report_rows INTEGER NOT NULL DEFAULT 0,
    new_etf_rows INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    errors_json TEXT NOT NULL DEFAULT '[]'
);
"""


def now_iso() -> str:
    return datetime.now(CN).isoformat(timespec="seconds")


def completed_session_end(now_dt: datetime | None = None) -> str:
    dt = now_dt or datetime.now(CN)
    if dt.hour < 15 or (dt.hour == 15 and dt.minute < 30):
        return (dt.date() - timedelta(days=1)).isoformat()
    return dt.date().isoformat()


def load_etf_specs() -> list[tuple[str, str, str, list[str], list[str]]]:
    specs_file = config.DATA_DIR / "etf_specs.json"
    if not specs_file.exists():
        return list(DEFAULT_ETF_SPECS)
    raw = json.loads(specs_file.read_text(encoding="utf-8"))
    out = []
    for it in raw.get("etfs", []):
        out.append((it["symbol"], it["code"], it["name"], it.get("industries", []), it.get("themes", [])))
    return out


def init_db(db_path: Path | None = None) -> None:
    target = db_path or config.INC_DB
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(target)) as db:
        db.executescript(SCHEMA_SQL)
        db.commit()


def load_universe_symbols() -> tuple[list[str], str, str]:
    syms: set[str] = set()
    max_rpt = "2020-01-01"
    max_avail = "2020-01-01"
    for p in (config.BASE_MARKET_DB, config.EXTRA_LEADERS_DB):
        if not p.exists():
            continue
        with closing(sqlite3.connect(p.as_uri() + "?mode=ro", uri=True)) as db:
            syms.update(r[0] for r in db.execute("SELECT symbol FROM stock").fetchall())
            row = db.execute("SELECT MAX(rpt_date), MAX(available) FROM report WHERE version=101").fetchone()
            if row and row[0]:
                max_rpt = max(max_rpt, row[0])
            if row and row[1]:
                max_avail = max(max_avail, row[1])
    return sorted(syms), max_rpt, max_avail


def chunks(seq: list[str], size: int):
    for i in range(0, len(seq), size):
        yield seq[i: i + size]


def stitch_series_by_overlap(
    base_map: dict[str, float],
    inc_map: dict[str, float],
) -> tuple[dict[str, float], str | None, float]:
    """Stitch incremental post-adjusted prices onto base_map using the latest overlapping trading day ratio.

    Returns (merged_map, anchor_date, scale_ratio). Preserves every base_map value strictly and
    only appends dates strictly newer than anchor_date so splits/dividends never cause fake jumps.
    """
    overlap = sorted(
        d for d in (set(base_map) & set(inc_map))
        if base_map.get(d) is not None and base_map[d] > 0 and inc_map.get(d) is not None and inc_map[d] > 0
    )
    if not overlap:
        return dict(base_map), None, 1.0
    anchor = overlap[-1]
    scale = float(base_map[anchor]) / float(inc_map[anchor])
    if not (0.01 < scale < 100.0):
        raise ValueError(f"Abnormal overlap scale ratio at {anchor}: {scale}")
    merged = dict(base_map)
    for d, v in inc_map.items():
        if d > anchor and d not in merged and v is not None and v > 0:
            merged[d] = float(v) * scale
    return merged, anchor, scale


def rebuild_etf_benchmarks_json(
    db_path: Path | None = None,
    out_json: Path | None = None,
    force_write: bool = False,
) -> int:
    """Export `data/etf_benchmarks.json` deterministically from `etf_daily`."""
    target_db = db_path or config.INC_DB
    target_json = out_json or config.ETF_BM_JSON
    etf_specs = load_etf_specs()
    with closing(sqlite3.connect(target_db.as_uri() + "?mode=ro", uri=True)) as db:
        out_etfs = {}
        n_ok = 0
        max_asof = ""
        for sym, code, name, inds, themes in etf_specs:
            rows = db.execute(
                "SELECT trade_date, adj_close FROM etf_daily WHERE symbol=? AND adj_close > 0 ORDER BY trade_date",
                (sym,),
            ).fetchall()
            pts = [{"d": d, "c": round(float(c), 4)} for d, c in rows]
            if not pts:
                out_etfs[code] = {
                    "symbol": sym, "code": code, "name": name, "status": "empty",
                    "start": "", "asof": "", "close": None,
                    "ret_20d": None, "ret_60d": None, "ret_120d": None, "ret_250d": None,
                    "industries": inds, "themes": themes, "monthly": [],
                }
                continue
            m_last = {x["d"][:7]: x for x in pts if x["d"] >= "2018-01-01"}
            monthly = [{"ym": k, "d": m_last[k]["d"], "c": m_last[k]["c"]} for k in sorted(m_last)]

            def ret(lag: int):
                if len(pts) <= lag or pts[-1 - lag]["c"] <= 0:
                    return None
                return round((pts[-1]["c"] / pts[-1 - lag]["c"] - 1.0) * 100.0, 2)

            asof = pts[-1]["d"]
            if asof > max_asof:
                max_asof = asof
            n_ok += 1
            out_etfs[code] = {
                "symbol": sym,
                "code": code,
                "name": name,
                "status": "ok",
                "start": pts[0]["d"],
                "asof": asof,
                "close": pts[-1]["c"],
                "ret_20d": ret(20),
                "ret_60d": ret(60),
                "ret_120d": ret(120),
                "ret_250d": ret(250),
                "industries": inds,
                "themes": themes,
                "monthly": monthly,
            }

    if not force_write and target_json.exists():
        old = json.loads(target_json.read_text(encoding="utf-8"))
        if old.get("etfs") == out_etfs:
            return n_ok

    target_json.write_text(
        json.dumps(
            {
                "fetched_at": now_iso(),
                "asof": max_asof,
                "source": "incremental_market.sqlite3 (read-only adapter)",
                "etfs": out_etfs,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return n_ok


def _read_gm_token() -> str:
    tok = os.environ.get("GM_TOKEN", "").strip()
    if tok:
        return tok
    target = os.environ.get("GM_CRED_TARGET", "").strip()
    if target:
        import win32cred as cred  # Windows-only optional dependency
        blob = cred.CredRead(target, cred.CRED_TYPE_GENERIC)["CredentialBlob"]
        return blob.decode("utf-16-le")
    raise RuntimeError(
        "Missing GM credentials. Set GM_TOKEN (recommended) or GM_CRED_TARGET in environment/.env."
    )


def gm_worker(db_path: Path, end_date: str) -> dict:
    """Execute read-only incremental fetches inside an interpreter that provides `gm.api`."""
    import math
    from gm import api

    def to_records(res) -> list[dict]:
        if res is None:
            return []
        if hasattr(res, "to_dict"):
            return res.to_dict("records")
        return list(res)

    def clean_num(v):
        if v is None:
            return None
        try:
            fv = float(v)
            return fv if math.isfinite(fv) else None
        except (TypeError, ValueError):
            return None

    def clean_day(v) -> str:
        if v is None:
            return ""
        if hasattr(v, "isoformat"):
            return v.isoformat()[:10]
        return str(v)[:10]

    api.set_token(_read_gm_token())
    api.set_option(max_wait_time=12000)

    init_db(db_path)
    started = now_iso()
    syms, base_max_rpt, base_max_avail = load_universe_symbols()
    if not syms:
        raise RuntimeError("No symbols found in BASE_MARKET_DB / EXTRA_LEADERS_DB.")
    etf_specs = load_etf_specs()
    errors: list[str] = []

    with closing(sqlite3.connect(db_path)) as db:
        max_mkt_row = db.execute("SELECT MAX(trade_date) FROM market_daily").fetchone()[0]
        max_idx_row = db.execute("SELECT MAX(trade_date) FROM index_daily").fetchone()[0]
        max_etf_counts = dict(db.execute("SELECT symbol, MAX(trade_date) FROM etf_daily GROUP BY symbol").fetchall())
        existing_val_dates = {
            r[0] for r in db.execute("SELECT DISTINCT trade_date FROM valuation_daily").fetchall()
        }
        existing_rpt_keys = {
            (r[0], r[1], r[2]) for r in db.execute("SELECT symbol, rpt_date, available FROM report WHERE version=101").fetchall()
        }

        if max_mkt_row:
            win_start_dt = datetime.fromisoformat(max_mkt_row).date() - timedelta(days=OVERLAP_CALENDAR_DAYS)
            win_start = max(INITIAL_OVERLAP_START, win_start_dt.isoformat())
        else:
            win_start = INITIAL_OVERLAP_START

        idx_win_start = INITIAL_OVERLAP_START
        if max_idx_row:
            idx_win_start = max(
                INITIAL_OVERLAP_START,
                (datetime.fromisoformat(max_idx_row).date() - timedelta(days=OVERLAP_CALENDAR_DAYS)).isoformat(),
            )
        idx_rows_to_insert = []
        latest_trade_date = max_idx_row or INITIAL_OVERLAP_START
        for isym in INDEX_SYMBOLS:
            try:
                recs = to_records(
                    api.history(
                        symbol=isym, frequency="1d", start_time=idx_win_start, end_time=end_date,
                        fields="symbol,eob,close", adjust=0, df=False,
                    )
                )
                for r in recs:
                    d = clean_day(r.get("eob"))
                    c = clean_num(r.get("close"))
                    if d and d <= end_date and c is not None and c > 0:
                        idx_rows_to_insert.append((isym, d, c, started))
                        if d > latest_trade_date:
                            latest_trade_date = d
            except Exception as exc:
                errors.append(f"index:{isym}:{type(exc).__name__}")

        new_idx = 0
        if idx_rows_to_insert:
            before = db.total_changes
            db.executemany(
                "INSERT OR IGNORE INTO index_daily (symbol, trade_date, close, fetched_at) VALUES (?,?,?,?)",
                idx_rows_to_insert,
            )
            new_idx = db.total_changes - before
        db.commit()

        existing_mkt_by_sym: dict[str, dict[str, float]] = {}
        existing_mkt_max: dict[str, str] = {}
        if max_mkt_row:
            for s, td, ac in db.execute(
                "SELECT symbol, trade_date, adj_close FROM market_daily WHERE trade_date >= ? AND adj_close > 0",
                (win_start,),
            ).fetchall():
                existing_mkt_by_sym.setdefault(s, {})[td] = float(ac)
                if td > existing_mkt_max.get(s, ""):
                    existing_mkt_max[s] = td

        inc_mkt_by_sym: dict[str, dict[str, tuple[float, float | None, int]]] = {}
        for batch in chunks(syms, 50):
            try:
                recs = to_records(
                    api.history(
                        symbol=batch, frequency="1d", start_time=win_start, end_time=latest_trade_date,
                        fields="symbol,eob,close,volume", adjust=2, df=False,
                    )
                )
                for r in recs:
                    s = r.get("symbol")
                    d = clean_day(r.get("eob"))
                    c = clean_num(r.get("close"))
                    v = clean_num(r.get("volume"))
                    if s and d and d <= latest_trade_date and c is not None and c > 0:
                        susp = 1 if (v or 0.0) == 0.0 else 0
                        inc_mkt_by_sym.setdefault(s, {})[d] = (c, v, susp)
            except Exception as exc:
                errors.append(f"mkt_batch:{batch[0]}:{type(exc).__name__}")

        mkt_rows_to_insert = []
        for s, day_map in inc_mkt_by_sym.items():
            base_s = existing_mkt_by_sym.get(s)
            prev_max = existing_mkt_max.get(s, "")
            if base_s:
                fresh_prices = {d: val[0] for d, val in day_map.items()}
                try:
                    merged_s, _anchor, _scale = stitch_series_by_overlap(base_s, fresh_prices)
                except ValueError as exc:
                    errors.append(f"mkt_stitch:{s}:{str(exc)[:60]}")
                    continue
                for d, ac in sorted(merged_s.items()):
                    if d > prev_max and d in day_map:
                        mkt_rows_to_insert.append((s, d, ac, day_map[d][1], day_map[d][2], started))
            else:
                for d, (c, v, susp) in sorted(day_map.items()):
                    mkt_rows_to_insert.append((s, d, c, v, susp, started))

        new_mkt = 0
        if mkt_rows_to_insert:
            before = db.total_changes
            db.executemany(
                "INSERT OR IGNORE INTO market_daily (symbol, trade_date, adj_close, volume, suspended, fetched_at) VALUES (?,?,?,?,?,?)",
                mkt_rows_to_insert,
            )
            new_mkt = db.total_changes - before
        db.commit()

        idx_dates = [
            r[0] for r in db.execute(
                "SELECT trade_date FROM index_daily WHERE symbol=? AND trade_date >= ? AND trade_date <= ? ORDER BY trade_date",
                (INDEX_SYMBOLS[0], INITIAL_OVERLAP_START, latest_trade_date),
            ).fetchall()
        ]
        val_dates_todo = [d for d in idx_dates if d not in existing_val_dates]
        new_val = 0
        for td in sorted(set(val_dates_todo)):
            merged_v: dict[str, dict] = {}
            for batch in chunks(syms, 200):
                try:
                    for r in to_records(api.stk_get_daily_valuation_pt(symbols=batch, fields="pe_ttm,pb_mrq,dy_ttm,ps_ttm", trade_date=td, df=False)):
                        s = r.get("symbol")
                        if s:
                            rec = merged_v.setdefault(s, {})
                            rec["pe_ttm"] = clean_num(r.get("pe_ttm"))
                            rec["pb_mrq"] = clean_num(r.get("pb_mrq"))
                            rec["dy_ttm"] = clean_num(r.get("dy_ttm"))
                            rec["ps_ttm"] = clean_num(r.get("ps_ttm"))
                except Exception as exc:
                    errors.append(f"val:{td}:{type(exc).__name__}")
                try:
                    for r in to_records(api.stk_get_daily_mktvalue_pt(symbols=batch, fields="tot_mv,a_mv_ex_ltd", trade_date=td, df=False)):
                        s = r.get("symbol")
                        if s:
                            rec = merged_v.setdefault(s, {})
                            rec["tot_mv"] = clean_num(r.get("tot_mv"))
                            rec["a_mv_ex_ltd"] = clean_num(r.get("a_mv_ex_ltd"))
                except Exception as exc:
                    errors.append(f"mv:{td}:{type(exc).__name__}")
            if merged_v:
                before = db.total_changes
                db.executemany(
                    """INSERT OR IGNORE INTO valuation_daily
                       (symbol, trade_date, pe_ttm, pb_mrq, dy_ttm, ps_ttm, tot_mv, a_mv_ex_ltd, fetched_at)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    [
                        (
                            s, td, rec.get("pe_ttm"), rec.get("pb_mrq"),
                            rec.get("dy_ttm"), rec.get("ps_ttm"),
                            rec.get("tot_mv"), rec.get("a_mv_ex_ltd"), started,
                        )
                        for s, rec in merged_v.items()
                    ],
                )
                new_val += db.total_changes - before
            db.commit()

        rpt_merged: dict[tuple[str, str], dict] = {}
        pt_lanes = [
            ("stk_get_fundamentals_income_pt", "inc_oper,cost_oper,net_prof_pcom,exp_rd"),
            ("stk_get_fundamentals_balance_pt", "invt,acct_rcv,contr_liab,mny_cptl,sht_ln,lt_ln,bnd_pay,gw,ttl_eqy_pcom"),
            ("stk_get_fundamentals_cashflow_pt", "net_cf_oper,pur_fix_intg_ast"),
            ("stk_get_finance_prime_pt", "net_prof_pcom_cut,roe_weight_avg"),
            ("stk_get_finance_deriv_pt", "roic"),
        ]
        for batch in chunks(syms, 200):
            for fn_name, flds in pt_lanes:
                try:
                    recs = to_records(getattr(api, fn_name)(symbols=batch, fields=flds, date=latest_trade_date, data_type=101, df=False))
                    for r in recs:
                        s = r.get("symbol")
                        rd = clean_day(r.get("rpt_date"))
                        rt = r.get("rpt_type")
                        pub = clean_day(r.get("pub_date"))
                        if not s or not rd or rt not in (1, 6, 9, 12):
                            continue
                        if rd <= base_max_rpt and (not pub or pub <= base_max_avail):
                            continue
                        rec = rpt_merged.setdefault((s, rd), {"rpt_type": int(rt), "pubs": [], "vals": {}})
                        if pub:
                            rec["pubs"].append(pub)
                        for col in flds.split(","):
                            if col in r:
                                rec["vals"][col] = clean_num(r.get(col))
                except Exception as exc:
                    errors.append(f"rpt:{fn_name}:{type(exc).__name__}")

        rpt_to_insert = []
        for (s, rd), rec in sorted(rpt_merged.items()):
            avail = max(rec["pubs"]) if rec["pubs"] else ""
            if not avail or (s, rd, avail) in existing_rpt_keys:
                continue
            v = rec["vals"]
            rpt_to_insert.append((
                s, rd, 101, rec["rpt_type"], avail,
                v.get("inc_oper"), v.get("net_prof_pcom_cut"), v.get("net_prof_pcom"),
                v.get("cost_oper"), v.get("invt"), v.get("acct_rcv"), v.get("net_cf_oper"),
                v.get("contr_liab"), v.get("roe_weight_avg"), v.get("roic"),
                v.get("mny_cptl"), v.get("sht_ln"), v.get("lt_ln"), v.get("bnd_pay"),
                v.get("gw"), v.get("exp_rd"), v.get("pur_fix_intg_ast"), v.get("ttl_eqy_pcom"),
                started,
            ))
        new_rpt = 0
        if rpt_to_insert:
            before = db.total_changes
            db.executemany(
                """INSERT OR IGNORE INTO report (
                    symbol, rpt_date, version, rpt_type, available,
                    inc_oper, net_prof_pcom_cut, net_prof_pcom, cost_oper, invt, acct_rcv, net_cf_oper,
                    contr_liab, roe_weight_avg, roic, mny_cptl, sht_ln, lt_ln, bnd_pay, gw, exp_rd,
                    pur_fix_intg_ast, ttl_eqy_pcom, fetched_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                rpt_to_insert,
            )
            new_rpt = db.total_changes - before
        db.commit()

        new_etf = 0
        for sym, code, _name, _inds, _themes in etf_specs:
            prev_max = max_etf_counts.get(sym)
            if prev_max:
                es = (datetime.fromisoformat(prev_max).date() - timedelta(days=OVERLAP_CALENDAR_DAYS)).isoformat()
                base_rows = dict(db.execute("SELECT trade_date, adj_close FROM etf_daily WHERE symbol=? AND trade_date >= ?", (sym, es)).fetchall())
            else:
                es = ETF_FULL_START
                base_rows = {}
            try:
                recs = to_records(
                    api.history(
                        symbol=sym, frequency="1d", start_time=es, end_time=latest_trade_date,
                        fields="eob,close", adjust=2, df=False,
                    )
                )
                inc_map = {}
                for r in recs:
                    d = clean_day(r.get("eob"))
                    c = clean_num(r.get("close"))
                    if d and d <= latest_trade_date and c is not None and c > 0:
                        inc_map[d] = c
                if prev_max and base_rows and inc_map:
                    merged_e, _anchor, _sc = stitch_series_by_overlap(base_rows, inc_map)
                    rows_e = [(sym, d, c, started) for d, c in sorted(merged_e.items()) if d > prev_max]
                else:
                    rows_e = [(sym, d, c, started) for d, c in sorted(inc_map.items())]
                if rows_e:
                    before = db.total_changes
                    db.executemany(
                        "INSERT OR IGNORE INTO etf_daily (symbol, trade_date, adj_close, fetched_at) VALUES (?,?,?,?)",
                        rows_e,
                    )
                    new_etf += db.total_changes - before
            except Exception as exc:
                errors.append(f"etf:{code}:{type(exc).__name__}")
        db.commit()

        finished = now_iso()
        status = "ok" if not errors else "partial"
        for k, v in (
            ("schema_version", "1.0"),
            ("latest_trade_date", latest_trade_date),
            ("last_run_at", finished),
        ):
            db.execute(
                "INSERT INTO meta (key, value, updated_at) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (k, v, finished),
            )
        db.execute(
            """INSERT INTO fetch_runs (
                started_at, finished_at, window_start, window_end, latest_trade_date,
                new_market_rows, new_index_rows, new_valuation_rows, new_report_rows, new_etf_rows,
                status, errors_json
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                started, finished, win_start, latest_trade_date, latest_trade_date,
                new_mkt, new_idx, new_val, new_rpt, new_etf, status, json.dumps(errors, ensure_ascii=False),
            ),
        )
        db.commit()

    return {
        "status": status,
        "latest_trade_date": latest_trade_date,
        "new_market_rows": new_mkt,
        "new_index_rows": new_idx,
        "new_valuation_rows": new_val,
        "new_report_rows": new_rpt,
        "new_etf_rows": new_etf,
        "errors": errors,
    }


def main():
    ap = argparse.ArgumentParser(description="Optional read-only GM (`gm.api`) incremental data adapter")
    ap.add_argument("--gm-worker", action="store_true", help="Internal flag: execute inside GM_PYTHON")
    ap.add_argument("--db", default=str(config.INC_DB), help="Path to incremental_market.sqlite3")
    ap.add_argument("--end-date", default="", help="Override upper bound YYYY-MM-DD")
    ap.add_argument("--skip-macro", action="store_true", help="Skip refreshing macro & commodity series")
    args = ap.parse_args()

    db_path = Path(args.db)
    end_date = args.end_date or completed_session_end()

    if args.gm_worker:
        summary = gm_worker(db_path, end_date)
        print("WORKER_SUMMARY=" + json.dumps(summary, ensure_ascii=False), flush=True)
        return

    gm_python = os.environ.get("GM_PYTHON", config.GM_PYTHON).strip()
    if not gm_python:
        raise RuntimeError(
            "GM_PYTHON is not configured. Copy .env.example to .env and set GM_PYTHON "
            "to a Python interpreter with `gm.api` installed (or run `python -B run.py --demo` offline)."
        )
    if not Path(gm_python).exists():
        raise FileNotFoundError(f"GM_PYTHON interpreter does not exist: {gm_python}")

    cmd = [gm_python, "-u", "-B", str(Path(__file__).resolve()), "--gm-worker", "--db", str(db_path), "--end-date", end_date]
    print(f">>> [gm-worker] {gm_python} adapters/gm_adapter.py --gm-worker --end-date {end_date}", flush=True)
    res = subprocess.run(cmd, cwd=str(ROOT))
    if res.returncode != 0:
        raise RuntimeError(f"GM incremental worker failed with exit code {res.returncode}")

    n_etf_ok = rebuild_etf_benchmarks_json(db_path, config.ETF_BM_JSON)
    print(f"[ETF-BM] {config.ETF_BM_JSON.name} synced ({n_etf_ok} ok)", flush=True)

    if not args.skip_macro:
        mc_cmd = [sys.executable, "-u", "-B", "-X", "utf8", "-m", "ira.fetch_macro_commodities"]
        print(f">>> [macro-commodities] {' '.join(mc_cmd)}", flush=True)
        res_mc = subprocess.run(mc_cmd, cwd=str(ROOT))
        if res_mc.returncode != 0:
            raise RuntimeError(f"fetch_macro_commodities failed with exit code {res_mc.returncode}")


if __name__ == "__main__":
    main()
