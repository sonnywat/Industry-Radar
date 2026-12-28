"""Quantitative cross-industry radar (pure offline, point-in-time).

Reads paths strictly from `config.py` (defaulting under `./data/`):
  - `base_market.sqlite3` (base pool stocks, daily market, v101 reports; mode=ro)
  - `industries.json` (L1/L2 industry mapping)
  - `benchmarks.json` (benchmark index daily series)
  - optional `extra_leaders.sqlite3` & `extra_industries.json` (mode=ro)
  - optional `incremental_market.sqlite3` (overlap-stitched post-adjusted prices & new reports)
  - optional `themes_config.json` (cross-tree theme baskets)
  - optional `quality_extras.json` (market cap, dividend yield, contract liabilities)

Outputs `data/radar.json` and `data/eval_curves.json`.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np

from ira import config
from adapters.gm_adapter import stitch_series_by_overlap

CN = timezone(timedelta(hours=8))

FINANCIAL_L1 = {"金融"}
MIN_ELIGIBLE = 3
REPLAY_DATES = [
    "2022-06-30",
    "2022-12-30",
    "2023-06-30",
    "2023-12-29",
    "2024-06-28",
    "2024-12-31",
    "2025-06-30",
    "2025-12-31",
    "2026-06-30",
]
DOSSIER_L2: list[str] = []


def load_theme_defs() -> list[dict]:
    """Load optional cross-tree theme baskets from `data/themes_config.json`."""
    p = config.THEMES_CONFIG_JSON
    if not p.exists():
        return []
    raw = json.loads(p.read_text(encoding="utf-8"))
    if isinstance(raw, dict):
        return list(raw.get("themes", []))
    if isinstance(raw, list):
        return raw
    return []


CHECKPOINT_DATES = ["2024-12-31", "2025-12-31"]
PREV_CUM_SUFFIX = {6: "-03-31", 9: "-06-30", 12: "-09-30"}


def sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def safe_yoy(curr: float | None, prev: float | None) -> float | None:
    if curr is None or prev is None or prev <= 0:
        return None
    return (curr - prev) / prev


def overlay_incremental_contr_liab(
    q_extras: dict[str, dict],
    inc_cl_rows: list[tuple[str, str, str, float | None]],
    cl_base_map: dict[tuple[str, str], tuple[str, float | None]],
    asof_date: str,
) -> dict[str, dict]:
    """Merge newer incremental contr_liab strictly PIT and recompute YoY (None if no prior-year base)."""
    out = dict(q_extras)
    for sym, rd, av, cliab in inc_cl_rows:
        if cliab is None or not av or av > asof_date:
            continue
        prev_entry = out.get(sym, {})
        prev_cl_rpt = prev_entry.get("contr_liab_rpt") or ""
        if rd <= prev_cl_rpt:
            continue
        py_rd = prev_year_date(rd)
        py_rec = cl_base_map.get((sym, py_rd))
        new_yoy = None
        if py_rec is not None:
            py_av, py_val = py_rec
            if py_av and py_av <= asof_date and py_val is not None and py_val > 0:
                new_yoy = round((float(cliab) / float(py_val) - 1.0) * 100.0, 1)
        out[sym] = {
            **prev_entry,
            "contr_liab_yi": round(float(cliab) / 1e8, 2),
            "contr_liab_rpt": rd,
            "contr_liab_yoy": new_yoy,
            "contr_liab_qoq": None,
        }
    return out


def load_inputs():
    ind_raw = json.loads(config.INDUSTRIES_JSON.read_text(encoding="utf-8"))
    bm_raw = json.loads(config.BENCHMARKS_JSON.read_text(encoding="utf-8"))

    with closing(sqlite3.connect(config.BASE_MARKET_DB.as_uri() + "?mode=ro", uri=True)) as db:
        stocks = [
            {"symbol": s, "name": n, "listed": l, "origin": "base_pool"}
            for s, n, l in db.execute("SELECT symbol, name, listed FROM stock ORDER BY symbol").fetchall()
        ]
        rep_rows = db.execute(
            """SELECT symbol, rpt_date, rpt_type, available,
                      inc_oper, net_prof_pcom_cut, net_prof_pcom,
                      cost_oper, invt, acct_rcv, net_cf_oper
               FROM report WHERE version = 101 AND available IS NOT NULL AND available != ''
               ORDER BY symbol, rpt_date"""
        ).fetchall()
        mkt_rows = db.execute(
            """SELECT symbol, trade_date, pre_close, adj_factor,
                      pe_ttm, pb_mrq, suspended, st
               FROM market ORDER BY trade_date, symbol"""
        ).fetchall()
        q_rows = db.execute(
            """SELECT symbol, rpt_date, available, roe_weight_avg, roic, mny_cptl,
                      sht_ln, lt_ln, bnd_pay, gw, exp_rd, pur_fix_intg_ast,
                      ttl_eqy_pcom, net_cf_oper, inc_oper
               FROM report WHERE version = 101 AND available IS NOT NULL AND available != ''
               ORDER BY symbol, rpt_date"""
        ).fetchall()
    cohort_quality: dict[str, dict] = {}
    for (sym, rd, av, roe, roic, cash, sln, lln, bnd, gw, rd_exp, capex, eqy, cfo, rev) in q_rows:
        cohort_quality[sym] = {
            "rpt_date": rd, "available": av, "roe": roe, "roic": roic,
            "cash": cash, "sln": sln, "lln": lln, "bnd": bnd, "gw": gw,
            "rd_exp": rd_exp, "capex": capex, "eqy": eqy, "cfo": cfo, "rev": rev,
        }
    q_raw = json.loads(config.QUALITY_JSON.read_text(encoding="utf-8")) if config.QUALITY_JSON.exists() else {}
    q_extras = q_raw.get("by_symbol", {})
    for sym, pq in q_raw.get("patch_quality", {}).items():
        if sym not in cohort_quality:
            cohort_quality[sym] = {
                "rpt_date": pq.get("rpt_date"), "available": pq.get("available") or "",
                "roe": pq.get("roe_weight_avg"), "roic": pq.get("roic"),
                "cash": pq.get("mny_cptl"), "sln": pq.get("sht_ln"), "lln": pq.get("lt_ln"),
                "bnd": pq.get("bnd_pay"), "gw": pq.get("gw"), "rd_exp": pq.get("exp_rd"),
                "capex": pq.get("pur_fix_intg_ast"), "eqy": pq.get("ttl_eqy_pcom"),
                "cfo": pq.get("net_cf_oper"), "rev": pq.get("inc_oper"),
            }

    industries = dict(ind_raw["industries"])
    patch_counts: dict[str, int] = defaultdict(int)
    patch_rep = []
    patch_mkt = []
    if config.EXTRA_LEADERS_DB.exists() and config.EXTRA_INDUSTRIES_JSON.exists():
        p_ind = json.loads(config.EXTRA_INDUSTRIES_JSON.read_text(encoding="utf-8"))
        existing = {s["symbol"] for s in stocks}
        with closing(sqlite3.connect(config.EXTRA_LEADERS_DB.as_uri() + "?mode=ro", uri=True)) as pdb:
            p_stocks = pdb.execute("SELECT symbol, name, listed FROM stock ORDER BY symbol").fetchall()
            for sym, name, listed in p_stocks:
                if sym in existing or sym not in p_ind["industries"]:
                    continue
                origin_tag = p_ind["industries"][sym].get("origin_tag") or "extra_leader"
                stocks.append({"symbol": sym, "name": name, "listed": listed, "origin": origin_tag})
                industries[sym] = p_ind["industries"][sym]
                patch_counts[origin_tag] += 1
            patch_rep = pdb.execute(
                """SELECT symbol, rpt_date, rpt_type, available,
                          inc_oper, net_prof_pcom_cut, net_prof_pcom,
                          cost_oper, invt, acct_rcv, net_cf_oper
                   FROM report WHERE version = 101 AND available IS NOT NULL AND available != ''
                   ORDER BY symbol, rpt_date"""
            ).fetchall()
            patch_mkt = pdb.execute(
                """SELECT symbol, trade_date, adj_close, pe_ttm, pb_mrq, suspended
                   FROM market ORDER BY trade_date, symbol"""
            ).fetchall()

    inc_mkt = []
    inc_idx: dict[str, float] = {}
    inc_val = []
    inc_rep = []
    inc_cl_rows: list[tuple[str, str, str, float | None]] = []
    cl_base_map: dict[tuple[str, str], tuple[str, float | None]] = {}
    if config.INC_DB.exists():
        with closing(sqlite3.connect(config.INC_DB.as_uri() + "?mode=ro", uri=True)) as idb:
            tables = {r[0] for r in idb.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "market_daily" in tables:
                inc_mkt = idb.execute(
                    "SELECT symbol, trade_date, adj_close, suspended FROM market_daily WHERE adj_close IS NOT NULL AND adj_close > 0 ORDER BY trade_date, symbol"
                ).fetchall()
            if "index_daily" in tables:
                bm_key = bm_raw.get("primary_index", "SHSE.000300")
                inc_idx = {
                    d: float(c)
                    for d, c in idb.execute(
                        "SELECT trade_date, close FROM index_daily WHERE symbol=? AND close > 0 ORDER BY trade_date",
                        (bm_key,),
                    ).fetchall()
                }
                if not inc_idx:
                    inc_idx = {
                        d: float(c)
                        for d, c in idb.execute(
                            "SELECT trade_date, close FROM index_daily WHERE close > 0 ORDER BY trade_date"
                        ).fetchall()
                    }
            if "valuation_daily" in tables:
                inc_val = idb.execute(
                    "SELECT symbol, trade_date, pe_ttm, pb_mrq, dy_ttm, ps_ttm, tot_mv FROM valuation_daily ORDER BY trade_date, symbol"
                ).fetchall()
            if "contr_liab_base" in tables:
                for sym, rd, av, val in idb.execute(
                    "SELECT symbol, rpt_date, available, contr_liab FROM contr_liab_base"
                ).fetchall():
                    cl_base_map[(sym, rd)] = (av or "", val)
            if "report" in tables:
                inc_rep = idb.execute(
                    """SELECT symbol, rpt_date, rpt_type, available,
                              inc_oper, net_prof_pcom_cut, net_prof_pcom,
                              cost_oper, invt, acct_rcv, net_cf_oper
                       FROM report WHERE version = 101 AND available IS NOT NULL AND available != ''
                       ORDER BY symbol, rpt_date"""
                ).fetchall()
                inc_q_rows = idb.execute(
                    """SELECT symbol, rpt_date, available, roe_weight_avg, roic, mny_cptl,
                              sht_ln, lt_ln, bnd_pay, gw, exp_rd, pur_fix_intg_ast,
                              ttl_eqy_pcom, net_cf_oper, inc_oper, contr_liab
                       FROM report WHERE version = 101 AND available IS NOT NULL AND available != ''
                       ORDER BY symbol, rpt_date"""
                ).fetchall()
                for (sym, rd, av, roe, roic, cash, sln, lln, bnd, gw, rd_exp, capex, eqy, cfo, rev, cliab) in inc_q_rows:
                    prev_q = cohort_quality.get(sym)
                    if (not prev_q) or (rd > (prev_q.get("rpt_date") or "")) or (rd == prev_q.get("rpt_date") and av > (prev_q.get("available") or "")):
                        cohort_quality[sym] = {
                            "rpt_date": rd, "available": av, "roe": roe, "roic": roic,
                            "cash": cash, "sln": sln, "lln": lln, "bnd": bnd, "gw": gw,
                            "rd_exp": rd_exp, "capex": capex, "eqy": eqy, "cfo": cfo, "rev": rev,
                        }
                    if cliab is not None:
                        cl_base_map[(sym, rd)] = (av or "", cliab)
                        inc_cl_rows.append((sym, rd, av or "", cliab))

    # Overlay latest valuation_daily (tot_mv_yi, dy_ttm, ps_ttm) onto q_extras without touching baseline jun_mv
    base_qx_asof = q_raw.get("asof", "2026-01-01")
    max_asof = max((d for d in inc_idx), default=base_qx_asof)
    for sym, td, _pe, _pb, dy, ps, tot_mv in inc_val:
        if td >= base_qx_asof:
            entry = dict(q_extras.get(sym, {}))
            if tot_mv is not None and tot_mv > 0:
                entry["tot_mv_yi"] = round(float(tot_mv) / 1e8, 1)
            if dy is not None:
                entry["dy_ttm"] = round(float(dy), 2)
            if ps is not None:
                entry["ps_ttm"] = round(float(ps), 2)
            q_extras[sym] = entry
    if inc_cl_rows:
        q_extras = overlay_incremental_contr_liab(q_extras, inc_cl_rows, cl_base_map, max_asof)

    # Deduplicate reports strictly keeping earliest base row unless incremental has newer available for new rpt_date
    merged_rep_map: dict[tuple[str, str], tuple] = {}
    for row in list(rep_rows) + list(patch_rep):
        merged_rep_map[(row[0], row[1])] = row
    new_rep_cnt = 0
    for row in inc_rep:
        key = (row[0], row[1])
        if key not in merged_rep_map:
            merged_rep_map[key] = row
            new_rep_cnt += 1
    merged_reps = sorted(merged_rep_map.values(), key=lambda r: (r[0], r[1]))

    return stocks, ind_raw, industries, bm_raw, merged_reps, mkt_rows, patch_mkt, dict(patch_counts), q_extras, cohort_quality, inc_mkt, inc_idx, inc_val, new_rep_cnt


def build_report_index(rep_rows):
    by_sym: dict[str, list[dict]] = defaultdict(list)
    by_sym_date: dict[tuple[str, str], dict] = {}
    for (sym, rpt_date, rpt_type, available, inc_oper, net_cut, net_pcom, cost_oper, invt, acct_rcv, cfo) in rep_rows:
        rec = {
            "rpt_date": rpt_date,
            "rpt_type": rpt_type,
            "available": available,
            "inc_oper": inc_oper,
            "net_cut": net_cut,
            "net_pcom": net_pcom,
            "cost_oper": cost_oper,
            "invt": invt,
            "acct_rcv": acct_rcv,
            "cfo": cfo,
        }
        by_sym[sym].append(rec)
        by_sym_date[(sym, rpt_date)] = rec
    return by_sym, by_sym_date


def prev_year_date(rpt_date: str) -> str:
    return f"{int(rpt_date[:4]) - 1}{rpt_date[4:]}"


def standalone_quarter_vals(sym: str, rpt: dict, by_sym_date: dict, asof: str | None = None) -> dict | None:
    """Compute standalone single-quarter revenue, profit, and cost from cumulative v101 reports."""
    rt = rpt["rpt_type"]
    rd = rpt["rpt_date"]
    p_curr = rpt["net_cut"] if rpt["net_cut"] is not None else rpt["net_pcom"]
    if rt == 1:
        return {"inc_oper": rpt["inc_oper"], "cost_oper": rpt["cost_oper"], "profit": p_curr}
    suf = PREV_CUM_SUFFIX.get(rt)
    if not suf:
        return None
    prev_q = by_sym_date.get((sym, f"{rd[:4]}{suf}"))
    if prev_q is None:
        return None
    if asof is not None and prev_q["available"] > asof:
        return None
    p_prev = prev_q["net_cut"] if prev_q["net_cut"] is not None else prev_q["net_pcom"]
    inc_q = (rpt["inc_oper"] - prev_q["inc_oper"]) if (rpt["inc_oper"] is not None and prev_q["inc_oper"] is not None) else None
    cost_q = (rpt["cost_oper"] - prev_q["cost_oper"]) if (rpt["cost_oper"] is not None and prev_q["cost_oper"] is not None) else None
    prof_q = (p_curr - p_prev) if (p_curr is not None and p_prev is not None) else None
    return {"inc_oper": inc_q, "cost_oper": cost_q, "profit": prof_q}


def calc_stock_fund_record(sym: str, latest: dict, prev: dict, l1: str, by_sym_date: dict, asof: str | None = None) -> dict:
    rev_yoy = safe_yoy(latest["inc_oper"], prev["inc_oper"])
    curr_p = latest["net_cut"] if latest["net_cut"] is not None else latest["net_pcom"]
    prev_p = prev["net_cut"] if prev["net_cut"] is not None else prev["net_pcom"]
    prof_improved = None
    prof_yoy = None
    if curr_p is not None and prev_p is not None:
        if prev_p > 0:
            prof_yoy = (curr_p - prev_p) / prev_p
            prof_improved = curr_p > prev_p
        else:
            prof_improved = curr_p > prev_p

    # Standalone single-quarter YoY & GM delta
    sq_curr = standalone_quarter_vals(sym, latest, by_sym_date, asof)
    sq_prev = standalone_quarter_vals(sym, prev, by_sym_date, asof)
    rev_q_yoy = safe_yoy(sq_curr["inc_oper"], sq_prev["inc_oper"]) if (sq_curr and sq_prev) else None
    prof_q_yoy = safe_yoy(sq_curr["profit"], sq_prev["profit"]) if (sq_curr and sq_prev) else None
    gm_q_chg_pp = None
    if (
        l1 not in FINANCIAL_L1
        and sq_curr and sq_prev
        and sq_curr["inc_oper"] and sq_curr["inc_oper"] > 0
        and sq_prev["inc_oper"] and sq_prev["inc_oper"] > 0
        and sq_curr["cost_oper"] is not None and sq_prev["cost_oper"] is not None
    ):
        gm_q_chg_pp = ((1.0 - sq_curr["cost_oper"] / sq_curr["inc_oper"]) - (1.0 - sq_prev["cost_oper"] / sq_prev["inc_oper"])) * 100.0

    gm_chg_pp = None
    if (
        l1 not in FINANCIAL_L1
        and latest["inc_oper"] and latest["inc_oper"] > 0
        and prev["inc_oper"] and prev["inc_oper"] > 0
        and latest["cost_oper"] is not None
        and prev["cost_oper"] is not None
    ):
        gm_chg_pp = ((1.0 - latest["cost_oper"] / latest["inc_oper"]) - (1.0 - prev["cost_oper"] / prev["inc_oper"])) * 100.0

    invt_yoy = safe_yoy(latest["invt"], prev["invt"]) if l1 not in FINANCIAL_L1 else None
    rcv_yoy = safe_yoy(latest["acct_rcv"], prev["acct_rcv"]) if l1 not in FINANCIAL_L1 else None
    wc_warn = False
    if rev_yoy is not None:
        for wy in (invt_yoy, rcv_yoy):
            if wy is not None and wy >= 0.40 and (wy - rev_yoy) >= 0.30:
                wc_warn = True

    cfo_pos = (latest["cfo"] is not None and latest["cfo"] > 0) if l1 not in FINANCIAL_L1 else None
    return {
        "rpt_date": latest["rpt_date"],
        "available": latest["available"],
        "rev_yoy": rev_yoy,
        "prof_yoy": prof_yoy,
        "rev_q_yoy": rev_q_yoy,
        "prof_q_yoy": prof_q_yoy,
        "gm_q_chg_pp": gm_q_chg_pp,
        "prof_improved": prof_improved,
        "gm_chg_pp": gm_chg_pp,
        "wc_warn": wc_warn,
        "cfo_pos": cfo_pos,
    }


def stock_fundamental_at(sym: str, l1: str, asof: str, by_sym, by_sym_date) -> dict | None:
    recs = [r for r in by_sym.get(sym, ()) if r["available"] <= asof]
    if not recs:
        return None
    latest = recs[-1]
    prev = by_sym_date.get((sym, prev_year_date(latest["rpt_date"])))
    if prev is None or prev["available"] > asof:
        return None
    return calc_stock_fund_record(sym, latest, prev, l1, by_sym_date, asof)


def build_market_matrices(stocks, mkt_rows, patch_mkt, bm_raw, inc_mkt=None, inc_idx=None, inc_val=None):
    syms = [s["symbol"] for s in stocks]
    sym_idx = {s: i for i, s in enumerate(syms)}
    base_all_dates = sorted({r[1] for r in mkt_rows})
    base_close_dates = base_all_dates[:-1]  # aligned to pre_close[t+1] -> through 2026-12-17
    base_last_close = base_close_dates[-1]
    extra_dates = set()
    if inc_idx:
        extra_dates.update(d for d in inc_idx if d > base_last_close)
    elif inc_mkt:
        extra_dates.update(r[1] for r in inc_mkt if r[1] > base_last_close)
    close_dates = base_close_dates + sorted(extra_dates)
    date_idx = {d: i for i, d in enumerate(base_all_dates)}
    close_date_idx = {d: i for i, d in enumerate(close_dates)}

    n_d, n_s = len(close_dates), len(syms)
    n_base_d = len(base_close_dates)
    adj_close = np.full((n_d, n_s), np.nan, dtype=np.float64)
    pe = np.full((n_d, n_s), np.nan, dtype=np.float64)
    pb = np.full((n_d, n_s), np.nan, dtype=np.float64)
    suspended = np.zeros((n_d, n_s), dtype=np.bool_)

    for sym, td, pre_c, af, pe_v, pb_v, susp, _st in mkt_rows:
        di = date_idx[td]
        si = sym_idx[sym]
        if di > 0 and pre_c is not None and af is not None and pre_c > 0 and af > 0:
            adj_close[di - 1, si] = pre_c * af
        if di < n_base_d:
            if pe_v is not None and pe_v > 0:
                pe[di, si] = pe_v
            if pb_v is not None and pb_v > 0:
                pb[di, si] = pb_v
            if susp:
                suspended[di, si] = True

    for sym, td, ac, pe_v, pb_v, susp in patch_mkt:
        if sym not in sym_idx or td not in close_date_idx:
            continue
        ci = close_date_idx[td]
        si = sym_idx[sym]
        if ac is not None and ac > 0:
            adj_close[ci, si] = ac
        if pe_v is not None and pe_v > 0:
            pe[ci, si] = pe_v
        if pb_v is not None and pb_v > 0:
            pb[ci, si] = pb_v
        if susp:
            suspended[ci, si] = True

    # Stitch incremental post-adjusted prices strictly using latest overlapping valid trading day ratio
    inc_meta = {
        "base_close_asof": base_last_close,
        "extra_trading_days": len(extra_dates),
        "stitched_stocks": 0,
        "unmatched_stocks": 0,
        "stitch_errors": 0,
        "csi_anchor": None,
        "csi_scale": 1.0,
    }
    if inc_mkt:
        inc_by_sym: dict[str, dict[str, tuple[float, int]]] = defaultdict(dict)
        for sym, td, ac, susp in inc_mkt:
            if sym in sym_idx and td in close_date_idx and ac is not None and ac > 0:
                inc_by_sym[sym][td] = (float(ac), int(susp or 0))
        for sym, day_map in inc_by_sym.items():
            si = sym_idx[sym]
            valid_idx = np.flatnonzero(np.isfinite(adj_close[:, si]) & (adj_close[:, si] > 0))
            if len(valid_idx) == 0:
                inc_meta["unmatched_stocks"] += 1
                continue
            base_last_d = close_dates[int(valid_idx[-1])]
            base_map = {close_dates[int(i)]: float(adj_close[int(i), si]) for i in valid_idx if close_dates[int(i)] in day_map}
            fresh_map = {d: v[0] for d, v in day_map.items()}
            try:
                merged_map, anchor, _scale = stitch_series_by_overlap(base_map, fresh_map)
            except ValueError:
                inc_meta["stitch_errors"] += 1
                continue
            if anchor is None:
                inc_meta["unmatched_stocks"] += 1
                continue
            appended = False
            for d, ac_v in merged_map.items():
                if d > base_last_d and d in close_date_idx:
                    ci = close_date_idx[d]
                    if not np.isfinite(adj_close[ci, si]):
                        adj_close[ci, si] = ac_v
                        suspended[ci, si] = bool(day_map[d][1])
                        appended = True
            if appended:
                inc_meta["stitched_stocks"] += 1

    if inc_val:
        for sym, td, pe_v, pb_v, _dy, _ps, _mv in inc_val:
            if sym not in sym_idx or td not in close_date_idx:
                continue
            ci = close_date_idx[td]
            si = sym_idx[sym]
            if not np.isfinite(pe[ci, si]) and pe_v is not None and pe_v > 0:
                pe[ci, si] = pe_v
            if not np.isfinite(pb[ci, si]) and pb_v is not None and pb_v > 0:
                pb[ci, si] = pb_v

    ret = np.full((n_d, n_s), np.nan, dtype=np.float64)
    prev_c = adj_close[:-1]
    curr_c = adj_close[1:]
    valid = np.isfinite(prev_c) & np.isfinite(curr_c) & (prev_c > 0) & (~suspended[1:])
    r_slice = np.where(valid, curr_c / prev_c - 1.0, np.nan)
    r_slice = np.where(np.abs(r_slice) <= 0.50, r_slice, np.nan)
    ret[1:] = r_slice

    bm_key = bm_raw.get("primary_index", "SHSE.000300")
    if bm_key not in bm_raw["indices"]:
        bm_key = next(iter(bm_raw["indices"]))
    csi_base_map = {x["d"]: float(x["c"]) for x in bm_raw["indices"][bm_key]["series"]}
    if inc_idx:
        csi_merged, csi_anchor, csi_scale = stitch_series_by_overlap(csi_base_map, inc_idx)
        inc_meta["csi_anchor"] = csi_anchor
        inc_meta["csi_scale"] = round(csi_scale, 6)
    else:
        csi_merged = csi_base_map
    csi = np.array([csi_merged.get(d, np.nan) for d in close_dates], dtype=np.float64)
    return {
        "symbols": syms,
        "close_dates": close_dates,
        "adj_close": adj_close,
        "ret": ret,
        "pe": pe,
        "pb": pb,
        "csi": csi,
        "incremental_meta": inc_meta,
    }


def industry_series(member_indices: list[int], mat: dict):
    sub_ret = mat["ret"][:, member_indices]
    counts = np.sum(np.isfinite(sub_ret), axis=1)
    sums = np.nansum(sub_ret, axis=1)
    daily_r = np.where(counts > 0, sums / np.maximum(counts, 1), 0.0)
    daily_r[0] = 0.0
    wealth = np.cumprod(1.0 + daily_r)

    pe_med = np.full(len(mat["close_dates"]), np.nan, dtype=np.float64)
    pb_med = np.full(len(mat["close_dates"]), np.nan, dtype=np.float64)
    sub_pe = mat["pe"][:, member_indices]
    sub_pb = mat["pb"][:, member_indices]
    for i in np.flatnonzero(np.sum(np.isfinite(sub_pe), axis=1) > 0):
        pe_med[i] = float(np.nanmedian(sub_pe[i]))
    for i in np.flatnonzero(np.sum(np.isfinite(sub_pb), axis=1) > 0):
        pb_med[i] = float(np.nanmedian(sub_pb[i]))
    return wealth, pe_med, pb_med


def trailing_pct(series: np.ndarray, idx: int, min_obs: int = 250) -> float | None:
    val = series[idx]
    if not np.isfinite(val):
        return None
    hist = series[: idx + 1]
    hist = hist[np.isfinite(hist)]
    if len(hist) < min_obs:
        return None
    return float(np.mean(hist <= val) * 100.0)


def window_ret(curve: np.ndarray, idx: int, lag: int) -> float | None:
    if idx < lag or curve[idx - lag] <= 0 or not np.isfinite(curve[idx]) or not np.isfinite(curve[idx - lag]):
        return None
    return float(curve[idx] / curve[idx - lag] - 1.0)


def median_or_none(vals):
    clean = [v for v in vals if v is not None and np.isfinite(v)]
    return round(float(np.median(clean)), 4) if clean else None


def ratio_or_none(flags):
    clean = [f for f in flags if f is not None]
    return float(sum(1 for f in clean if f) / len(clean)) if clean else None


def compute_snapshot(asof_date, groups, sym_to_idx, mat, by_sym, by_sym_date, series_cache, level_label, include_stock_drill=False, q_extras=None, cohort_quality=None):
    dates = mat["close_dates"]
    q_extras = q_extras or {}
    cohort_quality = cohort_quality or {}
    t = max(i for i, d in enumerate(dates) if d <= asof_date)
    eff_date = dates[t]
    bm_r = {w: window_ret(mat["csi"], t, w) for w in (20, 60, 120, 250)}
    rows = []

    for gkey, members in sorted(groups.items()):
        l1 = gkey.split("-", 1)[0]
        m_idxs = [sym_to_idx[m["symbol"]] for m in members]
        if gkey not in series_cache:
            series_cache[gkey] = industry_series(m_idxs, mat)
        wealth, pe_med, pb_med = series_cache[gkey]

        ind_r = {w: window_ret(wealth, t, w) for w in (20, 60, 120, 250)}
        exc = {
            w: (round((ind_r[w] - bm_r[w]) * 100, 2) if ind_r[w] is not None and bm_r[w] is not None else None)
            for w in (20, 60, 120, 250)
        }

        fund_items = []
        stock_details = []
        n_extra = 0
        for m in members:
            if m["origin"] != "base_pool":
                n_extra += 1
            f = stock_fundamental_at(m["symbol"], l1, eff_date, by_sym, by_sym_date)
            si = sym_to_idx[m["symbol"]]
            if f:
                fund_items.append(f)
            detail = {
                "symbol": m["symbol"],
                "name": m["name"],
                "origin": m["origin"],
                "rpt_date": f["rpt_date"] if f else None,
                "rev_yoy": round(f["rev_yoy"] * 100, 1) if f and f["rev_yoy"] is not None else None,
                "prof_yoy": round(f["prof_yoy"] * 100, 1) if f and f["prof_yoy"] is not None else None,
                "rev_q_yoy": round(f["rev_q_yoy"] * 100, 1) if f and f["rev_q_yoy"] is not None else None,
                "prof_q_yoy": round(f["prof_q_yoy"] * 100, 1) if f and f["prof_q_yoy"] is not None else None,
                "gm_chg_pp": round(f["gm_chg_pp"], 2) if f and f["gm_chg_pp"] is not None else None,
                "cfo_pos": f["cfo_pos"] if f else None,
                "wc_warn": f["wc_warn"] if f else False,
                "pe": round(float(mat["pe"][t, si]), 1) if np.isfinite(mat["pe"][t, si]) else None,
                "pb": round(float(mat["pb"][t, si]), 2) if np.isfinite(mat["pb"][t, si]) else None,
            }
            if include_stock_drill:
                sp = trailing_pct(mat["pe"][:, si], t, min_obs=120)
                sb = trailing_pct(mat["pb"][:, si], t, min_obs=120)
                s60 = window_ret(mat["adj_close"][:, si], t, 60)
                s120 = window_ret(mat["adj_close"][:, si], t, 120)
                detail["pe_pct"] = round(sp, 1) if sp is not None else None
                detail["pb_pct"] = round(sb, 1) if sb is not None else None
                detail["ret_60d"] = round(s60 * 100, 2) if s60 is not None else None
                detail["ret_120d"] = round(s120 * 100, 2) if s120 is not None else None
                detail["exc_60d_ind"] = round((s60 - ind_r[60]) * 100, 2) if (s60 is not None and ind_r[60] is not None) else None
                detail["exc_120d_ind"] = round((s120 - ind_r[120]) * 100, 2) if (s120 is not None and ind_r[120] is not None) else None
                qx = q_extras.get(m["symbol"], {})
                detail["tot_mv_yi"] = qx.get("tot_mv_yi")
                detail["tot_mv_jun_yi"] = qx.get("tot_mv_jun_yi")
                detail["dy_ttm"] = qx.get("dy_ttm")
                detail["ps_ttm"] = qx.get("ps_ttm")
                detail["contr_liab_yi"] = qx.get("contr_liab_yi")
                detail["contr_liab_yoy"] = qx.get("contr_liab_yoy")
                detail["contr_liab_qoq"] = qx.get("contr_liab_qoq")
                cq = cohort_quality.get(m["symbol"])
                if cq and cq["available"] <= eff_date:
                    eqy = cq["eqy"]
                    debt = (cq["sln"] or 0.0) + (cq["lln"] or 0.0) + (cq["bnd"] or 0.0)
                    gw_r = (cq["gw"] / eqy * 100.0) if (cq["gw"] is not None and eqy and eqy > 0) else None
                    nc_r = ((cq["cash"] - debt) / eqy * 100.0) if (cq["cash"] is not None and eqy and eqy > 0) else None
                    rd_r = (cq["rd_exp"] / cq["rev"] * 100.0) if (cq["rd_exp"] is not None and cq["rev"] and cq["rev"] > 0) else None
                    fcf_p = ((cq["cfo"] - cq["capex"]) > 0) if (cq["cfo"] is not None and cq["capex"] is not None and l1 not in FINANCIAL_L1) else None
                    detail["roe"] = round(float(cq["roe"]), 2) if cq["roe"] is not None else None
                    detail["roic"] = round(float(cq["roic"]), 2) if cq["roic"] is not None else None
                    detail["rd_ratio"] = round(float(rd_r), 2) if rd_r is not None else None
                    detail["fcf_pos"] = fcf_p
                    detail["net_cash_ratio"] = round(float(nc_r), 1) if nc_r is not None else None
                    detail["gw_ratio"] = round(float(gw_r), 1) if gw_r is not None else None
                    detail["gw_warn"] = bool(gw_r is not None and gw_r >= 30.0)
                else:
                    detail["roe"] = None
                    detail["roic"] = None
                    detail["rd_ratio"] = None
                    detail["fcf_pos"] = None
                    detail["net_cash_ratio"] = None
                    detail["gw_ratio"] = None
                    detail["gw_warn"] = False
            stock_details.append(detail)

        n_total = len(members)
        n_rep = len(fund_items)
        rev_pos_r = ratio_or_none([f["rev_yoy"] > 0 if f["rev_yoy"] is not None else None for f in fund_items])
        prof_imp_r = ratio_or_none([f["prof_improved"] for f in fund_items])
        gm_imp_r = ratio_or_none([f["gm_chg_pp"] > 0 if f["gm_chg_pp"] is not None else None for f in fund_items])
        cfo_pos_r = ratio_or_none([f["cfo_pos"] for f in fund_items])
        wc_warn_r = ratio_or_none([f["wc_warn"] for f in fund_items]) if l1 not in FINANCIAL_L1 else None

        rev_med = median_or_none([f["rev_yoy"] for f in fund_items])
        prof_med = median_or_none([f["prof_yoy"] for f in fund_items])
        rev_q_med = median_or_none([f["rev_q_yoy"] for f in fund_items])
        prof_q_med = median_or_none([f["prof_q_yoy"] for f in fund_items])
        gm_med_pp = median_or_none([f["gm_chg_pp"] for f in fund_items])

        parts = [p for p in (rev_pos_r, prof_imp_r, gm_imp_r, cfo_pos_r) if p is not None]
        fund_score = None
        if parts and n_rep >= MIN_ELIGIBLE:
            raw_f = sum(parts) / len(parts)
            fund_score = round(max(0.0, min(100.0, (raw_f - 0.15 * (wc_warn_r or 0.0)) * 100.0)), 1)

        pe_val = round(float(pe_med[t]), 2) if np.isfinite(pe_med[t]) else None
        pb_val = round(float(pb_med[t]), 2) if np.isfinite(pb_med[t]) else None
        pe_pct = trailing_pct(pe_med, t)
        pb_pct = trailing_pct(pb_med, t)
        pct_parts = [p for p in (pe_pct, pb_pct) if p is not None]
        val_pct = round(float(np.mean(pct_parts)), 1) if pct_parts else None
        val_room = round(100.0 - val_pct, 1) if val_pct is not None else None
        rpt_dates = sorted({f["rpt_date"] for f in fund_items})
        mv_sum = round(sum(d["tot_mv_yi"] for d in stock_details if d.get("tot_mv_yi")), 1) if include_stock_drill else None
        cap_ret_120d = None
        cap_exc_120d = None
        dy_med = None
        cl_yoy_med = None
        gw_warn_cnt = None
        wc_warn_cnt = None
        fcf_pos_pct = None
        if include_stock_drill:
            cw_num = sum(d["tot_mv_jun_yi"] * d["ret_120d"] for d in stock_details if d.get("tot_mv_jun_yi") and d.get("ret_120d") is not None)
            cw_den = sum(d["tot_mv_jun_yi"] for d in stock_details if d.get("tot_mv_jun_yi") and d.get("ret_120d") is not None)
            if cw_den > 0:
                cap_ret_120d = round(cw_num / cw_den, 2)
                if bm_r[120] is not None:
                    cap_exc_120d = round(cap_ret_120d - bm_r[120] * 100.0, 2)
            dy_vals = [d["dy_ttm"] for d in stock_details if d.get("dy_ttm") is not None and d["dy_ttm"] >= 0]
            if dy_vals:
                dy_med = round(float(np.median(dy_vals)), 2)
            cl_vals = [d["contr_liab_yoy"] for d in stock_details if d.get("contr_liab_yoy") is not None]
            if cl_vals:
                cl_yoy_med = round(float(np.median(cl_vals)), 1)
            gw_warn_cnt = sum(1 for d in stock_details if d.get("gw_warn"))
            wc_warn_cnt = sum(1 for d in stock_details if d.get("wc_warn"))
            fcf_flags = [d["fcf_pos"] for d in stock_details if d.get("fcf_pos") is not None]
            if fcf_flags:
                fcf_pos_pct = round(sum(1 for x in fcf_flags if x) / len(fcf_flags) * 100.0, 1)

        rows.append({
            "industry": gkey,
            "l1": l1,
            "l2": gkey.split("-", 1)[1] if "-" in gkey else gkey,
            "level": level_label,
            "n_stocks": n_total,
            "n_extra": n_extra,
            "n_reported": n_rep,
            "eligible": n_total >= MIN_ELIGIBLE and n_rep >= MIN_ELIGIBLE,
            "latest_rpt": rpt_dates[-1] if rpt_dates else None,
            "rev_pos_pct": round(rev_pos_r * 100, 1) if rev_pos_r is not None else None,
            "prof_imp_pct": round(prof_imp_r * 100, 1) if prof_imp_r is not None else None,
            "gm_imp_pct": round(gm_imp_r * 100, 1) if gm_imp_r is not None else None,
            "cfo_pos_pct": round(cfo_pos_r * 100, 1) if cfo_pos_r is not None else None,
            "wc_warn_pct": round(wc_warn_r * 100, 1) if wc_warn_r is not None else None,
            "rev_med_pct": round(rev_med * 100, 1) if rev_med is not None else None,
            "prof_med_pct": round(prof_med * 100, 1) if prof_med is not None else None,
            "rev_q_med_pct": round(rev_q_med * 100, 1) if rev_q_med is not None else None,
            "prof_q_med_pct": round(prof_q_med * 100, 1) if prof_q_med is not None else None,
            "gm_med_pp": round(gm_med_pp, 2) if gm_med_pp is not None else None,
            "fund_score": fund_score,
            "ret_20d": round(ind_r[20] * 100, 2) if ind_r[20] is not None else None,
            "ret_60d": round(ind_r[60] * 100, 2) if ind_r[60] is not None else None,
            "ret_120d": round(ind_r[120] * 100, 2) if ind_r[120] is not None else None,
            "ret_250d": round(ind_r[250] * 100, 2) if ind_r[250] is not None else None,
            "exc_20d": exc[20],
            "exc_60d": exc[60],
            "exc_120d": exc[120],
            "exc_250d": exc[250],
            "pe_med": pe_val,
            "pb_med": pb_val,
            "pe_pct": round(pe_pct, 1) if pe_pct is not None else None,
            "pb_pct": round(pb_pct, 1) if pb_pct is not None else None,
            "val_pct": val_pct,
            "val_room": val_room,
            "tot_mv_yi_sum": mv_sum,
            "cap_ret_120d": cap_ret_120d,
            "cap_exc_120d": cap_exc_120d,
            "dy_med": dy_med,
            "contr_liab_yoy_med": cl_yoy_med,
            "gw_warn_cnt": gw_warn_cnt,
            "wc_warn_cnt": wc_warn_cnt,
            "fcf_pos_pct": fcf_pos_pct,
            "stocks": stock_details,
            "_wealth_idx": t,
        })

    elig = [r for r in rows if r["eligible"] and r["exc_60d"] is not None and r["exc_120d"] is not None]
    mom_raw = {r["industry"]: 0.5 * r["exc_60d"] + 0.5 * r["exc_120d"] for r in elig}
    sorted_m = sorted(mom_raw.values())

    for r in rows:
        if r["industry"] in mom_raw and len(sorted_m) > 1:
            r["mom_score"] = round(sum(1 for x in sorted_m if x <= mom_raw[r["industry"]]) / len(sorted_m) * 100.0, 1)
        else:
            r["mom_score"] = None

        if not r["eligible"] or r["fund_score"] is None:
            r["quadrant"] = "样本过少（暂不排名）"
            r["radar_score"] = None
        else:
            fs, vr, e60, e120 = r["fund_score"], r["val_room"], r["exc_60d"], r["exc_120d"]
            r["radar_score"] = round(
                0.55 * fs + 0.30 * (vr if vr is not None else 50.0) + 0.15 * (r["mom_score"] if r["mom_score"] is not None else 50.0),
                1,
            )
            if fs >= 60 and (vr is not None and vr >= 50) and (e120 is None or e120 < 15):
                r["quadrant"] = "早期拐点（低拥挤）"
            elif fs >= 60 and (e60 is not None and e60 >= 0):
                r["quadrant"] = "景气共振（已启动）"
            elif fs < 50 and (e120 is not None and e120 >= 15):
                r["quadrant"] = "预期先行（基本面未跟）"
            elif fs < 50 and (vr is not None and vr >= 60):
                r["quadrant"] = "筑底观察（便宜未改善）"
            elif fs < 45 and (vr is not None and vr < 35):
                r["quadrant"] = "景气偏弱（且不便宜）"
            else:
                r["quadrant"] = "中性分化"

    rows.sort(key=lambda r: (r["radar_score"] is None, -(r["radar_score"] or -1), r["industry"]))
    return eff_date, {k: (round(v * 100, 2) if v is not None else None) for k, v in bm_r.items()}, rows


def build_dossier_series(ind_key: str, members: list[dict], mat: dict, by_sym, by_sym_date, cache: dict, industries: dict):
    wealth, pe_med, pb_med = cache[ind_key]
    dates = mat["close_dates"]

    q_dates = sorted({
        r["rpt_date"]
        for m in members
        for r in by_sym.get(m["symbol"], ())
        if "2018-03-31" <= r["rpt_date"] <= dates[-1]
    })
    fund_series = []
    for qd in q_dates:
        recs = []
        for m in members:
            curr = by_sym_date.get((m["symbol"], qd))
            prev = by_sym_date.get((m["symbol"], prev_year_date(qd)))
            if curr and prev:
                l1 = industries[m["symbol"]]["em_l1"]
                recs.append(calc_stock_fund_record(m["symbol"], curr, prev, l1, by_sym_date))
        if not recs:
            continue
        rev_m = median_or_none([x["rev_yoy"] for x in recs])
        prof_m = median_or_none([x["prof_yoy"] for x in recs])
        rev_qm = median_or_none([x["rev_q_yoy"] for x in recs])
        prof_qm = median_or_none([x["prof_q_yoy"] for x in recs])
        gm_m = median_or_none([x["gm_chg_pp"] for x in recs])
        gm_qm = median_or_none([x["gm_q_chg_pp"] for x in recs])
        wc_r = ratio_or_none([x["wc_warn"] for x in recs])
        fund_series.append({
            "q": f"{qd[:4]}Q{ {3: 1, 6: 2, 9: 3, 12: 4}[int(qd[5:7])] }",
            "rpt_date": qd,
            "n": len(recs),
            "rev_yoy": round(rev_m * 100, 1) if rev_m is not None else None,
            "prof_yoy": round(prof_m * 100, 1) if prof_m is not None else None,
            "rev_q_yoy": round(rev_qm * 100, 1) if rev_qm is not None else None,
            "prof_q_yoy": round(prof_qm * 100, 1) if prof_qm is not None else None,
            "gm_chg_pp": round(gm_m, 2) if gm_m is not None else None,
            "gm_q_chg_pp": round(gm_qm, 2) if gm_qm is not None else None,
            "wc_warn_pct": round(wc_r * 100, 1) if wc_r is not None else None,
        })

    month_last = {}
    for i, d in enumerate(dates):
        if d >= "2018-01-01":
            month_last[d[:7]] = i
    idxs = [month_last[k] for k in sorted(month_last)]
    base_i = idxs[0]
    w_base = wealth[base_i] if wealth[base_i] > 0 else 1.0
    c_base = mat["csi"][base_i] if np.isfinite(mat["csi"][base_i]) and mat["csi"][base_i] > 0 else 1.0
    mkt_series = []
    for i in idxs:
        rel_idx = (wealth[i] / w_base) / (mat["csi"][i] / c_base) * 100.0 if (np.isfinite(mat["csi"][i]) and mat["csi"][i] > 0) else None
        pe_p = trailing_pct(pe_med, i)
        pb_p = trailing_pct(pb_med, i)
        parts = [p for p in (pe_p, pb_p) if p is not None]
        mkt_series.append({
            "ym": dates[i][:7],
            "date": dates[i],
            "ind_idx": round(float(wealth[i] / w_base * 100.0), 1),
            "csi_idx": round(float(mat["csi"][i] / c_base * 100.0), 1) if np.isfinite(mat["csi"][i]) else None,
            "rel_idx": round(float(rel_idx), 1) if rel_idx is not None else None,
            "pe_pct": round(pe_p, 1) if pe_p is not None else None,
            "pb_pct": round(pb_p, 1) if pb_p is not None else None,
            "val_pct": round(float(np.mean(parts)), 1) if parts else None,
        })
    return {"fundamental": fund_series, "market": mkt_series}


def load_active_dossier_l2(db_path: Path | None = None) -> list[str]:
    """Collect active dossier L2 industries from SQLite theses and/or resolved seed JSON."""
    target_db = db_path or config.MEMORY_DB
    out: list[str] = []
    seen: set[str] = set()
    if target_db.exists():
        try:
            with closing(sqlite3.connect(target_db.as_uri() + "?mode=ro", uri=True)) as db:
                has_tbl = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='theses'"
                ).fetchone()
                if has_tbl:
                    for (ind,) in db.execute(
                        "SELECT DISTINCT industry FROM theses WHERE status != 'archived' ORDER BY sort_order, card_id"
                    ).fetchall():
                        if ind and ind not in seen:
                            out.append(ind)
                            seen.add(ind)
        except Exception:
            pass
    seed_p = config.resolve_seed_path()
    if seed_p.exists():
        try:
            seed = json.loads(seed_p.read_text(encoding="utf-8"))
            for c in seed.get("cards", []):
                ind = c.get("industry")
                if ind and ind not in seen:
                    out.append(ind)
                    seen.add(ind)
        except Exception:
            pass
    return out


def run_replay(groups, sym_to_idx, mat, by_sym, by_sym_date, series_cache, collect_checkpoints=True, dossier_l2=None):
    dates = mat["close_dates"]
    target_dossiers = set(dossier_l2 or DOSSIER_L2)
    replay_records = []
    quad_stats = defaultdict(list)
    top_vs_bot = []
    dossier_checkpoints = defaultdict(list)
    # 4-factor ablation across all half-year windows (Top10 - Bot10 spread)
    factor_keys = [
        ("radar_score", "复合分 (55/30/15)"),
        ("fund_score", "纯基本面分"),
        ("val_room", "纯估值空间"),
        ("mom_score", "纯相对动量"),
    ]
    ablation_spreads: dict[str, list[float]] = {k: [] for k, _ in factor_keys}
    ablation_top_ew: dict[str, list[float]] = {k: [] for k, _ in factor_keys}

    for cutoff in REPLAY_DATES:
        if cutoff < dates[0]:
            continue
        eff_date, _bm_r, rows = compute_snapshot(cutoff, groups, sym_to_idx, mat, by_sym, by_sym_date, series_cache, "L2")
        t = rows[0]["_wealth_idx"]
        t_fwd = t + 120
        has_fwd = t_fwd < len(dates)
        fwd_date = dates[t_fwd] if has_fwd else dates[-1]
        actual_fwd_len = (t_fwd - t) if has_fwd else (len(dates) - 1 - t)
        if actual_fwd_len < 60:
            continue
        bm_fwd = mat["csi"][t + actual_fwd_len] / mat["csi"][t] - 1.0

        elig = [r for r in rows if r["eligible"] and r["radar_score"] is not None]
        raw_fwds = {
            r["industry"]: (series_cache[r["industry"]][0][t + actual_fwd_len] / series_cache[r["industry"]][0][t] - 1.0) * 100.0
            for r in elig
        }
        cohort_ew_fwd = float(np.mean(list(raw_fwds.values()))) if raw_fwds else 0.0

        # Factor ablation at this cutoff
        for fk, _lbl in factor_keys:
            ranked = sorted([r for r in elig if r.get(fk) is not None], key=lambda x: -x[fk])
            if len(ranked) >= 4:
                k_b = 10 if len(ranked) >= 20 else (len(ranked) // 2)
                t10 = [raw_fwds[r["industry"]] - cohort_ew_fwd for r in ranked[:k_b]]
                b10 = [raw_fwds[r["industry"]] - cohort_ew_fwd for r in ranked[-k_b:]]
                ablation_spreads[fk].append(float(np.mean(t10) - np.mean(b10)))
                ablation_top_ew[fk].append(float(np.mean(t10)))

        snap_items, top_exc, bot_exc = [], [], []
        for rank_i, r in enumerate(elig):
            fwd_r_pct = raw_fwds[r["industry"]]
            fwd_exc = fwd_r_pct - bm_fwd * 100.0
            fwd_vs_ew = fwd_r_pct - cohort_ew_fwd
            quad_stats[r["quadrant"]].append((fwd_exc, fwd_vs_ew))
            k_b = 10 if len(elig) >= 20 else max(1, len(elig) // 2)
            if rank_i < k_b:
                top_exc.append((fwd_exc, fwd_vs_ew))
            if rank_i >= len(elig) - k_b:
                bot_exc.append((fwd_exc, fwd_vs_ew))
            snap_items.append({
                "industry": r["industry"],
                "quadrant": r["quadrant"],
                "radar_score": r["radar_score"],
                "fund_score": r["fund_score"],
                "val_room": r["val_room"],
                "exc_120d": r["exc_120d"],
                "fwd_exc_pct": round(float(fwd_exc), 2),
                "fwd_vs_ew_pct": round(float(fwd_vs_ew), 2),
                "fwd_ret_pct": round(float(fwd_r_pct), 2),
            })

            if collect_checkpoints and cutoff in CHECKPOINT_DATES and r["industry"] in target_dossiers:
                later_funds = [
                    stock_fundamental_at(m["symbol"], r["l1"], fwd_date, by_sym, by_sym_date)
                    for m in groups[r["industry"]]
                ]
                later_funds = [x for x in later_funds if x]
                later_rev = median_or_none([x["rev_yoy"] for x in later_funds])
                later_prof = median_or_none([x["prof_yoy"] for x in later_funds])
                dossier_checkpoints[r["industry"]].append({
                    "asof": eff_date,
                    "fwd_end": fwd_date,
                    "fwd_days": actual_fwd_len,
                    "then_quadrant": r["quadrant"],
                    "then_radar_score": r["radar_score"],
                    "then_fund_score": r["fund_score"],
                    "then_val_room": r["val_room"],
                    "then_rev_med": r["rev_med_pct"],
                    "then_prof_med": r["prof_med_pct"],
                    "then_exc_120d": r["exc_120d"],
                    "after_rev_med": round(later_rev * 100, 1) if later_rev is not None else None,
                    "after_prof_med": round(later_prof * 100, 1) if later_prof is not None else None,
                    "after_ret_pct": round(float(fwd_r_pct), 2),
                    "after_exc_csi_pct": round(float(fwd_exc), 2),
                    "after_vs_ew_pct": round(float(fwd_vs_ew), 2),
                    "csi300_fwd_pct": round(float(bm_fwd * 100.0), 2),
                })

        top_vs_bot.append({
            "asof": eff_date,
            "fwd_end": fwd_date,
            "fwd_days": actual_fwd_len,
            "csi300_fwd_pct": round(float(bm_fwd * 100.0), 2),
            "cohort_ew_fwd_pct": round(cohort_ew_fwd, 2),
            "top10_avg_exc": round(float(np.mean([x[0] for x in top_exc])), 2) if top_exc else None,
            "bot10_avg_exc": round(float(np.mean([x[0] for x in bot_exc])), 2) if bot_exc else None,
            "top10_vs_ew": round(float(np.mean([x[1] for x in top_exc])), 2) if top_exc else None,
            "bot10_vs_ew": round(float(np.mean([x[1] for x in bot_exc])), 2) if bot_exc else None,
            "spread": round(float(np.mean([x[0] for x in top_exc]) - np.mean([x[0] for x in bot_exc])), 2) if top_exc and bot_exc else None,
            "n_eligible": len(elig),
        })
        replay_records.append({
            "asof": eff_date,
            "fwd_end": fwd_date,
            "fwd_days": actual_fwd_len,
            "csi300_fwd_pct": round(float(bm_fwd * 100.0), 2),
            "cohort_ew_fwd_pct": round(cohort_ew_fwd, 2),
            "top10": snap_items[:10],
            "bot5": snap_items[-5:],
            "all_items": snap_items,
        })

    summary_by_quad = []
    for q, vals in sorted(quad_stats.items(), key=lambda kv: -np.mean([v[1] for v in kv[1]])):
        arr_csi = np.array([v[0] for v in vals])
        arr_ew = np.array([v[1] for v in vals])
        summary_by_quad.append({
            "quadrant": q,
            "n_obs": len(vals),
            "avg_fwd_exc_pct": round(float(np.mean(arr_csi)), 2),
            "median_fwd_exc_pct": round(float(np.median(arr_csi)), 2),
            "win_rate_pct": round(float(np.mean(arr_csi > 0) * 100.0), 1),
            "avg_vs_cohort_ew_pct": round(float(np.mean(arr_ew)), 2),
            "win_vs_cohort_ew_pct": round(float(np.mean(arr_ew > 0) * 100.0), 1),
        })

    ablation = []
    for fk, lbl in factor_keys:
        sp = np.array(ablation_spreads[fk]) if ablation_spreads[fk] else np.array([])
        tw = np.array(ablation_top_ew[fk]) if ablation_top_ew[fk] else np.array([])
        ablation.append({
            "factor": fk,
            "label": lbl,
            "n_periods": int(len(sp)),
            "avg_spread_pct": round(float(np.mean(sp)), 2) if len(sp) else None,
            "pos_periods": int(np.sum(sp > 0)) if len(sp) else 0,
            "avg_top10_vs_ew_pct": round(float(np.mean(tw)), 2) if len(tw) else None,
            "win_top10_vs_ew_pct": round(float(np.mean(tw > 0) * 100.0), 1) if len(tw) else None,
        })

    return {
        "window_days": 120,
        "by_quadrant": summary_by_quad,
        "top_vs_bot": top_vs_bot,
        "ablation": ablation,
        "snapshots": replay_records,
    }, dict(dossier_checkpoints)


def main():
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    stocks, ind_raw, industries, bm_raw, rep_rows, mkt_rows, patch_mkt, patch_counts, q_extras, cohort_quality, inc_mkt, inc_idx, inc_val, new_rep_cnt = load_inputs()
    by_sym, by_sym_date = build_report_index(rep_rows)
    mat = build_market_matrices(stocks, mkt_rows, patch_mkt, bm_raw, inc_mkt=inc_mkt, inc_idx=inc_idx, inc_val=inc_val)
    sym_to_idx = {s: i for i, s in enumerate(mat["symbols"])}
    total_patch = sum(patch_counts.values())
    inc_meta = {**mat["incremental_meta"], "new_reports_101": new_rep_cnt, "inc_db_present": config.INC_DB.exists()}

    l1_groups: dict[str, list[dict]] = defaultdict(list)
    l2_groups: dict[str, list[dict]] = defaultdict(list)
    l2_base_groups: dict[str, list[dict]] = defaultdict(list)
    for s in stocks:
        info = industries[s["symbol"]]
        l1_groups[info["em_l1"]].append(s)
        l2k = f"{info['em_l1']}-{info['em_l2']}"
        l2_groups[l2k].append(s)
        if s["origin"] == "base_pool":
            l2_base_groups[l2k].append(s)

    l1_cache, l2_cache, l2_base_cache = {}, {}, {}
    latest_date = mat["close_dates"][-1]
    _eff_l1, _bm_l1, l1_rows = compute_snapshot(latest_date, l1_groups, sym_to_idx, mat, by_sym, by_sym_date, l1_cache, "L1")
    eff_l2, bm_l2, l2_rows = compute_snapshot(latest_date, l2_groups, sym_to_idx, mat, by_sym, by_sym_date, l2_cache, "L2", include_stock_drill=True, q_extras=q_extras, cohort_quality=cohort_quality)
    for r in l1_rows + l2_rows:
        r.pop("_wealth_idx", None)

    # Dual replay: unbiased cohort_725 only vs full patched universe
    active_dossier_l2 = load_active_dossier_l2()
    replay_all, dossier_checkpoints = run_replay(
        l2_groups, sym_to_idx, mat, by_sym, by_sym_date, l2_cache,
        collect_checkpoints=True, dossier_l2=active_dossier_l2,
    )
    replay_unbiased, _ = run_replay(l2_base_groups, sym_to_idx, mat, by_sym, by_sym_date, l2_base_cache, collect_checkpoints=False)
    replay_all["unbiased_base_only"] = {
        "note": "严格剔除事后补录龙头（消除后见之明/成分股赢家偏差），仅用基础样本池检验历史区分度。",
        "by_quadrant": replay_unbiased["by_quadrant"],
        "top_vs_bot": replay_unbiased["top_vs_bot"],
        "ablation": replay_unbiased["ablation"],
    }

    dossier_series = {
        ind_key: build_dossier_series(ind_key, l2_groups[ind_key], mat, by_sym, by_sym_date, l2_cache, industries)
        for ind_key in active_dossier_l2
        if ind_key in l2_groups
    }

    # Build 8 cross-tree investment theme baskets (deduplicated by symbol).
    stock_by_sym = {s["symbol"]: s for s in stocks}
    theme_groups: dict[str, list[dict]] = {}
    theme_meta = {}
    for td in load_theme_defs():
        sym_set = set()
        for l2k in td["l2_list"]:
            for s in l2_groups.get(l2k, ()):
                sym_set.add(s["symbol"])
        for ex_s in td["extra_symbols"]:
            if ex_s in stock_by_sym:
                sym_set.add(ex_s)
        theme_groups[td["theme_id"]] = [stock_by_sym[s] for s in sorted(sym_set)]
        theme_meta[td["theme_id"]] = td

    theme_cache = {}
    _teff, _tbm, theme_rows = compute_snapshot(latest_date, theme_groups, sym_to_idx, mat, by_sym, by_sym_date, theme_cache, "THEME", include_stock_drill=True, q_extras=q_extras, cohort_quality=cohort_quality)
    theme_out = []
    dates_list = mat["close_dates"]
    for row in theme_rows:
        row.pop("_wealth_idx", None)
        tid = row["industry"]
        meta = theme_meta[tid]
        t_series = build_dossier_series(tid, theme_groups[tid], mat, by_sym, by_sym_date, theme_cache, industries)
        t_cps = []
        for cpd in CHECKPOINT_DATES:
            prior_i = [i for i, d in enumerate(dates_list) if d <= cpd]
            if not prior_i:
                continue
            ti = max(prior_i)
            fi = min(len(dates_list) - 1, ti + 120)
            bm_f = (mat["csi"][fi] / mat["csi"][ti] - 1.0) * 100.0
            w_arr = theme_cache[tid][0]
            ret_f = (w_arr[fi] / w_arr[ti] - 1.0) * 100.0
            then_f = [stock_fundamental_at(m["symbol"], industries[m["symbol"]]["em_l1"], dates_list[ti], by_sym, by_sym_date) for m in theme_groups[tid]]
            then_f = [x for x in then_f if x]
            aft_f = [stock_fundamental_at(m["symbol"], industries[m["symbol"]]["em_l1"], dates_list[fi], by_sym, by_sym_date) for m in theme_groups[tid]]
            aft_f = [x for x in aft_f if x]
            tr = median_or_none([x["rev_yoy"] for x in then_f])
            tp = median_or_none([x["prof_yoy"] for x in then_f])
            ar = median_or_none([x["rev_yoy"] for x in aft_f])
            ap = median_or_none([x["prof_yoy"] for x in aft_f])
            t_cps.append({
                "asof": dates_list[ti],
                "fwd_end": dates_list[fi],
                "fwd_days": fi - ti,
                "then_quadrant": "主题篮子",
                "then_radar_score": row["radar_score"],
                "then_rev_med": round(tr * 100, 1) if tr is not None else None,
                "then_prof_med": round(tp * 100, 1) if tp is not None else None,
                "after_rev_med": round(ar * 100, 1) if ar is not None else None,
                "after_prof_med": round(ap * 100, 1) if ap is not None else None,
                "after_exc_csi_pct": round(float(ret_f - bm_f), 2),
                "after_vs_ew_pct": None,
            })
        theme_out.append({
            **row,
            "theme_id": tid,
            "name": meta["name"],
            "note": meta["note"],
            "l2_list": meta["l2_list"],
            "etf_code": meta["etf_code"],
            "etf_bm_code": meta.get("etf_bm_code", ""),
            "series": t_series,
            "checkpoints": t_cps,
        })

    inputs_sha = {
        "base_market.sqlite3": sha256(config.BASE_MARKET_DB),
        "industries.json": sha256(config.INDUSTRIES_JSON),
        "benchmarks.json": sha256(config.BENCHMARKS_JSON),
    }
    if config.EXTRA_LEADERS_DB.exists():
        inputs_sha["extra_leaders.sqlite3"] = sha256(config.EXTRA_LEADERS_DB)
        inputs_sha["extra_industries.json"] = sha256(config.EXTRA_INDUSTRIES_JSON)
    if config.INC_DB.exists():
        inputs_sha["incremental_market.sqlite3"] = sha256(config.INC_DB)
    if config.QUALITY_JSON.exists():
        inputs_sha["quality_extras.json"] = sha256(config.QUALITY_JSON)

    out = {
        "generated_at": datetime.now(CN).isoformat(timespec="seconds"),
        "is_demo": bool(ind_raw.get("is_demo", False)),
        "price_asof": eff_l2,
        "report_version": 101,
        "incremental_meta": inc_meta,
        "industry_snapshot_fetched_at": ind_raw["fetched_at"],
        "cohort_count": len(stocks),
        "base_count": len(stocks) - total_patch,
        "extra_leaders_count": total_patch,
        "patch_breakdown": patch_counts,
        "inputs_sha256": inputs_sha,
        "benchmark_symbol": bm_raw.get("primary_index", "SHSE.000300"),
        "benchmark_csi300_ret_pct": bm_l2,
        "l1_summary": {"total": len(l1_rows), "eligible": sum(r["eligible"] for r in l1_rows)},
        "l2_summary": {
            "total": len(l2_rows),
            "eligible": sum(r["eligible"] for r in l2_rows),
            "quadrant_counts": {q: sum(1 for r in l2_rows if r["quadrant"] == q) for q in sorted({r["quadrant"] for r in l2_rows})},
        },
        "l1": l1_rows,
        "l2": l2_rows,
        "themes": theme_out,
        "replay": replay_all,
        "dossier_series": dossier_series,
        "dossier_checkpoints": dossier_checkpoints,
    }
    target = config.RADAR_JSON
    target.write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    # Export compact offline daily evaluation curves (2024-01-01+) for post-hoc & catalyst evaluation
    ev_idxs = [i for i, d in enumerate(dates_list) if d >= "2024-01-01"] or list(range(len(dates_list)))
    ev_dates = [dates_list[i] for i in ev_idxs]
    ev_csi = [round(float(mat["csi"][i]), 4) if np.isfinite(mat["csi"][i]) else None for i in ev_idxs]
    ev_l2 = {
        gkey: [round(float(l2_cache[gkey][0][i]), 5) for i in ev_idxs]
        for gkey in sorted(l2_cache)
    }
    ev_themes = {
        tid: [round(float(theme_cache[tid][0][i]), 5) for i in ev_idxs]
        for tid in sorted(theme_cache)
    }
    # Cross-L2 equal-weight index (normalized to 1.0 at ev_idxs[0]) across all eligible L2s
    elig_l2_keys = [r["industry"] for r in l2_rows if r["eligible"] and r["industry"] in l2_cache]
    ew_all = []
    if elig_l2_keys and ev_idxs:
        base_vals = [l2_cache[k][0][ev_idxs[0]] for k in elig_l2_keys]
        for pos, gi in enumerate(ev_idxs):
            ratios = [l2_cache[k][0][gi] / b for k, b in zip(elig_l2_keys, base_vals) if b and np.isfinite(l2_cache[k][0][gi])]
            ew_all.append(round(float(np.mean(ratios)), 5) if ratios else None)
    # Tail stock post-adjusted closes (2026-12-17+) for PIT cap-weighted forward return on new anchors
    tail_cutoff = max(dates_list[0], (date.fromisoformat(dates_list[-1]) - timedelta(days=180)).isoformat())
    tail_idxs = [i for i, d in enumerate(dates_list) if d >= tail_cutoff]
    tail_dates = [dates_list[i] for i in tail_idxs]
    stock_tail = {
        sym: [round(float(mat["adj_close"][i, si]), 4) if np.isfinite(mat["adj_close"][i, si]) else None for i in tail_idxs]
        for si, sym in enumerate(mat["symbols"])
    }
    eval_curves_path = config.EVAL_CURVES_JSON
    eval_curves_path.write_text(
        json.dumps(
            {
                "price_asof": eff_l2,
                "dates": ev_dates,
                "csi": ev_csi,
                "ew_all": ew_all,
                "l2": ev_l2,
                "themes": ev_themes,
                "tail_dates": tail_dates,
                "stock_tail": stock_tail,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )

    print(f"Wrote {target}: {len(stocks)} stocks (base + {patch_counts}), {len(l1_rows)} L1, {len(l2_rows)} L2 ({out['l2_summary']['eligible']} eligible)")
    print(f"Themes: {len(theme_out)} | Dossier series: {len(dossier_series)} | Checkpoints: {sum(len(v) for v in dossier_checkpoints.values())}")
    print("\n--- UNBIASED BASE-ONLY ABLATION (Top10 - Bot10 vs EW) ---")
    for a in replay_unbiased["ablation"]:
        print(f"  {a['label']:20s}: spread={a['avg_spread_pct']}% ({a['pos_periods']}/{a['n_periods']}+), top10_vs_ew={a['avg_top10_vs_ew_pct']}% win={a['win_top10_vs_ew_pct']}%")
    print("\n--- ALL-UNIVERSE ABLATION (incl. patched leaders) ---")
    for a in replay_all["ablation"]:
        print(f"  {a['label']:20s}: spread={a['avg_spread_pct']}% ({a['pos_periods']}/{a['n_periods']}+), top10_vs_ew={a['avg_top10_vs_ew_pct']}% win={a['win_top10_vs_ew_pct']}%")
    print("\n--- TOP 10 L2 NOW ---")
    for r in l2_rows[:10]:
        print(f"  {r['industry']:20s} n={r['n_stocks']:2d} (+{r['n_extra']}) score={r['radar_score']} fund={r['fund_score']} vr={r['val_room']} e120={r['exc_120d']} [{r['quadrant']}]")


if __name__ == "__main__":
    main()
