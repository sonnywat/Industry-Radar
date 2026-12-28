"""Link industry dossiers & cross-tree themes with SQLite memory, news events, filings & benchmarks.

All industry theses, supply chains, commodity/macro anchors, ETF benchmark links,
recall rules, and macro context IDs are loaded dynamically from `data/research_memory.sqlite3`
(auto-bootstrapped from the configured seed JSON).
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ira import config
from ira.fetch_evidence import NOISE_FILING_RE, classify_filing
from ira.research_memory import DEFAULT_DB, DEFAULT_SEED, load_theses_for_pipeline

CN = timezone(timedelta(hours=8))

DIGEST_RE = re.compile(r"每经晚参|一周热点回顾|财经早餐|早间公告|晚间公告|盘前必读|今日早报|晚报")
_RECALL_CACHE: dict[str, tuple[list[str], list[str]]] | None = None


def _get_recall_rules() -> dict[str, tuple[list[str], list[str]]]:
    global _RECALL_CACHE
    if _RECALL_CACHE is None:
        _RECALL_CACHE = load_theses_for_pipeline(DEFAULT_DB, DEFAULT_SEED)["recall_rules"]
    return _RECALL_CACHE


def load_body_cache(url: str) -> tuple[str, str]:
    h = hashlib.sha256(url.encode("utf-8")).hexdigest()
    p = config.CACHE_DIR / f"{h}.json"
    if not p.exists():
        return "", ""
    rec = json.loads(p.read_text(encoding="utf-8"))
    return rec.get("excerpt", ""), rec.get("status", "")


def build_etf_comparison(basket_mkt: list[dict], etf_entry: dict | None) -> dict | None:
    if not etf_entry or etf_entry.get("status") != "ok" or not etf_entry.get("monthly"):
        return None
    etf_m = {x["ym"]: x["c"] for x in etf_entry["monthly"]}
    overlap = [x for x in basket_mkt if x["ym"] in etf_m and x.get("ind_idx") is not None]
    if len(overlap) < 6:
        return None
    b0 = overlap[0]["ind_idx"]
    e0 = etf_m[overlap[0]["ym"]]
    c0 = overlap[0].get("csi_idx")
    pts = []
    for x in overlap:
        em = etf_m[x["ym"]]
        pts.append({
            "ym": x["ym"],
            "basket_idx": round(x["ind_idx"] / b0 * 100.0, 1) if b0 else None,
            "etf_idx": round(em / e0 * 100.0, 1) if e0 else None,
            "csi_idx": round(x["csi_idx"] / c0 * 100.0, 1) if (c0 and x.get("csi_idx")) else None,
        })
    return {
        "code": etf_entry["code"],
        "name": etf_entry["name"],
        "start_ym": overlap[0]["ym"],
        "asof": etf_entry["asof"],
        "etf_ret_60d": etf_entry.get("ret_60d"),
        "etf_ret_120d": etf_entry.get("ret_120d"),
        "etf_ret_250d": etf_entry.get("ret_250d"),
        "points": pts,
    }


def compute_filing_stats(filings: list[dict]) -> dict:
    cat_c = Counter(f.get("category", "常规治理") for f in filings)
    pos_c = sum(1 for f in filings if f.get("polarity") == "pos")
    warn_c = sum(1 for f in filings if f.get("polarity") == "warn")
    return {"total": len(filings), "pos": pos_c, "warn": warn_c, "by_category": dict(cat_c.most_common())}


def recall_candidates(
    rule_key: str,
    all_events: list[dict],
    curated_ids: set[int],
    limit: int = 8,
    recall_rules: dict[str, tuple[list[str], list[str]]] | None = None,
) -> list[dict]:
    rules = recall_rules if recall_rules is not None else _get_recall_rules()
    rule = rules.get(rule_key)
    if not rule:
        return []
    inc, exc = rule
    hits = []
    seen_titles = set()
    for ev in all_events:
        if ev["id"] in curated_ids:
            continue
        title = ev["title"]
        if any(x in title for x in exc) or DIGEST_RE.search(title):
            continue
        matched = [k for k in inc if k in title]
        if not matched:
            continue
        tk = re.sub(r"\W+", "", title)[:16]
        if tk in seen_titles:
            continue
        seen_titles.add(tk)
        snip, _st = load_body_cache(ev["url"])
        hits.append({
            "id": ev["id"],
            "published": ev["published"],
            "first_seen": ev.get("first_seen", ""),
            "origin": ev["origin"],
            "title": title,
            "url": ev["url"],
            "matched": matched[:3],
            "score": len(matched),
            "body_snippet": snip,
        })
    hits.sort(key=lambda x: (x["published"] or "", x["score"], x["id"]), reverse=True)
    return hits[:limit]


def load_deduped_events_from_db(db_path: Path | None = None) -> list[dict]:
    """Load latest version per `(dedup_key, title)` preserving distinct multi-title feeds."""
    target = db_path or DEFAULT_DB
    with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            """SELECT id, published, first_seen, origin, title, url
               FROM events_norm
               WHERE id IN (SELECT MAX(id) FROM events_norm GROUP BY dedup_key, title)
               ORDER BY published DESC, id DESC"""
        ).fetchall()
    return [
        {
            "id": r[0],
            "published": r[1] or "",
            "first_seen": r[2] or "",
            "origin": r[3] or "",
            "title": r[4] or "",
            "url": r[5] or "",
        }
        for r in rows
        if r[4] and r[5] and r[5].startswith(("http://", "https://"))
    ]


def build_cards_payload(
    db_path: Path | None = None,
    seed_path: Path | None = None,
    radar_path: Path | None = None,
    cninfo_path: Path | None = None,
    etf_path: Path | None = None,
    macro_path: Path | None = None,
    etf_bm_path: Path | None = None,
    out_path: Path | None = None,
) -> dict:
    db_p = db_path or DEFAULT_DB
    seed_p = seed_path or config.resolve_seed_path()
    radar_p = radar_path or config.RADAR_JSON
    cninfo_p = cninfo_path or config.CNINFO_JSON
    etf_p = etf_path or config.ETF_JSON
    macro_p = macro_path or config.MACRO_JSON
    etf_bm_p = etf_bm_path or config.ETF_BM_JSON

    mem = load_theses_for_pipeline(db_p, seed_p)
    all_defs = mem["cards"]
    recall_rules = mem["recall_rules"]
    comm_anchors = mem["commodity_anchors"]
    macro_anchors = mem["macro_anchors"]
    etf_bm_cfg = mem["etf_bm_map"]
    multi_ind_leaders = mem["multi_ind_leaders"]

    radar = json.loads(radar_p.read_text(encoding="utf-8"))
    l2_map = {r["industry"]: r for r in radar["l2"]}
    series_map = radar.get("dossier_series", {})
    cp_map = radar.get("dossier_checkpoints", {})
    cninfo = json.loads(cninfo_p.read_text(encoding="utf-8")) if cninfo_p.exists() else {"by_symbol": {}}
    etf_data = json.loads(etf_p.read_text(encoding="utf-8")) if etf_p.exists() else {"etfs": []}
    macro_data = json.loads(macro_p.read_text(encoding="utf-8")) if macro_p.exists() else {"commodities": [], "macro": {}}
    etf_bm_data = json.loads(etf_bm_p.read_text(encoding="utf-8")) if etf_bm_p.exists() else {"etfs": {}}

    comm_by_sym = {c["symbol"]: c for c in macro_data.get("commodities", []) if c.get("status") == "ok"}
    macro_by_key = {k: v for k, v in macro_data.get("macro", {}).items() if v.get("status") == "ok"}
    etf_bm_map = etf_bm_data.get("etfs", {})

    all_eids = sorted({e["id"] for c in all_defs for e in c["evidence"]})

    with closing(sqlite3.connect(db_p.as_uri() + "?mode=ro", uri=True)) as db:
        rows = []
        ev_excerpts: dict[int, list[dict]] = {}
        if all_eids:
            ph = ",".join("?" * len(all_eids))
            rows = db.execute(
                f"SELECT id, published, first_seen, origin, issuer, title, url FROM events_norm WHERE id IN ({ph})",
                all_eids,
            ).fetchall()
            for eid, status, page, excerpt in db.execute(
                f"SELECT event_id, status, page, excerpt FROM event_evidence_norm WHERE event_id IN ({ph}) ORDER BY id",
                all_eids,
            ).fetchall():
                if excerpt and excerpt.strip():
                    lst = ev_excerpts.setdefault(eid, [])
                    clean_ex = excerpt.strip()[:240]
                    if not any(x["excerpt"][:40] == clean_ex[:40] for x in lst):
                        lst.append({"status": status, "page": page, "excerpt": clean_ex})
        all_events = load_deduped_events_from_db(db_p)
        news_degraded_cnt = db.execute("SELECT COUNT(*) FROM news_sources_health WHERE status!='ok'").fetchone()[0]
        news_total_rows = db.execute("SELECT COUNT(*) FROM events_norm").fetchone()[0]

    ev_map = {
        r[0]: {"id": r[0], "published": r[1], "first_seen": r[2], "origin": r[3], "issuer": r[4], "title": r[5], "url": r[6]}
        for r in rows
    }
    missing = set(all_eids) - set(ev_map)
    if missing:
        raise ValueError(f"Missing event IDs in events_norm: {sorted(missing)}")

    filings_by_ind: dict[str, list[dict]] = {}
    filings_by_sym = cninfo.get("by_symbol", {})
    for sym, info in filings_by_sym.items():
        targets = multi_ind_leaders.get(sym, [info["industry"]])
        for f in info.get("filings", []):
            title = f.get("title", "")
            if NOISE_FILING_RE.search(title):
                continue
            cat, pol = classify_filing(title)
            rec = {"symbol": sym, "name": info["name"], **{**f, "noise": False, "category": cat, "polarity": pol}}
            for tgt_ind in targets:
                filings_by_ind.setdefault(tgt_ind, []).append(rec)
    pol_rank = {"warn": 0, "pos": 1, "neutral": 2}
    for lst in filings_by_ind.values():
        lst.sort(key=lambda x: (0 if x["category"] != "常规治理" else 1, pol_rank.get(x["polarity"], 2), -int(x["date"].replace("-", "") or "0"), -int(x["id"]) if str(x["id"]).isdigit() else 0))

    excerpt_hits = 0
    core_excerpt_hits = 0
    core_total_ev = 0
    recalled_unique_ids: set[int] = set()
    out_cards = []
    for card in all_defs:
        ind = card["industry"]
        if ind not in l2_map:
            raise ValueError(f"Unknown L2 industry: {ind}")
        q = l2_map[ind]
        ev_list = []
        curated_ids = set()
        for e in card["evidence"]:
            curated_ids.add(e["id"])
            raw = ev_map[e["id"]]
            ex_list = ev_excerpts.get(e["id"], [])[:2]
            body_snip, body_status = load_body_cache(raw["url"])
            has_ex = bool(ex_list or body_snip)
            if has_ex:
                excerpt_hits += 1
            if card["tier"] == "core":
                core_total_ev += 1
                if has_ex:
                    core_excerpt_hits += 1
            ev_list.append({**raw, "stance": e["stance"], "stage": e["stage"], "note": e["note"], "excerpts": ex_list, "body_snippet": body_snip, "body_status": body_status})

        ind_filings = filings_by_ind.get(ind, [])[:12]
        f_stats = compute_filing_stats(ind_filings)
        patched_names = [s["name"] for s in q["stocks"] if s.get("origin") != "base_pool"]
        chain_rows = card.get("chain") or []
        c_series = series_map.get(ind, {"fundamental": [], "market": []})
        etf_bm_code = etf_bm_cfg.get(card["card_id"], "")
        etf_cmp = build_etf_comparison(c_series["market"], etf_bm_map.get(etf_bm_code)) if etf_bm_code else None
        auto_cands = recall_candidates(card["card_id"], all_events, curated_ids, limit=8, recall_rules=recall_rules)
        recalled_unique_ids.update(x["id"] for x in auto_cands)

        out_cards.append({
            "card_id": card["card_id"],
            "tier": card["tier"],
            "industry": ind,
            "title": card["title"],
            "action": card["action"],
            "status": card.get("status", "active"),
            "thesis_version": card.get("thesis_version", 1),
            "updated_at": card.get("updated_at", ""),
            "watched_demo": card["watched_demo"],
            "why_now": card["why_now"],
            "extra_leaders": patched_names,
            "filings": ind_filings,
            "filings_count": len(ind_filings),
            "filing_stats": f_stats,
            "chain": chain_rows,
            "commodity_anchors": comm_anchors.get(card["card_id"], []),
            "macro_anchors": macro_anchors.get(card["card_id"], []),
            "etf_comparison": etf_cmp,
            "stocks": q["stocks"],
            "quant": {
                "n_stocks": q["n_stocks"],
                "n_extra": q["n_extra"],
                "quadrant": q["quadrant"],
                "radar_score": q["radar_score"],
                "fund_score": q["fund_score"],
                "val_room": q["val_room"],
                "exc_60d": q["exc_60d"],
                "exc_120d": q["exc_120d"],
                "ret_120d": q["ret_120d"],
                "rev_med_pct": q["rev_med_pct"],
                "prof_med_pct": q["prof_med_pct"],
                "rev_q_med_pct": q.get("rev_q_med_pct"),
                "prof_q_med_pct": q.get("prof_q_med_pct"),
                "gm_med_pp": q["gm_med_pp"],
                "pe_med": q["pe_med"],
                "pb_med": q["pb_med"],
                "tot_mv_yi_sum": q.get("tot_mv_yi_sum"),
                "cap_ret_120d": q.get("cap_ret_120d"),
                "cap_exc_120d": q.get("cap_exc_120d"),
                "dy_med": q.get("dy_med"),
                "contr_liab_yoy_med": q.get("contr_liab_yoy_med"),
                "gw_warn_cnt": q.get("gw_warn_cnt"),
                "wc_warn_cnt": q.get("wc_warn_cnt"),
                "fcf_pos_pct": q.get("fcf_pos_pct"),
            },
            "series": c_series,
            "checkpoints": cp_map.get(ind, []),
            "evidence": ev_list,
            "auto_candidates": auto_cands,
            "verify": card["verify"],
            "invalidate": card["invalidate"],
            "gap": card["gap"],
        })

    etf_map = {e["code"]: e for e in etf_data.get("etfs", [])}
    out_themes = []
    for t in radar.get("themes", []):
        tid = t["theme_id"]
        t_syms = {s["symbol"] for s in t["stocks"]}
        t_filings = []
        for sym in sorted(t_syms):
            if sym in filings_by_sym:
                for f in filings_by_sym[sym].get("filings", []):
                    title = f.get("title", "")
                    if NOISE_FILING_RE.search(title):
                        continue
                    cat, pol = classify_filing(title)
                    t_filings.append({"symbol": sym, "name": filings_by_sym[sym]["name"], **{**f, "noise": False, "category": cat, "polarity": pol}})
        t_filings.sort(key=lambda x: (0 if x["category"] != "常规治理" else 1, pol_rank.get(x["polarity"], 2), -int(x["date"].replace("-", "") or "0"), -int(x["id"]) if str(x["id"]).isdigit() else 0))
        t_filings = t_filings[:12]
        etf_bm_code = t.get("etf_bm_code") or t.get("etf_code") or ""
        etf_cmp = build_etf_comparison(t["series"]["market"], etf_bm_map.get(etf_bm_code)) if etf_bm_code else None
        auto_cands = recall_candidates(tid, all_events, set(), limit=8, recall_rules=recall_rules)
        recalled_unique_ids.update(x["id"] for x in auto_cands)

        out_themes.append({
            **t,
            "filings": t_filings,
            "filings_count": len(t_filings),
            "filing_stats": compute_filing_stats(t_filings),
            "etf": etf_map.get(t["etf_code"]) if t["etf_code"] else None,
            "etf_comparison": etf_cmp,
            "commodity_anchors": comm_anchors.get(tid, []),
            "macro_anchors": macro_anchors.get(tid, []),
            "auto_candidates": auto_cands,
        })

    macro_ids = [int(x) for x in mem.get("macro_context_ids", [])]
    macro_map = {}
    if macro_ids:
        with closing(sqlite3.connect(db_p.as_uri() + "?mode=ro", uri=True)) as db:
            mrows = db.execute(
                f"SELECT id, published, origin, title, url FROM events_norm WHERE id IN ({','.join('?' * len(macro_ids))})",
                macro_ids,
            ).fetchall()
        macro_map = {r[0]: {"id": r[0], "published": r[1], "origin": r[2], "title": r[3], "url": r[4], "body_snippet": load_body_cache(r[4])[0]} for r in mrows}

    core_cnt = sum(1 for c in out_cards if c["tier"] == "core")
    exp_cnt = sum(1 for c in out_cards if c["tier"] == "expanded")
    prom_cnt = sum(1 for c in out_cards if c["tier"] == "promoted")

    out = {
        "generated_at": datetime.now(CN).isoformat(timespec="seconds"),
        "curator": "Industry Radar — SQLite discovery & dynamic dossier linker",
        "cards_count": len(out_cards),
        "core_count": core_cnt,
        "expanded_count": exp_cnt,
        "promoted_count": prom_cnt,
        "themes_count": len(out_themes),
        "cited_unique_events": len(all_eids),
        "auto_recalled_unique_events": len(recalled_unique_ids),
        "events_pool_total": len(all_events),
        "events_norm_total_rows": news_total_rows,
        "news_sources_degraded": news_degraded_cnt,
        "evidence_excerpt_items": excerpt_hits,
        "core_excerpt_coverage": f"{core_excerpt_hits}/{core_total_ev}",
        "cninfo_window": cninfo.get("window", ""),
        "cninfo_leaders": cninfo.get("leaders_count", 0),
        "cninfo_total_filings": cninfo.get("total_filings_45d", 0),
        "cards": out_cards,
        "themes": out_themes,
        "etfs": etf_data.get("etfs", []),
        "macro_commodities": {
            "fetched_at": macro_data.get("fetched_at", ""),
            "commodities": list(comm_by_sym.values()),
            "macro": macro_by_key,
        },
        "etf_benchmarks_meta": {
            "fetched_at": etf_bm_data.get("fetched_at", ""),
            "count": sum(1 for v in etf_bm_map.values() if v.get("status") == "ok"),
        },
        "macro_context": [macro_map[i] for i in macro_ids if i in macro_map],
    }
    if out_path is not None:
        out_path.write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return out


def main():
    target = config.CARDS_JSON
    out = build_cards_payload(out_path=target)
    print(f"Wrote {target}: {out['cards_count']} L2 dossiers (promoted={out['promoted_count']}) + {out['themes_count']} themes")
    print(f"Core excerpt: {out['core_excerpt_coverage']} | Auto-recalled unique events: {out['auto_recalled_unique_events']}/{out['events_pool_total']} | Filings: {out['cninfo_total_filings']} / {out['cninfo_leaders']} leaders")
    print(f"Commodities: {len(out['macro_commodities']['commodities'])} | Macro: {len(out['macro_commodities']['macro'])} | ETF benchmarks: {out['etf_benchmarks_meta']['count']}")


if __name__ == "__main__":
    main()
