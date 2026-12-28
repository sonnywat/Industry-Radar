"""Build self-contained offline HTML dashboard + manifest + optional GitHub Pages `docs/index.html`."""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ira import config

CN = timezone(timedelta(hours=8))


def sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def collect_coverage() -> dict:
    extra_stocks, etfs_meta = [], []
    p_ind = (
        json.loads(config.EXTRA_INDUSTRIES_JSON.read_text(encoding="utf-8")).get("industries", {})
        if config.EXTRA_INDUSTRIES_JSON.exists()
        else {}
    )
    if config.ETF_JSON.exists():
        for einfo in json.loads(config.ETF_JSON.read_text(encoding="utf-8")).get("etfs", []):
            etfs_meta.append({
                "code": einfo.get("code", str(einfo.get("symbol", "")).split(".")[-1]),
                "symbol": einfo.get("symbol", ""),
                "name": einfo.get("name", ""),
                "status": einfo.get("status", "missing"),
                "asof": einfo.get("asof", ""),
                "holdings": einfo.get("holdings", []),
            })

    if config.EXTRA_LEADERS_DB.exists():
        with closing(sqlite3.connect(config.EXTRA_LEADERS_DB.as_uri() + "?mode=ro", uri=True)) as pdb:
            cols = {r[1] for r in pdb.execute("PRAGMA table_info(stock)").fetchall()}
            sel_topic = "topic" if "topic" in cols else "''"
            for sym, name, topic in pdb.execute(f"SELECT symbol, name, {sel_topic} FROM stock ORDER BY symbol").fetchall():
                if sym in p_ind:
                    extra_stocks.append({
                        "symbol": sym,
                        "name": name,
                        "topic": topic.split(":", 1)[-1] if ":" in (topic or "") else (topic or ""),
                        "origin_tag": p_ind[sym].get("origin_tag", "extra_leader"),
                        "em_full": p_ind[sym].get("em_full", ""),
                    })

    total_events = 0
    ym_rows: list[tuple[str, int]] = []
    degraded_sources: list[dict] = []
    all_sources_health: list[dict] = []
    if config.MEMORY_DB.exists():
        with closing(sqlite3.connect(config.MEMORY_DB.as_uri() + "?mode=ro", uri=True)) as db:
            total_events = db.execute("SELECT COUNT(*) FROM events_norm").fetchone()[0]
            ym_rows = db.execute(
                "SELECT substr(published, 1, 7) AS ym, COUNT(*) FROM events_norm GROUP BY ym ORDER BY ym"
            ).fetchall()
            for s, st, n, err in db.execute(
                "SELECT source, status, last_fetched_count, last_error FROM news_sources_health ORDER BY (status='ok'), source"
            ).fetchall():
                item = {"source": s, "status": st, "n": n, "error": err or f"status={st}"}
                all_sources_health.append(item)
                if st != "ok" or n == 0:
                    degraded_sources.append(item)

    latest_ym = ym_rows[-1][0] if ym_rows else ""
    latest_ym_cnt = ym_rows[-1][1] if ym_rows else 0
    return {
        "extra_leaders": extra_stocks,
        "etfs": etfs_meta,
        "events_total": total_events,
        "events_latest_ym": latest_ym,
        "events_latest_ym_count": latest_ym_cnt,
        "events_ym_recent": [{"ym": ym or "(空)", "count": c} for ym, c in ym_rows[-12:]],
        "sources_health": all_sources_health,
        "degraded_or_empty_sources": degraded_sources,
    }


def slim_payload(radar: dict, cards: dict) -> tuple[dict, dict]:
    """Remove duplicate blobs already stored authoritatively on sibling objects."""
    r = {k: v for k, v in radar.items() if k not in ("themes", "dossier_series", "dossier_checkpoints")}
    if "replay" in r and "snapshots" in r["replay"]:
        r["replay"] = {
            **r["replay"],
            "snapshots": [{k: v for k, v in s.items() if k != "all_items"} for s in r["replay"]["snapshots"]],
        }
    c = dict(cards)
    c["cards"] = [{k: v for k, v in item.items() if k != "stocks"} for item in cards["cards"]]
    return r, c


def build_html(export_docs: bool = False, is_demo: bool = False) -> Path:
    config.DIST_DIR.mkdir(parents=True, exist_ok=True)
    radar = json.loads(config.RADAR_JSON.read_text(encoding="utf-8"))
    cards = json.loads(config.CARDS_JSON.read_text(encoding="utf-8"))
    memory_summary = (
        json.loads(config.MEMORY_SUMMARY_JSON.read_text(encoding="utf-8"))
        if config.MEMORY_SUMMARY_JSON.exists()
        else {}
    )
    coverage = collect_coverage()
    r_slim, c_slim = slim_payload(radar, cards)

    payload = {
        "built_at": datetime.now(CN).isoformat(timespec="seconds"),
        "version": "1.0",
        "is_demo": bool(is_demo or radar.get("is_demo")),
        "radar": r_slim,
        "cards": c_slim,
        "gaps": coverage,
        "memory": memory_summary,
    }
    raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    template = config.WEB_INDEX_HTML.read_text(encoding="utf-8")
    out_html = config.DIST_DIR / "index.html"
    rendered = template.replace("__PAYLOAD__", raw_json)
    out_html.write_text(rendered, encoding="utf-8", newline="\n")

    if export_docs:
        config.DOCS_DIR.mkdir(parents=True, exist_ok=True)
        docs_html = config.DOCS_DIR / "index.html"
        docs_html.write_text(rendered, encoding="utf-8", newline="\n")
        print(f"Exported {docs_html} ({docs_html.stat().st_size / 1024:.1f} KiB)")

    outputs = {
        "dist/index.html": {"bytes": out_html.stat().st_size, "sha256": sha256(out_html)},
        "data/radar.json": {"sha256": sha256(config.RADAR_JSON)},
        "data/cards.json": {"sha256": sha256(config.CARDS_JSON)},
    }
    for opt in (
        config.EXTRA_LEADERS_DB,
        config.EXTRA_INDUSTRIES_JSON,
        config.INC_DB,
        config.CNINFO_JSON,
        config.ETF_JSON,
        config.MACRO_JSON,
        config.ETF_BM_JSON,
        config.QUALITY_JSON,
        config.MEMORY_DB,
        config.MEMORY_SUMMARY_JSON,
        config.DELTA_JSON,
    ):
        if opt.exists():
            outputs[f"data/{opt.name}"] = {"bytes": opt.stat().st_size, "sha256": sha256(opt)}

    seed_path = config.resolve_seed_path()
    if seed_path.exists():
        outputs[seed_path.name] = {"bytes": seed_path.stat().st_size, "sha256": sha256(seed_path)}

    manifest = {
        "version": "1.0",
        "is_demo": payload["is_demo"],
        "built_at": payload["built_at"],
        "outputs": outputs,
        "inputs_sha256": radar["inputs_sha256"],
    }
    (config.DATA_DIR / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Built {out_html} ({out_html.stat().st_size / 1024:.1f} KiB)")
    return out_html


def main():
    ap = argparse.ArgumentParser(description="Build standalone offline HTML dashboard")
    ap.add_argument("--export-docs", action="store_true", help="Also copy single-file HTML to docs/index.html for GitHub Pages")
    ap.add_argument("--demo", action="store_true", help="Mark payload as synthetic demo dataset")
    args = ap.parse_args()
    build_html(export_docs=args.export_docs, is_demo=args.demo)


if __name__ == "__main__":
    main()
