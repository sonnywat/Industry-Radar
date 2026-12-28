"""Offline invariant checks + optional Playwright Edge dual-width UI verification.

Uses standard `playwright` import directly (zero external sibling-repo paths).
If `playwright` is not installed, prints a clear install hint and skips browser checks cleanly.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ira import config


def verify_data(is_demo: bool = False) -> dict:
    radar = json.loads(config.RADAR_JSON.read_text(encoding="utf-8"))
    cards = json.loads(config.CARDS_JSON.read_text(encoding="utf-8"))
    manifest = json.loads((config.DATA_DIR / "manifest.json").read_text(encoding="utf-8"))
    mem_sum = json.loads(config.MEMORY_SUMMARY_JSON.read_text(encoding="utf-8"))
    dist_html = config.DIST_DIR / "index.html"
    brief_md = config.DIST_DIR / "brief_latest.md"

    assert dist_html.exists() and dist_html.stat().st_size > 10_000, "dist/index.html missing or too small"
    assert brief_md.exists() and brief_md.stat().st_size > 500, "dist/brief_latest.md missing or too small"

    total = radar["cohort_count"]
    base_n = radar["base_count"]
    extra_n = radar["extra_leaders_count"]
    assert total == base_n + extra_n and total > 0
    assert sum(x["n_stocks"] for x in radar["l1"]) == total
    assert sum(x["n_stocks"] for x in radar["l2"]) == total
    assert all(x["radar_score"] is None for x in radar["l2"] if x["n_stocks"] < 3)

    # Point-in-time invariants
    asof = radar["price_asof"]
    for ind in radar["l2"]:
        for s in ind["stocks"]:
            if s.get("rpt_date"):
                assert s["rpt_date"] <= asof, f"Future report leaked: {s['symbol']} {s['rpt_date']} > {asof}"
    for snap in radar["replay"]["snapshots"]:
        assert snap["asof"] <= snap["fwd_end"] <= asof

    st = mem_sum["stats"]
    expected_cards = st["theses_active"]
    expected_themes = cards["themes_count"]
    assert cards["cards_count"] == expected_cards
    assert config.MEMORY_DB.exists()
    assert config.EVAL_CURVES_JSON.exists()
    delta_bytes = config.DELTA_JSON.stat().st_size
    assert delta_bytes <= 60 * 1024, f"delta_latest.json too large: {delta_bytes}"
    assert "macro_regime" in mem_sum and "top_resonant" in mem_sum["macro_regime"]
    assert "discovery_profiles" in mem_sum and "discovery_rules" in mem_sum

    # Verify manifest HTML hash matches dist/index.html
    html_sha = hashlib.sha256(dist_html.read_bytes()).hexdigest()
    assert manifest["outputs"]["dist/index.html"]["sha256"] == html_sha

    if is_demo or radar.get("is_demo"):
        assert config.DATA_DIR.resolve() == (ROOT / "demo" / "data_demo").resolve(), f"Demo DATA_DIR not isolated: {config.DATA_DIR}"
        assert total == 108, f"Demo cohort expected 108, got {total}"
        assert base_n == 90 and extra_n == 18, f"Demo expected 90+18, got {base_n}+{extra_n}"
        assert len(radar["l2"]) == 18, f"Demo L2 expected 18, got {len(radar['l2'])}"
        assert expected_cards >= 12, f"Demo active theses expected >=12, got {expected_cards}"
        assert expected_themes == 4, f"Demo themes expected 4, got {expected_themes}"
        assert len(cards["macro_commodities"]["commodities"]) == 14, "Demo expected 14 synthetic futures"
        assert len(cards["macro_commodities"]["macro"]) == 9, "Demo expected 9 synthetic macro series"
        assert cards["etf_benchmarks_meta"]["count"] == 8, "Demo expected 8 ETF benchmarks"
        assert sum(1 for e in cards["etfs"] if e["status"] == "ok") == 4, "Demo expected 4 ETF holdings"
        assert st["events_norm_count"] >= 120, f"Demo expected >=120 news events, got {st['events_norm_count']}"
        assert cards["cninfo_total_filings"] >= 60, f"Demo expected >=60 filings, got {cards['cninfo_total_filings']}"
        assert st["post_hoc_evaluated"] >= 20, f"Demo expected >=20 settled post-hoc rows, got {st['post_hoc_evaluated']}"
        assert st["catalyst_evaluated"] >= 20, f"Demo expected >=20 settled catalysts, got {st['catalyst_evaluated']}"
        assert st["news_sources_degraded"] >= 1, "Demo must showcase >=1 simulated degraded news source"
        assert mem_sum["delta"]["quadrant_transitions"], "Demo should include >=1 quadrant transition"
        tc = mem_sum["discovery_tier_counts"]
        assert tc["focus"] == 3 and tc["early_watch"] == 2 and tc["low_conf"] == 1, f"Demo expected focus=3/early=2/low=1, got {tc}"
        with sqlite3.connect(config.MEMORY_DB.as_uri() + "?mode=ro", uri=True) as mdb:
            unwatched_cat = mdb.execute("SELECT COUNT(*) FROM catalyst_outcomes WHERE card_id LIKE 'unwatched:%'").fetchone()[0]
        assert unwatched_cat > 0, "Demo should include unwatched:<industry> catalyst rows"
        assert (config.DOCS_DIR / "index.html").exists(), "Demo should export docs/index.html for GitHub Pages"

    print(
        f"DATA INVARIANTS PASSED (asof={asof}, stocks={total} [{base_n}+{extra_n}], "
        f"dossiers={expected_cards}+{expected_themes}, regime='{mem_sum['macro_regime']['regime_label']}', "
        f"events={st['events_norm_count']}, post_hoc_eval={st['post_hoc_evaluated']}, "
        f"degraded_src={st['news_sources_degraded']}, delta_kb={delta_bytes/1024:.1f})"
    )
    return {"radar": radar, "cards": cards, "mem_sum": mem_sum}


def verify_ui(target_html: Path, out_shots: Path | None = None) -> bool:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print(
            "[UI-CHECK SKIPPED] `playwright` is not installed in this Python environment.\n"
            "To enable Edge/Chromium dual-width (1280/390) UI verification:\n"
            "  pip install playwright && playwright install chromium",
            flush=True,
        )
        return False

    mem_sum = json.loads(config.MEMORY_SUMMARY_JSON.read_text(encoding="utf-8"))
    cards = json.loads(config.CARDS_JSON.read_text(encoding="utf-8"))
    radar = json.loads(config.RADAR_JSON.read_text(encoding="utf-8"))
    expected_total = mem_sum["stats"]["theses_active"] + cards["themes_count"]
    url = target_html.resolve().as_uri()
    errors: list[str] = []

    if out_shots:
        out_shots.mkdir(parents=True, exist_ok=True)

    with sync_playwright() as p:
        try:
            browser = p.chromium.launch(channel="msedge", headless=True)
        except Exception:
            browser = p.chromium.launch(headless=True)
        for width, height in ((1280, 900), (390, 844)):
            ctx = browser.new_context(viewport={"width": width, "height": height})
            ctx.route("**/*", lambda route: route.continue_() if route.request.url.startswith("file:") else route.abort())
            page = ctx.new_page()
            page.on("pageerror", lambda e: errors.append(f"{width}:pageerror:{e}"))
            page.on("console", lambda m: errors.append(f"{width}:console:{m.text}") if m.type == "error" else None)

            page.goto(url, wait_until="load")
            page.wait_for_selector("#cards-grid .rcard")
            assert page.locator("#cards-grid .rcard").count() == expected_total
            assert not page.evaluate("() => document.documentElement.scrollWidth > window.innerWidth + 1"), f"Overflow cards {width}"
            if out_shots:
                page.screenshot(path=str(out_shots / f"cards_{width}.png"), full_page=False)

            page.click('button[data-tab="radar"]')
            page.wait_for_selector("#bubble-chart .bub-pt")
            assert not page.evaluate("() => document.documentElement.scrollWidth > window.innerWidth + 1"), f"Overflow radar {width}"

            page.click('button[data-tab="screener"]')
            page.wait_for_selector("#scr-table tbody tr")
            assert f"命中 {radar['cohort_count']}" in page.locator("#scr-count").inner_text()
            assert not page.evaluate("() => document.documentElement.scrollWidth > window.innerWidth + 1"), f"Overflow screener {width}"

            page.click('button[data-tab="journal"]')
            page.wait_for_selector("#memory-kpis .kpi")
            assert not page.evaluate("() => document.documentElement.scrollWidth > window.innerWidth + 1"), f"Overflow journal {width}"

            page.click('button[data-tab="gaps"]')
            page.wait_for_selector("#failed-src-table tbody tr")
            assert not page.evaluate("() => document.documentElement.scrollWidth > window.innerWidth + 1"), f"Overflow gaps {width}"
            ctx.close()
        browser.close()

    assert not errors, f"Browser errors: {errors}"
    print(f"UI VERIFICATION PASSED ({target_html.name}, 1280 & 390, 0 errors, 0 horizontal overflow)")
    return True


def main():
    ap = argparse.ArgumentParser(description="Verify data invariants and optional dual-width Playwright UI")
    ap.add_argument("--demo", action="store_true", help="Enforce synthetic demo assertions")
    ap.add_argument("--html", default="", help="Override HTML path to inspect (e.g. docs/index.html)")
    ap.add_argument("--data-only", action="store_true", help="Skip Playwright UI check")
    ap.add_argument("--shots", default="", help="Optional directory to save screenshots")
    args = ap.parse_args()

    verify_data(is_demo=args.demo)
    if args.data_only:
        return
    target = Path(args.html) if args.html else (config.DIST_DIR / "index.html")
    shots = Path(args.shots) if args.shots else None
    verify_ui(target, out_shots=shots)


if __name__ == "__main__":
    main()
