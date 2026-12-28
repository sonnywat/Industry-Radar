"""Unit tests for core quantitative, filing, news-recall, memory, discovery & demo E2E logic (pure offline)."""
from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import numpy as np

import sys as _sys
from pathlib import Path as _Path
ROOT = _Path(__file__).resolve().parent.parent
if str(ROOT) not in _sys.path:
    _sys.path.insert(0, str(ROOT))
EXAMPLE_SEED = ROOT / 'config' / 'theses_seed.example.json'

from ira.fetch_evidence import NOISE_FILING_RE, classify_filing, select_dynamic_anomaly_leaders
from adapters.gm_adapter import stitch_series_by_overlap
from ira.fetch_news_incremental import ingest_news_batches, migrate_legacy_events_sqlite, normalize_url_key, parse_feed_xml
from ira.industry_radar import (
    calc_stock_fund_record,
    median_or_none,
    overlay_incremental_contr_liab,
    safe_yoy,
    standalone_quarter_vals,
    trailing_pct,
)
from ira.news_link import build_cards_payload, build_etf_comparison, load_deduped_events_from_db, recall_candidates
from ira.research_memory import (
    DEFAULT_SEED,
    add_journal_entry,
    archive_thesis,
    bootstrap_from_seed,
    build_discovery_profiles,
    build_macro_scenario,
    compute_catalyst_signal_date,
    detect_unwatched_anomalies,
    dismiss_anomaly,
    evaluate_post_hoc,
    export_journal_json,
    import_journal_json,
    init_db,
    load_theses_for_pipeline,
    promote_industry,
    restore_anomaly,
    sync_and_evaluate_catalysts,
    sync_from_radar_and_cards,
    update_thesis,
    upsert_throttled_live_anchors,
)


class TestCoreLogic(unittest.TestCase):
    def test_safe_yoy_and_median(self):
        self.assertAlmostEqual(safe_yoy(120, 100), 0.2)
        self.assertIsNone(safe_yoy(120, 0))
        self.assertIsNone(safe_yoy(120, -5))
        self.assertIsNone(safe_yoy(None, 100))
        self.assertEqual(median_or_none([1.0, None, 3.0, 2.0]), 2.0)
        self.assertIsNone(median_or_none([None, float("nan")]))

    def test_trailing_pct_bounds(self):
        arr = np.arange(1.0, 301.0)
        self.assertAlmostEqual(trailing_pct(arr, 299, min_obs=250), 100.0)
        self.assertIsNone(trailing_pct(arr, 100, min_obs=250))

    def test_standalone_quarter_and_pit(self):
        by_sd = {
            ("SHSE.600000", "2026-03-31"): {"rpt_date": "2026-03-31", "rpt_type": 1, "available": "2026-04-28", "inc_oper": 100.0, "cost_oper": 60.0, "net_cut": 20.0, "net_pcom": 20.0},
            ("SHSE.600000", "2026-06-30"): {"rpt_date": "2026-06-30", "rpt_type": 6, "available": "2026-08-25", "inc_oper": 250.0, "cost_oper": 140.0, "net_cut": 55.0, "net_pcom": 55.0},
            ("SHSE.600000", "2025-03-31"): {"rpt_date": "2025-03-31", "rpt_type": 1, "available": "2025-04-28", "inc_oper": 100.0, "cost_oper": 65.0, "net_cut": 15.0, "net_pcom": 15.0},
            ("SHSE.600000", "2025-06-30"): {"rpt_date": "2025-06-30", "rpt_type": 6, "available": "2025-08-25", "inc_oper": 200.0, "cost_oper": 125.0, "net_cut": 35.0, "net_pcom": 35.0},
        }
        q2 = standalone_quarter_vals("SHSE.600000", by_sd[("SHSE.600000", "2026-06-30")], by_sd, asof="2026-09-01")
        self.assertEqual((q2["inc_oper"], q2["cost_oper"], q2["profit"]), (150.0, 80.0, 35.0))
        # Point-in-time block if prior quarter wasn't published by asof
        self.assertIsNone(standalone_quarter_vals("SHSE.600000", by_sd[("SHSE.600000", "2026-06-30")], by_sd, asof="2026-04-01"))

        latest = {**by_sd[("SHSE.600000", "2026-06-30")], "invt": 200.0, "acct_rcv": 50.0, "cfo": 80.0}
        prev = {**by_sd[("SHSE.600000", "2025-06-30")], "invt": 100.0, "acct_rcv": 50.0, "cfo": 40.0}
        rec = calc_stock_fund_record("SHSE.600000", latest, prev, "制造业", by_sd, asof="2026-09-01")
        self.assertAlmostEqual(rec["rev_q_yoy"], 0.5)       # 150 vs 100
        self.assertAlmostEqual(rec["prof_q_yoy"], 0.75)     # 35 vs 20
        self.assertTrue(rec["wc_warn"])                     # invt +100% vs rev +25%
        self.assertTrue(rec["cfo_pos"])
        # Financial L1 skips WC & GM checks
        rec_fin = calc_stock_fund_record("SHSE.600000", latest, prev, "金融", by_sd, asof="2026-09-01")
        self.assertIsNone(rec_fin["gm_chg_pp"])
        self.assertFalse(rec_fin["wc_warn"])

    def test_filing_classification_and_noise(self):
        self.assertTrue(NOISE_FILING_RE.search("中远海控H股公告：翌日披露报表"))
        self.assertTrue(NOISE_FILING_RE.search("关于召开2026年第一次临时股东会的通知"))
        self.assertFalse(NOISE_FILING_RE.search("紫金矿业集团股份有限公司关于巨龙矿区新增资源储量通过评审备案的公告"))
        self.assertEqual(classify_filing("紫金矿业集团股份有限公司关于巨龙矿区新增资源储量通过评审备案的公告"), ("扩产/订单", "pos"))
        self.assertEqual(classify_filing("关于控股股东减持股份计划公告"), ("减持/解禁", "warn"))
        self.assertEqual(classify_filing("关于股东部分股份解除质押的公告"), ("常规治理", "neutral"))
        self.assertEqual(classify_filing("华峰测控关于可转债投资者适当性要求的风险提示性公告"), ("常规治理", "neutral"))
        self.assertEqual(classify_filing("兆易创新股东增持股份结果公告"), ("回购/增持", "pos"))

    def test_recall_candidates_filters(self):
        events = [
            {"id": 1, "published": "2026-12-26", "origin": "test", "title": "全球铜矿供给收缩推升铜价", "url": "https://example.com/1"},
            {"id": 2, "published": "2026-12-26", "origin": "test", "title": "中国选手夺得铜牌", "url": "https://example.com/2"},
            {"id": 3, "published": "2026-12-26", "origin": "test", "title": "铜价创新高丨每经晚参", "url": "https://example.com/3"},
            {"id": 4, "published": "2026-12-26", "origin": "test", "title": "全球铜矿新项目投产（已精编）", "url": "https://example.com/4"},
        ]
        rules = {"base_metals": (["铜矿", "铜价"], ["铜牌"])}
        hits = recall_candidates("base_metals", events, curated_ids={4}, limit=5, recall_rules=rules)
        self.assertEqual([h["id"] for h in hits], [1])

    def test_etf_comparison_alignment(self):
        bm_mkt = [{"ym": f"2026-0{i}", "ind_idx": 100.0 + i * 10, "csi_idx": 100.0} for i in range(1, 8)]
        etf = {"status": "ok", "code": "512480", "name": "半导体ETF", "asof": "2026-07-31", "ret_120d": -10.0, "monthly": [{"ym": f"2026-0{i}", "c": float(i)} for i in range(1, 8)]}
        cmp_res = build_etf_comparison(bm_mkt, etf)
        self.assertIsNotNone(cmp_res)
        self.assertEqual(cmp_res["points"][0]["basket_idx"], 100.0)
        self.assertEqual(cmp_res["points"][0]["etf_idx"], 100.0)
        self.assertEqual(cmp_res["points"][-1]["etf_idx"], 700.0)

    def test_memory_bootstrap_and_idempotency(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            r1 = bootstrap_from_seed(db_path, EXAMPLE_SEED)
            self.assertEqual(r1["inserted_theses"], 4)
            r2 = bootstrap_from_seed(db_path, EXAMPLE_SEED)
            self.assertEqual(r2["inserted_theses"], 0)
            self.assertEqual(r2["inserted_evidence"], 0)
            mem = load_theses_for_pipeline(db_path, EXAMPLE_SEED)
            self.assertEqual(len(mem["cards"]), 4)
            self.assertIn("theme_smart_mfg", mem["recall_rules"])

    def test_thesis_revision_history(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            bootstrap_from_seed(db_path, EXAMPLE_SEED)
            ver = update_thesis(db_path, "robotics", action="高优先级跟踪", change_note="单季合同负债高增")
            self.assertEqual(ver, 2)
            with closing(sqlite3.connect(db_path)) as db:
                revs = db.execute(
                    "SELECT version, action, change_note FROM thesis_revisions WHERE card_id='robotics' ORDER BY version"
                ).fetchall()
            self.assertEqual(len(revs), 2)
            self.assertEqual(revs[0][0], 1)
            self.assertEqual(revs[1], (2, "高优先级跟踪", "单季合同负债高增"))

    def test_anomaly_watch_excludes_curated(self):
        l2_rows = [
            {"industry": "有色金属-基本金属", "n_stocks": 13, "eligible": True, "radar_score": 73.5, "fund_score": 91.5, "val_room": 70.4, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": 13.4},
            {"industry": "公用事业-水务", "n_stocks": 4, "eligible": True, "radar_score": 70.4, "fund_score": 81.2, "val_room": 66.5, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": -5.3},
            {"industry": "互联网-互联网商务", "n_stocks": 3, "eligible": True, "radar_score": 70.2, "fund_score": 75.0, "val_room": 73.7, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": 92.1},
            {"industry": "小样本行业", "n_stocks": 2, "eligible": False, "radar_score": None, "fund_score": None, "val_room": None, "quadrant": "样本过少（暂不排名）"},
        ]
        anoms = detect_unwatched_anomalies(l2_rows, curated_industries={"有色金属-基本金属"})
        self.assertEqual([a["industry"] for a in anoms], ["公用事业-水务", "互联网-互联网商务"])
        self.assertIn("合同负债 +92.1%", anoms[1]["reason"])

    def test_journal_sqlite_roundtrip(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            add_journal_entry(db_path, "semis", "电子设备-半导体", "值得深入", "关注设备订单", veto="扩产延期", review_date="2027-03-31", entry_id="j_001")
            out_json = Path(td) / "journal.json"
            self.assertEqual(export_journal_json(db_path, out_json), 1)
            self.assertEqual(import_journal_json(db_path, out_json), 1)
            loaded = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(loaded[0]["id"], "j_001")

    def test_sync_archives_replay_top10_bot5_and_all_items(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            db_path = td_p / "mem.sqlite3"
            radar_p = td_p / "radar.json"
            cards_p = td_p / "cards.json"
            radar_p.write_text(json.dumps({
                "price_asof": "2026-12-17",
                "l1": [{"industry": "金融", "n_stocks": 10, "radar_score": 70.0}],
                "l2": [{"industry": "金融-银行", "n_stocks": 10, "eligible": True, "radar_score": 75.0, "fund_score": 80.0, "val_room": 60.0, "quadrant": "早期拐点（低拥挤）"}],
                "replay": {"snapshots": [
                    {"asof": "2025-12-31", "top10": [{"industry": "金融-银行", "radar_score": 70.0}], "bot5": [{"industry": "地产-开发", "radar_score": 30.0}]},
                    {"asof": "2026-06-30", "all_items": [{"industry": "金融-银行", "radar_score": 72.0}, {"industry": "有色-铜", "radar_score": 68.0}]},
                ]},
            }, ensure_ascii=False), encoding="utf-8")
            cards_p.write_text(json.dumps({"cards": [], "themes": []}, ensure_ascii=False), encoding="utf-8")
            s = sync_from_radar_and_cards(db_path, radar_p, cards_p, td_p / "sum.json", td_p / "delta.json")
            self.assertEqual(s["stats"]["snapshots_total"], 6)
            self.assertEqual(s["stats"]["snapshot_dates"], 3)

    def test_incremental_overlap_stitch_prevents_split_jump(self):
        # Base scale is ~2x incremental scale (e.g. different ADJUST_POST anchor or dividend)
        base = {"2026-12-16": 20.0, "2026-12-17": 21.0}
        # Between 12-17 and 12-18 stock rose +10% on total-return basis inside consistent inc series
        inc = {"2026-12-16": 10.0, "2026-12-17": 10.5, "2026-12-18": 11.55, "2026-12-21": 12.1275}
        merged, anchor, scale = stitch_series_by_overlap(base, inc)
        self.assertEqual(anchor, "2026-12-17")
        self.assertAlmostEqual(scale, 2.0)
        self.assertAlmostEqual(merged["2026-12-17"], 21.0)
        self.assertAlmostEqual(merged["2026-12-18"], 23.1)
        self.assertAlmostEqual(merged["2026-12-21"], 24.255)
        # Daily return across splice boundary equals exact +10% (no fake jump)
        self.assertAlmostEqual(merged["2026-12-18"] / merged["2026-12-17"] - 1.0, 0.10)
        # No overlap leaves base untouched
        m2, a2, _s2 = stitch_series_by_overlap(base, {"2026-12-25": 9.0})
        self.assertIsNone(a2)
        self.assertEqual(m2, base)

    def test_news_dedup_pit_and_403_degradation(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            batches = [
                (
                    "东财国内经济",
                    [
                        {"title": "央行发布最新货币政策报告", "url": "https://finance.eastmoney.com/a/20261227123456.html?utm_source=x", "published": "2026-12-27 08:00:00", "original": "央行网站"},
                        {"title": "央行发布最新货币政策报告", "url": "https://stock.eastmoney.com/a/20261227123456.html#top", "published": "2026-12-27 08:00:00", "original": "央行网站"},
                    ],
                    "",
                ),
                ("证监会", [], "HTTPError 403 Client Error: Forbidden for url: https://www.csrc.gov.cn/"),
                (
                    "美国能源信息署",
                    [
                        {"title": "EIA Article A", "url": "https://www.eia.gov/todayinenergy/detail.php?id=68504", "published": "2026-11-25"},
                        {"title": "EIA Article B", "url": "https://www.eia.gov/todayinenergy/detail.php?id=68504", "published": "2026-11-24"},
                    ],
                    "",
                ),
            ]
            self.assertEqual(
                normalize_url_key("https://finance.eastmoney.com/a/20261227123456.html?utm_source=x"),
                normalize_url_key("https://stock.eastmoney.com/a/20261227123456.html#top"),
            )
            r1 = ingest_news_batches(db_path, batches, mode="online")
            self.assertEqual(r1["new_rows"], 3)
            self.assertEqual(r1["dedup_skipped"], 1)
            self.assertEqual(r1["sources_ok"], 2)
            self.assertEqual(r1["sources_degraded"], 1)

            # Second identical run must be strictly idempotent (0 new rows, no EIA version ping-pong)
            r2 = ingest_news_batches(db_path, batches, mode="online")
            self.assertEqual(r2["new_rows"], 0)
            self.assertEqual(r2["dedup_skipped"], 4)

            with closing(sqlite3.connect(db_path)) as db:
                pub, fs = db.execute("SELECT published, first_seen FROM events_norm WHERE id=1").fetchone()
                self.assertEqual(pub, "2026-12-27 08:00:00")
                self.assertTrue(bool(fs))
                st, code, cf = db.execute("SELECT status, http_status, consecutive_failures FROM news_sources_health WHERE source='证监会'").fetchone()
                self.assertEqual((st, code, cf), ("degraded_403", 403, 2))

    def test_dynamic_anomaly_leaders_excludes_theme_and_picks_top2_mv(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            mem_db = td_p / "mem.sqlite3"
            radar_p = td_p / "radar.json"
            with closing(sqlite3.connect(mem_db)) as db:
                db.execute("CREATE TABLE anomaly_watch (asof_date TEXT, industry TEXT, radar_score REAL, contr_liab_yoy_med REAL)")
                db.executemany("INSERT INTO anomaly_watch VALUES (?,?,?,?)", [
                    ("2026-12-25", "主题已覆盖行业", 90.0, 50.0),
                    ("2026-12-25", "异动A", 80.0, 10.0),
                    ("2026-12-25", "异动B", 75.0, 20.0),
                ])
                db.commit()
            radar_p.write_text(json.dumps({
                "themes": [{"l2_list": ["主题已覆盖行业"]}],
                "l2": [
                    {"industry": "主题已覆盖行业", "stocks": [{"symbol": "SHSE.600001", "name": "忽略", "tot_mv_yi": 999}]},
                    {"industry": "异动A", "stocks": [
                        {"symbol": "SHSE.600010", "name": "小市值", "tot_mv_yi": 50},
                        {"symbol": "SHSE.600011", "name": "固定龙头", "tot_mv_yi": 500},
                        {"symbol": "SHSE.600012", "name": "大市值1", "tot_mv_yi": 300},
                        {"symbol": "SHSE.600013", "name": "大市值2", "tot_mv_yi": 200},
                    ]},
                    {"industry": "异动B", "stocks": [
                        {"symbol": "SZSE.000001", "name": "B龙头1", "tot_mv_yi": 400},
                        {"symbol": "SZSE.000002", "name": "B龙头2", "tot_mv_yi": 100},
                    ]},
                ],
            }, ensure_ascii=False), encoding="utf-8")
            inds, targets = select_dynamic_anomaly_leaders(mem_db, radar_p, fixed_symbols={"SHSE.600011"}, top_n_industries=5, leaders_per_ind=2)
            self.assertEqual(inds, ["异动A", "异动B"])
            self.assertEqual([t[0] for t in targets], ["SHSE.600012", "SHSE.600013", "SZSE.000001", "SZSE.000002"])

    def test_legacy_migration_idempotent(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            legacy_db = td_p / "events.sqlite3"
            mem_db = td_p / "mem.sqlite3"
            with closing(sqlite3.connect(legacy_db)) as ldb:
                ldb.executescript("""
                    CREATE TABLE events(id INTEGER PRIMARY KEY, key TEXT, version INTEGER, title TEXT, url TEXT, published TEXT, issuer TEXT, origin TEXT, tags TEXT, first_seen TEXT);
                    CREATE TABLE evidence(id INTEGER PRIMARY KEY, event INTEGER, url TEXT, sha TEXT, seen TEXT, page INTEGER, excerpt TEXT, status TEXT);
                """)
                ldb.execute("INSERT INTO events VALUES (1, 'k1', 1, 'T1', 'https://example.com/1', '2026-12-20', '', 'S1', '', '2026-12-27T01:00:00+08:00')")
                ldb.execute("INSERT INTO events VALUES (2, 'k1', 2, 'T1-v2', 'https://example.com/1', '2026-12-20', '', 'S1', '', '2026-12-27T02:00:00+08:00')")
                ldb.execute("INSERT INTO evidence VALUES (10, 2, 'https://example.com/1', 'sha1', '2026-12-27', 1, '摘录内容', 'ok')")
                ldb.commit()
            m1 = migrate_legacy_events_sqlite(mem_db, legacy_db)
            self.assertEqual((m1["migrated_events"], m1["migrated_evidence"]), (2, 1))
            m2 = migrate_legacy_events_sqlite(mem_db, legacy_db)
            self.assertTrue(m2["skipped"])
            self.assertEqual(m2["migrated_events"], 0)

    def test_anchor_throttling_weekly_and_event_triggers(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            cards_list = [{
                "card_id": "semis", "industry": "电子设备-半导体", "tier": "core",
                "action": "观察", "title": "半导体观察", "thesis_version": 1,
                "quant": {"quadrant": "中性分化", "radar_score": 60.0, "rev_med_pct": 10.0, "prof_med_pct": 5.0},
            }]
            l2_map = {"电子设备-半导体": {"stocks": [{"symbol": "SHSE.688981", "tot_mv_yi": 1000.0}]}}
            with closing(sqlite3.connect(db_path)) as db:
                db.execute(
                    "INSERT INTO industry_snapshots (asof_date, level, industry, quadrant, source_kind, recorded_at) VALUES ('2026-12-21','L2','电子设备-半导体','中性分化','live','2026-12-21')"
                )
                r1 = upsert_throttled_live_anchors(db, cards_list, "2026-12-22", l2_map)
                db.commit()
                self.assertEqual((r1["inserted_weekly"], r1["inserted_event"]), (3, 0))
                # Same ISO week, no state change -> 0 new anchors
                r2 = upsert_throttled_live_anchors(db, cards_list, "2026-12-24", l2_map)
                db.commit()
                self.assertEqual((r2["inserted_weekly"], r2["inserted_event"]), (0, 0))
                # Quadrant transition + thesis version bump -> triggers 3 event anchors once
                db.execute(
                    "INSERT INTO industry_snapshots (asof_date, level, industry, quadrant, source_kind, recorded_at) VALUES ('2026-12-23','L2','电子设备-半导体','中性分化','live','2026-12-23')"
                )
                cards_changed = [{
                    **cards_list[0], "thesis_version": 2,
                    "quant": {**cards_list[0]["quant"], "quadrant": "早期拐点（低拥挤）"},
                }]
                r3 = upsert_throttled_live_anchors(db, cards_changed, "2026-12-24", l2_map)
                db.commit()
                self.assertEqual((r3["inserted_weekly"], r3["inserted_event"]), (0, 3))
                # Re-running same date/version is strictly idempotent
                r4 = upsert_throttled_live_anchors(db, cards_changed, "2026-12-24", l2_map)
                db.commit()
                self.assertEqual((r4["inserted_weekly"], r4["inserted_event"]), (0, 0))

    def test_evaluate_post_hoc_matures_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            with closing(sqlite3.connect(db_path)) as db:
                db.execute(
                    """INSERT INTO post_hoc_checks (
                        check_key, card_id, industry, tier, anchor_kind, trigger_date,
                        horizon_days, due_date, trigger_quadrant, trigger_score,
                        trigger_action, trigger_summary, trigger_mv_json, status
                    ) VALUES ('live_wk:semis:2026-W45:30d','semis','电子设备-半导体','core','weekly',
                              '2026-11-02',30,'2026-12-02','早期拐点（低拥挤）',70.0,'观察','test','','pending')"""
                )
                db.commit()
            curves = {
                "dates": ["2026-11-02", "2026-12-02", "2026-12-25"],
                "csi": [100.0, 105.0, 104.0],
                "ew_all": [1.0, 1.02, 1.01],
                "l2": {"电子设备-半导体": [1.0, 1.15, 1.12]},
                "tail_dates": [], "stock_tail": {},
            }
            res1 = evaluate_post_hoc(db_path, "2026-12-25", curves, {"电子设备-半导体": {"rev_med_pct": 12.0, "prof_med_pct": 20.0}})
            self.assertEqual(res1["newly_evaluated_count"], 1)
            row = res1["newly_evaluated"][0]
            self.assertAlmostEqual(row["after_ret_ew_pct"], 15.0)
            self.assertAlmostEqual(row["after_exc_csi_pct"], 10.0)
            self.assertAlmostEqual(row["after_vs_ew_pct"], 13.0)
            self.assertIsNone(row["after_ret_cap_pct"])  # no trigger_mv snapshot -> never backfill future MV
            res2 = evaluate_post_hoc(db_path, "2026-12-25", curves)
            self.assertEqual(res2["newly_evaluated_count"], 0)

    def test_catalyst_outcomes_pit_signal_date(self):
        # News must use max(published, first_seen); CNINFO uses statutory disclosure date
        self.assertEqual(
            compute_catalyst_signal_date("events_norm", published="2026-10-01", first_seen="2026-12-27T01:00:00+08:00"),
            ("2026-12-27", "pit_max_pub_first_seen"),
        )
        self.assertEqual(
            compute_catalyst_signal_date("cninfo", filing_date="2026-11-12"),
            ("2026-11-12", "cninfo_disclosure_date"),
        )
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            cards = {"cards": [{
                "card_id": "semis", "industry": "电子设备-半导体",
                "filings": [{"id": "9001", "date": "2026-11-12", "title": "重大合同中标公告", "url": "https://static.cninfo.com.cn/a.pdf", "category": "扩产/订单", "polarity": "pos"}],
                "evidence": [{"id": 10, "published": "2026-10-01", "first_seen": "2026-12-27T01:00:00+08:00", "title": "历史补采政策", "url": "https://example.com/p", "stance": "support"}],
                "auto_candidates": [],
            }]}
            curves = {
                "dates": ["2026-11-12", "2026-12-14", "2026-12-25"],
                "csi": [100.0, 102.0, 101.0],
                "l2": {"电子设备-半导体": [1.0, 1.08, 1.07]},
            }
            r1 = sync_and_evaluate_catalysts(db_path, cards, "2026-12-25", curves)
            self.assertEqual(r1["total_count"], 4)  # 2 sources x (30d, 60d)
            self.assertEqual(r1["evaluated_count"], 1)  # only CNINFO 30d matured; news stays pending due to first_seen=2026-12-27
            r2 = sync_and_evaluate_catalysts(db_path, cards, "2026-12-25", curves)
            self.assertEqual(r2["inserted_count"], 0)
            self.assertEqual(r2["newly_evaluated_count"], 0)

    def test_overlay_incremental_contr_liab_recomputes_yoy_and_clears_stale(self):
        base_q = {
            "SHSE.600001": {"contr_liab_yi": 10.0, "contr_liab_rpt": "2026-09-30", "contr_liab_yoy": 50.0, "contr_liab_qoq": 10.0},
            "SHSE.600002": {"contr_liab_yi": 5.0, "contr_liab_rpt": "2026-09-30", "contr_liab_yoy": 20.0, "contr_liab_qoq": 5.0},
        }
        inc_cl = [
            ("SHSE.600001", "2026-12-31", "2027-03-20", 15e8),
            ("SHSE.600002", "2026-12-31", "2027-03-20", 8e8),
        ]
        cl_base = {("SHSE.600001", "2025-12-31"): ("2026-03-20", 10e8)}
        updated = overlay_incremental_contr_liab(base_q, inc_cl, cl_base, asof_date="2027-03-25")
        self.assertEqual(updated["SHSE.600001"]["contr_liab_yi"], 15.0)
        self.assertEqual(updated["SHSE.600001"]["contr_liab_yoy"], 50.0)
        self.assertIsNone(updated["SHSE.600001"]["contr_liab_qoq"])
        # No prior-year base -> YoY must become None (never keep stale 20.0%)
        self.assertEqual(updated["SHSE.600002"]["contr_liab_yi"], 8.0)
        self.assertIsNone(updated["SHSE.600002"]["contr_liab_yoy"])

    def test_news_link_preserves_same_url_multi_title(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            with closing(sqlite3.connect(db_path)) as db:
                db.executemany(
                    """INSERT INTO events_norm (dedup_key, version, title, url, published, first_seen, origin, updated_at)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    [
                        ("https://www.eia.gov/todayinenergy/detail.php?id=68504", 1, "EIA Title A", "https://www.eia.gov/todayinenergy/detail.php?id=68504", "2026-11-25", "2026-12-27T01:00:00+08:00", "EIA", "2026-12-27"),
                        ("https://www.eia.gov/todayinenergy/detail.php?id=68504", 2, "EIA Title B", "https://www.eia.gov/todayinenergy/detail.php?id=68504", "2026-11-24", "2026-12-27T02:00:00+08:00", "EIA", "2026-12-27"),
                    ],
                )
                db.commit()
            rows = load_deduped_events_from_db(db_path)
            self.assertEqual(len(rows), 2)
            self.assertEqual({r["title"] for r in rows}, {"EIA Title A", "EIA Title B"})

    def test_discovery_persistence_and_tiering(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            with closing(sqlite3.connect(db_path)) as db:
                # Persistent industry A across 2 live dates + 1 replay high-score date
                db.executemany(
                    "INSERT INTO industry_snapshots (asof_date, level, industry, radar_score, quadrant, source_kind, recorded_at) VALUES (?,?,?,?,?,?,?)",
                    [
                        ("2026-06-30", "L2", "家电-照明设备", 66.0, "筑底观察（便宜未改善）", "replay", "2026-06-30"),
                        ("2026-12-17", "L2", "家电-照明设备", 70.0, "早期拐点（低拥挤）", "live", "2026-12-17"),
                        ("2026-12-25", "L2", "家电-照明设备", 73.0, "早期拐点（低拥挤）", "live", "2026-12-25"),
                        ("2026-12-25", "L2", "商贸零售-脉冲", 68.0, "早期拐点（低拥挤）", "live", "2026-12-25"),
                    ],
                )
                db.executemany(
                    "INSERT INTO anomaly_watch (asof_date, industry, n_stocks, radar_score, quadrant, reason, status, recorded_at) VALUES (?,?,?,?,?,?,?,?)",
                    [
                        ("2026-12-17", "家电-照明设备", 4, 70.0, "早期拐点（低拥挤）", "r", "new", "2026-12-17"),
                        ("2026-12-25", "家电-照明设备", 4, 73.0, "早期拐点（低拥挤）", "r", "new", "2026-12-25"),
                        ("2026-12-25", "商贸零售-脉冲", 3, 68.0, "早期拐点（低拥挤）", "r", "new", "2026-12-25"),
                    ],
                )
                db.execute(
                    """INSERT INTO events_norm (dedup_key, version, title, url, published, first_seen, origin, updated_at)
                       VALUES ('https://example.com/lamp', 1, '欧普照明发布新智能照明产品', 'https://example.com/lamp', '2026-12-20', '2026-12-21', 'Test', '2026-12-21')"""
                )
                db.commit()
                l2_rows = [
                    {"industry": "家电-照明设备", "n_stocks": 4, "stocks": [{"symbol": "SHSE.603515", "name": "欧普照明", "tot_mv_yi": 150.0}]},
                    {"industry": "商贸零售-脉冲", "n_stocks": 3, "stocks": [{"symbol": "SHSE.600999", "name": "脉冲股份", "tot_mv_yi": 40.0}]},
                    {"industry": "小样本行业", "n_stocks": 2, "stocks": []},
                ]
                anoms = [
                    {"industry": "家电-照明设备", "n_stocks": 4, "radar_score": 73.0, "fund_score": 68.0, "val_room": 65.0, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": 10.0, "reason": "早期拐点"},
                    {"industry": "商贸零售-脉冲", "n_stocks": 3, "radar_score": 68.0, "fund_score": 65.0, "val_room": 60.0, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": 5.0, "reason": "早期拐点"},
                    {"industry": "小样本行业", "n_stocks": 2, "radar_score": 70.0, "fund_score": 70.0, "val_room": 60.0, "quadrant": "早期拐点（低拥挤）", "contr_liab_yoy_med": 5.0, "reason": "样本少"},
                ]
                res = build_discovery_profiles(db, "2026-12-25", l2_rows, anoms, curated_industries=set())
            by_ind = {p["industry"]: p for p in res["profiles"]}
            self.assertEqual(by_ind["家电-照明设备"]["discovery_tier"], "focus")
            self.assertEqual(by_ind["家电-照明设备"]["live_streak"], 2)
            self.assertEqual(by_ind["家电-照明设备"]["score_delta"], 3.0)
            self.assertEqual(by_ind["家电-照明设备"]["news_count"], 1)
            self.assertEqual(by_ind["商贸零售-脉冲"]["discovery_tier"], "early_watch")
            self.assertEqual(by_ind["小样本行业"]["discovery_tier"], "low_conf")

    def test_promote_industry_lifecycle_and_archive(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            db_path = td_p / "mem.sqlite3"
            radar_p = td_p / "radar.json"
            bootstrap_from_seed(db_path, EXAMPLE_SEED)
            radar_p.write_text(json.dumps({
                "l2": [{
                    "industry": "家电-照明设备", "l2": "照明设备", "n_stocks": 4, "eligible": True,
                    "radar_score": 72.5, "fund_score": 68.0, "val_room": 62.0, "quadrant": "早期拐点（低拥挤）",
                    "contr_liab_yoy_med": 18.0,
                    "stocks": [{"symbol": "SHSE.603515", "name": "欧普照明", "tot_mv_yi": 150.0}],
                }]
            }, ensure_ascii=False), encoding="utf-8")
            with closing(sqlite3.connect(db_path)) as db:
                db.execute("INSERT INTO anomaly_watch (asof_date, industry, n_stocks, radar_score, reason, status, recorded_at) VALUES ('2026-12-25','家电-照明设备',4,72.5,'r','new','2026-12-25')")
                db.execute("INSERT INTO industry_snapshots (asof_date, level, industry, radar_score, source_kind, recorded_at) VALUES ('2026-12-25','L2','家电-照明设备',72.5,'live','2026-12-25')")
                db.execute("INSERT INTO post_hoc_checks (check_key, card_id, industry, trigger_date, horizon_days, due_date, status) VALUES ('k_hist','lighting','家电-照明设备','2026-12-25',30,'2027-01-24','pending')")
                db.commit()

            p1 = promote_industry(db_path, "家电-照明设备", "lighting", radar_path=radar_p, action="值得深入", note="持续拐点")
            self.assertEqual((p1["status"], p1["version"]), ("promoted", 1))
            # Repeat is strictly idempotent
            p2 = promote_industry(db_path, "家电-照明设备", "lighting", radar_path=radar_p, action="值得深入", note="重复执行")
            self.assertEqual((p2["status"], p2["version"]), ("already_promoted", 1))

            with closing(sqlite3.connect(db_path)) as db:
                t_row = db.execute("SELECT tier, status, version FROM theses WHERE card_id='lighting'").fetchone()
                aw_st = db.execute("SELECT status FROM anomaly_watch WHERE industry='家电-照明设备'").fetchone()[0]
                mc_row = db.execute("SELECT value_json FROM meta_config WHERE key='promoted_recall_rules'").fetchone()
                rev_cnt = db.execute("SELECT COUNT(*) FROM thesis_revisions WHERE card_id='lighting'").fetchone()[0]
            self.assertEqual(t_row, ("promoted", "active", 1))
            self.assertEqual(aw_st, "promoted")
            self.assertIn("lighting", json.loads(mc_row[0]))
            self.assertEqual(rev_cnt, 1)

            # Archive preserves all snapshots, revisions, and post-hoc records
            a1 = archive_thesis(db_path, "lighting", note="证伪归档")
            self.assertEqual((a1["status"], a1["version"]), ("archived", 2))
            a2 = archive_thesis(db_path, "lighting", note="重复归档")
            self.assertEqual((a2["status"], a2["version"]), ("already_archived", 2))
            with closing(sqlite3.connect(db_path)) as db:
                self.assertEqual(db.execute("SELECT status FROM theses WHERE card_id='lighting'").fetchone()[0], "archived")
                self.assertEqual(db.execute("SELECT COUNT(*) FROM thesis_revisions WHERE card_id='lighting'").fetchone()[0], 2)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM industry_snapshots WHERE industry='家电-照明设备'").fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM post_hoc_checks WHERE card_id='lighting'").fetchone()[0], 1)

    def test_dismiss_and_restore_anomaly(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            db_path = td_p / "mem.sqlite3"
            radar_p = td_p / "radar.json"
            cards_p = td_p / "cards.json"
            init_db(db_path)
            with closing(sqlite3.connect(db_path)) as db:
                db.execute("INSERT INTO anomaly_watch (asof_date, industry, n_stocks, radar_score, reason, status, recorded_at) VALUES ('2026-12-17','商贸零售-零售',4,73.0,'r','new','2026-12-17')")
                db.commit()
            d_res = dismiss_anomaly(db_path, "商贸零售-零售", note="一次性促销")
            self.assertEqual(d_res["status"], "dismissed")
            # Subsequent sync on a new date keeps it dismissed & excluded from active recommendations
            radar_p.write_text(json.dumps({
                "price_asof": "2026-12-25",
                "l1": [],
                "l2": [{"industry": "商贸零售-零售", "n_stocks": 4, "eligible": True, "radar_score": 74.0, "fund_score": 70.0, "val_room": 65.0, "quadrant": "景气共振（已启动）", "stocks": [{"symbol": "SHSE.600729", "name": "重百集团", "tot_mv_yi": 100.0}]}],
                "themes": [],
                "replay": {"snapshots": []},
            }, ensure_ascii=False), encoding="utf-8")
            cards_p.write_text(json.dumps({"cards": [], "themes": []}, ensure_ascii=False), encoding="utf-8")
            summary = sync_from_radar_and_cards(db_path, radar_p, cards_p, td_p / "sum.json", td_p / "delta.json")
            self.assertEqual(summary["stats"]["anomalies_count"], 0)
            self.assertEqual(summary["unwatched_anomalies"], [])
            # Historical rows preserved
            with closing(sqlite3.connect(db_path)) as db:
                rows = db.execute("SELECT asof_date, status FROM anomaly_watch WHERE industry='商贸零售-零售' ORDER BY asof_date").fetchall()
            self.assertEqual(rows, [("2026-12-17", "dismissed"), ("2026-12-25", "dismissed")])
            # Dynamic CNINFO target selector skips dismissed
            inds, _tgts = select_dynamic_anomaly_leaders(db_path, radar_p)
            self.assertEqual(inds, [])
            # Restore brings it back
            r_res = restore_anomaly(db_path, "商贸零售-零售")
            self.assertEqual(r_res["status"], "restored")

    def test_dynamic_25th_card_news_link_compatibility(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            db_path = td_p / "mem.sqlite3"
            radar_p = td_p / "radar.json"
            cn_p = td_p / "cninfo.json"
            etf_p = td_p / "etf.json"
            mc_p = td_p / "macro.json"
            ebm_p = td_p / "etf_bm.json"
            bootstrap_from_seed(db_path, EXAMPLE_SEED)
            seed = json.loads(EXAMPLE_SEED.read_text(encoding="utf-8"))
            all_eids = sorted({e["id"] for c in seed["cards"] for e in c["evidence"]})
            macro_ids = seed.get("macro_context_ids", [])
            with closing(sqlite3.connect(db_path)) as db:
                for eid in sorted(set(all_eids) | set(macro_ids)):
                    db.execute(
                        "INSERT INTO events_norm (id, dedup_key, version, title, url, published, first_seen, origin, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                        (eid, f"https://example.com/{eid}", 1, f"Seed {eid}", f"https://example.com/{eid}", "2026-12-20", "2026-12-21", "Seed", "2026-12-21"),
                    )
                db.execute(
                    "INSERT INTO events_norm (id, dedup_key, version, title, url, published, first_seen, origin, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (999999, "https://example.com/lamp_news", 1, "欧普照明新签照明工程订单", "https://example.com/lamp_news", "2026-12-24", "2026-12-25", "News", "2026-12-25"),
                )
                db.commit()
            l2_list = []
            for c in seed["cards"]:
                l2_list.append({
                    "industry": c["industry"], "l2": c["industry"].split("-")[-1], "n_stocks": 5, "n_extra": 0,
                    "eligible": True, "quadrant": "中性分化", "radar_score": 55.0, "fund_score": 55.0, "val_room": 50.0,
                    "exc_60d": 0.0, "exc_120d": 0.0, "ret_120d": 0.0, "rev_med_pct": 5.0, "prof_med_pct": 5.0,
                    "gm_med_pp": 0.0, "pe_med": 15.0, "pb_med": 2.0, "stocks": [],
                })
            l2_list.append({
                "industry": "家电-照明设备", "l2": "照明设备", "n_stocks": 4, "n_extra": 0,
                "eligible": True, "quadrant": "早期拐点（低拥挤）", "radar_score": 72.0, "fund_score": 70.0, "val_room": 65.0,
                "exc_60d": 3.0, "exc_120d": 5.0, "ret_120d": 8.0, "rev_med_pct": 12.0, "prof_med_pct": 15.0,
                "gm_med_pp": 1.0, "pe_med": 16.0, "pb_med": 2.1,
                "stocks": [{"symbol": "SHSE.603515", "name": "欧普照明", "tot_mv_yi": 150.0}],
            })
            radar_p.write_text(json.dumps({"l2": l2_list, "dossier_series": {}, "dossier_checkpoints": {}, "themes": []}, ensure_ascii=False), encoding="utf-8")
            cn_p.write_text(json.dumps({"by_symbol": {}}, ensure_ascii=False), encoding="utf-8")
            etf_p.write_text(json.dumps({"etfs": []}, ensure_ascii=False), encoding="utf-8")
            mc_p.write_text(json.dumps({"commodities": [], "macro": {}}, ensure_ascii=False), encoding="utf-8")
            ebm_p.write_text(json.dumps({"etfs": {}}, ensure_ascii=False), encoding="utf-8")

            promote_industry(db_path, "家电-照明设备", "lighting_test", radar_path=radar_p)
            cards = build_cards_payload(
                db_path=db_path, seed_path=EXAMPLE_SEED, radar_path=radar_p,
                cninfo_path=cn_p, etf_path=etf_p, macro_path=mc_p, etf_bm_path=ebm_p,
            )
            self.assertEqual(cards["cards_count"], 5)
            self.assertEqual(cards["promoted_count"], 1)
            new_c = next(c for c in cards["cards"] if c["card_id"] == "lighting_test")
            self.assertEqual(new_c["quant"]["radar_score"], 72.0)
            self.assertTrue(any(x["id"] == 999999 for x in new_c["auto_candidates"]))

    def test_evaluate_post_hoc_prefers_due_date_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            with closing(sqlite3.connect(db_path)) as db:
                db.executemany(
                    """INSERT INTO industry_snapshots
                       (asof_date, level, industry, rev_med_pct, prof_med_pct, rev_q_med_pct, prof_q_med_pct, source_kind, recorded_at)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    [
                        ("2026-12-01", "L2", "电子设备-半导体", 8.0, 12.0, 10.0, 15.0, "live", "2026-12-01"),
                        ("2026-12-20", "L2", "电子设备-半导体", 55.0, 99.0, 60.0, 105.0, "live", "2026-12-20"),
                    ],
                )
                db.executemany(
                    """INSERT INTO post_hoc_checks (
                        check_key, card_id, industry, tier, anchor_kind, trigger_date,
                        horizon_days, due_date, trigger_quadrant, trigger_score, status
                    ) VALUES (?,?,?,?,?,?,?,?,?,?, 'pending')""",
                    [
                        ("ck_hist", "semis", "电子设备-半导体", "core", "weekly", "2026-11-02", 30, "2026-12-02", "早期拐点（低拥挤）", 70.0),
                        ("ck_fb", "other", "无快照行业", "core", "weekly", "2026-11-02", 30, "2026-12-02", "中性分化", 55.0),
                    ],
                )
                db.commit()
            curves = {
                "dates": ["2026-11-02", "2026-12-02", "2026-12-25"],
                "csi": [100.0, 102.0, 101.0],
                "ew_all": [1.0, 1.01, 1.0],
                "l2": {"电子设备-半导体": [1.0, 1.10, 1.20], "无快照行业": [1.0, 1.05, 1.06]},
            }
            radar_l2_future = {
                "电子设备-半导体": {"rev_med_pct": 88.0, "prof_med_pct": 120.0},
                "无快照行业": {"rev_med_pct": 21.0, "prof_med_pct": 33.0},
            }
            evaluate_post_hoc(db_path, "2026-12-25", curves, radar_l2_map=radar_l2_future)
            with closing(sqlite3.connect(db_path)) as db:
                r1 = db.execute("SELECT after_rev_med, after_prof_med FROM post_hoc_checks WHERE check_key='ck_hist'").fetchone()
                r2 = db.execute("SELECT after_rev_med, after_prof_med FROM post_hoc_checks WHERE check_key='ck_fb'").fetchone()
            self.assertEqual(r1, (8.0, 12.0))
            self.assertEqual(r2, (21.0, 33.0))

    def test_catalyst_outcomes_includes_unwatched_dynamic_cninfo(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mem.sqlite3"
            init_db(db_path)
            cninfo = {
                "dynamic_anomaly_industries": ["家电-照明设备"],
                "by_symbol": {
                    "SHSE.603515": {
                        "name": "欧普照明", "industry": "家电-照明设备", "is_dynamic": True,
                        "filings": [
                            {"id": "8801", "date": "2026-11-12", "title": "关于中标重大合同的公告", "url": "https://static.cninfo.com.cn/8801.pdf", "noise": False, "category": "扩产/订单", "polarity": "pos"},
                            {"id": "8802", "date": "2026-11-13", "title": "关于调整银行授信额度的日常公告", "url": "https://static.cninfo.com.cn/8802.pdf", "noise": False, "category": "常规治理", "polarity": "neutral"},
                            {"id": "8803", "date": "2026-11-14", "title": "关于召开2026年第一次临时股东会的通知", "url": "https://static.cninfo.com.cn/8803.pdf", "noise": True, "category": "常规治理", "polarity": "neutral"},
                        ],
                    }
                },
            }
            curves = {
                "dates": ["2026-11-12", "2026-12-14", "2026-12-25"],
                "csi": [100.0, 102.0, 101.0],
                "l2": {"家电-照明设备": [1.0, 1.07, 1.06]},
            }
            r = sync_and_evaluate_catalysts(db_path, {"cards": []}, "2026-12-25", curves, cninfo_data=cninfo)
            self.assertEqual(r["total_count"], 2)  # only substantive filing 8801 x (30d, 60d)
            self.assertEqual(r["evaluated_count"], 1)  # 30d matured
            with closing(sqlite3.connect(db_path)) as db:
                row = db.execute("SELECT card_id, signal_basis, status FROM catalyst_outcomes WHERE horizon_days=30").fetchone()
            self.assertEqual(row, ("unwatched:家电-照明设备", "cninfo_disclosure_date", "evaluated"))

    def test_macro_regime_mapping_rules(self):
        macro_data = {
            "macro": {
                "cgb_yield": {"status": "ok", "latest_10y": 1.55, "spread_10_2": 0.43},
                "pmi": {"status": "ok", "latest": {"mfg": 49.4, "non_mfg": 49.7}},
                "money": {"status": "ok", "latest": {"m1_minus_m2": -2.9, "m2_yoy": 7.1}},
                "ppi_cpi": {"status": "ok", "latest": {"ppi": 5.3, "cpi": 0.6, "diff": 4.7}},
                "retail": {"status": "ok", "latest": {"yoy": 0.5}},
                "customs": {"status": "ok", "latest": {"export_yoy": 30.2, "import_yoy": 41.8}},
            },
            "commodities": [
                {"symbol": "A0", "name": "沪铜连续", "status": "ok", "chg_60d": -10.0},
                {"symbol": "B0", "name": "沪铝连续", "status": "ok", "chg_60d": -8.0},
                {"symbol": "C0", "name": "碳酸锂连续", "status": "ok", "chg_60d": -15.0},
                {"symbol": "D0", "name": "尿素连续", "status": "ok", "chg_60d": 6.0},
                {"symbol": "E0", "name": "PVC连续", "status": "ok", "chg_60d": 7.0},
                {"symbol": "F0", "name": "欧线集运", "status": "ok", "chg_60d": 10.0},
            ],
        }
        cards = {
            "cards": [
                {"card_id": "bank", "industry": "金融-银行", "title": "银行", "macro_anchors": ["cgb_yield"], "commodity_anchors": [], "quant": {"radar_score": 70.0, "quadrant": "早期拐点（低拥挤）", "dy_med": 4.5}},
                {"card_id": "ship", "industry": "交通运输-港口航运", "title": "航运", "macro_anchors": ["customs"], "commodity_anchors": ["F0"], "quant": {"radar_score": 68.0, "quadrant": "景气共振（已启动）", "dy_med": 3.0}},
                {"card_id": "ret", "industry": "商贸零售-零售", "title": "零售", "macro_anchors": ["retail"], "commodity_anchors": [], "quant": {"radar_score": 55.0, "quadrant": "中性分化", "dy_med": 1.0}},
                {"card_id": "chem", "industry": "基础化工-化学原料", "title": "化工", "macro_anchors": ["ppi_cpi"], "commodity_anchors": ["D0"], "quant": {"radar_score": 66.0, "quadrant": "早期拐点（低拥挤）", "dy_med": 2.0}},
            ],
            "themes": [],
        }
        reg = build_macro_scenario(macro_data, cards, {"l2": []})
        self.assertIn("低利率", reg["regime_label"])
        self.assertIn("PPI-CPI走阔", reg["regime_label"])
        self.assertIn("大宗分化", reg["regime_label"])
        self.assertEqual(len(reg["top_resonant"]), 3)
        self.assertTrue(all(it["bases"] for it in reg["top_resonant"]))


    def test_rss_and_atom_feed_parsing(self):
        rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel><title>Demo</title>
          <item><title>Macro Policy Update</title><link>https://demo.example/rss/1</link><pubDate>Thu, 24 Dec 2026 08:00:00 +0800</pubDate></item>
        </channel></rss>"""
        atom_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom"><title>Demo Atom</title>
          <entry><title>Commodity Alert</title><link rel="alternate" href="https://demo.example/atom/1"/><published>2026-12-25T09:30:00Z</published></entry>
        </feed>"""
        r_items = parse_feed_xml(rss_xml, "DemoRSS")
        a_items = parse_feed_xml(atom_xml, "DemoAtom")
        self.assertEqual(len(r_items), 1)
        self.assertEqual(r_items[0]["url"], "https://demo.example/rss/1")
        self.assertTrue(r_items[0]["published"].startswith("2026-12-24"))
        self.assertEqual(len(a_items), 1)
        self.assertEqual(a_items[0]["url"], "https://demo.example/atom/1")
        self.assertTrue(a_items[0]["published"].startswith("2026-12-25"))

    def test_demo_mode_ignores_env_and_protects_external_db(self):
        import os, subprocess, sys
        repo_root = ROOT
        with tempfile.TemporaryDirectory() as td:
            ext_dir = _Path(td)
            ext_db = ext_dir / "real_market.sqlite3"
            sentinel = b"SENTINEL_EXTERNAL_DB_DO_NOT_TOUCH"
            ext_db.write_bytes(sentinel)
            env = {
                **os.environ,
                "IRA_DEMO_MODE": "1",
                "IRA_DATA_DIR": str(ext_dir),
                "IRA_DIST_DIR": str(ext_dir / "dist_ext"),
                "BASE_MARKET_DB": str(ext_db),
                "RESEARCH_MEMORY_DB": str(ext_dir / "mem_ext.sqlite3"),
                "THESES_SEED_PATH": str(ext_dir / "seed_ext.json"),
                "GM_PYTHON": str(ext_dir / "fake_gm_python"),
            }
            check_code = (
                "import json; from ira import config; "
                "print(json.dumps({"
                "'demo': config.DEMO_MODE, "
                "'data_dir': str(config.DATA_DIR.resolve()), "
                "'dist_dir': str(config.DIST_DIR.resolve()), "
                "'base_db': str(config.BASE_MARKET_DB.resolve()), "
                "'mem_db': str(config.MEMORY_DB.resolve()), "
                "'seed': str(config.resolve_seed_path().resolve()), "
                "'gm_py': config.GM_PYTHON"
                "}))"
            )
            res = subprocess.run(
                [sys.executable, "-B", "-c", check_code],
                cwd=str(repo_root), env=env, capture_output=True, text=True, encoding="utf-8",
            )
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            info = json.loads(res.stdout.strip())
            expected_data = (repo_root / "demo" / "data_demo").resolve()
            expected_dist = (repo_root / "demo" / "dist_demo").resolve()
            self.assertTrue(info["demo"])
            self.assertEqual(_Path(info["data_dir"]), expected_data)
            self.assertEqual(_Path(info["dist_dir"]), expected_dist)
            self.assertEqual(_Path(info["base_db"]), (expected_data / "base_market.sqlite3").resolve())
            self.assertEqual(_Path(info["mem_db"]), (expected_data / "research_memory.sqlite3").resolve())
            self.assertEqual(_Path(info["seed"]), (expected_data / "theses_seed.json").resolve())
            self.assertEqual(info["gm_py"], "")
            self.assertTrue(ext_db.exists())
            self.assertEqual(ext_db.read_bytes(), sentinel)

            # Even running generate_demo_data.py directly with poisoned env vars leaves external DB untouched
            g_res = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", "-m", "demo.generate_demo_data"],
                cwd=str(repo_root), env=env, capture_output=True, text=True, encoding="utf-8",
            )
            self.assertEqual(g_res.returncode, 0, msg=g_res.stderr)
            self.assertTrue(ext_db.exists())
            self.assertEqual(ext_db.read_bytes(), sentinel)
            self.assertFalse((ext_dir / "mem_ext.sqlite3").exists())

    def test_demo_pipeline_end_to_end(self):
        import os, subprocess, sys
        repo_root = ROOT
        demo_env = {**os.environ, "IRA_DEMO_MODE": "1"}
        res = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", "run.py", "--demo", "--skip-tests"],
            cwd=str(repo_root),
            env=demo_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertEqual(res.returncode, 0, msg=f"STDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
        self.assertTrue((repo_root / "demo" / "dist_demo" / "index.html").exists())
        self.assertTrue((repo_root / "demo" / "dist_demo" / "brief_latest.md").exists())
        self.assertTrue((repo_root / "docs" / "index.html").exists())
        mem_sum = json.loads((repo_root / "demo" / "data_demo" / "memory_summary.json").read_text(encoding="utf-8"))
        self.assertGreaterEqual(mem_sum["stats"]["post_hoc_evaluated"], 20)
        self.assertGreaterEqual(mem_sum["stats"]["catalyst_evaluated"], 20)
        self.assertGreaterEqual(mem_sum["stats"]["news_sources_degraded"], 1)
        tc = mem_sum["discovery_tier_counts"]
        self.assertEqual((tc["focus"], tc["early_watch"], tc["low_conf"]), (3, 2, 1))
        self.assertTrue(mem_sum["delta"]["quadrant_transitions"])

        # Exercise zero-code promote-industry lifecycle on synthetic focus candidate inside demo/data_demo/
        p_res = subprocess.run(
            [
                sys.executable, "-B", "-X", "utf8", "-m", "ira.research_memory",
                "--promote-industry", "基础化工-特种材料",
                "--card-id", "spec_materials_e2e",
                "--action", "值得深入",
            ],
            cwd=str(repo_root),
            env=demo_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertEqual(p_res.returncode, 0, msg=p_res.stderr)
        with closing(sqlite3.connect(repo_root / "demo" / "data_demo" / "research_memory.sqlite3")) as db:
            st = db.execute("SELECT tier, status FROM theses WHERE card_id='spec_materials_e2e'").fetchone()
        self.assertEqual(st, ("promoted", "active"))
        # Restore clean demo baseline afterwards so demo/dist_demo and docs stay reproducible
        restore = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", "run.py", "--demo", "--skip-tests"],
            cwd=str(repo_root),
            env=demo_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertEqual(restore.returncode, 0, msg=restore.stderr)


if __name__ == "__main__":
    unittest.main()
