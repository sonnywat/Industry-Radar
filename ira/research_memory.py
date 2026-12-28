"""Longitudinal SQLite Research Memory (pure offline, zero hardcoded theses).

Persists research state in `data/research_memory.sqlite3`:
  - `runs`: rebuild metadata & checksums
  - `industry_snapshots`: longitudinal L1/L2/theme scores, quadrants & KPIs (live + replay)
  - `theses` & `thesis_revisions`: versioned industry hypotheses (append-only history)
  - `thesis_evidence`: normalized event/announcement evidence links
  - `post_hoc_checks`: evaluated historical checkpoints + throttled 30/60/120d anchors
  - `catalyst_outcomes`: catalyst -> 30/60d forward excess return attribution (PIT)
  - `anomaly_watch`: unwatched L2 industries surfacing outside curated dossiers
  - `user_journal`: persistent local research notes (CLI & browser JSON round-trip)
  - `meta_config`: theme recall rules, anchors, discovery rules & dismissed anomalies
  - `events_norm` / `event_evidence_norm` / `news_sources_health` / `news_runs`

Also exports:
  - `data/memory_summary.json` (for `dist/index.html` & `dist/brief_latest.md`)
  - `data/delta_latest.json` (compact incremental briefing)
"""
from __future__ import annotations

import argparse
from bisect import bisect_left
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from ira import config

DATA_DIR = config.DATA_DIR
DEFAULT_DB = config.MEMORY_DB
DEFAULT_SEED = config.DEFAULT_SEED
RADAR_JSON = config.RADAR_JSON
CARDS_JSON = config.CARDS_JSON
EVAL_CURVES_JSON = config.EVAL_CURVES_JSON
OUT_SUMMARY = config.MEMORY_SUMMARY_JSON
OUT_DELTA = config.DELTA_JSON
CNINFO_JSON = config.CNINFO_JSON
MACRO_JSON = config.MACRO_JSON
CN = timezone(timedelta(hours=8))

DEFAULT_DISCOVERY_RULES = {
    "schema": "discovery_v1",
    "min_samples": 3,
    "high_score_threshold": 62.0,
    "focus_quadrants": ["早期拐点（低拥挤）", "景气共振（已启动）"],
    "focus_min_score": 65.0,
    "focus_min_fund_score": 60.0,
    "focus_min_contr_liab_yoy": 15.0,
    "focus_min_streak": 2,
    "max_news_per_industry": 5,
    "max_filings_per_industry": 5,
    "news_lookback_days": 90,
}

_DISCOVERY_DIGEST_RE = re.compile(r"每经晚参|一周热点回顾|财经早餐|早间公告|晚间公告|盘前必读|今日早报|晚报")
_GENERIC_L2_WORDS = {"综合", "其他"}
_CARD_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{1,48}$")
_L1_SLUG_PREFIX = {
    "有色金属": "metals",
    "基础化工": "chem",
    "交通运输": "trans",
    "电子设备": "elec",
    "电气设备": "power",
    "医药生物": "med",
    "金融": "fin",
    "机械设备": "mach",
    "食品饮料": "food",
    "信息技术": "it",
    "交运设备": "auto",
    "化石能源": "energy",
    "国防与装备": "defense",
    "公用事业": "util",
    "互联网": "net",
    "文化传媒": "media",
    "商贸零售": "retail",
    "家电": "home",
    "轻工制造": "light",
    "房地产": "re",
    "建筑与建材": "build",
    "农林牧渔": "agri",
    "纺织服装": "textile",
    "钢铁": "steel",
    "先进制造": "mfg",
    "能源材料": "enmat",
    "医疗健康": "health",
    "信息基建": "infra",
    "消费服务": "cons",
}

SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    built_at TEXT NOT NULL,
    price_asof TEXT NOT NULL,
    version TEXT NOT NULL,
    radar_sha256 TEXT NOT NULL,
    cards_sha256 TEXT NOT NULL,
    notes TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS industry_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asof_date TEXT NOT NULL,
    level TEXT NOT NULL,
    industry TEXT NOT NULL,
    n_stocks INTEGER,
    radar_score REAL,
    fund_score REAL,
    val_room REAL,
    mom_score REAL,
    quadrant TEXT,
    exc_60d REAL,
    exc_120d REAL,
    ret_120d REAL,
    cap_ret_120d REAL,
    cap_exc_120d REAL,
    contr_liab_yoy_med REAL,
    dy_med REAL,
    rev_med_pct REAL,
    prof_med_pct REAL,
    rev_q_med_pct REAL,
    prof_q_med_pct REAL,
    pe_med REAL,
    pb_med REAL,
    source_kind TEXT NOT NULL DEFAULT 'live',
    recorded_at TEXT NOT NULL,
    UNIQUE(asof_date, level, industry, source_kind)
);

CREATE TABLE IF NOT EXISTS theses (
    card_id TEXT PRIMARY KEY,
    tier TEXT NOT NULL,
    industry TEXT NOT NULL,
    title TEXT NOT NULL,
    action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    watched_demo INTEGER NOT NULL DEFAULT 0,
    why_now TEXT NOT NULL,
    verify_cond TEXT NOT NULL,
    invalidate_cond TEXT NOT NULL,
    gap TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    chain_json TEXT NOT NULL DEFAULT '[]',
    commodity_anchors_json TEXT NOT NULL DEFAULT '[]',
    macro_anchors_json TEXT NOT NULL DEFAULT '[]',
    etf_bm_code TEXT NOT NULL DEFAULT '',
    recall_inc_json TEXT NOT NULL DEFAULT '[]',
    recall_exc_json TEXT NOT NULL DEFAULT '[]',
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS thesis_revisions (
    rev_id INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    changed_at TEXT NOT NULL,
    action TEXT NOT NULL,
    title TEXT NOT NULL,
    why_now TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    change_note TEXT DEFAULT '',
    UNIQUE(card_id, version)
);

CREATE TABLE IF NOT EXISTS thesis_evidence (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id TEXT NOT NULL,
    event_id INTEGER NOT NULL,
    source_type TEXT NOT NULL DEFAULT 'events_db',
    stance TEXT NOT NULL,
    stage TEXT NOT NULL,
    note TEXT NOT NULL,
    sort_order INTEGER NOT NULL DEFAULT 0,
    added_at TEXT NOT NULL,
    UNIQUE(card_id, event_id, source_type)
);

CREATE TABLE IF NOT EXISTS post_hoc_checks (
    check_key TEXT PRIMARY KEY,
    card_id TEXT NOT NULL,
    industry TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'core',
    anchor_kind TEXT NOT NULL DEFAULT 'legacy',
    trigger_date TEXT NOT NULL,
    horizon_days INTEGER NOT NULL,
    due_date TEXT NOT NULL,
    trigger_quadrant TEXT,
    trigger_score REAL,
    trigger_action TEXT,
    trigger_summary TEXT,
    trigger_mv_json TEXT DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    then_rev_med REAL,
    then_prof_med REAL,
    after_rev_med REAL,
    after_prof_med REAL,
    after_rev_q_med REAL,
    after_prof_q_med REAL,
    after_ret_ew_pct REAL,
    after_ret_cap_pct REAL,
    after_exc_csi_pct REAL,
    after_vs_ew_pct REAL,
    eval_end_date TEXT,
    evaluated_at TEXT
);

CREATE TABLE IF NOT EXISTS catalyst_outcomes (
    catalyst_key TEXT PRIMARY KEY,
    card_id TEXT NOT NULL,
    industry TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_ref_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    polarity TEXT NOT NULL DEFAULT 'neutral',
    title TEXT NOT NULL,
    url TEXT NOT NULL DEFAULT '',
    published_date TEXT NOT NULL DEFAULT '',
    first_seen_date TEXT NOT NULL DEFAULT '',
    signal_date TEXT NOT NULL,
    signal_basis TEXT NOT NULL,
    horizon_days INTEGER NOT NULL,
    due_date TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    eval_end_date TEXT,
    after_ret_pct REAL,
    after_exc_csi_pct REAL,
    evaluated_at TEXT,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cat_card_sig ON catalyst_outcomes(card_id, signal_date DESC);
CREATE INDEX IF NOT EXISTS idx_cat_status_due ON catalyst_outcomes(status, due_date);

CREATE TABLE IF NOT EXISTS anomaly_watch (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asof_date TEXT NOT NULL,
    industry TEXT NOT NULL,
    n_stocks INTEGER NOT NULL,
    radar_score REAL,
    fund_score REAL,
    val_room REAL,
    quadrant TEXT,
    contr_liab_yoy_med REAL,
    cap_ret_120d REAL,
    dy_med REAL,
    rev_q_med_pct REAL,
    prof_q_med_pct REAL,
    reason TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'new',
    recorded_at TEXT NOT NULL,
    UNIQUE(asof_date, industry)
);

CREATE TABLE IF NOT EXISTS user_journal (
    entry_id TEXT PRIMARY KEY,
    card_id TEXT NOT NULL,
    industry TEXT NOT NULL,
    verdict TEXT NOT NULL,
    thesis TEXT NOT NULL,
    veto TEXT DEFAULT '',
    review_date TEXT DEFAULT '',
    saved_at TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'cli'
);

CREATE TABLE IF NOT EXISTS meta_config (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_migrations (
    migration_key TEXT PRIMARY KEY,
    source_path TEXT NOT NULL,
    migrated_rows INTEGER NOT NULL DEFAULT 0,
    completed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events_norm (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT NOT NULL,
    legacy_event_id INTEGER UNIQUE,
    version INTEGER NOT NULL DEFAULT 1,
    title TEXT NOT NULL,
    url TEXT NOT NULL,
    published TEXT NOT NULL DEFAULT '',
    first_seen TEXT NOT NULL,
    issuer TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT '',
    source_name TEXT NOT NULL DEFAULT '',
    tags TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    UNIQUE(dedup_key, version)
);
CREATE INDEX IF NOT EXISTS idx_events_norm_pub ON events_norm(published DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_events_norm_key ON events_norm(dedup_key, version DESC);

CREATE TABLE IF NOT EXISTS event_evidence_norm (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id INTEGER NOT NULL,
    url TEXT NOT NULL DEFAULT '',
    sha TEXT NOT NULL DEFAULT '',
    seen TEXT NOT NULL DEFAULT '',
    page INTEGER,
    excerpt TEXT NOT NULL DEFAULT '',
    excerpt_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT '',
    UNIQUE(event_id, sha, page, excerpt_hash)
);
CREATE INDEX IF NOT EXISTS idx_ev_norm_event ON event_evidence_norm(event_id);

CREATE TABLE IF NOT EXISTS news_sources_health (
    source TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    http_status INTEGER,
    last_attempt_at TEXT NOT NULL,
    last_success_at TEXT,
    last_fetched_count INTEGER NOT NULL DEFAULT 0,
    last_new_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    total_runs INTEGER NOT NULL DEFAULT 0,
    total_failures INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS news_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    mode TEXT NOT NULL,
    sources_total INTEGER NOT NULL DEFAULT 0,
    sources_ok INTEGER NOT NULL DEFAULT 0,
    sources_degraded INTEGER NOT NULL DEFAULT 0,
    fetched_rows INTEGER NOT NULL DEFAULT 0,
    new_rows INTEGER NOT NULL DEFAULT 0,
    dedup_skipped INTEGER NOT NULL DEFAULT 0,
    notes TEXT NOT NULL DEFAULT ''
);
"""


def now_iso() -> str:
    return datetime.now(CN).isoformat(timespec="seconds")


def file_sha256(path: Path) -> str:
    if not path.exists():
        return ""
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def init_db(db_path: Path = DEFAULT_DB) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as db:
        db.executescript(SCHEMA_SQL)
        # Backward-compatible schema migrations
        ph_cols = {r[1] for r in db.execute("PRAGMA table_info(post_hoc_checks)").fetchall()}
        for col, ddl in (
            ("anchor_kind", "ALTER TABLE post_hoc_checks ADD COLUMN anchor_kind TEXT NOT NULL DEFAULT 'legacy'"),
            ("trigger_mv_json", "ALTER TABLE post_hoc_checks ADD COLUMN trigger_mv_json TEXT DEFAULT ''"),
            ("after_ret_ew_pct", "ALTER TABLE post_hoc_checks ADD COLUMN after_ret_ew_pct REAL"),
            ("after_ret_cap_pct", "ALTER TABLE post_hoc_checks ADD COLUMN after_ret_cap_pct REAL"),
            ("after_rev_q_med", "ALTER TABLE post_hoc_checks ADD COLUMN after_rev_q_med REAL"),
            ("after_prof_q_med", "ALTER TABLE post_hoc_checks ADD COLUMN after_prof_q_med REAL"),
            ("eval_end_date", "ALTER TABLE post_hoc_checks ADD COLUMN eval_end_date TEXT"),
        ):
            if col not in ph_cols:
                db.execute(ddl)
        snap_cols = {r[1] for r in db.execute("PRAGMA table_info(industry_snapshots)").fetchall()}
        for col, ddl in (
            ("rev_q_med_pct", "ALTER TABLE industry_snapshots ADD COLUMN rev_q_med_pct REAL"),
            ("prof_q_med_pct", "ALTER TABLE industry_snapshots ADD COLUMN prof_q_med_pct REAL"),
        ):
            if col not in snap_cols:
                db.execute(ddl)
        db.commit()


def bootstrap_from_seed(db_path: Path = DEFAULT_DB, seed_path: Path | None = None, force_seed: bool = False) -> dict:
    """Idempotently seed theses, evidence, revisions, and meta_config from theses_seed.json."""
    init_db(db_path)
    sp = seed_path or config.resolve_seed_path()
    seed = json.loads(sp.read_text(encoding="utf-8"))
    ts = now_iso()

    comm_map = seed.get("commodity_anchors", {})
    macro_map = seed.get("macro_anchors", {})
    etf_map = seed.get("etf_bm_map", {})
    recall_map = seed.get("recall_rules", {})
    extra_chains = seed.get("extra_chains", {})

    inserted_theses = 0
    inserted_evidence = 0

    with closing(sqlite3.connect(db_path)) as db:
        for idx, card in enumerate(seed.get("cards", [])):
            cid = card["card_id"]
            exists = db.execute("SELECT version FROM theses WHERE card_id = ?", (cid,)).fetchone()
            chain = card.get("chain") or extra_chains.get(cid, [])
            rec_rule = recall_map.get(cid, {"include": [], "exclude": []})
            if exists is None:
                db.execute(
                    """INSERT INTO theses (
                        card_id, tier, industry, title, action, status, watched_demo,
                        why_now, verify_cond, invalidate_cond, gap, version,
                        chain_json, commodity_anchors_json, macro_anchors_json,
                        etf_bm_code, recall_inc_json, recall_exc_json, sort_order, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        cid,
                        card["tier"],
                        card["industry"],
                        card["title"],
                        card["action"],
                        1 if card.get("watched_demo") else 0,
                        card["why_now"],
                        card["verify"],
                        card["invalidate"],
                        card["gap"],
                        json.dumps(chain, ensure_ascii=False),
                        json.dumps(comm_map.get(cid, []), ensure_ascii=False),
                        json.dumps(macro_map.get(cid, []), ensure_ascii=False),
                        etf_map.get(cid, ""),
                        json.dumps(rec_rule.get("include", []), ensure_ascii=False),
                        json.dumps(rec_rule.get("exclude", []), ensure_ascii=False),
                        idx,
                        ts,
                    ),
                )
                db.execute(
                    """INSERT OR IGNORE INTO thesis_revisions
                       (card_id, version, changed_at, action, title, why_now, status, change_note)
                       VALUES (?, 1, ?, ?, ?, ?, 'active', 'initial seed')""",
                    (cid, ts, card["action"], card["title"], card["why_now"]),
                )
                inserted_theses += 1
            elif force_seed:
                new_ver = exists[0] + 1
                db.execute(
                    """UPDATE theses SET
                        tier=?, industry=?, title=?, action=?, watched_demo=?,
                        why_now=?, verify_cond=?, invalidate_cond=?, gap=?, version=?,
                        chain_json=?, commodity_anchors_json=?, macro_anchors_json=?,
                        etf_bm_code=?, recall_inc_json=?, recall_exc_json=?, sort_order=?, updated_at=?
                       WHERE card_id=?""",
                    (
                        card["tier"],
                        card["industry"],
                        card["title"],
                        card["action"],
                        1 if card.get("watched_demo") else 0,
                        card["why_now"],
                        card["verify"],
                        card["invalidate"],
                        card["gap"],
                        new_ver,
                        json.dumps(chain, ensure_ascii=False),
                        json.dumps(comm_map.get(cid, []), ensure_ascii=False),
                        json.dumps(macro_map.get(cid, []), ensure_ascii=False),
                        etf_map.get(cid, ""),
                        json.dumps(rec_rule.get("include", []), ensure_ascii=False),
                        json.dumps(rec_rule.get("exclude", []), ensure_ascii=False),
                        idx,
                        ts,
                        cid,
                    ),
                )
                db.execute(
                    """INSERT OR IGNORE INTO thesis_revisions
                       (card_id, version, changed_at, action, title, why_now, status, change_note)
                       VALUES (?, ?, ?, ?, ?, ?, 'active', 'force sync from seed')""",
                    (cid, new_ver, ts, card["action"], card["title"], card["why_now"]),
                )

            for e_idx, ev in enumerate(card.get("evidence", [])):
                cur = db.execute(
                    """INSERT OR IGNORE INTO thesis_evidence
                       (card_id, event_id, source_type, stance, stage, note, sort_order, added_at)
                       VALUES (?, ?, 'events_db', ?, ?, ?, ?, ?)""",
                    (cid, int(ev["id"]), ev["stance"], ev["stage"], ev["note"], e_idx, ts),
                )
                if cur.rowcount > 0:
                    inserted_evidence += 1

        # Store theme-level rules and multi_ind_leaders in meta_config
        theme_rules = {}
        for k, v in recall_map.items():
            if k.startswith("theme_"):
                theme_rules[k] = {
                    "include": v.get("include", []),
                    "exclude": v.get("exclude", []),
                    "commodity_anchors": comm_map.get(k, []),
                    "macro_anchors": macro_map.get(k, []),
                }
        for key, val in (
            ("multi_ind_leaders", seed.get("multi_ind_leaders", {})),
            ("macro_context_ids", seed.get("macro_context_ids", [])),
            ("theme_rules", theme_rules),
            ("discovery_rules", DEFAULT_DISCOVERY_RULES),
            ("schema_version", "1.0"),
        ):
            db.execute(
                """INSERT INTO meta_config (key, value_json, updated_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at""",
                (key, json.dumps(val, ensure_ascii=False), ts),
            )
        db.commit()
    return {"inserted_theses": inserted_theses, "inserted_evidence": inserted_evidence}


def load_theses_for_pipeline(db_path: Path = DEFAULT_DB, seed_path: Path | None = None) -> dict:
    """Load active dossiers, chains, anchors, recall rules & routing from SQLite (auto-bootstrapping)."""
    sp = seed_path or config.resolve_seed_path()
    if not db_path.exists():
        bootstrap_from_seed(db_path, sp)
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        t_rows = db.execute(
            """SELECT card_id, tier, industry, title, action, status, watched_demo,
                      why_now, verify_cond, invalidate_cond, gap, version,
                      chain_json, commodity_anchors_json, macro_anchors_json,
                      etf_bm_code, recall_inc_json, recall_exc_json, updated_at
               FROM theses WHERE status != 'archived' ORDER BY sort_order, card_id"""
        ).fetchall()
        e_rows = db.execute(
            """SELECT card_id, event_id, stance, stage, note
               FROM thesis_evidence WHERE source_type = 'events_db'
               ORDER BY card_id, sort_order, id"""
        ).fetchall()
        m_rows = dict(db.execute("SELECT key, value_json FROM meta_config").fetchall())

    ev_by_card: dict[str, list[dict]] = {}
    for cid, eid, stance, stage, note in e_rows:
        ev_by_card.setdefault(cid, []).append({"id": eid, "stance": stance, "stage": stage, "note": note})

    cards = []
    recall_rules: dict[str, tuple[list[str], list[str]]] = {}
    commodity_anchors: dict[str, list[str]] = {}
    macro_anchors: dict[str, list[str]] = {}
    etf_bm_map: dict[str, str] = {}

    for r in t_rows:
        cid = r[0]
        cards.append({
            "card_id": cid,
            "tier": r[1],
            "industry": r[2],
            "title": r[3],
            "action": r[4],
            "status": r[5],
            "watched_demo": bool(r[6]),
            "why_now": r[7],
            "verify": r[8],
            "invalidate": r[9],
            "gap": r[10],
            "thesis_version": r[11],
            "updated_at": r[18],
            "chain": json.loads(r[12]),
            "evidence": ev_by_card.get(cid, []),
        })
        commodity_anchors[cid] = json.loads(r[13])
        macro_anchors[cid] = json.loads(r[14])
        if r[15]:
            etf_bm_map[cid] = r[15]
        recall_rules[cid] = (json.loads(r[16]), json.loads(r[17]))

    theme_rules = json.loads(m_rows.get("theme_rules", "{}"))
    for tid, tr in theme_rules.items():
        recall_rules[tid] = (tr.get("include", []), tr.get("exclude", []))
        if tr.get("commodity_anchors"):
            commodity_anchors[tid] = tr["commodity_anchors"]
        if tr.get("macro_anchors"):
            macro_anchors[tid] = tr["macro_anchors"]

    promoted_recall = json.loads(m_rows.get("promoted_recall_rules", "{}"))
    for cid, pr in promoted_recall.items():
        if cid in recall_rules and not recall_rules[cid][0] and pr.get("include"):
            recall_rules[cid] = (pr.get("include", []), pr.get("exclude", []))

    return {
        "cards": cards,
        "recall_rules": recall_rules,
        "commodity_anchors": commodity_anchors,
        "macro_anchors": macro_anchors,
        "etf_bm_map": etf_bm_map,
        "multi_ind_leaders": json.loads(m_rows.get("multi_ind_leaders", "{}")),
        "macro_context_ids": json.loads(m_rows.get("macro_context_ids", "[]")),
    }


def _meta_get(db: sqlite3.Connection, key: str, default):
    row = db.execute("SELECT value_json FROM meta_config WHERE key = ?", (key,)).fetchone()
    if not row:
        return default
    try:
        return json.loads(row[0])
    except Exception:
        return default


def _meta_set(db: sqlite3.Connection, key: str, value, ts: str | None = None) -> None:
    stamp = ts or now_iso()
    db.execute(
        """INSERT INTO meta_config (key, value_json, updated_at)
           VALUES (?, ?, ?)
           ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at""",
        (key, json.dumps(value, ensure_ascii=False), stamp),
    )


def load_discovery_rules(db: sqlite3.Connection) -> dict:
    stored = _meta_get(db, "discovery_rules", {})
    rules = dict(DEFAULT_DISCOVERY_RULES)
    if isinstance(stored, dict):
        for k, v in stored.items():
            if k in rules:
                rules[k] = v
    return rules


def suggest_card_slug(industry: str) -> str:
    l1 = industry.split("-", 1)[0] if "-" in industry else industry
    prefix = _L1_SLUG_PREFIX.get(l1, "ind")
    digest = hashlib.sha1(industry.encode("utf-8")).hexdigest()[:6]
    return f"{prefix}_{digest}"


def build_industry_recall_keywords(industry: str, stocks: list[dict], max_leaders: int = 3) -> list[str]:
    """Derive zero-hardcoding news recall keywords from L2 industry name + top-MV leaders."""
    kws: list[str] = []
    l2 = industry.split("-", 1)[-1].strip() if "-" in industry else industry.strip()
    if len(l2) >= 2 and not l2.startswith("其他") and l2 not in _GENERIC_L2_WORDS:
        kws.append(l2)
    ranked = sorted(
        [s for s in stocks if s.get("name")],
        key=lambda s: (-(s.get("tot_mv_yi") if s.get("tot_mv_yi") is not None else -1.0), s.get("symbol", "")),
    )
    for s in ranked:
        nm = str(s.get("name") or "").strip()
        if len(nm) >= 2 and nm not in kws:
            kws.append(nm)
        if len([x for x in kws if x != l2]) >= max_leaders:
            break
    return kws


def promote_industry(
    db_path: Path,
    industry: str,
    card_id: str,
    radar_path: Path = RADAR_JSON,
    action: str | None = None,
    note: str = "",
) -> dict:
    """Idempotently promote an unwatched L2 industry into active SQLite theses (zero code edits)."""
    init_db(db_path)
    ind = industry.strip()
    cid = card_id.strip()
    if not _CARD_ID_RE.match(cid):
        raise ValueError(f"Invalid card_id slug '{cid}' (expected ASCII [a-zA-Z0-9_-], len 2-49)")
    radar = json.loads(radar_path.read_text(encoding="utf-8"))
    l2_row = next((r for r in radar.get("l2", []) if r.get("industry") == ind), None)
    if not l2_row:
        raise ValueError(f"L2 industry not found in radar.json: {ind}")

    ts = now_iso()
    stocks = l2_row.get("stocks") or []
    top_names = [
        s["name"]
        for s in sorted(
            [x for x in stocks if x.get("name")],
            key=lambda x: (-(x.get("tot_mv_yi") if x.get("tot_mv_yi") is not None else -1.0), x.get("symbol", "")),
        )[:5]
    ]
    recall_inc = build_industry_recall_keywords(ind, stocks, max_leaders=3)

    with closing(sqlite3.connect(db_path)) as db:
        by_cid = db.execute(
            "SELECT industry, status, version, action, title, why_now FROM theses WHERE card_id = ?",
            (cid,),
        ).fetchone()
        if by_cid is not None:
            ex_ind, ex_st, ex_ver, ex_act, ex_title, ex_why = by_cid
            if ex_ind != ind:
                raise ValueError(f"card_id '{cid}' already belongs to '{ex_ind}'")
            if ex_st != "archived":
                db.execute("UPDATE anomaly_watch SET status='promoted' WHERE industry=?", (ind,))
                db.commit()
                return {"status": "already_promoted", "card_id": cid, "industry": ind, "version": ex_ver}
            # Reactivate previously archived promoted dossier for the same industry
            new_ver = ex_ver + 1
            n_act = action or ex_act
            n_why = f"{ex_why} [重新启用]{(' ' + note) if note else ''}"
            db.execute(
                "UPDATE theses SET status='active', version=?, action=?, why_now=?, updated_at=? WHERE card_id=?",
                (new_ver, n_act, n_why, ts, cid),
            )
            db.execute(
                """INSERT INTO thesis_revisions
                   (card_id, version, changed_at, action, title, why_now, status, change_note)
                   VALUES (?, ?, ?, ?, ?, ?, 'active', ?)""",
                (cid, new_ver, ts, n_act, ex_title, n_why, note or f"reactivated {ind}"),
            )
            db.execute("UPDATE anomaly_watch SET status='promoted' WHERE industry=?", (ind,))
            dismissed = _meta_get(db, "dismissed_anomalies", {})
            if ind in dismissed:
                dismissed.pop(ind, None)
                _meta_set(db, "dismissed_anomalies", dismissed, ts)
            db.commit()
            return {"status": "reactivated", "card_id": cid, "industry": ind, "version": new_ver}

        by_ind = db.execute(
            "SELECT card_id FROM theses WHERE industry = ? AND status != 'archived'",
            (ind,),
        ).fetchone()
        if by_ind is not None:
            raise ValueError(f"Industry '{ind}' already has an active thesis: {by_ind[0]}")

        max_sort = db.execute("SELECT COALESCE(MAX(sort_order), -1) FROM theses").fetchone()[0]
        quad = l2_row.get("quadrant") or "中性分化"
        r_score = l2_row.get("radar_score")
        f_score = l2_row.get("fund_score")
        v_room = l2_row.get("val_room")
        cl_yoy = l2_row.get("contr_liab_yoy_med")
        l2_short = l2_row.get("l2") or ind.split("-", 1)[-1]
        n_act = action or ("值得深入" if "早期拐点" in quad else "继续观察")
        title = f"{l2_short}（主动晋升观察）"
        leaders_str = "、".join(top_names[:3]) if top_names else "—"
        cl_str = f"{cl_yoy}%" if cl_yoy is not None else "—"
        why_now = (
            f"由未知行业主动发现晋升（代表龙头：{leaders_str}）：当前象限={quad}，"
            f"雷达分={r_score}，基本面={f_score}，估值空间={v_room}，合同负债YoY={cl_str}。"
            + (f" 备注：{note}" if note else "")
        )
        verify_cond = f"跟踪核心龙头（{leaders_str}）单季营收/盈利/毛利兑现、合同负债变化及巨潮实质性公告。"
        invalidate_cond = "若连续两期基本面扩散分显著回落、存货/应收预警扩散或估值分位快速升至拥挤高位。"
        gap = "主动晋升档案初始未附精编历史报道与产业链传导表，依托自动召回新闻与动态公告持续追踪。"

        db.execute(
            """INSERT INTO theses (
                card_id, tier, industry, title, action, status, watched_demo,
                why_now, verify_cond, invalidate_cond, gap, version,
                chain_json, commodity_anchors_json, macro_anchors_json,
                etf_bm_code, recall_inc_json, recall_exc_json, sort_order, updated_at
            ) VALUES (?, 'promoted', ?, ?, ?, 'active', 0, ?, ?, ?, ?, 1, '[]', '[]', '[]', '', ?, '[]', ?, ?)""",
            (
                cid, ind, title, n_act, why_now, verify_cond, invalidate_cond, gap,
                json.dumps(recall_inc, ensure_ascii=False), max_sort + 1, ts,
            ),
        )
        db.execute(
            """INSERT INTO thesis_revisions
               (card_id, version, changed_at, action, title, why_now, status, change_note)
               VALUES (?, 1, ?, ?, ?, ?, 'active', ?)""",
            (cid, ts, n_act, title, why_now, note or f"promoted from anomaly_watch ({ind})"),
        )

        # Persist recall rules & initial skeleton metadata in meta_config (zero-code auditability)
        prom_map = _meta_get(db, "promoted_recall_rules", {})
        prom_map[cid] = {
            "industry": ind,
            "include": recall_inc,
            "exclude": [],
            "top_leaders": top_names,
            "initial_quadrant": quad,
            "promoted_at": ts,
            "note": note,
        }
        _meta_set(db, "promoted_recall_rules", prom_map, ts)

        dismissed = _meta_get(db, "dismissed_anomalies", {})
        if ind in dismissed:
            dismissed.pop(ind, None)
            _meta_set(db, "dismissed_anomalies", dismissed, ts)

        db.execute("UPDATE anomaly_watch SET status='promoted' WHERE industry=?", (ind,))
        db.commit()

    return {"status": "promoted", "card_id": cid, "industry": ind, "version": 1, "recall_include": recall_inc}


def archive_thesis(db_path: Path, card_id: str, note: str = "") -> dict:
    """Archive a thesis without deleting any historical snapshots, revisions, or post-hoc rows."""
    init_db(db_path)
    with closing(sqlite3.connect(db_path)) as db:
        row = db.execute("SELECT status, version, industry FROM theses WHERE card_id = ?", (card_id,)).fetchone()
        if not row:
            raise KeyError(f"Unknown card_id: {card_id}")
        cur_st, cur_ver, ind = row
        if cur_st == "archived":
            return {"status": "already_archived", "card_id": card_id, "industry": ind, "version": cur_ver}
    new_ver = update_thesis(
        db_path, card_id, status="archived", change_note=note or "archived via CLI (history preserved)"
    )
    return {"status": "archived", "card_id": card_id, "industry": ind, "version": new_ver}


def dismiss_anomaly(db_path: Path, industry: str, note: str = "") -> dict:
    """Mark an unwatched L2 anomaly industry as dismissed (recoverable, history preserved)."""
    init_db(db_path)
    ind = industry.strip()
    if not ind:
        raise ValueError("Industry name must not be empty")
    ts = now_iso()
    with closing(sqlite3.connect(db_path)) as db:
        dismissed = _meta_get(db, "dismissed_anomalies", {})
        prev = dismissed.get(ind)
        dismissed[ind] = {"note": note or "manually dismissed", "dismissed_at": ts}
        _meta_set(db, "dismissed_anomalies", dismissed, ts)
        cur = db.execute("UPDATE anomaly_watch SET status='dismissed' WHERE industry=?", (ind,))
        db.commit()
    return {
        "status": "already_dismissed" if (prev and prev.get("note") == (note or "manually dismissed")) else "dismissed",
        "industry": ind,
        "updated_rows": cur.rowcount,
    }


def restore_anomaly(db_path: Path, industry: str) -> dict:
    """Restore a previously dismissed unwatched L2 anomaly industry back to active watch."""
    init_db(db_path)
    ind = industry.strip()
    ts = now_iso()
    with closing(sqlite3.connect(db_path)) as db:
        dismissed = _meta_get(db, "dismissed_anomalies", {})
        existed = ind in dismissed
        if existed:
            dismissed.pop(ind, None)
            _meta_set(db, "dismissed_anomalies", dismissed, ts)
        cur = db.execute("UPDATE anomaly_watch SET status='new' WHERE industry=? AND status='dismissed'", (ind,))
        db.commit()
    return {"status": "restored" if (existed or cur.rowcount > 0) else "not_dismissed", "industry": ind, "updated_rows": cur.rowcount}


def update_thesis(
    db_path: Path,
    card_id: str,
    action: str | None = None,
    title: str | None = None,
    why_now: str | None = None,
    status: str | None = None,
    change_note: str = "",
) -> int:
    """Update a thesis in SQLite and append a new immutable revision record."""
    ts = now_iso()
    with closing(sqlite3.connect(db_path)) as db:
        row = db.execute(
            "SELECT version, action, title, why_now, status FROM theses WHERE card_id = ?",
            (card_id,),
        ).fetchone()
        if not row:
            raise KeyError(f"Unknown card_id: {card_id}")
        old_ver, old_act, old_title, old_why, old_st = row
        new_ver = old_ver + 1
        n_act = action or old_act
        n_title = title or old_title
        n_why = why_now or old_why
        n_st = status or old_st
        db.execute(
            """UPDATE theses SET version=?, action=?, title=?, why_now=?, status=?, updated_at=?
               WHERE card_id=?""",
            (new_ver, n_act, n_title, n_why, n_st, ts, card_id),
        )
        db.execute(
            """INSERT INTO thesis_revisions
               (card_id, version, changed_at, action, title, why_now, status, change_note)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (card_id, new_ver, ts, n_act, n_title, n_why, n_st, change_note),
        )
        db.commit()
    return new_ver


def add_journal_entry(
    db_path: Path,
    card_id: str,
    industry: str,
    verdict: str,
    thesis: str,
    veto: str = "",
    review_date: str = "",
    entry_id: str | None = None,
    saved_at: str | None = None,
    source: str = "cli",
) -> str:
    init_db(db_path)
    ts = saved_at or now_iso()
    eid = entry_id or hashlib.sha256(f"{card_id}|{ts}|{thesis[:40]}".encode("utf-8")).hexdigest()[:16]
    with closing(sqlite3.connect(db_path)) as db:
        db.execute(
            """INSERT INTO user_journal
               (entry_id, card_id, industry, verdict, thesis, veto, review_date, saved_at, source)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(entry_id) DO UPDATE SET
                 verdict=excluded.verdict, thesis=excluded.thesis, veto=excluded.veto,
                 review_date=excluded.review_date, saved_at=excluded.saved_at""",
            (eid, card_id, industry, verdict, thesis, veto, review_date, ts, source),
        )
        db.commit()
    return eid


def import_journal_json(db_path: Path, json_path: Path) -> int:
    items = json.loads(json_path.read_text(encoding="utf-8"))
    if not isinstance(items, list):
        raise ValueError("Journal JSON must be a list")
    count = 0
    for it in items:
        if not isinstance(it, dict) or not it.get("card_id") or not it.get("thesis"):
            continue
        add_journal_entry(
            db_path=db_path,
            card_id=str(it["card_id"]),
            industry=str(it.get("industry") or it["card_id"]),
            verdict=str(it.get("verdict") or "继续观察"),
            thesis=str(it["thesis"]),
            veto=str(it.get("veto") or ""),
            review_date=str(it.get("review_date") or ""),
            entry_id=str(it["id"]) if it.get("id") else None,
            saved_at=str(it["saved_at"]) if it.get("saved_at") else None,
            source="browser_import",
        )
        count += 1
    return count


def export_journal_json(db_path: Path, out_path: Path) -> int:
    init_db(db_path)
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            """SELECT entry_id, card_id, industry, verdict, thesis, veto, review_date, saved_at, source
               FROM user_journal ORDER BY saved_at ASC"""
        ).fetchall()
    data = [
        {
            "id": r[0], "card_id": r[1], "industry": r[2], "verdict": r[3],
            "thesis": r[4], "veto": r[5], "review_date": r[6], "saved_at": r[7], "source": r[8],
        }
        for r in rows
    ]
    out_path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return len(data)


def detect_unwatched_anomalies(l2_rows: list[dict], curated_industries: set[str]) -> list[dict]:
    """Identify eligible L2 industries NOT in curated dossiers that show inflection/order/valuation signals."""
    anomalies = []
    for r in l2_rows:
        ind = r["industry"]
        if ind in curated_industries or not r.get("eligible") or r.get("radar_score") is None:
            continue
        reasons = []
        if r.get("quadrant") == "早期拐点（低拥挤）":
            reasons.append("早期拐点(低拥挤)")
        if (r.get("radar_score") or 0) >= 62.0:
            reasons.append(f"雷达分 {r['radar_score']}")
        if (r.get("contr_liab_yoy_med") or -999) >= 20.0:
            reasons.append(f"合同负债 +{r['contr_liab_yoy_med']}%")
        if (r.get("val_room") or 0) >= 75.0 and (r.get("fund_score") or 0) >= 55.0:
            reasons.append(f"低估({r['val_room']})且基本面改善({r['fund_score']})")
        if not reasons:
            continue
        anomalies.append({
            "industry": ind,
            "n_stocks": r["n_stocks"],
            "radar_score": r["radar_score"],
            "fund_score": r["fund_score"],
            "val_room": r["val_room"],
            "quadrant": r["quadrant"],
            "contr_liab_yoy_med": r.get("contr_liab_yoy_med"),
            "cap_ret_120d": r.get("cap_ret_120d"),
            "dy_med": r.get("dy_med"),
            "rev_q_med_pct": r.get("rev_q_med_pct"),
            "prof_q_med_pct": r.get("prof_q_med_pct"),
            "reason": " · ".join(reasons[:3]),
        })
    anomalies.sort(key=lambda x: (-(x["radar_score"] or 0), -(x["contr_liab_yoy_med"] or -999), x["industry"]))
    return anomalies


def add_calendar_days(iso_date: str, days: int) -> str:
    d = date.fromisoformat(iso_date)
    return (d + timedelta(days=days)).isoformat()


def iso_week_label(iso_date: str) -> str:
    yr, wk, _ = date.fromisoformat(iso_date[:10]).isocalendar()
    return f"{yr}-W{wk:02d}"


def classify_catalyst_type(source_type: str, title: str, category: str = "", polarity: str = "") -> str:
    if polarity == "warn" or re.search(
        r"减持|解禁|质押|诉讼|仲裁|立案|处罚|警示函|问询函|异常波动|亏损|停产|逾期|制裁|出口限制|出口管制|关税|反制",
        title,
    ):
        return "减持与风险"
    if category in ("扩产/订单", "业绩/经营", "回购/增持", "股权激励") or re.search(
        r"业绩预告|业绩快报|年度报告|半年度报告|季度报告|中标|重大合同|合同负债|新签订单|订单|扩产|投产|复产|获批|注册证书|临床试验|回购|增持",
        title,
    ):
        return "财报与订单"
    if re.search(
        r"铜价|沪铜|铝价|电解铝|金价|黄金|白银|银价|碳酸锂|锂价|原油|油价|动力煤|焦煤|稀土|氧化镨钕|多晶硅|硅片|PTA|PVC|尿素|运价|集运|SCFI|欧线|TC/RC",
        title,
    ):
        return "大宗商品"
    return "政策催化"


def compute_catalyst_signal_date(
    source_type: str,
    published: str = "",
    first_seen: str = "",
    filing_date: str = "",
) -> tuple[str, str]:
    """Return (signal_date YYYY-MM-DD, signal_basis).

    - CNINFO statutory filings use statutory disclosure date (`cninfo_disclosure_date`).
    - News events strictly enforce PIT: max(published[:10], first_seen[:10]).
    """
    if source_type == "cninfo":
        fd = (filing_date or "").strip()[:10]
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", fd):
            return fd, "cninfo_disclosure_date"
        return "", ""
    pub_d = (published or "").strip()[:10]
    fs_d = (first_seen or "").strip()[:10]
    pub_ok = pub_d if re.fullmatch(r"\d{4}-\d{2}-\d{2}", pub_d) else ""
    fs_ok = fs_d if re.fullmatch(r"\d{4}-\d{2}-\d{2}", fs_d) else ""
    if pub_ok and fs_ok:
        return max(pub_ok, fs_ok), "pit_max_pub_first_seen"
    if fs_ok:
        return fs_ok, "pit_max_pub_first_seen"
    if pub_ok:
        return pub_ok, "pit_max_pub_first_seen"
    return "", ""


def _curve_window_return(dates: list[str], curve: list[float | None], start_d: str, end_d: str) -> tuple[float | None, str | None]:
    if not dates or not curve:
        return None, None
    ti = bisect_left(dates, start_d)
    fi = bisect_left(dates, end_d)
    if ti >= len(dates) or fi >= len(dates) or fi <= ti:
        return None, None
    v0 = curve[ti]
    v1 = curve[fi]
    if v0 is None or v1 is None or v0 <= 0 or v1 <= 0:
        return None, None
    return (v1 / v0 - 1.0) * 100.0, dates[fi]


def _cap_weighted_return(trigger_mv_json: str, eval_curves: dict, start_d: str, end_d: str) -> float | None:
    if not trigger_mv_json:
        return None
    tail_dates = eval_curves.get("tail_dates") or []
    stock_tail = eval_curves.get("stock_tail") or {}
    if not tail_dates or not stock_tail:
        return None
    ti = bisect_left(tail_dates, start_d)
    fi = bisect_left(tail_dates, end_d)
    if ti >= len(tail_dates) or fi >= len(tail_dates) or fi <= ti:
        return None
    try:
        mv_map = json.loads(trigger_mv_json)
    except Exception:
        return None
    if not isinstance(mv_map, dict) or not mv_map:
        return None
    num = 0.0
    den = 0.0
    for sym, mv in mv_map.items():
        if not mv or mv <= 0 or sym not in stock_tail:
            continue
        series = stock_tail[sym]
        p0 = series[ti] if ti < len(series) else None
        p1 = series[fi] if fi < len(series) else None
        if p0 and p1 and p0 > 0:
            num += float(mv) * ((p1 / p0 - 1.0) * 100.0)
            den += float(mv)
    return round(num / den, 2) if den > 0 else None


def evaluate_post_hoc(
    db_path: Path,
    asof_date: str,
    eval_curves: dict,
    radar_l2_map: dict[str, dict] | None = None,
) -> dict:
    """Offline evaluator: settle pending post_hoc_checks whose due_date <= asof_date."""
    init_db(db_path)
    radar_l2_map = radar_l2_map or {}
    dates = eval_curves.get("dates") or []
    csi = eval_curves.get("csi") or []
    ew_all = eval_curves.get("ew_all") or []
    l2_curves = eval_curves.get("l2") or {}
    ts = now_iso()
    newly_evaluated: list[dict] = []

    with closing(sqlite3.connect(db_path)) as db:
        pending_rows = db.execute(
            """SELECT check_key, card_id, industry, trigger_date, horizon_days, due_date,
                      trigger_quadrant, trigger_score, trigger_mv_json
               FROM post_hoc_checks
               WHERE status='pending' AND due_date <= ?
               ORDER BY due_date ASC, check_key ASC""",
            (asof_date,),
        ).fetchall()

        for ck, cid, ind, trig_d, h_days, due_d, t_quad, t_score, t_mv_json in pending_rows:
            curve = l2_curves.get(ind)
            if not curve:
                continue
            ew_ret, end_d = _curve_window_return(dates, curve, trig_d, due_d)
            if ew_ret is None or not end_d:
                continue
            csi_ret, _ = _curve_window_return(dates, csi, trig_d, end_d)
            all_ew_ret, _ = _curve_window_return(dates, ew_all, trig_d, end_d)
            exc_csi = round(ew_ret - csi_ret, 2) if csi_ret is not None else None
            vs_ew = round(ew_ret - all_ew_ret, 2) if all_ew_ret is not None else None
            cap_ret = _cap_weighted_return(t_mv_json or "", eval_curves, trig_d, end_d)
            # Prefer latest historical snapshot <= due_date with fundamental values so long pauses
            # across earnings seasons never overwrite historical checkpoints with future reports.
            snap_row = db.execute(
                """SELECT rev_med_pct, prof_med_pct, rev_q_med_pct, prof_q_med_pct
                   FROM industry_snapshots
                   WHERE level='L2' AND industry=? AND asof_date <= ?
                     AND (rev_med_pct IS NOT NULL OR prof_med_pct IS NOT NULL)
                   ORDER BY asof_date DESC, (source_kind='live') DESC
                   LIMIT 1""",
                (ind, due_d),
            ).fetchone()
            if snap_row is not None:
                after_rev, after_prof, after_rev_q, after_prof_q = snap_row
            else:
                l2_now = radar_l2_map.get(ind, {})
                after_rev = l2_now.get("rev_med_pct")
                after_prof = l2_now.get("prof_med_pct")
                after_rev_q = l2_now.get("rev_q_med_pct")
                after_prof_q = l2_now.get("prof_q_med_pct")

            db.execute(
                """UPDATE post_hoc_checks SET
                     status='evaluated',
                     eval_end_date=?,
                     after_ret_ew_pct=?,
                     after_ret_cap_pct=?,
                     after_exc_csi_pct=?,
                     after_vs_ew_pct=?,
                     after_rev_med=?,
                     after_prof_med=?,
                     after_rev_q_med=?,
                     after_prof_q_med=?,
                     evaluated_at=?
                   WHERE check_key=? AND status='pending'""",
                (
                    end_d, round(ew_ret, 2), cap_ret, exc_csi, vs_ew,
                    after_rev, after_prof, after_rev_q, after_prof_q,
                    ts, ck,
                ),
            )
            newly_evaluated.append({
                "check_key": ck, "card_id": cid, "industry": ind,
                "trigger_date": trig_d, "due_date": due_d, "eval_end_date": end_d,
                "horizon_days": h_days, "trigger_quadrant": t_quad, "trigger_score": t_score,
                "after_ret_ew_pct": round(ew_ret, 2), "after_ret_cap_pct": cap_ret,
                "after_exc_csi_pct": exc_csi, "after_vs_ew_pct": vs_ew,
                "after_rev_med": after_rev, "after_prof_med": after_prof,
            })
        db.commit()

        # Build win-rate attribution table grouped by quadrant & horizon_days
        agg_rows = db.execute(
            """SELECT COALESCE(trigger_quadrant, '未知') AS q, horizon_days,
                      COUNT(*) AS n,
                      SUM(CASE WHEN after_exc_csi_pct > 0 THEN 1 ELSE 0 END) AS win_csi,
                      AVG(after_exc_csi_pct) AS avg_csi,
                      SUM(CASE WHEN after_vs_ew_pct > 0 THEN 1 ELSE 0 END) AS win_ew,
                      AVG(after_vs_ew_pct) AS avg_ew,
                      COUNT(after_vs_ew_pct) AS n_ew
               FROM post_hoc_checks
               WHERE status='evaluated' AND after_exc_csi_pct IS NOT NULL
               GROUP BY q, horizon_days
               ORDER BY horizon_days ASC, avg_csi DESC"""
        ).fetchall()
        attribution = [
            {
                "quadrant": r[0],
                "horizon_days": r[1],
                "n": r[2],
                "win_csi_pct": round(r[3] / r[2] * 100.0, 1) if r[2] else None,
                "avg_exc_csi_pct": round(r[4], 2) if r[4] is not None else None,
                "win_ew_pct": round(r[5] / r[7] * 100.0, 1) if r[7] else None,
                "avg_vs_ew_pct": round(r[6], 2) if r[6] is not None else None,
            }
            for r in agg_rows
        ]
        recent_eval = [
            {
                "check_key": r[0], "card_id": r[1], "industry": r[2],
                "trigger_date": r[3], "horizon_days": r[4], "due_date": r[5],
                "trigger_quadrant": r[6], "after_exc_csi_pct": r[7], "after_vs_ew_pct": r[8],
                "after_ret_ew_pct": r[9], "after_ret_cap_pct": r[10], "anchor_kind": r[11],
            }
            for r in db.execute(
                """SELECT check_key, card_id, industry, trigger_date, horizon_days, due_date,
                          trigger_quadrant, after_exc_csi_pct, after_vs_ew_pct,
                          after_ret_ew_pct, after_ret_cap_pct, anchor_kind
                   FROM post_hoc_checks WHERE status='evaluated'
                   ORDER BY due_date DESC, check_key DESC LIMIT 20"""
            ).fetchall()
        ]

    return {
        "newly_evaluated_count": len(newly_evaluated),
        "newly_evaluated": newly_evaluated,
        "attribution": attribution,
        "recent_evaluated": recent_eval,
    }


def sync_and_evaluate_catalysts(
    db_path: Path,
    cards: dict,
    asof_date: str,
    eval_curves: dict,
    cninfo_data: dict | None = None,
) -> dict:
    """Persist industry catalysts (curated CNINFO + dynamic unwatched CNINFO + news) and evaluate 30/60d outcomes strictly PIT."""
    init_db(db_path)
    dates = eval_curves.get("dates") or []
    csi = eval_curves.get("csi") or []
    l2_curves = eval_curves.get("l2") or {}
    ts = now_iso()
    inserted_count = 0
    newly_evaluated_count = 0
    curated_industries = {c["industry"] for c in cards.get("cards", [])}

    with closing(sqlite3.connect(db_path)) as db:
        rows_to_insert = []
        for c in cards.get("cards", []):
            cid = c["card_id"]
            ind = c["industry"]
            # 1. Substantive CNINFO filings (statutory disclosure date per user decision)
            for f in c.get("filings", []):
                cat = f.get("category", "常规治理")
                pol = f.get("polarity", "neutral")
                if cat == "常规治理" and pol == "neutral":
                    continue
                sig_d, basis = compute_catalyst_signal_date("cninfo", filing_date=f.get("date", ""))
                if not sig_d:
                    continue
                ev_type = classify_catalyst_type("cninfo", f.get("title", ""), category=cat, polarity=pol)
                for h_days in (30, 60):
                    ck = f"cat:cninfo:{cid}:{f['id']}:{h_days}d"
                    rows_to_insert.append((
                        ck, cid, ind, "cninfo", str(f["id"]), ev_type, pol,
                        (f.get("title") or "")[:180], f.get("url") or "",
                        sig_d, "", sig_d, basis, h_days, add_calendar_days(sig_d, h_days), ts,
                    ))

            # 2. Curated & auto-recalled news events (strict PIT: max(published, first_seen))
            for src_tag, items in (("events_curated", c.get("evidence", [])), ("events_recall", c.get("auto_candidates", []))):
                for ev in items:
                    pub_d = (ev.get("published") or "")[:10]
                    fs_d = (ev.get("first_seen") or "")[:10]
                    sig_d, basis = compute_catalyst_signal_date("events_norm", published=pub_d, first_seen=fs_d)
                    if not sig_d:
                        continue
                    pol = ev.get("stance", "neutral") if src_tag == "events_curated" else "neutral"
                    if pol == "counter":
                        pol = "warn"
                    elif pol == "support":
                        pol = "pos"
                    ev_type = classify_catalyst_type("events_norm", ev.get("title", ""), polarity=pol)
                    for h_days in (30, 60):
                        ck = f"cat:{src_tag}:{cid}:{ev['id']}:{h_days}d"
                        rows_to_insert.append((
                            ck, cid, ind, "events_norm", str(ev["id"]), ev_type, pol,
                            (ev.get("title") or "")[:180], ev.get("url") or "",
                            pub_d, fs_d, sig_d, basis, h_days, add_calendar_days(sig_d, h_days), ts,
                        ))

        # 3. Dynamic unwatched Top5 anomaly CNINFO substantive filings (card_id = unwatched:<industry>)
        if cninfo_data:
            from ira.fetch_evidence import NOISE_FILING_RE, classify_filing
            dyn_inds = set(cninfo_data.get("dynamic_anomaly_industries") or [])
            for _sym, info in (cninfo_data.get("by_symbol") or {}).items():
                ind = info.get("industry") or ""
                if not ind or ind in curated_industries:
                    continue
                if not (info.get("is_dynamic") or ind in dyn_inds):
                    continue
                cid = f"unwatched:{ind}"
                for f in info.get("filings", []):
                    title = f.get("title") or ""
                    if f.get("noise") or (title and NOISE_FILING_RE.search(title)):
                        continue
                    cat, pol = classify_filing(title) if title else (f.get("category", "常规治理"), f.get("polarity", "neutral"))
                    if cat == "常规治理":
                        continue
                    sig_d, basis = compute_catalyst_signal_date("cninfo", filing_date=f.get("date", ""))
                    if not sig_d:
                        continue
                    ev_type = classify_catalyst_type("cninfo", title, category=cat, polarity=pol)
                    for h_days in (30, 60):
                        ck = f"cat:cninfo:{cid}:{f['id']}:{h_days}d"
                        rows_to_insert.append((
                            ck, cid, ind, "cninfo", str(f["id"]), ev_type, pol,
                            title[:180], f.get("url") or "",
                            sig_d, "", sig_d, basis, h_days, add_calendar_days(sig_d, h_days), ts,
                        ))

        if rows_to_insert:
            before = db.total_changes
            db.executemany(
                """INSERT INTO catalyst_outcomes (
                    catalyst_key, card_id, industry, source_type, source_ref_id, event_type,
                    polarity, title, url, published_date, first_seen_date, signal_date,
                    signal_basis, horizon_days, due_date, status, recorded_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                ON CONFLICT(catalyst_key) DO NOTHING""",
                rows_to_insert,
            )
            inserted_count = db.total_changes - before

        # Evaluate matured catalysts strictly on trading dates >= signal_date and >= due_date
        pend_rows = db.execute(
            """SELECT catalyst_key, industry, signal_date, due_date
               FROM catalyst_outcomes WHERE status='pending' AND due_date <= ?""",
            (asof_date,),
        ).fetchall()
        for ck, ind, sig_d, due_d in pend_rows:
            curve = l2_curves.get(ind)
            if not curve:
                continue
            ret_pct, end_d = _curve_window_return(dates, curve, sig_d, due_d)
            if ret_pct is None or not end_d:
                continue
            csi_ret, _ = _curve_window_return(dates, csi, sig_d, end_d)
            exc_csi = round(ret_pct - csi_ret, 2) if csi_ret is not None else None
            db.execute(
                """UPDATE catalyst_outcomes SET
                     status='evaluated', eval_end_date=?, after_ret_pct=?,
                     after_exc_csi_pct=?, evaluated_at=?
                   WHERE catalyst_key=? AND status='pending'""",
                (end_d, round(ret_pct, 2), exc_csi, ts, ck),
            )
            newly_evaluated_count += 1
        db.commit()

        cat_agg = db.execute(
            """SELECT event_type, signal_basis, horizon_days,
                      COUNT(*) AS n_total,
                      SUM(CASE WHEN status='evaluated' THEN 1 ELSE 0 END) AS n_eval,
                      SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS n_pend,
                      SUM(CASE WHEN status='evaluated' AND after_exc_csi_pct > 0 THEN 1 ELSE 0 END) AS win_csi,
                      AVG(CASE WHEN status='evaluated' THEN after_exc_csi_pct ELSE NULL END) AS avg_csi
               FROM catalyst_outcomes
               GROUP BY event_type, signal_basis, horizon_days
               ORDER BY horizon_days ASC, n_eval DESC, n_total DESC"""
        ).fetchall()
        attribution = [
            {
                "event_type": r[0],
                "signal_basis": r[1],
                "horizon_days": r[2],
                "n_total": r[3],
                "n_evaluated": r[4],
                "n_pending": r[5],
                "win_csi_pct": round(r[6] / r[4] * 100.0, 1) if r[4] else None,
                "avg_exc_csi_pct": round(r[7], 2) if r[7] is not None else None,
            }
            for r in cat_agg
        ]
        samples = [
            {
                "industry": r[0], "source_type": r[1], "event_type": r[2], "polarity": r[3],
                "title": r[4], "url": r[5], "signal_date": r[6], "signal_basis": r[7],
                "horizon_days": r[8], "due_date": r[9], "status": r[10],
                "after_exc_csi_pct": r[11],
            }
            for r in db.execute(
                """SELECT industry, source_type, event_type, polarity, title, url,
                          signal_date, signal_basis, horizon_days, due_date, status, after_exc_csi_pct
                   FROM catalyst_outcomes
                   WHERE horizon_days=30
                   ORDER BY (status='evaluated') DESC, (polarity='warn') DESC, signal_date DESC
                   LIMIT 20"""
            ).fetchall()
        ]
        total_cnt = db.execute("SELECT COUNT(*) FROM catalyst_outcomes").fetchone()[0]
        eval_cnt = db.execute("SELECT COUNT(*) FROM catalyst_outcomes WHERE status='evaluated'").fetchone()[0]
        pend_cnt = db.execute("SELECT COUNT(*) FROM catalyst_outcomes WHERE status='pending'").fetchone()[0]

    return {
        "inserted_count": inserted_count,
        "newly_evaluated_count": newly_evaluated_count,
        "total_count": total_cnt,
        "evaluated_count": eval_cnt,
        "pending_count": pend_cnt,
        "attribution": attribution,
        "samples": samples,
    }


def upsert_throttled_live_anchors(
    db: sqlite3.Connection,
    cards_list: list[dict],
    asof: str,
    l2_map: dict[str, dict],
) -> dict:
    """Insert weekly (max 1 per ISO week) + event-triggered (quadrant/action/version change) anchors."""
    wk_str = iso_week_label(asof)
    # Load latest prior live snapshot state per industry (strictly < asof)
    prev_l2_asof = db.execute(
        "SELECT MAX(asof_date) FROM industry_snapshots WHERE level='L2' AND source_kind='live' AND asof_date < ?",
        (asof,),
    ).fetchone()[0]
    prev_quad_by_ind = {}
    if prev_l2_asof:
        prev_quad_by_ind = dict(
            db.execute(
                "SELECT industry, quadrant FROM industry_snapshots WHERE level='L2' AND source_kind='live' AND asof_date=?",
                (prev_l2_asof,),
            ).fetchall()
        )

    # Load existing weekly/legacy live anchor weeks so re-running within the same ISO week adds 0 rows
    existing_wk_pairs: set[tuple[str, str, int]] = set()
    prev_action_by_card: dict[str, str] = {}
    for cid, trig_d, h_days, trig_act in db.execute(
        """SELECT card_id, trigger_date, horizon_days, trigger_action
           FROM post_hoc_checks
           WHERE anchor_kind IN ('weekly', 'legacy') OR check_key LIKE 'live:%' OR check_key LIKE 'live_wk:%'
           ORDER BY trigger_date ASC"""
    ).fetchall():
        existing_wk_pairs.add((cid, iso_week_label(trig_d), int(h_days)))
        if trig_d < asof and trig_act:
            prev_action_by_card[cid] = trig_act

    # Load last anchored thesis version per card from meta_config
    ver_row = db.execute("SELECT value_json FROM meta_config WHERE key='last_anchored_thesis_ver'").fetchone()
    last_ver_map = json.loads(ver_row[0]) if ver_row else {}
    ver_map_changed = False

    inserted_weekly = 0
    inserted_event = 0
    for c in cards_list:
        cid = c["card_id"]
        ind = c["industry"]
        tier = c["tier"]
        q = c.get("quant", {})
        curr_quad = q.get("quadrant") or ""
        curr_act = c.get("action") or ""
        curr_ver = int(c.get("thesis_version") or 1)

        # Snapshot current stock total MV at trigger time (for future PIT cap-weighted evaluation)
        mv_snap = {
            s["symbol"]: s["tot_mv_yi"]
            for s in l2_map.get(ind, {}).get("stocks", [])
            if s.get("tot_mv_yi") and s["tot_mv_yi"] > 0
        }
        mv_json = json.dumps(mv_snap, separators=(",", ":")) if mv_snap else ""

        # Check event trigger conditions
        prev_quad = prev_quad_by_ind.get(ind)
        prev_act = prev_action_by_card.get(cid)
        prev_ver = last_ver_map.get(cid)
        evt_reasons = []
        if prev_quad is not None and prev_quad != curr_quad:
            evt_reasons.append(f"象限:{prev_quad}->{curr_quad}")
        if prev_act is not None and prev_act != curr_act:
            evt_reasons.append(f"行动:{prev_act}->{curr_act}")
        if prev_ver is not None and curr_ver > int(prev_ver):
            evt_reasons.append(f"版本:v{prev_ver}->v{curr_ver}")

        if prev_ver is None or curr_ver > int(prev_ver):
            last_ver_map[cid] = curr_ver
            ver_map_changed = True

        # 1. Weekly anchor (max 1 per ISO week per card & horizon)
        for h_days in (30, 60, 120):
            if (cid, wk_str, h_days) in existing_wk_pairs:
                continue
            ck = f"live_wk:{cid}:{wk_str}:{h_days}d"
            cur = db.execute(
                """INSERT INTO post_hoc_checks (
                    check_key, card_id, industry, tier, anchor_kind, trigger_date, horizon_days, due_date,
                    trigger_quadrant, trigger_score, trigger_action, trigger_summary, trigger_mv_json,
                    status, then_rev_med, then_prof_med
                ) VALUES (?, ?, ?, ?, 'weekly', ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                ON CONFLICT(check_key) DO NOTHING""",
                (
                    ck, cid, ind, tier, asof, h_days, add_calendar_days(asof, h_days),
                    curr_quad, q.get("radar_score"), curr_act,
                    c.get("title", "")[:80], mv_json, q.get("rev_med_pct"), q.get("prof_med_pct"),
                ),
            )
            if cur.rowcount > 0:
                inserted_weekly += 1
                existing_wk_pairs.add((cid, wk_str, h_days))

        # 2. Event-triggered anchor (only when quadrant, action, or thesis version changed)
        if evt_reasons:
            reason_str = " | ".join(evt_reasons)
            for h_days in (30, 60, 120):
                ck = f"live_evt:{cid}:{asof}:{h_days}d"
                cur = db.execute(
                    """INSERT INTO post_hoc_checks (
                        check_key, card_id, industry, tier, anchor_kind, trigger_date, horizon_days, due_date,
                        trigger_quadrant, trigger_score, trigger_action, trigger_summary, trigger_mv_json,
                        status, then_rev_med, then_prof_med
                    ) VALUES (?, ?, ?, ?, 'event', ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                    ON CONFLICT(check_key) DO NOTHING""",
                    (
                        ck, cid, ind, tier, asof, h_days, add_calendar_days(asof, h_days),
                        curr_quad, q.get("radar_score"), curr_act,
                        f"[{reason_str}] {c.get('title', '')}"[:120], mv_json,
                        q.get("rev_med_pct"), q.get("prof_med_pct"),
                    ),
                )
                if cur.rowcount > 0:
                    inserted_event += 1

    if ver_map_changed:
        db.execute(
            """INSERT INTO meta_config (key, value_json, updated_at) VALUES ('last_anchored_thesis_ver', ?, ?)
               ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at""",
            (json.dumps(last_ver_map, ensure_ascii=False), now_iso()),
        )
    return {"inserted_weekly": inserted_weekly, "inserted_event": inserted_event}


def _load_events_for_discovery(db: sqlite3.Connection) -> list[dict]:
    has_tbl = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='events_norm'").fetchone()
    if not has_tbl:
        return []
    rows = db.execute(
        """SELECT id, published, first_seen, origin, title, url
           FROM events_norm
           WHERE id IN (SELECT MAX(id) FROM events_norm GROUP BY dedup_key, title)
           ORDER BY published DESC, id DESC"""
    ).fetchall()
    return [
        {
            "id": r[0], "published": r[1] or "", "first_seen": r[2] or "",
            "origin": r[3] or "", "title": r[4] or "", "url": r[5] or "",
        }
        for r in rows
        if r[4] and r[5] and r[5].startswith(("http://", "https://"))
    ]


def _recall_news_for_keywords(
    keywords: list[str],
    all_events: list[dict],
    asof_date: str,
    lookback_days: int = 90,
    limit: int = 5,
) -> list[dict]:
    if not keywords or not all_events:
        return []
    try:
        cutoff = add_calendar_days(asof_date[:10], -lookback_days)
    except Exception:
        cutoff = ""
    hits = []
    seen_titles = set()
    for ev in all_events:
        title = ev["title"]
        if _DISCOVERY_DIGEST_RE.search(title):
            continue
        pub_d = (ev.get("published") or "")[:10]
        fs_d = (ev.get("first_seen") or "")[:10]
        eff_d = max(pub_d, fs_d) if (pub_d and fs_d) else (fs_d or pub_d)
        if cutoff and eff_d and eff_d < cutoff:
            continue
        matched = [k for k in keywords if k and k in title]
        if not matched:
            continue
        tk = re.sub(r"\W+", "", title)[:16]
        if tk in seen_titles:
            continue
        seen_titles.add(tk)
        hits.append({
            "id": ev["id"],
            "published": ev.get("published", ""),
            "first_seen": ev.get("first_seen", ""),
            "origin": ev.get("origin", ""),
            "title": title[:140],
            "url": ev.get("url", ""),
            "matched": matched[:3],
            "score": len(matched),
        })
    hits.sort(key=lambda x: (x["published"] or x["first_seen"] or "", x["score"], x["id"]), reverse=True)
    return hits[:limit]


def _collect_dynamic_filings_by_ind(cninfo_data: dict | None) -> dict[str, list[dict]]:
    if not cninfo_data:
        return {}
    from ira.fetch_evidence import NOISE_FILING_RE, classify_filing
    by_ind: dict[str, list[dict]] = {}
    pol_rank = {"warn": 0, "pos": 1, "neutral": 2}
    for sym, info in (cninfo_data.get("by_symbol") or {}).items():
        ind = info.get("industry") or ""
        if not ind:
            continue
        for f in info.get("filings", []):
            title = f.get("title") or ""
            if f.get("noise") or (title and NOISE_FILING_RE.search(title)):
                continue
            cat, pol = classify_filing(title) if title else (f.get("category", "常规治理"), f.get("polarity", "neutral"))
            if cat == "常规治理":
                continue
            by_ind.setdefault(ind, []).append({
                "id": str(f.get("id", "")),
                "date": f.get("date", ""),
                "symbol": sym,
                "name": info.get("name", ""),
                "category": cat,
                "polarity": pol,
                "title": title[:160],
                "url": f.get("url", ""),
            })
    for lst in by_ind.values():
        lst.sort(key=lambda x: (pol_rank.get(x["polarity"], 2), -int((x["date"] or "0").replace("-", "") or "0"), x["id"]))
    return by_ind


def build_discovery_profiles(
    db: sqlite3.Connection,
    asof: str,
    l2_rows: list[dict],
    anomalies: list[dict],
    curated_industries: set[str],
    cninfo_data: dict | None = None,
    rules: dict | None = None,
) -> dict:
    """Build multi-period persistence, auto-evidence, and configurable 3-tier discovery profiles."""
    cfg = dict(DEFAULT_DISCOVERY_RULES)
    if rules:
        cfg.update(rules)
    l2_map = {r["industry"]: r for r in l2_rows}
    dismissed_map = _meta_get(db, "dismissed_anomalies", {})
    all_events = _load_events_for_discovery(db)
    filings_by_ind = _collect_dynamic_filings_by_ind(cninfo_data)

    # Distinct anomaly_watch dates <= asof (for consecutive live streak calculation)
    watch_dates = [
        r[0] for r in db.execute(
            "SELECT DISTINCT asof_date FROM anomaly_watch WHERE asof_date <= ? ORDER BY asof_date DESC",
            (asof,),
        ).fetchall()
    ]
    watch_presence: dict[str, set[str]] = {}
    watch_status_latest: dict[str, str] = {}
    for wd, ind, st in db.execute(
        "SELECT asof_date, industry, status FROM anomaly_watch WHERE asof_date <= ? ORDER BY asof_date ASC",
        (asof,),
    ).fetchall():
        watch_presence.setdefault(ind, set()).add(wd)
        watch_status_latest[ind] = st

    # Build unified per-industry snapshot timeline (preferring 'live' over 'replay' on identical date)
    snap_by_ind_date: dict[str, dict[str, tuple[float | None, str | None, str]]] = {}
    all_snap_dates_set: set[str] = set()
    for d, ind, score, quad, sk in db.execute(
        """SELECT asof_date, industry, radar_score, quadrant, source_kind
           FROM industry_snapshots
           WHERE level='L2' AND asof_date <= ?
           ORDER BY asof_date ASC, (source_kind='live') ASC""",
        (asof,),
    ).fetchall():
        all_snap_dates_set.add(d)
        snap_by_ind_date.setdefault(ind, {})[d] = (score, quad, sk)
    total_snap_dates = len(all_snap_dates_set)

    # Build candidate set: current anomalies + dismissed unwatched industries still in l2_map
    cand_map: dict[str, dict] = {a["industry"]: dict(a) for a in anomalies}
    for ind in dismissed_map:
        if ind in curated_industries or ind in cand_map:
            continue
        r = l2_map.get(ind)
        if not r:
            continue
        cand_map[ind] = {
            "industry": ind,
            "n_stocks": r.get("n_stocks", 0),
            "radar_score": r.get("radar_score"),
            "fund_score": r.get("fund_score"),
            "val_room": r.get("val_room"),
            "quadrant": r.get("quadrant"),
            "contr_liab_yoy_med": r.get("contr_liab_yoy_med"),
            "cap_ret_120d": r.get("cap_ret_120d"),
            "dy_med": r.get("dy_med"),
            "rev_q_med_pct": r.get("rev_q_med_pct"),
            "prof_q_med_pct": r.get("prof_q_med_pct"),
            "reason": "已忽略观察",
        }
    # Also surface unwatched small-sample (<min_samples) rows? Only include anomalies + dismissed so table stays crisp,
    # while any anomaly row with n_stocks < min_samples falls cleanly into low_conf.

    profiles: list[dict] = []
    min_n = int(cfg["min_samples"])
    hi_thr = float(cfg["high_score_threshold"])
    focus_quads = set(cfg["focus_quadrants"])
    focus_min_sc = float(cfg["focus_min_score"])
    focus_min_fs = float(cfg["focus_min_fund_score"])
    focus_min_cl = float(cfg["focus_min_contr_liab_yoy"])
    focus_min_streak = int(cfg["focus_min_streak"])
    max_news = int(cfg["max_news_per_industry"])
    max_fil = int(cfg["max_filings_per_industry"])
    lookback = int(cfg["news_lookback_days"])

    for ind, a in cand_map.items():
        if ind in curated_industries:
            continue
        l2_r = l2_map.get(ind, {})
        raw_stocks = l2_r.get("stocks") or []
        ranked_stocks = sorted(
            raw_stocks,
            key=lambda s: (-(s.get("tot_mv_yi") if s.get("tot_mv_yi") is not None else -1.0), s.get("symbol", "")),
        )
        top_stocks = [
            {
                "symbol": s.get("symbol", ""),
                "name": s.get("name", ""),
                "tot_mv_yi": s.get("tot_mv_yi"),
                "rev_q_yoy": s.get("rev_q_yoy"),
                "prof_q_yoy": s.get("prof_q_yoy"),
                "contr_liab_yoy": s.get("contr_liab_yoy"),
                "dy_ttm": s.get("dy_ttm"),
                "pe": s.get("pe"),
                "pe_pct": s.get("pe_pct"),
            }
            for s in ranked_stocks[:5]
        ]

        # Consecutive live streak in anomaly_watch
        pres = watch_presence.get(ind, set())
        live_streak = 0
        for wd in watch_dates:
            if wd in pres:
                live_streak += 1
            else:
                break

        # Score history & quadrant evolution path
        ind_hist_map = snap_by_ind_date.get(ind, {})
        ordered_dates = sorted(ind_hist_map)
        score_history = [
            {"d": d, "s": ind_hist_map[d][0], "k": ind_hist_map[d][2]}
            for d in ordered_dates[-8:]
            if ind_hist_map[d][0] is not None
        ]
        live_prev_dates = [d for d in ordered_dates if d < asof and ind_hist_map[d][2] == "live"]
        prev_live_score = ind_hist_map[live_prev_dates[-1]][0] if live_prev_dates else None
        curr_score = a.get("radar_score")
        score_delta = round(curr_score - prev_live_score, 1) if (curr_score is not None and prev_live_score is not None) else None
        high_score_freq = sum(1 for d in ordered_dates if (ind_hist_map[d][0] or -1) >= hi_thr)
        quad_path: list[str] = []
        for d in ordered_dates:
            qd = ind_hist_map[d][1]
            if qd and (not quad_path or quad_path[-1] != qd):
                quad_path.append(qd)
        quad_path = quad_path[-4:]

        # Auto evidence gathering (zero hardcoding: industry L2 name + top 3 leader names)
        keywords = build_industry_recall_keywords(ind, ranked_stocks, max_leaders=3)
        recalled_news = _recall_news_for_keywords(keywords, all_events, asof, lookback_days=lookback, limit=max_news)
        dyn_filings = filings_by_ind.get(ind, [])[:max_fil]
        evidence_cnt = len(recalled_news) + len(dyn_filings)

        # Determine watch status & 3-tier discovery classification
        is_dismissed = (ind in dismissed_map) or (watch_status_latest.get(ind) == "dismissed")
        dismiss_note = (dismissed_map.get(ind) or {}).get("note", "") if is_dismissed else ""
        watch_status = "dismissed" if is_dismissed else "new"
        n_stocks = int(a.get("n_stocks") or 0)
        fund_score = a.get("fund_score")
        cl_yoy = a.get("contr_liab_yoy_med")
        quad = a.get("quadrant") or ""

        cond_fund_or_cl = ((fund_score is not None and fund_score >= focus_min_fs) or (cl_yoy is not None and cl_yoy >= focus_min_cl))
        cond_support = (evidence_cnt >= 1) or (live_streak >= focus_min_streak) or (high_score_freq >= 2)
        if is_dismissed:
            disc_tier = "low_conf"
            tier_label = "低置信/已忽略"
            tier_reason = f"已手动忽略{('：' + dismiss_note) if dismiss_note else ''}"
        elif n_stocks < min_n:
            disc_tier = "low_conf"
            tier_label = "低置信/已忽略"
            tier_reason = f"样本偏少 ({n_stocks} < {min_n})"
        elif (
            quad in focus_quads
            and curr_score is not None and curr_score >= focus_min_sc
            and cond_fund_or_cl
            and cond_support
            and (live_streak >= focus_min_streak or high_score_freq >= 2)
        ):
            disc_tier = "focus"
            tier_label = "重点候选（建议晋升）"
            tier_reason = (
                f"样本{n_stocks} · {quad} · 分{curr_score} · 连续{live_streak}期/高分{high_score_freq}次 · 证据{evidence_cnt}条"
            )
        else:
            disc_tier = "early_watch"
            tier_label = "早期观察"
            why_parts = []
            if live_streak < focus_min_streak and high_score_freq < 2:
                why_parts.append("单期触发")
            if evidence_cnt == 0:
                why_parts.append("证据暂缺")
            if quad not in focus_quads:
                why_parts.append(f"象限={quad}")
            if curr_score is not None and curr_score < focus_min_sc:
                why_parts.append(f"分{curr_score}<{focus_min_sc}")
            if not cond_fund_or_cl:
                why_parts.append("基本面/合同负债待确认")
            tier_reason = " · ".join(why_parts[:3]) or "满足异动条件，待持续观察"

        slug = suggest_card_slug(ind)
        promote_cmd = f'python -B -m ira.research_memory --promote-industry "{ind}" --card-id {slug} --action "值得深入"'
        dismiss_cmd = f'python -B -m ira.research_memory --dismiss-anomaly "{ind}" --note "人工忽略理由"'
        restore_cmd = f'python -B -m ira.research_memory --restore-anomaly "{ind}"'

        profiles.append({
            **a,
            "watch_status": watch_status,
            "dismiss_note": dismiss_note,
            "discovery_tier": disc_tier,
            "tier_label": tier_label,
            "tier_reason": tier_reason,
            "live_streak": live_streak,
            "total_watch_periods": len(pres),
            "high_score_freq": high_score_freq,
            "high_score_total_dates": total_snap_dates,
            "score_prev": prev_live_score,
            "score_delta": score_delta,
            "score_history": score_history,
            "quadrant_path": quad_path,
            "recall_keywords": keywords,
            "top_stocks": top_stocks,
            "recalled_news": recalled_news,
            "dynamic_filings": dyn_filings,
            "news_count": len(recalled_news),
            "filings_count": len(dyn_filings),
            "evidence_count": evidence_cnt,
            "suggested_card_id": slug,
            "promote_cmd": promote_cmd,
            "dismiss_cmd": dismiss_cmd,
            "restore_cmd": restore_cmd,
        })

    tier_rank = {"focus": 0, "early_watch": 1, "low_conf": 2}
    profiles.sort(
        key=lambda x: (
            tier_rank.get(x["discovery_tier"], 9),
            -x["live_streak"],
            -(x.get("radar_score") or -1),
            -x["evidence_count"],
            x["industry"],
        )
    )
    tier_counts = {
        "focus": sum(1 for x in profiles if x["discovery_tier"] == "focus"),
        "early_watch": sum(1 for x in profiles if x["discovery_tier"] == "early_watch"),
        "low_conf": sum(1 for x in profiles if x["discovery_tier"] == "low_conf"),
    }
    return {"rules": cfg, "tier_counts": tier_counts, "profiles": profiles}


def build_macro_scenario(macro_data: dict | None, cards: dict, radar: dict) -> dict:
    """Rule-driven, non-predictive macro regime summary and Top-3 resonant industries/themes."""
    mc = macro_data or cards.get("macro_commodities") or {}
    mm = mc.get("macro") or {}
    comms = [c for c in (mc.get("commodities") or []) if c.get("status") == "ok"]
    tags: list[dict] = []

    cgb = mm.get("cgb_yield")
    if cgb and cgb.get("latest_10y") is not None:
        y10 = float(cgb["latest_10y"])
        if y10 <= 1.8:
            tags.append({"key": "rates", "label": "低利率", "detail": f"10Y国债 {y10}% (利差 {cgb.get('spread_10_2')})"})
        elif y10 >= 2.6:
            tags.append({"key": "rates", "label": "高利率", "detail": f"10Y国债 {y10}%"})
        else:
            tags.append({"key": "rates", "label": "中性利率", "detail": f"10Y国债 {y10}%"})

    pmi = (mm.get("pmi") or {}).get("latest")
    if pmi and pmi.get("mfg") is not None:
        mfg = float(pmi["mfg"])
        if mfg >= 50.5:
            tags.append({"key": "pmi", "label": "PMI扩张", "detail": f"制造 {mfg} / 非制 {pmi.get('non_mfg')}"})
        elif mfg < 49.5:
            tags.append({"key": "pmi", "label": "PMI偏弱", "detail": f"制造 {mfg} / 非制 {pmi.get('non_mfg')}"})
        else:
            tags.append({"key": "pmi", "label": "PMI荣枯拉锯", "detail": f"制造 {mfg} / 非制 {pmi.get('non_mfg')}"})

    money = (mm.get("money") or {}).get("latest")
    if money and money.get("m1_minus_m2") is not None:
        m12 = float(money["m1_minus_m2"])
        if m12 >= 0:
            tags.append({"key": "money", "label": "M1-M2活化", "detail": f"{m12:+.1f}pp (M2 {money.get('m2_yoy')}%)"})
        elif m12 <= -4.0:
            tags.append({"key": "money", "label": "M1-M2承压", "detail": f"{m12:+.1f}pp (M2 {money.get('m2_yoy')}%)"})
        else:
            tags.append({"key": "money", "label": "流动性偏中性", "detail": f"M1-M2 {m12:+.1f}pp"})

    pc = (mm.get("ppi_cpi") or {}).get("latest")
    if pc and pc.get("diff") is not None:
        diff = float(pc["diff"])
        if diff >= 1.5:
            tags.append({"key": "price", "label": "PPI-CPI走阔", "detail": f"{diff:+.1f}pp (PPI {pc.get('ppi')}% / CPI {pc.get('cpi')}%)"})
        elif diff <= -1.5:
            tags.append({"key": "price", "label": "PPI-CPI倒挂", "detail": f"{diff:+.1f}pp (PPI {pc.get('ppi')}% / CPI {pc.get('cpi')}%)"})
        else:
            tags.append({"key": "price", "label": "物价剪刀差温和", "detail": f"{diff:+.1f}pp"})

    ret = (mm.get("retail") or {}).get("latest")
    if ret and ret.get("yoy") is not None:
        ry = float(ret["yoy"])
        if ry >= 5.0:
            tags.append({"key": "retail", "label": "社零较强", "detail": f"同比 {ry}%"})
        elif ry < 2.0:
            tags.append({"key": "retail", "label": "社零偏弱", "detail": f"同比 {ry}%"})
        else:
            tags.append({"key": "retail", "label": "社零平稳", "detail": f"同比 {ry}%"})

    cust = (mm.get("customs") or {}).get("latest")
    if cust and cust.get("export_yoy") is not None:
        ex_y = float(cust["export_yoy"])
        im_y = cust.get("import_yoy")
        if ex_y >= 10.0:
            tags.append({"key": "trade", "label": "出口高景气", "detail": f"出口 +{ex_y}% / 进口 {im_y}%"})
        elif ex_y < 0:
            tags.append({"key": "trade", "label": "出口承压", "detail": f"出口 {ex_y}% / 进口 {im_y}%"})
        else:
            tags.append({"key": "trade", "label": "出口平稳", "detail": f"出口 +{ex_y}% / 进口 {im_y}%"})

    up_c = [c for c in comms if (c.get("chg_60d") is not None and float(c["chg_60d"]) >= 3.0)]
    dn_c = [c for c in comms if (c.get("chg_60d") is not None and float(c["chg_60d"]) <= -3.0)]
    fl_c = len(comms) - len(up_c) - len(dn_c)
    if comms:
        if comms and len(up_c) / len(comms) >= 0.6:
            comm_lbl = "大宗普涨"
        elif comms and len(dn_c) / len(comms) >= 0.6:
            comm_lbl = "大宗普跌"
        elif len(up_c) >= 2 and len(dn_c) >= 2:
            comm_lbl = "大宗分化"
        else:
            comm_lbl = "大宗震荡"
        tags.append({
            "key": "commodity",
            "label": comm_lbl,
            "detail": f"60日涨≥3%: {len(up_c)} / 跌≤-3%: {len(dn_c)} / 震荡: {fl_c}",
        })

    key_order = ("rates", "price", "trade", "commodity", "pmi")
    label_parts = []
    for kk in key_order:
        hit = next((t["label"] for t in tags if t["key"] == kk), None)
        if hit and len(label_parts) < 4:
            label_parts.append(hit)
    if not label_parts and tags:
        label_parts = [t["label"] for t in tags[:3]]
    regime_label = " + ".join(label_parts) if label_parts else "宏观数据暂缺"

    comm_by_sym = {c["symbol"]: c for c in comms}
    candidates = []
    for c in cards.get("cards", []):
        q = c.get("quant") or {}
        candidates.append({
            "id": c["card_id"],
            "name": c.get("title") or c["industry"],
            "industry": c["industry"],
            "kind": "dossier",
            "radar_score": q.get("radar_score"),
            "fund_score": q.get("fund_score"),
            "val_room": q.get("val_room"),
            "quadrant": q.get("quadrant") or "",
            "dy_med": q.get("dy_med"),
            "contr_liab_yoy_med": q.get("contr_liab_yoy_med"),
            "macro_anchors": c.get("macro_anchors") or [],
            "commodity_anchors": c.get("commodity_anchors") or [],
        })
    for t in cards.get("themes", []):
        candidates.append({
            "id": t["theme_id"],
            "name": t.get("name") or t["theme_id"],
            "industry": t.get("name") or t["theme_id"],
            "kind": "theme",
            "radar_score": t.get("radar_score"),
            "fund_score": t.get("fund_score"),
            "val_room": t.get("val_room"),
            "quadrant": t.get("quadrant") or "",
            "dy_med": t.get("dy_med"),
            "contr_liab_yoy_med": t.get("contr_liab_yoy_med"),
            "macro_anchors": t.get("macro_anchors") or [],
            "commodity_anchors": t.get("commodity_anchors") or [],
        })

    scored = []
    for item in candidates:
        if item["radar_score"] is None:
            continue
        score = float(item["radar_score"]) * 0.45
        bases: list[str] = []
        if "早期拐点" in item["quadrant"]:
            score += 14.0
            bases.append(f"象限:{item['quadrant']}")
        elif "景气共振" in item["quadrant"]:
            score += 10.0
            bases.append(f"象限:{item['quadrant']}")

        for mk in item["macro_anchors"]:
            if mk == "cgb_yield" and cgb and cgb.get("latest_10y") is not None:
                y10 = float(cgb["latest_10y"])
                if y10 <= 1.8:
                    dy = item.get("dy_med")
                    if dy is not None and dy >= 2.5:
                        score += 12.0
                        bases.append(f"10Y国债{y10}%×股息率{dy}%")
                    else:
                        score += 5.0
                        bases.append(f"10Y国债{y10}%(低利率)")
            elif mk == "customs" and cust and cust.get("export_yoy") is not None:
                ex_y = float(cust["export_yoy"])
                if ex_y >= 10.0:
                    score += 12.0
                    bases.append(f"出口+{ex_y}%")
                elif ex_y < 0:
                    score -= 4.0
                    bases.append(f"出口{ex_y}%")
            elif mk == "ppi_cpi" and pc and pc.get("diff") is not None:
                diff = float(pc["diff"])
                if diff >= 1.5:
                    score += 10.0
                    bases.append(f"PPI-CPI {diff:+.1f}pp")
                elif diff <= -1.5:
                    score -= 3.0
                    bases.append(f"PPI-CPI {diff:+.1f}pp")
            elif mk == "retail" and ret and ret.get("yoy") is not None:
                ry = float(ret["yoy"])
                if ry >= 5.0:
                    score += 8.0
                    bases.append(f"社零+{ry}%")
                elif ry < 2.0:
                    score -= 3.0
                    bases.append(f"社零{ry}%(偏弱)")
            elif mk == "money" and money and money.get("m1_minus_m2") is not None:
                m12 = float(money["m1_minus_m2"])
                if m12 >= 0:
                    score += 8.0
                    bases.append(f"M1-M2 {m12:+.1f}pp")
            elif mk == "pmi" and pmi and pmi.get("mfg") is not None:
                mfg = float(pmi["mfg"])
                if mfg >= 50.0:
                    score += 8.0
                    bases.append(f"PMI {mfg}")

        for sym in item["commodity_anchors"]:
            cm = comm_by_sym.get(sym)
            if not cm or cm.get("chg_60d") is None:
                continue
            ch60 = float(cm["chg_60d"])
            short_nm = cm.get("name", sym).replace("连续", "")
            if ch60 >= 3.0:
                score += 10.0
                bases.append(f"{short_nm} 60日+{ch60}%")
            elif ch60 <= -3.0:
                score -= 3.0
                bases.append(f"{short_nm} 60日{ch60}%")
            else:
                score += 2.0
                bases.append(f"{short_nm} 60日{ch60:+.1f}%")

        if item.get("contr_liab_yoy_med") is not None and item["contr_liab_yoy_med"] >= 15.0:
            score += 6.0
            bases.append(f"合同负债+{item['contr_liab_yoy_med']}%")

        # Only highlight items with at least 1 macro/commodity/quadrant basis
        if bases:
            scored.append({
                "id": item["id"],
                "name": item["name"],
                "industry": item["industry"],
                "kind": item["kind"],
                "quadrant": item["quadrant"],
                "radar_score": item["radar_score"],
                "resonance_score": round(score, 1),
                "bases": bases[:4],
            })

    scored.sort(key=lambda x: (-x["resonance_score"], -(x["radar_score"] or 0), x["name"]))
    return {
        "schema": "macro_regime_v1",
        "regime_label": regime_label,
        "disclaimer": "规则驱动数据共振摘要，仅作自上而下校准参考，非未来预测或投资建议。",
        "tags": tags,
        "commodity_breadth": {"up_3pct": len(up_c), "down_3pct": len(dn_c), "flat": fl_c, "total": len(comms)},
        "top_resonant": scored[:3],
    }


def sync_from_radar_and_cards(
    db_path: Path = DEFAULT_DB,
    radar_path: Path = RADAR_JSON,
    cards_path: Path = CARDS_JSON,
    out_summary: Path = OUT_SUMMARY,
    out_delta: Path = OUT_DELTA,
    cninfo_path: Path | None = None,
    macro_path: Path | None = None,
) -> dict:
    """Ingest radar & cards into SQLite longitudinal tables and emit memory_summary + delta_latest."""
    init_db(db_path)
    radar = json.loads(radar_path.read_text(encoding="utf-8"))
    cards = json.loads(cards_path.read_text(encoding="utf-8"))
    ts = now_iso()
    asof = radar["price_asof"]
    r_sha = file_sha256(radar_path)
    c_sha = file_sha256(cards_path)

    curated_industries = {c["industry"] for c in cards.get("cards", [])}
    l2_map = {r["industry"]: r for r in radar.get("l2", [])}
    anomalies = detect_unwatched_anomalies(radar.get("l2", []), curated_industries)
    ec_cand = radar_path.parent / "eval_curves.json"
    eval_curves = json.loads(ec_cand.read_text(encoding="utf-8")) if ec_cand.exists() else {}
    cn_cand = cninfo_path if cninfo_path is not None else (radar_path.parent / "cninfo_filings.json")
    cninfo_data = json.loads(cn_cand.read_text(encoding="utf-8")) if (cn_cand and cn_cand.exists()) else None
    mc_cand = macro_path if macro_path is not None else (radar_path.parent / "macro_commodities.json")
    macro_data = json.loads(mc_cand.read_text(encoding="utf-8")) if (mc_cand and mc_cand.exists()) else None

    with closing(sqlite3.connect(db_path)) as db:
        dismissed_map = _meta_get(db, "dismissed_anomalies", {})
        # 1. Record run (avoid duplicating identical checksum run if unchanged)
        last_run = db.execute(
            "SELECT radar_sha256, cards_sha256 FROM runs ORDER BY run_id DESC LIMIT 1"
        ).fetchone()
        if not last_run or (last_run[0] != r_sha or last_run[1] != c_sha):
            db.execute(
                "INSERT INTO runs (built_at, price_asof, version, radar_sha256, cards_sha256, notes) VALUES (?, ?, '1.0', ?, ?, ?)",
                (ts, asof, r_sha, c_sha, f"l2={len(radar.get('l2', []))}, anomalies={len(anomalies)}"),
            )

        # 2. Upsert live L1, L2, and Theme snapshots
        def upsert_snap(asof_d, lvl, row, src_kind):
            db.execute(
                """INSERT INTO industry_snapshots (
                    asof_date, level, industry, n_stocks, radar_score, fund_score, val_room,
                    mom_score, quadrant, exc_60d, exc_120d, ret_120d, cap_ret_120d, cap_exc_120d,
                    contr_liab_yoy_med, dy_med, rev_med_pct, prof_med_pct, rev_q_med_pct, prof_q_med_pct,
                    pe_med, pb_med, source_kind, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asof_date, level, industry, source_kind) DO UPDATE SET
                    n_stocks=excluded.n_stocks, radar_score=excluded.radar_score,
                    fund_score=excluded.fund_score, val_room=excluded.val_room,
                    mom_score=excluded.mom_score, quadrant=excluded.quadrant,
                    exc_60d=excluded.exc_60d, exc_120d=excluded.exc_120d,
                    ret_120d=excluded.ret_120d, cap_ret_120d=excluded.cap_ret_120d,
                    cap_exc_120d=excluded.cap_exc_120d, contr_liab_yoy_med=excluded.contr_liab_yoy_med,
                    dy_med=excluded.dy_med, rev_med_pct=excluded.rev_med_pct,
                    prof_med_pct=excluded.prof_med_pct, rev_q_med_pct=excluded.rev_q_med_pct,
                    prof_q_med_pct=excluded.prof_q_med_pct, pe_med=excluded.pe_med,
                    pb_med=excluded.pb_med, recorded_at=excluded.recorded_at""",
                (
                    asof_d, lvl, row.get("industry") or row.get("name"),
                    row.get("n_stocks"), row.get("radar_score"), row.get("fund_score"),
                    row.get("val_room"), row.get("mom_score"), row.get("quadrant"),
                    row.get("exc_60d"), row.get("exc_120d"), row.get("ret_120d"),
                    row.get("cap_ret_120d"), row.get("cap_exc_120d"),
                    row.get("contr_liab_yoy_med"), row.get("dy_med"),
                    row.get("rev_med_pct"), row.get("prof_med_pct"),
                    row.get("rev_q_med_pct"), row.get("prof_q_med_pct"),
                    row.get("pe_med"), row.get("pb_med"), src_kind, ts,
                ),
            )

        for r in radar.get("l1", []):
            upsert_snap(asof, "L1", r, "live")
        for r in radar.get("l2", []):
            upsert_snap(asof, "L2", r, "live")
        for t in cards.get("themes", []):
            upsert_snap(asof, "theme", t, "live")

        # 3. Also archive historical half-year replay snapshots for longitudinal queries
        for snap in radar.get("replay", {}).get("snapshots", []):
            s_asof = snap["asof"]
            rep_items = snap.get("all_items") or snap.get("items") or (snap.get("top10", []) + snap.get("bot5", []))
            seen_ind = set()
            for it in rep_items:
                ik = it.get("industry") or it.get("name")
                if not ik or ik in seen_ind:
                    continue
                seen_ind.add(ik)
                upsert_snap(s_asof, "L2", it, "replay")

        # 4. Sync post_hoc_checks: (a) historical checkpoints + (b) throttled weekly & event-triggered anchors
        for c in cards.get("cards", []):
            cid = c["card_id"]
            ind = c["industry"]
            tier = c["tier"]
            for cp in c.get("checkpoints", []):
                ck = f"hist:{cid}:{cp['asof']}:120d"
                db.execute(
                    """INSERT INTO post_hoc_checks (
                        check_key, card_id, industry, tier, anchor_kind, trigger_date, horizon_days, due_date,
                        trigger_quadrant, trigger_score, trigger_action, trigger_summary, status,
                        then_rev_med, then_prof_med, after_rev_med, after_prof_med,
                        after_exc_csi_pct, after_vs_ew_pct, evaluated_at
                    ) VALUES (?, ?, ?, ?, 'hist', ?, 120, ?, ?, ?, ?, ?, 'evaluated', ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(check_key) DO UPDATE SET
                        anchor_kind='hist',
                        after_rev_med=excluded.after_rev_med, after_prof_med=excluded.after_prof_med,
                        after_exc_csi_pct=excluded.after_exc_csi_pct, after_vs_ew_pct=excluded.after_vs_ew_pct,
                        evaluated_at=excluded.evaluated_at""",
                    (
                        ck, cid, ind, tier, cp["asof"], cp["fwd_end"],
                        cp.get("then_quadrant"), cp.get("then_radar_score"),
                        "历史截点", f"{cp['asof']} 自动截点复盘",
                        cp.get("then_rev_med"), cp.get("then_prof_med"),
                        cp.get("after_rev_med"), cp.get("after_prof_med"),
                        cp.get("after_exc_csi_pct"), cp.get("after_vs_ew_pct"), ts,
                    ),
                )
        anchor_res = upsert_throttled_live_anchors(db, cards.get("cards", []), asof, l2_map)

        # 5. Upsert unwatched L2 anomaly watch (preserving dismissed status across dates)
        for a in anomalies:
            init_status = "dismissed" if a["industry"] in dismissed_map else "new"
            db.execute(
                """INSERT INTO anomaly_watch (
                    asof_date, industry, n_stocks, radar_score, fund_score, val_room,
                    quadrant, contr_liab_yoy_med, cap_ret_120d, dy_med,
                    rev_q_med_pct, prof_q_med_pct, reason, status, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asof_date, industry) DO UPDATE SET
                    radar_score=excluded.radar_score, fund_score=excluded.fund_score,
                    val_room=excluded.val_room, quadrant=excluded.quadrant,
                    contr_liab_yoy_med=excluded.contr_liab_yoy_med, cap_ret_120d=excluded.cap_ret_120d,
                    dy_med=excluded.dy_med, rev_q_med_pct=excluded.rev_q_med_pct,
                    prof_q_med_pct=excluded.prof_q_med_pct, reason=excluded.reason,
                    status=CASE WHEN anomaly_watch.status='dismissed' OR excluded.status='dismissed' THEN 'dismissed'
                                WHEN anomaly_watch.status='promoted' THEN 'promoted'
                                ELSE excluded.status END,
                    recorded_at=excluded.recorded_at""",
                (
                    asof, a["industry"], a["n_stocks"], a["radar_score"], a["fund_score"],
                    a["val_room"], a["quadrant"], a["contr_liab_yoy_med"], a["cap_ret_120d"],
                    a["dy_med"], a["rev_q_med_pct"], a["prof_q_med_pct"], a["reason"], init_status, ts,
                ),
            )
        db.commit()

    # 6. Pure-offline automatic post-hoc evaluation & catalyst->outcome attribution
    ph_eval = evaluate_post_hoc(db_path, asof, eval_curves, radar_l2_map=l2_map)
    cat_res = sync_and_evaluate_catalysts(db_path, cards, asof, eval_curves, cninfo_data=cninfo_data)
    macro_regime = build_macro_scenario(macro_data, cards, radar)

    with closing(sqlite3.connect(db_path)) as db:
        disc_rules = load_discovery_rules(db)
        discovery = build_discovery_profiles(
            db, asof, radar.get("l2", []), anomalies, curated_industries,
            cninfo_data=cninfo_data, rules=disc_rules,
        )
        active_profiles = [p for p in discovery["profiles"] if p["watch_status"] != "dismissed"]
        # Compute structured delta vs previous live price_asof
        prev_asof = db.execute(
            "SELECT MAX(asof_date) FROM industry_snapshots WHERE level='L2' AND source_kind='live' AND asof_date < ?",
            (asof,),
        ).fetchone()[0]
        quad_transitions = []
        anom_entered = []
        anom_exited = []
        if prev_asof:
            prev_snaps = {
                r[0]: (r[1], r[2])
                for r in db.execute(
                    "SELECT industry, quadrant, radar_score FROM industry_snapshots WHERE level='L2' AND source_kind='live' AND asof_date=?",
                    (prev_asof,),
                ).fetchall()
            }
            curr_snaps = {
                r[0]: (r[1], r[2])
                for r in db.execute(
                    "SELECT industry, quadrant, radar_score FROM industry_snapshots WHERE level='L2' AND source_kind='live' AND asof_date=?",
                    (asof,),
                ).fetchall()
            }
            for ind in sorted(set(prev_snaps) & set(curr_snaps)):
                pq, ps = prev_snaps[ind]
                cq, cs = curr_snaps[ind]
                if pq != cq:
                    quad_transitions.append({
                        "industry": ind,
                        "from_quadrant": pq,
                        "to_quadrant": cq,
                        "score_prev": ps,
                        "score_curr": cs,
                        "score_delta": round((cs - ps), 1) if (cs is not None and ps is not None) else None,
                    })
            quad_transitions.sort(key=lambda x: -abs(x["score_delta"] or 0))
            prev_top10 = [
                r[0] for r in db.execute(
                    "SELECT industry FROM anomaly_watch WHERE asof_date=? AND status NOT IN ('dismissed','promoted') ORDER BY COALESCE(radar_score, -1) DESC, industry ASC LIMIT 10",
                    (prev_asof,),
                ).fetchall()
            ]
            curr_top10 = [
                r[0] for r in db.execute(
                    "SELECT industry FROM anomaly_watch WHERE asof_date=? AND status NOT IN ('dismissed','promoted') ORDER BY COALESCE(radar_score, -1) DESC, industry ASC LIMIT 10",
                    (asof,),
                ).fetchall()
            ]
            anom_entered = [x for x in curr_top10 if x not in prev_top10]
            anom_exited = [x for x in prev_top10 if x not in curr_top10]

        # Gather summary stats for UI + delta_latest.json
        stats = {
            "runs_count": db.execute("SELECT COUNT(*) FROM runs").fetchone()[0],
            "snapshots_total": db.execute("SELECT COUNT(*) FROM industry_snapshots").fetchone()[0],
            "snapshot_dates": db.execute("SELECT COUNT(DISTINCT asof_date) FROM industry_snapshots").fetchone()[0],
            "theses_active": db.execute("SELECT COUNT(*) FROM theses WHERE status='active'").fetchone()[0],
            "theses_archived": db.execute("SELECT COUNT(*) FROM theses WHERE status='archived'").fetchone()[0],
            "theses_promoted": db.execute("SELECT COUNT(*) FROM theses WHERE tier='promoted' AND status='active'").fetchone()[0],
            "thesis_revisions": db.execute("SELECT COUNT(*) FROM thesis_revisions").fetchone()[0],
            "evidence_links": db.execute("SELECT COUNT(*) FROM thesis_evidence").fetchone()[0],
            "post_hoc_evaluated": db.execute("SELECT COUNT(*) FROM post_hoc_checks WHERE status='evaluated'").fetchone()[0],
            "post_hoc_pending": db.execute("SELECT COUNT(*) FROM post_hoc_checks WHERE status='pending'").fetchone()[0],
            "post_hoc_new_anchors": anchor_res["inserted_weekly"] + anchor_res["inserted_event"],
            "post_hoc_new_evaluated": ph_eval["newly_evaluated_count"],
            "catalyst_total": cat_res["total_count"],
            "catalyst_evaluated": cat_res["evaluated_count"],
            "catalyst_pending": cat_res["pending_count"],
            "catalyst_new": cat_res["inserted_count"],
            "anomalies_count": db.execute("SELECT COUNT(*) FROM anomaly_watch WHERE asof_date=? AND status NOT IN ('dismissed','promoted')", (asof,)).fetchone()[0],
            "anomalies_dismissed": db.execute("SELECT COUNT(DISTINCT industry) FROM anomaly_watch WHERE status='dismissed'").fetchone()[0],
            "discovery_focus_count": discovery["tier_counts"]["focus"],
            "discovery_early_count": discovery["tier_counts"]["early_watch"],
            "journal_sqlite_count": db.execute("SELECT COUNT(*) FROM user_journal").fetchone()[0],
            "events_norm_count": db.execute("SELECT COUNT(*) FROM events_norm").fetchone()[0],
            "news_sources_ok": db.execute("SELECT COUNT(*) FROM news_sources_health WHERE status='ok'").fetchone()[0],
            "news_sources_degraded": db.execute("SELECT COUNT(*) FROM news_sources_health WHERE status!='ok'").fetchone()[0],
        }
        news_health = [
            {
                "source": r[0], "status": r[1], "http_status": r[2],
                "last_attempt_at": r[3], "last_success_at": r[4],
                "last_fetched_count": r[5], "last_new_count": r[6],
                "last_error": r[7], "consecutive_failures": r[8],
            }
            for r in db.execute(
                """SELECT source, status, http_status, last_attempt_at, last_success_at,
                          last_fetched_count, last_new_count, last_error, consecutive_failures
                   FROM news_sources_health ORDER BY (status='ok'), source"""
            ).fetchall()
        ]
        pending_preview = [
            {
                "check_key": r[0], "card_id": r[1], "industry": r[2], "trigger_date": r[3],
                "horizon_days": r[4], "due_date": r[5], "trigger_quadrant": r[6],
                "trigger_score": r[7], "trigger_action": r[8], "trigger_summary": r[9],
            }
            for r in db.execute(
                """SELECT check_key, card_id, industry, trigger_date, horizon_days, due_date,
                          trigger_quadrant, trigger_score, trigger_action, trigger_summary
                   FROM post_hoc_checks WHERE status='pending'
                   ORDER BY due_date ASC, trigger_score DESC LIMIT 24"""
            ).fetchall()
        ]
        recent_revs = [
            {"card_id": r[0], "version": r[1], "changed_at": r[2], "action": r[3], "change_note": r[4]}
            for r in db.execute(
                "SELECT card_id, version, changed_at, action, change_note FROM thesis_revisions ORDER BY rev_id DESC LIMIT 10"
            ).fetchall()
        ]
        journal_rows = [
            {
                "id": r[0], "card_id": r[1], "industry": r[2], "verdict": r[3],
                "thesis": r[4], "veto": r[5], "review_date": r[6], "saved_at": r[7], "source": r[8],
            }
            for r in db.execute(
                "SELECT entry_id, card_id, industry, verdict, thesis, veto, review_date, saved_at, source FROM user_journal ORDER BY saved_at DESC LIMIT 50"
            ).fetchall()
        ]

    degraded_sources = [
        {"source": x["source"], "status": x["status"], "http_status": x["http_status"], "error": x["last_error"][:100]}
        for x in news_health if x["status"] != "ok"
    ]
    data_health = {
        "incremental_meta": radar.get("incremental_meta", {}),
        "news_sources_ok": stats["news_sources_ok"],
        "news_sources_degraded": stats["news_sources_degraded"],
        "degraded_sources": degraded_sources,
    }
    warn_filings = []
    seen_fid = set()
    for c in cards.get("cards", []):
        for f in c.get("filings", []):
            if f.get("polarity") == "warn" and f["id"] not in seen_fid:
                seen_fid.add(f["id"])
                warn_filings.append({
                    "date": f["date"], "name": f["name"], "industry": c["industry"],
                    "category": f["category"], "title": f["title"], "url": f["url"],
                })
    warn_filings.sort(key=lambda x: x["date"], reverse=True)

    def _compact_profile(p: dict) -> dict:
        return {
            "industry": p["industry"],
            "discovery_tier": p["discovery_tier"],
            "tier_label": p["tier_label"],
            "tier_reason": p["tier_reason"],
            "n_stocks": p["n_stocks"],
            "radar_score": p["radar_score"],
            "score_delta": p["score_delta"],
            "fund_score": p["fund_score"],
            "val_room": p["val_room"],
            "quadrant": p["quadrant"],
            "quadrant_path": p["quadrant_path"],
            "contr_liab_yoy_med": p.get("contr_liab_yoy_med"),
            "live_streak": p["live_streak"],
            "high_score_freq": p["high_score_freq"],
            "news_count": p["news_count"],
            "filings_count": p["filings_count"],
            "top_news": [
                {"id": x["id"], "title": x["title"][:60], "first_seen": (x.get("first_seen") or "")[:10]}
                for x in p["recalled_news"][:2]
            ],
            "top_filings": [
                {"id": x["id"], "date": x["date"], "category": x["category"], "title": x["title"][:60]}
                for x in p["dynamic_filings"][:2]
            ],
            "promote_cmd": p["promote_cmd"],
        }

    focus_compact = [_compact_profile(p) for p in active_profiles if p["discovery_tier"] == "focus"][:8]
    early_compact = [_compact_profile(p) for p in active_profiles if p["discovery_tier"] == "early_watch"][:6]
    discovery_summary_delta = {
        "rules": discovery["rules"],
        "tier_counts": discovery["tier_counts"],
        "focus_candidates": focus_compact,
        "early_watch_top": early_compact,
    }
    active_anoms_sorted = sorted(
        active_profiles,
        key=lambda x: (-(x.get("radar_score") or 0), -(x.get("contr_liab_yoy_med") or -999), x["industry"]),
    )

    delta = {
        "schema_version": "1.0",
        "generated_at": ts,
        "price_asof": asof,
        "prev_price_asof": prev_asof or "",
        "memory_stats": stats,
        "macro_regime": {
            "regime_label": macro_regime["regime_label"],
            "tags": macro_regime["tags"],
            "commodity_breadth": macro_regime["commodity_breadth"],
            "top_resonant": macro_regime["top_resonant"],
        },
        "discovery_summary": discovery_summary_delta,
        "quadrant_transitions": quad_transitions[:16],
        "anomaly_top10_delta": {"entered": anom_entered, "exited": anom_exited},
        "newly_evaluated_post_hoc": ph_eval["newly_evaluated"][:16],
        "recent_warn_filings": warn_filings[:10],
        "recent_catalysts": cat_res["samples"][:10],
        "data_health": data_health,
        "top_unwatched_anomalies": [
            {
                "industry": p["industry"], "n_stocks": p["n_stocks"], "radar_score": p["radar_score"],
                "fund_score": p["fund_score"], "val_room": p["val_room"], "quadrant": p["quadrant"],
                "contr_liab_yoy_med": p.get("contr_liab_yoy_med"), "cap_ret_120d": p.get("cap_ret_120d"),
                "dy_med": p.get("dy_med"), "live_streak": p["live_streak"], "score_delta": p["score_delta"],
                "discovery_tier": p["discovery_tier"], "tier_label": p["tier_label"],
                "evidence_count": p["evidence_count"], "reason": p["reason"],
            }
            for p in active_anoms_sorted[:10]
        ],
        "next_due_post_hoc": pending_preview[:12],
        "active_theses_brief": [
            {
                "card_id": c["card_id"], "industry": c["industry"], "action": c["action"],
                "quadrant": c["quant"]["quadrant"], "radar_score": c["quant"]["radar_score"],
                "auto_candidates_count": len(c.get("auto_candidates", [])),
            }
            for c in cards.get("cards", [])
        ],
    }
    delta_txt = json.dumps(delta, ensure_ascii=False, indent=2) + "\n"
    if len(delta_txt.encode("utf-8")) > 58 * 1024:
        delta["recent_catalysts"] = delta["recent_catalysts"][:5]
        delta["quadrant_transitions"] = delta["quadrant_transitions"][:10]
        delta["discovery_summary"]["early_watch_top"] = delta["discovery_summary"]["early_watch_top"][:4]
        delta_txt = json.dumps(delta, ensure_ascii=False, separators=(",", ":")) + "\n"
    if len(delta_txt.encode("utf-8")) > 58 * 1024:
        for grp in ("focus_candidates", "early_watch_top"):
            for it in delta["discovery_summary"][grp]:
                it["top_news"] = it["top_news"][:1]
                it["top_filings"] = it["top_filings"][:1]
        delta["next_due_post_hoc"] = delta["next_due_post_hoc"][:8]
        delta_txt = json.dumps(delta, ensure_ascii=False, separators=(",", ":")) + "\n"
    out_delta.write_text(delta_txt, encoding="utf-8")

    # Keep full discovery profiles (active top 20 + any dismissed) in memory_summary.json
    dismissed_profiles = [p for p in discovery["profiles"] if p["watch_status"] == "dismissed"]
    summary_profiles = active_profiles[:20] + dismissed_profiles[:15]

    summary = {
        "schema_version": "1.0",
        "synced_at": ts,
        "price_asof": asof,
        "prev_price_asof": prev_asof or "",
        "db_file": db_path.name,
        "stats": stats,
        "macro_regime": macro_regime,
        "data_health": data_health,
        "delta": {
            "quadrant_transitions": quad_transitions[:16],
            "anomaly_top10_delta": {"entered": anom_entered, "exited": anom_exited},
            "newly_evaluated_post_hoc": ph_eval["newly_evaluated"][:12],
        },
        "discovery_rules": discovery["rules"],
        "discovery_tier_counts": discovery["tier_counts"],
        "discovery_profiles": summary_profiles,
        "post_hoc_attribution": ph_eval["attribution"],
        "recent_evaluated_post_hoc": ph_eval["recent_evaluated"],
        "catalyst_attribution": cat_res["attribution"],
        "catalyst_samples": cat_res["samples"],
        "news_sources_health": news_health,
        "unwatched_anomalies": active_anoms_sorted[:15],
        "pending_post_hoc": pending_preview,
        "recent_revisions": recent_revs,
        "sqlite_journal": journal_rows,
    }
    out_summary.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return summary


def main():
    ap = argparse.ArgumentParser(description="Industry Radar longitudinal SQLite memory & lifecycle manager")
    ap.add_argument("--bootstrap", action="store_true", help="Initialize DB and seed from theses_seed.json")
    ap.add_argument("--force-seed", action="store_true", help="Force update existing theses from theses_seed.json")
    ap.add_argument("--sync", action="store_true", help="Ingest radar.json & cards.json into SQLite and export summary/delta")
    ap.add_argument("--promote-industry", metavar="L2_NAME", help="Promote an unwatched L2 industry into active SQLite theses")
    ap.add_argument("--card-id", metavar="SLUG", help="Target card_id slug for --promote-industry")
    ap.add_argument("--archive-thesis", metavar="CARD_ID", help="Archive an active thesis while preserving all history")
    ap.add_argument("--dismiss-anomaly", metavar="L2_NAME", help="Dismiss an unwatched anomaly industry (recoverable)")
    ap.add_argument("--restore-anomaly", metavar="L2_NAME", help="Restore a dismissed unwatched anomaly industry")
    ap.add_argument("--update-thesis", metavar="CARD_ID", help="Update a thesis without editing Python code")
    ap.add_argument("--action", help="Action label for --update-thesis or --promote-industry")
    ap.add_argument("--title", help="New title for --update-thesis")
    ap.add_argument("--why-now", help="New why_now for --update-thesis")
    ap.add_argument("--status", choices=["active", "watching", "invalidated", "archived"], help="New status")
    ap.add_argument("--note", default="", help="Change note, reason, or journal thesis text")
    ap.add_argument("--add-journal", metavar="CARD_ID", help="Add a persistent journal entry to SQLite")
    ap.add_argument("--industry", default="", help="Industry label for --add-journal")
    ap.add_argument("--verdict", default="继续观察", help="Verdict label for --add-journal")
    ap.add_argument("--veto", default="", help="Veto/invalidation condition for --add-journal")
    ap.add_argument("--review-date", default="", help="Next review date (YYYY-MM-DD) for --add-journal")
    ap.add_argument("--import-journal", metavar="JSON_PATH", help="Import browser-exported journal JSON into SQLite")
    ap.add_argument("--export-journal", metavar="JSON_PATH", help="Export SQLite journal to JSON")
    args = ap.parse_args()

    acted = False
    if args.bootstrap or args.force_seed:
        acted = True
        res = bootstrap_from_seed(DEFAULT_DB, config.resolve_seed_path(), force_seed=args.force_seed)
        print(f"Bootstrapped {DEFAULT_DB}: +{res['inserted_theses']} theses, +{res['inserted_evidence']} evidence links")
    if args.promote_industry:
        acted = True
        cid = args.card_id or suggest_card_slug(args.promote_industry)
        res = promote_industry(DEFAULT_DB, args.promote_industry, cid, radar_path=RADAR_JSON, action=args.action, note=args.note)
        print(f"Promote {args.promote_industry} -> {res['card_id']} ({res['status']}, v{res['version']})")
    if args.archive_thesis:
        acted = True
        res = archive_thesis(DEFAULT_DB, args.archive_thesis, note=args.note)
        print(f"Archive {res['card_id']} ({res['industry']}) -> {res['status']} (v{res['version']})")
    if args.dismiss_anomaly:
        acted = True
        res = dismiss_anomaly(DEFAULT_DB, args.dismiss_anomaly, note=args.note)
        print(f"Dismiss {res['industry']} -> {res['status']} (rows={res['updated_rows']})")
    if args.restore_anomaly:
        acted = True
        res = restore_anomaly(DEFAULT_DB, args.restore_anomaly)
        print(f"Restore {res['industry']} -> {res['status']} (rows={res['updated_rows']})")
    if args.update_thesis:
        acted = True
        ver = update_thesis(
            DEFAULT_DB, args.update_thesis, action=args.action, title=args.title,
            why_now=args.why_now, status=args.status, change_note=args.note,
        )
        print(f"Updated thesis {args.update_thesis} -> v{ver}")
    if args.add_journal:
        acted = True
        eid = add_journal_entry(
            DEFAULT_DB, args.add_journal, args.industry or args.add_journal,
            args.verdict, args.note, veto=args.veto, review_date=args.review_date,
        )
        print(f"Saved journal entry {eid} into {DEFAULT_DB}")
    if args.import_journal:
        acted = True
        n = import_journal_json(DEFAULT_DB, Path(args.import_journal))
        print(f"Imported {n} journal entries into {DEFAULT_DB}")
    if args.export_journal:
        acted = True
        n = export_journal_json(DEFAULT_DB, Path(args.export_journal))
        print(f"Exported {n} journal entries to {args.export_journal}")
    if args.sync or not acted:
        summary = sync_from_radar_and_cards(DEFAULT_DB, RADAR_JSON, CARDS_JSON, OUT_SUMMARY, OUT_DELTA)
        st = summary["stats"]
        print(
            f"Synced {DEFAULT_DB}: snapshots={st['snapshots_total']} ({st['snapshot_dates']} dates), "
            f"theses={st['theses_active']} (promoted={st['theses_promoted']}, archived={st['theses_archived']}, revs={st['thesis_revisions']}), "
            f"post_hoc={st['post_hoc_evaluated']} eval (+{st['post_hoc_new_evaluated']}) / {st['post_hoc_pending']} pending (+{st['post_hoc_new_anchors']} anchors), "
            f"catalysts={st['catalyst_total']} (+{st['catalyst_new']}, eval={st['catalyst_evaluated']}), "
            f"anomalies={st['anomalies_count']} (focus={st['discovery_focus_count']}, early={st['discovery_early_count']}, dismissed={st['anomalies_dismissed']})"
        )


if __name__ == "__main__":
    main()
