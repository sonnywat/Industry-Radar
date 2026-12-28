# Architecture Overview

`industry-radar` is a self-contained, local-first industry research workbench built around three artifacts:

1. **Offline Dashboard (`dist/index.html` & `docs/index.html`)** — zero external runtime requests, pure embedded JSON payload.
2. **Incremental Market Store (`data/incremental_market.sqlite3`)** — optional append-friendly daily bars, valuations, index series, ETF curves, and newly disclosed reports separated from read-only base archives.
3. **Longitudinal Research Memory (`data/research_memory.sqlite3`)** — active theses, immutable revision logs, snapshots, throttled post-hoc anchors, catalyst outcomes, unwatched industry discovery, journal entries, normalized news events, and per-source health tracking.

There are no background daemons, no scheduled tasks, and no account/broker/trading integrations.

---

## Data Flow

```mermaid
flowchart LR
    subgraph Inputs["Local Data Sources (data/)"]
        B["base_market.sqlite3<br/>(read-only base pool + v101 reports)"]
        E["extra_leaders.sqlite3<br/>(optional supplemented leaders)"]
        I["industries.json / benchmarks.json"]
        IM["incremental_market.sqlite3<br/>(optional overlap-stitched updates)"]
        MC["macro_commodities.json"]
        EF["etf_benchmarks.json / etf_holdings.json"]
        CN["cninfo_filings.json / evidence_cache/"]
    end

    subgraph Pipeline["Offline Rebuild Pipeline (run.py → ira.refresh)"]
        G["demo/generate_demo_data.py<br/>(--demo synthetic seed only)"]
        R["ira/industry_radar.py<br/>→ radar.json & eval_curves.json"]
        N["ira/news_link.py<br/>→ cards.json"]
        S["ira/research_memory.py --sync<br/>→ memory_summary.json & delta_latest.json"]
        A["ira/build_app.py<br/>→ dist/index.html (+ docs/index.html)"]
        M["ira/export_brief.py<br/>→ dist/brief_latest.md"]
        T["tests/test_core.py + tests/verify_and_ui.py"]
    end

    subgraph Memory["SQLite Persistence"]
        RM["research_memory.sqlite3<br/>(theses / snapshots / post_hoc / catalysts / events_norm)"]
    end

    G -.-> B
    G -.-> IM
    G -.-> RM
    B --> R
    E --> R
    I --> R
    IM --> R
    R --> N
    RM --> N
    MC --> N
    EF --> N
    CN --> N
    N --> S
    RM <--> S
    S --> A
    A --> M
    M --> T
```

- **Default offline mode (`python -B run.py`)**: reads local `data/` files only, zero network requests.
- **Demo mode (`python -B run.py --demo`)**: synthesizes a deterministic 18-industry / 108-company dataset (`DEMO.000001`–`DEMO.000108`) strictly under `demo/data_demo/`, executes the full offline pipeline, runs unit tests, validates invariants, and exports `docs/index.html`.
- **Online mode (`python -B run.py --online`)**: calls optional `adapters/gm_adapter.py` (when `GM_PYTHON` is configured), `ira/fetch_news_incremental.py` (for enabled RSS/Atom entries in `config/sources_config.json`), and `ira/fetch_evidence.py` (public excerpts + dynamic top-N anomaly filings).

---

## Core Design Principles

1. **Strict Point-in-Time (PIT) Discipline**
   - Financial statements require explicit disclosure date `available` and `version=101` (as-originally-reported).
   - News events store both `published` and `first_seen`; catalyst evaluation strictly uses `max(published, first_seen)`.
   - Incremental post-adjusted close prices are stitched via `stitch_series_by_overlap` at the latest overlapping trading day ratio so splits/dividends never create artificial return jumps.
2. **Code / Data Separation**
   - No hardcoded investment conclusions, news IDs, or real stock watchlists in Python code.
   - All theses, recall keywords, anchors, discovery thresholds, and dismissed anomalies live in `research_memory.sqlite3` or JSON configs (`config/theses_seed.example.json`, `config/sources_config.json`, `data/themes_config.json`).
3. **Resilient Degradation**
   - Single-source RSS/Atom errors (such as HTTP 403/429 or timeouts) are logged in `news_sources_health` (`degraded_403`, etc.) and surfaced in the UI health bar without halting the pipeline.

---

## SQLite Schemas

### `data/incremental_market.sqlite3`

| Table | Primary Key | Purpose |
| --- | --- | --- |
| `meta` | `key` | Latest trade date, schema version, last run timestamp |
| `market_daily` | `(symbol, trade_date)` | Incremental post-adjusted close, volume, suspension flag |
| `index_daily` | `(symbol, trade_date)` | Benchmark index daily closes |
| `valuation_daily` | `(symbol, trade_date)` | `pe_ttm`, `pb_mrq`, `dy_ttm`, `ps_ttm`, `tot_mv`, `a_mv_ex_ltd` |
| `report` | `(symbol, rpt_date, version)` | Newly disclosed `version=101` quarterly statements with `available` |
| `contr_liab_base` | `(symbol, rpt_date)` | Prior-year `contr_liab` baseline for strict PIT YoY recomputation |
| `etf_daily` | `(symbol, trade_date)` | Tracked ETF daily post-adjusted close |
| `fetch_runs` | `run_id` | Audit log of each incremental fetch window & row counts |

### `data/research_memory.sqlite3`

| Table | Primary Key / Unique | Purpose |
| --- | --- | --- |
| `runs` | `run_id` | Rebuild checksums (`radar.json` / `cards.json` SHA-256) |
| `industry_snapshots` | `(asof_date, level, industry, source_kind)` | Longitudinal L1/L2/theme metrics (live + replay) |
| `theses` / `thesis_revisions` | `card_id` / `(card_id, version)` | Active research dossiers and append-only revision audit log |
| `thesis_evidence` | `(card_id, event_id, source_type)` | Curated news/evidence links |
| `post_hoc_checks` | `check_key` | Historical checkpoints + throttled weekly (`live_wk:`) & event (`live_evt:`) anchors |
| `catalyst_outcomes` | `catalyst_key` | News & announcement -> 30/60d industry excess return attribution |
| `anomaly_watch` | `(asof_date, industry)` | Unwatched L2 anomaly radar (`new` / `promoted` / `dismissed`) |
| `user_journal` | `entry_id` | Persistent user research notes (CLI & browser JSON import/export) |
| `meta_config` | `key` | Discovery rules, theme rules, promoted recall rules, dismissed list |
| `events_norm` | `id` / `(dedup_key, version)` | Deduplicated news pool storing both `published` and `first_seen` |
| `event_evidence_norm` | `(event_id, sha, page, excerpt_hash)` | Local extracted excerpts for curated events |
| `news_sources_health` | `source` | Per-source status, HTTP code, consecutive failures, counts |
| `news_runs` | `run_id` | Fetch/dedup audit log |
| `meta_migrations` | `migration_key` | Idempotent one-time migration registry |

---

## Discovery Engine Tiers

Configurable via `meta_config['discovery_rules']`:
- **`focus` (重点候选 / 建议晋升)**: `n_stocks >= min_samples`, active (not dismissed), in focus quadrant (`早期拐点（低拥挤）` or `景气共振（已启动）`), `radar_score >= 65.0`, improving fundamentals or contract liabilities (`>= 15%`), and multi-period persistence (`live_streak >= 2` or `high_score_freq >= 2`).
- **`early_watch` (早期观察)**: meets anomaly trigger criteria but lacks multi-period streak, evidence, or full score/quadrant thresholds.
- **`low_conf` (低置信 / 已忽略)**: `n_stocks < min_samples` or explicitly dismissed via `--dismiss-anomaly` (recoverable via `--restore-anomaly`; history is never deleted).

---

## CLI Lifecycle Commands

```bash
python -B -m ira.research_memory --promote-industry "<L1-L2>" --card-id <slug> --action "值得深入" --note "..."
python -B -m ira.research_memory --archive-thesis <slug> --note "Archived, history preserved"
python -B -m ira.research_memory --dismiss-anomaly "<L1-L2>" --note "Reason"
python -B -m ira.research_memory --restore-anomaly "<L1-L2>"
python -B -m ira.research_memory --update-thesis <slug> --action "继续观察" --note "Update reason"
python -B -m ira.research_memory --export-journal journal.json
python -B -m ira.research_memory --import-journal journal.json
```
