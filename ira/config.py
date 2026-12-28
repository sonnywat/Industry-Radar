"""Centralized path & environment configuration for industry-radar.

Two strictly isolated runtime modes:
  1. Normal / local mode (default): loads optional `<ROOT>/.env` overrides using stdlib only
     and defaults paths under `<ROOT>/data/`, `<ROOT>/dist/`, and `<ROOT>/docs/`.
  2. Demo mode (`IRA_DEMO_MODE=1`): **skips `.env` entirely** and forces all data/output
     directories to `<ROOT>/demo/data_demo/` and `<ROOT>/demo/dist_demo/` (plus `<ROOT>/docs/` for
     GitHub Pages), ignoring all external environment variable overrides so `--demo` can
     never touch real local databases.
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HERE = ROOT  # Backwards-compatible alias pointing strictly to repository root
DEMO_MODE: bool = os.environ.get("IRA_DEMO_MODE", "").strip() == "1"


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    try:
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            key = k.strip()
            val = v.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
    except OSError:
        pass


def _path_env(name: str, default: Path) -> Path:
    if DEMO_MODE:
        return default
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    p = Path(raw).expanduser()
    return p if p.is_absolute() else (ROOT / p).resolve()


if not DEMO_MODE:
    _load_dotenv(ROOT / ".env")

DATA_DIR: Path = (ROOT / "demo" / "data_demo") if DEMO_MODE else _path_env("IRA_DATA_DIR", ROOT / "data")
DIST_DIR: Path = (ROOT / "demo" / "dist_demo") if DEMO_MODE else _path_env("IRA_DIST_DIR", ROOT / "dist")
DOCS_DIR: Path = (ROOT / "docs") if DEMO_MODE else _path_env("IRA_DOCS_DIR", ROOT / "docs")
WEB_DIR: Path = ROOT / "web"
CONFIG_DIR: Path = ROOT / "config"
WEB_INDEX_HTML: Path = WEB_DIR / "index.html"

BASE_MARKET_DB: Path = _path_env("BASE_MARKET_DB", DATA_DIR / "base_market.sqlite3")
INDUSTRIES_JSON: Path = _path_env("INDUSTRIES_JSON", DATA_DIR / "industries.json")
BENCHMARKS_JSON: Path = _path_env("BENCHMARKS_JSON", DATA_DIR / "benchmarks.json")

EXTRA_LEADERS_DB: Path = _path_env("EXTRA_LEADERS_DB", DATA_DIR / "extra_leaders.sqlite3")
EXTRA_INDUSTRIES_JSON: Path = _path_env("EXTRA_INDUSTRIES_JSON", DATA_DIR / "extra_industries.json")

INC_DB: Path = _path_env("INCREMENTAL_MARKET_DB", DATA_DIR / "incremental_market.sqlite3")
MEMORY_DB: Path = _path_env("RESEARCH_MEMORY_DB", DATA_DIR / "research_memory.sqlite3")

RADAR_JSON: Path = DATA_DIR / "radar.json"
CARDS_JSON: Path = DATA_DIR / "cards.json"
EVAL_CURVES_JSON: Path = DATA_DIR / "eval_curves.json"
QUALITY_JSON: Path = DATA_DIR / "quality_extras.json"
CNINFO_JSON: Path = DATA_DIR / "cninfo_filings.json"
ETF_JSON: Path = DATA_DIR / "etf_holdings.json"
ETF_BM_JSON: Path = DATA_DIR / "etf_benchmarks.json"
MACRO_JSON: Path = DATA_DIR / "macro_commodities.json"
MEMORY_SUMMARY_JSON: Path = DATA_DIR / "memory_summary.json"
DELTA_JSON: Path = DATA_DIR / "delta_latest.json"
THEMES_CONFIG_JSON: Path = _path_env("THEMES_CONFIG_JSON", DATA_DIR / "themes_config.json")
SOURCES_CONFIG_JSON: Path = _path_env("SOURCES_CONFIG_JSON", CONFIG_DIR / "sources_config.json")
FILING_TARGETS_JSON: Path = _path_env("FILING_TARGETS_JSON", DATA_DIR / "filing_targets.json")
CACHE_DIR: Path = DATA_DIR / "evidence_cache"
RUNS_LOG: Path = DATA_DIR / "runs.jsonl"


def resolve_seed_path() -> Path:
    """Resolve theses seed JSON. Demo mode strictly uses `<ROOT>/demo/data_demo/theses_seed.json`."""
    if DEMO_MODE:
        return DATA_DIR / "theses_seed.json"
    raw = os.environ.get("THESES_SEED_PATH", "").strip()
    if raw:
        p = Path(raw).expanduser()
        return p if p.is_absolute() else (ROOT / p).resolve()
    for cand in (DATA_DIR / "theses_seed.json", ROOT / "theses_seed.json", CONFIG_DIR / "theses_seed.example.json"):
        if cand.exists():
            return cand
    return CONFIG_DIR / "theses_seed.example.json"


DEFAULT_SEED: Path = resolve_seed_path()

# Optional commercial data adapter settings (strictly disabled in demo mode)
GM_PYTHON: str = "" if DEMO_MODE else os.environ.get("GM_PYTHON", "").strip()
GM_CRED_TARGET: str = "" if DEMO_MODE else os.environ.get("GM_CRED_TARGET", "").strip()
GM_TOKEN_ENV: str = "" if DEMO_MODE else os.environ.get("GM_TOKEN", "").strip()
