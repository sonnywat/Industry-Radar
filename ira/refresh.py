"""One-shot foreground refresh runner for Industry Radar (`python -B -m ira.refresh`).

Modes:
  - Default (offline): rebuilds radar -> memory_bootstrap -> news_link -> memory_sync
    -> build_app -> export_brief -> unit_tests -> verify_and_ui using `.env` / `./data/`.
  - `--demo`: sets `IRA_DEMO_MODE=1` BEFORE importing `ira.config` and injects it into every
    child process so `.env` and real databases are never read or modified. Generates a rich
    100% synthetic dataset strictly under `demo/data_demo/`, builds `demo/dist_demo/index.html`,
    `demo/dist_demo/brief_latest.md`, AND `docs/index.html` (GitHub Pages Live Demo).
  - `--online`: invokes optional `adapters.gm_adapter` (when `GM_PYTHON` is configured),
    public RSS/Atom collector (`ira.fetch_news_incremental`), and `ira.fetch_evidence`.

Never installs scheduled tasks, daemons, or trading/account integrations.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

_DEMO_FLAG = "--demo" in sys.argv
if _DEMO_FLAG:
    # Must be set before importing `ira.config` so even parent-process paths stay in demo/data_demo/.
    os.environ["IRA_DEMO_MODE"] = "1"

from ira import config  # noqa: E402

CN = timezone(timedelta(hours=8))


def run_step(label: str, cmd: list[str], env: dict[str, str] | None = None) -> float:
    t0 = datetime.now(CN)
    print(f"\n>>> [{label}] {' '.join(cmd)}", flush=True)
    res = subprocess.run(cmd, cwd=str(config.ROOT), env=env)
    if res.returncode != 0:
        raise RuntimeError(f"Step failed ({res.returncode}): {label}")
    return round((datetime.now(CN) - t0).total_seconds(), 2)


def main():
    demo = _DEMO_FLAG
    online = "--online" in sys.argv and not demo
    skip_tests = "--skip-tests" in sys.argv
    py = sys.executable
    started = datetime.now(CN).isoformat(timespec="seconds")
    timings: dict[str, float] = {}
    status = "ok"
    err_msg = ""
    mode = "demo" if demo else ("online" if online else "offline")
    child_env = {**os.environ, "IRA_DEMO_MODE": "1"} if demo else dict(os.environ)

    try:
        if demo:
            timings["generate_demo_data"] = run_step("generate_demo_data", [py, "-B", "-X", "utf8", "-m", "demo.generate_demo_data"], env=child_env)
            timings["industry_radar"] = run_step("radar", [py, "-B", "-X", "utf8", "-m", "ira.industry_radar"], env=child_env)
            timings["memory_bootstrap"] = run_step("memory_bootstrap", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--bootstrap"], env=child_env)
            timings["news_link"] = run_step("news_link", [py, "-B", "-X", "utf8", "-m", "ira.news_link"], env=child_env)
            timings["memory_sync"] = run_step("memory_sync", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--sync"], env=child_env)
            timings["build_app"] = run_step("build_app", [py, "-B", "-X", "utf8", "-m", "ira.build_app", "--demo", "--export-docs"], env=child_env)
            timings["export_brief"] = run_step("export_brief", [py, "-B", "-X", "utf8", "-m", "ira.export_brief"], env=child_env)
            if not skip_tests:
                timings["unit_tests"] = run_step("unit_tests", [py, "-B", "-X", "utf8", "-m", "unittest", "tests/test_core.py"], env=child_env)
            timings["verify_and_ui"] = run_step("verify_and_ui", [py, "-B", "-X", "utf8", "-m", "tests.verify_and_ui", "--demo", "--html", str(config.DOCS_DIR / "index.html")], env=child_env)
        elif online:
            timings["gm_adapter"] = run_step("gm_adapter", [py, "-B", "-X", "utf8", "-m", "adapters.gm_adapter"], env=child_env)
            timings["industry_radar"] = run_step("radar", [py, "-B", "-X", "utf8", "-m", "ira.industry_radar"], env=child_env)
            timings["memory_bootstrap"] = run_step("memory_bootstrap", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--bootstrap"], env=child_env)
            timings["fetch_news_incremental"] = run_step("fetch_news_incremental", [py, "-B", "-X", "utf8", "-m", "ira.fetch_news_incremental"], env=child_env)
            timings["news_link_pre"] = run_step("news_link_pre", [py, "-B", "-X", "utf8", "-m", "ira.news_link"], env=child_env)
            timings["memory_sync_pre"] = run_step("memory_sync_pre", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--sync"], env=child_env)
            timings["fetch_evidence"] = run_step("fetch_evidence", [py, "-B", "-X", "utf8", "-m", "ira.fetch_evidence"], env=child_env)
            timings["news_link"] = run_step("news_link", [py, "-B", "-X", "utf8", "-m", "ira.news_link"], env=child_env)
            timings["memory_sync"] = run_step("memory_sync", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--sync"], env=child_env)
            timings["build_app"] = run_step("build_app", [py, "-B", "-X", "utf8", "-m", "ira.build_app"], env=child_env)
            timings["export_brief"] = run_step("export_brief", [py, "-B", "-X", "utf8", "-m", "ira.export_brief"], env=child_env)
            if not skip_tests:
                timings["unit_tests"] = run_step("unit_tests", [py, "-B", "-X", "utf8", "-m", "unittest", "tests/test_core.py"], env=child_env)
            timings["verify_and_ui"] = run_step("verify_and_ui", [py, "-B", "-X", "utf8", "-m", "tests.verify_and_ui"], env=child_env)
        else:
            timings["industry_radar"] = run_step("radar", [py, "-B", "-X", "utf8", "-m", "ira.industry_radar"], env=child_env)
            timings["memory_bootstrap"] = run_step("memory_bootstrap", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--bootstrap"], env=child_env)
            timings["news_link"] = run_step("news_link", [py, "-B", "-X", "utf8", "-m", "ira.news_link"], env=child_env)
            timings["memory_sync"] = run_step("memory_sync", [py, "-B", "-X", "utf8", "-m", "ira.research_memory", "--sync"], env=child_env)
            timings["build_app"] = run_step("build_app", [py, "-B", "-X", "utf8", "-m", "ira.build_app"], env=child_env)
            timings["export_brief"] = run_step("export_brief", [py, "-B", "-X", "utf8", "-m", "ira.export_brief"], env=child_env)
            if not skip_tests:
                timings["unit_tests"] = run_step("unit_tests", [py, "-B", "-X", "utf8", "-m", "unittest", "tests/test_core.py"], env=child_env)
            timings["verify_and_ui"] = run_step("verify_and_ui", [py, "-B", "-X", "utf8", "-m", "tests.verify_and_ui"], env=child_env)
    except Exception as exc:
        status = "failed"
        err_msg = str(exc)
        raise
    finally:
        config.DATA_DIR.mkdir(parents=True, exist_ok=True)
        entry = {
            "started_at": started,
            "finished_at": datetime.now(CN).isoformat(timespec="seconds"),
            "version": "1.0",
            "mode": mode,
            "status": status,
            "timings_sec": timings,
            "error": err_msg,
        }
        with config.RUNS_LOG.open("a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

    print(f"\nDONE ({mode}): logged to {config.RUNS_LOG}")
    if demo:
        print(f"Demo data dir (isolated): {config.DATA_DIR}")
        print(f"Open offline dashboard:   {config.DIST_DIR / 'index.html'}")
        print(f"GitHub Pages Live Demo:   {config.DOCS_DIR / 'index.html'}")
        print(f"Markdown brief:           {config.DIST_DIR / 'brief_latest.md'}")


if __name__ == "__main__":
    main()
