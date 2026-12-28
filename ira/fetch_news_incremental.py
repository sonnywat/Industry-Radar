"""Standalone incremental RSS / Atom public news collector & SQLite deduplication store.

Features:
  - Pure config-driven collection via `sources_config.json` (zero sibling-repo imports).
  - Supports RSS 2.0 (`<item>`) and Atom 1.0 (`<entry>`) using stdlib `xml.etree.ElementTree`.
  - Records both `published` and `first_seen` timestamps for strict Point-in-Time (PIT) safety.
  - Deterministic canonical URL deduplication (strictly idempotent across repeated runs).
  - Per-source health tracking & non-fatal degradation (`degraded_403`, `degraded_429`, etc.)
    in `news_sources_health` without halting the pipeline.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import xml.etree.ElementTree as ET
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from ira import config
from ira.research_memory import init_db, now_iso

CN = timezone(timedelta(hours=8))


def normalize_url_key(url: str) -> str:
    """Canonical URL identity stripping fragments and tracking parameters."""
    u = urlsplit(url.strip())
    if u.hostname and u.hostname.endswith(".eastmoney.com") and re.fullmatch(r"/a/\d+\.html", u.path):
        return f"east:{u.path}"
    base = url.strip().split("#")[0].split("?utm_")[0]
    return base


def extract_http_status(error_text: str) -> int | None:
    if not error_text:
        return None
    m = re.search(r"\b(4\d\d|5\d\d)\b", error_text)
    return int(m.group(1)) if m else None


def _normalize_pub_date(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return s[:19].replace("T", " ")
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(CN).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return s[:19]


def parse_feed_xml(xml_bytes: bytes, source_name: str, issuer: str = "") -> list[dict]:
    """Parse RSS 2.0 or Atom 1.0 feed bytes into normalized event dictionaries."""
    root = ET.fromstring(xml_bytes)
    items: list[dict] = []

    def _local(tag: str) -> str:
        return tag.split("}", 1)[-1].lower() if "}" in tag else tag.lower()

    root_tag = _local(root.tag)
    if root_tag == "feed":  # Atom 1.0
        for entry in root:
            if _local(entry.tag) != "entry":
                continue
            title = ""
            url = ""
            pub = ""
            for child in entry:
                ct = _local(child.tag)
                if ct == "title" and child.text:
                    title = child.text.strip()
                elif ct == "link":
                    href = (child.attrib.get("href") or "").strip()
                    rel = (child.attrib.get("rel") or "alternate").lower()
                    if href and (not url or rel == "alternate"):
                        url = href
                elif ct in ("published", "updated") and child.text and not pub:
                    pub = _normalize_pub_date(child.text)
            if title and url:
                items.append({
                    "title": title,
                    "url": url,
                    "published": pub,
                    "issuer": issuer,
                    "original": source_name,
                })
    else:  # RSS 2.0 / RDF
        for elem in root.iter():
            if _local(elem.tag) != "item":
                continue
            title = ""
            url = ""
            pub = ""
            for child in elem:
                ct = _local(child.tag)
                if ct == "title" and child.text:
                    title = child.text.strip()
                elif ct == "link" and child.text:
                    url = child.text.strip()
                elif ct in ("pubdate", "date", "published") and child.text and not pub:
                    pub = _normalize_pub_date(child.text)
            if title and url:
                items.append({
                    "title": title,
                    "url": url,
                    "published": pub,
                    "issuer": issuer,
                    "original": source_name,
                })
    return items


def fetch_feed_source(src: dict, timeout_sec: int = 12, user_agent: str = "industry-radar/1.0") -> tuple[str, list[dict], str]:
    """Fetch a single RSS/Atom source safely, returning `(source_name, rows, error_str)`."""
    name = str(src.get("name") or src.get("url") or "unknown")
    url = str(src.get("url") or "").strip()
    if not url.startswith(("http://", "https://")):
        return name, [], "Invalid URL scheme"
    issuer = str(src.get("issuer") or "")
    try:
        try:
            import requests  # Optional online dependency

            r = requests.get(url, headers={"User-Agent": user_agent}, timeout=timeout_sec)
            if r.status_code >= 400:
                return name, [], f"HTTPError {r.status_code} for url: {url}"
            payload = r.content
        except ImportError:
            req = Request(url, headers={"User-Agent": user_agent})
            with urlopen(req, timeout=timeout_sec) as resp:
                payload = resp.read()
        rows = parse_feed_xml(payload, name, issuer=issuer)
        return name, rows, ""
    except HTTPError as exc:
        return name, [], f"HTTPError {exc.code} {exc.reason} for url: {url}"
    except (URLError, TimeoutError, ET.ParseError, OSError) as exc:
        return name, [], f"{type(exc).__name__}: {str(exc)[:180]}"
    except Exception as exc:
        return name, [], f"{type(exc).__name__}: {str(exc)[:180]}"


def migrate_legacy_events_sqlite(
    db_path: Path,
    legacy_db_path: Path,
    migration_key: str = "legacy_events_v1",
) -> dict:
    """Optional one-time idempotent migration from a generic legacy events SQLite database."""
    init_db(db_path)
    if not legacy_db_path.exists():
        return {"skipped": True, "reason": "legacy_db_missing", "migrated_events": 0, "migrated_evidence": 0}

    ts = now_iso()
    with closing(sqlite3.connect(db_path)) as db:
        done = db.execute(
            "SELECT migrated_rows FROM meta_migrations WHERE migration_key = ?",
            (migration_key,),
        ).fetchone()
        if done:
            return {"skipped": True, "reason": "already_migrated", "migrated_events": 0, "migrated_evidence": 0}

        with closing(sqlite3.connect(legacy_db_path.as_uri() + "?mode=ro", uri=True)) as ldb:
            ev_rows = ldb.execute(
                """SELECT id, key, version, title, url, published, issuer, origin, tags, first_seen
                   FROM events ORDER BY id ASC"""
            ).fetchall()
            ex_rows = ldb.execute(
                """SELECT event, url, sha, seen, page, excerpt, status
                   FROM evidence ORDER BY id ASC"""
            ).fetchall()

        before_ev = db.total_changes
        ev_payload = []
        for eid, key, ver, title, url, pub, issuer, origin, tags, first_seen in ev_rows:
            dkey = (key or "").strip() or normalize_url_key(url or "")
            ev_payload.append((
                eid, dkey, eid, int(ver or 1), title or "", url or "",
                pub or "", first_seen or ts, issuer or "", origin or "", origin or "",
                tags or "", ts,
            ))
        db.executemany(
            """INSERT OR IGNORE INTO events_norm (
                id, dedup_key, legacy_event_id, version, title, url,
                published, first_seen, issuer, origin, source_name, tags, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            ev_payload,
        )
        migrated_ev = db.total_changes - before_ev

        before_ex = db.total_changes
        ex_payload = []
        for event_id, url, sha, seen, page, excerpt, status in ex_rows:
            ex_txt = (excerpt or "").strip()
            ex_hash = hashlib.sha256(ex_txt.encode("utf-8")).hexdigest()[:24]
            ex_payload.append((
                int(event_id), url or "", sha or "", seen or "", page, ex_txt, ex_hash, status or "",
            ))
        db.executemany(
            """INSERT OR IGNORE INTO event_evidence_norm (
                event_id, url, sha, seen, page, excerpt, excerpt_hash, status
            ) VALUES (?,?,?,?,?,?,?,?)""",
            ex_payload,
        )
        migrated_ex = db.total_changes - before_ex

        db.execute(
            """INSERT INTO meta_migrations (migration_key, source_path, migrated_rows, completed_at)
               VALUES (?, ?, ?, ?)""",
            (migration_key, legacy_db_path.name, migrated_ev, ts),
        )
        db.execute(
            """INSERT INTO news_runs (
                started_at, finished_at, mode, sources_total, sources_ok, sources_degraded,
                fetched_rows, new_rows, dedup_skipped, notes
            ) VALUES (?,?, 'migration', 1, 1, 0, ?, ?, ?, ?)""",
            (ts, ts, len(ev_rows), migrated_ev, len(ev_rows) - migrated_ev, f"evidence={migrated_ex}"),
        )
        db.commit()

    return {
        "skipped": False,
        "migrated_events": migrated_ev,
        "migrated_evidence": migrated_ex,
        "source_total": len(ev_rows),
    }


def _record_source_health(
    db: sqlite3.Connection,
    source: str,
    ok: bool,
    http_status: int | None,
    fetched_n: int,
    new_n: int,
    error_msg: str,
    ts: str,
) -> None:
    prev = db.execute(
        "SELECT last_success_at, consecutive_failures, total_runs, total_failures FROM news_sources_health WHERE source = ?",
        (source,),
    ).fetchone()
    prev_ok_at = prev[0] if prev else None
    prev_cf = prev[1] if prev else 0
    prev_runs = prev[2] if prev else 0
    prev_fails = prev[3] if prev else 0

    if ok:
        status = "ok"
        last_ok = ts
        cf = 0
        tf = prev_fails
    else:
        status = f"degraded_{http_status}" if http_status else "degraded"
        last_ok = prev_ok_at
        cf = prev_cf + 1
        tf = prev_fails + 1

    db.execute(
        """INSERT INTO news_sources_health (
            source, status, http_status, last_attempt_at, last_success_at,
            last_fetched_count, last_new_count, last_error,
            consecutive_failures, total_runs, total_failures
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(source) DO UPDATE SET
            status=excluded.status,
            http_status=excluded.http_status,
            last_attempt_at=excluded.last_attempt_at,
            last_success_at=excluded.last_success_at,
            last_fetched_count=excluded.last_fetched_count,
            last_new_count=excluded.last_new_count,
            last_error=excluded.last_error,
            consecutive_failures=excluded.consecutive_failures,
            total_runs=excluded.total_runs,
            total_failures=excluded.total_failures""",
        (
            source, status, http_status, ts, last_ok,
            fetched_n, new_n, error_msg[:240], cf, prev_runs + 1, tf,
        ),
    )


def ingest_news_batches(
    db_path: Path,
    batches: list[tuple[str, list[dict], str]],
    mode: str = "online",
    tag_fn=None,
) -> dict:
    """Persist fetched `(source, rows, error)` batches idempotently with PIT & source health logging."""
    init_db(db_path)
    started = now_iso()
    sources_ok = 0
    sources_degraded = 0
    fetched_total = 0
    new_total = 0
    dedup_skipped = 0

    with closing(sqlite3.connect(db_path)) as db:
        seen_by_key: dict[str, dict[str, tuple[int, str]]] = {}
        max_ver_by_key: dict[str, int] = {}
        for eid, dkey, ver, title, pub in db.execute(
            "SELECT id, dedup_key, version, title, published FROM events_norm"
        ).fetchall():
            t_clean = (title or "").strip()
            p_clean = (pub or "").strip()
            seen_by_key.setdefault(dkey, {})[t_clean] = (eid, p_clean)
            if int(ver or 0) > max_ver_by_key.get(dkey, 0):
                max_ver_by_key[dkey] = int(ver or 0)

        for source, rows, error in batches:
            if error:
                sources_degraded += 1
                _record_source_health(
                    db, source, ok=False, http_status=extract_http_status(error),
                    fetched_n=len(rows), new_n=0, error_msg=error, ts=started,
                )
                continue

            sources_ok += 1
            src_new = 0
            fetched_total += len(rows)
            for item in rows:
                url = (item.get("url") or "").strip()
                title = (item.get("title") or "").strip()
                if not url or not title or not url.startswith(("http://", "https://")):
                    dedup_skipped += 1
                    continue
                dkey = normalize_url_key(url)
                pub = str(item.get("published") or item.get("date") or "").strip()
                issuer = str(item.get("issuer") or "").strip()
                origin = str(item.get("original") or source).strip()

                key_titles = seen_by_key.get(dkey)
                if key_titles and title in key_titles:
                    prev_id, prev_pub = key_titles[title]
                    if not prev_pub and pub:
                        db.execute(
                            "UPDATE events_norm SET published=?, updated_at=? WHERE id=?",
                            (pub, started, prev_id),
                        )
                        key_titles[title] = (prev_id, pub)
                    dedup_skipped += 1
                    continue
                next_ver = max_ver_by_key.get(dkey, 0) + 1

                tag_str = ""
                if tag_fn is not None:
                    try:
                        tag_str = "|".join(dict.fromkeys(filter(None, tag_fn(f"{issuer} {title}".strip()))))
                    except Exception:
                        tag_str = ""

                cur = db.execute(
                    """INSERT OR IGNORE INTO events_norm (
                        dedup_key, legacy_event_id, version, title, url,
                        published, first_seen, issuer, origin, source_name, tags, updated_at
                    ) VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (dkey, next_ver, title, url, pub, started, issuer, origin, source, tag_str, started),
                )
                if cur.rowcount > 0:
                    new_id = cur.lastrowid
                    seen_by_key.setdefault(dkey, {})[title] = (new_id, pub)
                    max_ver_by_key[dkey] = next_ver
                    src_new += 1
                    new_total += 1
                else:
                    dedup_skipped += 1

            _record_source_health(
                db, source, ok=True, http_status=200,
                fetched_n=len(rows), new_n=src_new, error_msg="", ts=started,
            )

        finished = now_iso()
        db.execute(
            """INSERT INTO news_runs (
                started_at, finished_at, mode, sources_total, sources_ok, sources_degraded,
                fetched_rows, new_rows, dedup_skipped, notes
            ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                started, finished, mode, len(batches), sources_ok, sources_degraded,
                fetched_total, new_total, dedup_skipped, "",
            ),
        )
        db.commit()

    return {
        "sources_total": len(batches),
        "sources_ok": sources_ok,
        "sources_degraded": sources_degraded,
        "fetched_rows": fetched_total,
        "new_rows": new_total,
        "dedup_skipped": dedup_skipped,
    }


def collect_from_config(cfg_path: Path) -> list[tuple[str, list[dict], str]]:
    if not cfg_path.exists():
        return []
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    timeout_sec = int(cfg.get("request_timeout_sec", 12))
    user_agent = str(cfg.get("user_agent") or "industry-radar/1.0")
    enabled = [s for s in cfg.get("sources", []) if s.get("enabled")]
    batches: list[tuple[str, list[dict], str]] = []
    for src in enabled:
        batches.append(fetch_feed_source(src, timeout_sec=timeout_sec, user_agent=user_agent))
    return batches


def main():
    ap = argparse.ArgumentParser(description="Standalone incremental RSS/Atom public news collector")
    ap.add_argument("--db", default=str(config.MEMORY_DB), help="Path to research_memory.sqlite3")
    ap.add_argument("--sources", default=str(config.SOURCES_CONFIG_JSON), help="Path to sources_config.json")
    ap.add_argument("--import-legacy-db", default="", help="Optional one-time migration from legacy events SQLite")
    args = ap.parse_args()

    db_path = Path(args.db)
    if args.import_legacy_db:
        mig = migrate_legacy_events_sqlite(db_path, Path(args.import_legacy_db))
        print(f"[NEWS-MIG] {mig}", flush=True)
        return

    cfg_path = Path(args.sources)
    batches = collect_from_config(cfg_path)
    if not batches:
        init_db(db_path)
        print(f"[NEWS-SKIP] No enabled sources in {cfg_path}. Edit config/sources_config.json and set enabled=true.", flush=True)
        return
    stats = ingest_news_batches(db_path, batches, mode="online")
    print(f"[NEWS-DONE] {stats}", flush=True)
    for s, _rows, err in batches:
        if err:
            print(f"  [DEGRADED] {s}: {err[:140]}", flush=True)


if __name__ == "__main__":
    main()
