"""Read-only public fetch of evidence excerpts, CNINFO filings & ETF holdings.

Writes strictly under `config.DATA_DIR`:
  - `evidence_cache/<sha256>.json` (clean extracted snippets for cited dossier URLs)
  - `cninfo_filings.json` (recent 45-day public announcements for configured + top-N dynamic anomaly leaders)
  - `etf_holdings.json` (latest disclosed top-10 holdings for configured ETFs)

Target lists are loaded from optional `data/filing_targets.json` and `data/etf_specs.json`
so zero personal/hardcoded stock lists live in source code.
"""
from __future__ import annotations

import hashlib
import html
import json
import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit

from ira import config

CN = timezone(timedelta(hours=8))

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

NOISE_FILING_RE = re.compile(
    r"法律意见书|独立财务顾问核查意见|持续督导|月报表|公司章程|工作细则|股东会通知|股东会的通知|"
    r"股东会会议资料|股东会会议材料|验资报告|保荐代表人|翌日披露报表|H股市场公告|独立董事候选人|"
    r"任职资格|董事会.*会议决议|监事会.*会议决议|专门委员会|议事规则|管理制度"
)


def _require_requests():
    try:
        import requests
        return requests
    except ImportError as exc:
        raise RuntimeError(
            "The `requests` package is required for online fetching. Install it via `pip install requests`."
        ) from exc


def load_leader_targets() -> list[tuple[str, str, str]]:
    """Load optional fixed leader targets from `data/filing_targets.json`."""
    p = config.FILING_TARGETS_JSON
    if not p.exists():
        return []
    raw = json.loads(p.read_text(encoding="utf-8"))
    out = []
    for it in raw.get("targets", []):
        if isinstance(it, dict) and it.get("symbol"):
            out.append((it["symbol"], it.get("name", it["symbol"]), it.get("industry", "")))
        elif isinstance(it, (list, tuple)) and len(it) >= 3:
            out.append((str(it[0]), str(it[1]), str(it[2])))
    return out


def load_tracked_etfs() -> list[tuple[str, str]]:
    """Load optional ETF codes from `data/etf_specs.json`."""
    p = config.DATA_DIR / "etf_specs.json"
    if not p.exists():
        return []
    raw = json.loads(p.read_text(encoding="utf-8"))
    return [(str(it["code"]), str(it.get("name", it["code"]))) for it in raw.get("etfs", []) if it.get("code")]


def classify_filing(title: str) -> tuple[str, str]:
    """Return `(category, polarity)` for substantive announcement titles."""
    if re.search(r"适当性要求|解除质押", title):
        return "常规治理", "neutral"
    if re.search(r"警示函|立案|处罚|诉讼|仲裁|停产|延期|退市|问询函|异常波动|风险提示|亏损|计提减值|逾期", title):
        return "风险/监管", "warn"
    if re.search(r"减持|限售股上市流通|解禁|质押", title):
        return "减持/解禁", "warn"
    if re.search(r"回购|增持|举牌|权益变动.*增", title):
        return "回购/增持", "pos"
    if re.search(r"中标|重大合同|战略合作|框架协议|投资建设|新设.*项目|扩产|签署.*合同|订单|储量|评审备案", title):
        return "扩产/订单", "pos"
    if re.search(r"业绩预告|业绩快报|年度报告|半年度报告|季度报告|经营数据|产销|复产|投产|获批|注册证书|临床试验|上市许可|业绩说明会", title):
        return "业绩/经营", "pos"
    if re.search(r"收购|并购|资产重组|股权转让|剥离|出售资产|对外投资", title):
        return "并购/资产", "neutral"
    if re.search(r"股权激励|期权激励|限制性股票|行权条件", title):
        return "股权激励", "pos"
    if re.search(r"分红|派息|利润分配|向特定对象发行|定向增发|可转债|债券发行|募资|配股", title):
        return "分红/再融资", "neutral"
    return "常规治理", "neutral"


class TextExtractor(HTMLParser):
    SKIP = {"script", "style", "noscript", "svg", "nav", "footer", "header", "aside", "form"}

    def __init__(self):
        super().__init__()
        self._skip = 0
        self._in_p = False
        self.paragraphs: list[str] = []
        self._buf: list[str] = []

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t in self.SKIP:
            self._skip += 1
        elif t in ("p", "li", "h1", "h2", "h3", "article") and self._skip == 0:
            self._in_p = True
            self._buf = []

    def handle_endtag(self, tag):
        t = tag.lower()
        if t in self.SKIP and self._skip > 0:
            self._skip -= 1
        elif t in ("p", "li", "h1", "h2", "h3", "article") and self._in_p:
            txt = re.sub(r"\s+", " ", html.unescape("".join(self._buf))).strip()
            if len(txt) >= 18 and not re.search(r"版权所有|免责声明|扫码关注|下载APP|点击查看|客户端|责任编辑|网站声明|ICP备|违法和不良信息", txt):
                self.paragraphs.append(txt)
            self._in_p = False
            self._buf = []

    def handle_data(self, data):
        if self._skip == 0 and self._in_p:
            self._buf.append(data)


def extract_clean_excerpt(raw_html: str, title: str = "") -> str:
    parser = TextExtractor()
    parser.feed(raw_html)
    paras = parser.paragraphs
    if not paras:
        txt = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", raw_html, flags=re.S | re.I)
        txt = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", txt))).strip()
        if title and len(title) >= 6:
            idx = txt.find(title[:10])
            if idx >= 0:
                return txt[idx: idx + 360].strip()
        return txt[:300].strip() if len(txt) > 80 else ""

    picked = []
    seen = set()
    total_len = 0
    for p in paras:
        key = p[:24]
        if key in seen or (title and p == title.strip()):
            continue
        seen.add(key)
        picked.append(p)
        total_len += len(p)
        if total_len >= 340 or len(picked) >= 3:
            break
    return " ".join(picked)[:460].strip()


def fetch_article_bodies(include_recall: bool = False):
    requests = _require_requests()
    config.CACHE_DIR.mkdir(parents=True, exist_ok=True)
    if not config.CARDS_JSON.exists():
        print("[BODY] cards.json missing, skipped.", flush=True)
        return
    cards = json.loads(config.CARDS_JSON.read_text(encoding="utf-8"))
    url_map: dict[str, dict] = {}
    for c in cards["cards"]:
        for e in c["evidence"]:
            url_map[e["url"]] = {"id": e["id"], "title": e["title"], "url": e["url"]}
        if include_recall:
            for ac in c.get("auto_candidates", [])[:2]:
                url_map.setdefault(ac["url"], {"id": ac["id"], "title": ac["title"], "url": ac["url"]})
    if include_recall:
        for t in cards.get("themes", []):
            for ac in t.get("auto_candidates", [])[:2]:
                url_map.setdefault(ac["url"], {"id": ac["id"], "title": ac["title"], "url": ac["url"]})
    for m in cards.get("macro_context", []):
        url_map.setdefault(m["url"], {"id": m["id"], "title": m["title"], "url": m["url"]})

    ok_count = cached_count = fail_count = 0
    for url, info in url_map.items():
        if urlsplit(url).scheme not in ("http", "https"):
            continue
        h = hashlib.sha256(url.encode("utf-8")).hexdigest()
        target = config.CACHE_DIR / f"{h}.json"
        if target.exists():
            rec = json.loads(target.read_text(encoding="utf-8"))
            if rec.get("excerpt"):
                ok_count += 1
            cached_count += 1
            continue

        if url.lower().split("?")[0].endswith(".pdf"):
            rec = {"id": info["id"], "url": url, "status": "pdf_link_only", "excerpt": "", "fetched_at": datetime.now(CN).isoformat(timespec="seconds")}
            target.write_text(json.dumps(rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            continue

        try:
            r = requests.get(url, headers=HEADERS, timeout=(6, 12))
            if r.status_code != 200:
                rec = {"id": info["id"], "url": url, "status": f"http_{r.status_code}", "excerpt": "", "fetched_at": datetime.now(CN).isoformat(timespec="seconds")}
                fail_count += 1
            else:
                ctype = r.headers.get("content-type", "").lower()
                if "gbk" in ctype or "gb2312" in ctype:
                    raw_html = r.content.decode("gb18030", errors="ignore")
                else:
                    raw_html = r.content.decode("utf-8", errors="ignore")
                    if raw_html.count("\ufffd") > 20:
                        raw_html = r.content.decode("gb18030", errors="ignore")
                ex = extract_clean_excerpt(raw_html, info["title"])
                rec = {"id": info["id"], "url": url, "status": "ok" if ex else "js_or_empty", "excerpt": ex, "fetched_at": datetime.now(CN).isoformat(timespec="seconds")}
                if ex:
                    ok_count += 1
                else:
                    fail_count += 1
        except Exception as exc:
            rec = {"id": info["id"], "url": url, "status": f"err_{type(exc).__name__}", "excerpt": "", "fetched_at": datetime.now(CN).isoformat(timespec="seconds")}
            fail_count += 1

        target.write_text(json.dumps(rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        time.sleep(0.25)

    print(f"[BODY] total_urls={len(url_map)} with_excerpt={ok_count} reused_cache={cached_count} failed_or_empty={fail_count}", flush=True)


def cninfo_org_id(code: str) -> str:
    requests = _require_requests()
    r = requests.post(
        "https://www.cninfo.com.cn/new/information/topSearch/query",
        data={"keyWord": code, "maxNum": 5},
        headers=HEADERS,
        timeout=10,
    )
    r.raise_for_status()
    for it in r.json() or []:
        if it.get("code") == code and it.get("orgId"):
            return str(it["orgId"])
    raise ValueError(f"orgId not found for {code}")


def select_dynamic_anomaly_leaders(
    memory_db: Path | None = None,
    radar_json: Path | None = None,
    fixed_symbols: set[str] | None = None,
    top_n_industries: int = 5,
    leaders_per_ind: int = 2,
) -> tuple[list[str], list[tuple[str, str, str]]]:
    """Select top-N unwatched anomaly industries (excluding theme-covered L2s) and top-K stocks by tot_mv_yi."""
    mem_path = memory_db or config.MEMORY_DB
    rad_path = radar_json or config.RADAR_JSON
    if not mem_path.exists() or not rad_path.exists():
        return [], []
    fixed = set(fixed_symbols or ())
    radar = json.loads(rad_path.read_text(encoding="utf-8"))
    theme_l2s = {l2 for t in radar.get("themes", []) for l2 in t.get("l2_list", [])}
    l2_stocks = {r["industry"]: r.get("stocks", []) for r in radar.get("l2", [])}

    with closing(sqlite3.connect(mem_path.as_uri() + "?mode=ro", uri=True)) as db:
        has_tbl = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='anomaly_watch'"
        ).fetchone()
        if not has_tbl:
            return [], []
        aw_cols = {r[1] for r in db.execute("PRAGMA table_info(anomaly_watch)").fetchall()}
        latest_asof = db.execute("SELECT MAX(asof_date) FROM anomaly_watch").fetchone()[0]
        if not latest_asof:
            return [], []
        dismissed_inds: set[str] = set()
        has_mc = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta_config'"
        ).fetchone()
        if has_mc:
            mrow = db.execute("SELECT value_json FROM meta_config WHERE key='dismissed_anomalies'").fetchone()
            if mrow and mrow[0]:
                try:
                    dismissed_inds = set(json.loads(mrow[0]).keys())
                except Exception:
                    dismissed_inds = set()
        if "status" in aw_cols:
            rows = db.execute(
                """SELECT industry FROM anomaly_watch
                   WHERE asof_date = ? AND status NOT IN ('dismissed', 'promoted')
                   ORDER BY COALESCE(radar_score, -1) DESC, COALESCE(contr_liab_yoy_med, -999) DESC, industry ASC""",
                (latest_asof,),
            ).fetchall()
        else:
            rows = db.execute(
                """SELECT industry FROM anomaly_watch
                   WHERE asof_date = ?
                   ORDER BY COALESCE(radar_score, -1) DESC, COALESCE(contr_liab_yoy_med, -999) DESC, industry ASC""",
                (latest_asof,),
            ).fetchall()

    picked_inds: list[str] = []
    dynamic_targets: list[tuple[str, str, str]] = []
    seen_syms = set(fixed)
    for (ind,) in rows:
        if ind in theme_l2s or ind in dismissed_inds or ind not in l2_stocks:
            continue
        picked_inds.append(ind)
        candidates = sorted(
            l2_stocks[ind],
            key=lambda s: (-(s.get("tot_mv_yi") if s.get("tot_mv_yi") is not None else -1.0), s["symbol"]),
        )
        added_here = 0
        for s in candidates:
            sym = s["symbol"]
            if sym in seen_syms:
                continue
            seen_syms.add(sym)
            dynamic_targets.append((sym, s["name"], ind))
            added_here += 1
            if added_here >= leaders_per_ind:
                break
        if len(picked_inds) >= top_n_industries:
            break
    return picked_inds, dynamic_targets


def fetch_cninfo_filings(dynamic_only: bool = False):
    requests = _require_requests()
    end_d = datetime.now(CN).date()
    start_d = end_d - timedelta(days=45)
    window_str = f"{start_d}~{end_d}"
    existing = {}
    old_window = ""
    if config.CNINFO_JSON.exists():
        old = json.loads(config.CNINFO_JSON.read_text(encoding="utf-8"))
        existing = old.get("by_symbol", {})
        old_window = old.get("window", "")

    leader_targets = load_leader_targets()
    fixed_syms = {sym for sym, _name, _ind in leader_targets}
    dyn_inds, dyn_targets = select_dynamic_anomaly_leaders(
        config.MEMORY_DB, config.RADAR_JSON, fixed_symbols=fixed_syms
    )
    all_targets = dyn_targets if dynamic_only else (list(leader_targets) + dyn_targets)
    if not all_targets:
        print("[CNINFO] No filing targets configured (create data/filing_targets.json or run radar first).", flush=True)
        return

    by_symbol: dict[str, dict] = {}
    total_filings = 0
    errors = []

    if dynamic_only:
        for sym, _name, _ind in leader_targets:
            if sym in existing:
                by_symbol[sym] = existing[sym]
                total_filings += int(existing[sym].get("total_45d", 0))

    for sym, name, ind in all_targets:
        if dynamic_only and sym in existing and old_window == window_str:
            by_symbol[sym] = {**existing[sym], "is_dynamic": True}
            total_filings += int(existing[sym].get("total_45d", 0))
            continue
        code = sym.split(".")[-1]
        try:
            org = cninfo_org_id(code)
            col = "sse" if sym.startswith("SHSE.") else "szse"
            r = requests.post(
                "https://www.cninfo.com.cn/new/hisAnnouncement/query",
                data={
                    "pageNum": 1,
                    "pageSize": 30,
                    "column": col,
                    "tabName": "fulltext",
                    "seDate": window_str,
                    "stock": f"{code},{org}",
                    "isHLtitle": "false",
                },
                headers={**HEADERS, "Referer": "https://www.cninfo.com.cn/"},
                timeout=15,
            )
            r.raise_for_status()
            rows = r.json().get("announcements") or []
            parsed = []
            for row in rows:
                aid = str(row.get("announcementId", ""))
                path = str(row.get("adjunctUrl", ""))
                title = html.unescape(re.sub(r"<[^>]*>", "", str(row.get("announcementTitle", "")))).strip()
                if not aid.isdigit() or not re.fullmatch(r"finalpage/[0-9-]+/\d+\.[pP][dD][fF]", path):
                    continue
                if row.get("secCode") != code:
                    continue
                ts = row.get("announcementTime")
                date_s = datetime.fromtimestamp(ts / 1000, CN).date().isoformat() if ts else ""
                noise = bool(NOISE_FILING_RE.search(title))
                cat, pol = classify_filing(title)
                parsed.append({
                    "id": aid,
                    "date": date_s,
                    "title": title,
                    "url": "https://static.cninfo.com.cn/" + path,
                    "noise": noise,
                    "category": cat,
                    "polarity": pol,
                })
            by_symbol[sym] = {
                "symbol": sym,
                "name": name,
                "industry": ind,
                "org_id": org,
                "is_dynamic": sym not in fixed_syms,
                "total_45d": len(parsed),
                "filings": sorted(parsed, key=lambda x: (x["date"], x["id"]), reverse=True)[:15],
            }
            total_filings += len(parsed)
        except Exception as exc:
            errors.append(f"{sym} {name}: {type(exc).__name__} {str(exc)[:80]}")
            if sym in existing:
                by_symbol[sym] = existing[sym]
                total_filings += int(existing[sym].get("total_45d", 0))
        time.sleep(0.2)

    config.CNINFO_JSON.write_text(
        json.dumps(
            {
                "fetched_at": datetime.now(CN).isoformat(timespec="seconds"),
                "window": window_str,
                "fixed_leaders_count": len(leader_targets),
                "dynamic_leaders_count": len(dyn_targets),
                "dynamic_anomaly_industries": dyn_inds,
                "leaders_count": len(by_symbol),
                "total_filings_45d": total_filings,
                "errors": errors,
                "by_symbol": by_symbol,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


def fetch_etf_holdings():
    tracked = load_tracked_etfs()
    if not tracked:
        print("[ETF] No tracked ETFs configured in data/etf_specs.json, skipped.", flush=True)
        return
    requests = _require_requests()
    results = []
    for code, name in tracked:
        entry = {"code": code, "symbol": f"SHSE.{code}", "name": name, "status": "unavailable", "asof": "", "holdings": []}
        try:
            url = f"https://fundf10.eastmoney.com/FundArchivesDatas.aspx?type=jjcc&code={code}&topline=10"
            r = requests.get(url, headers={**HEADERS, "Referer": f"https://fundf10.eastmoney.com/ccmx_{code}.html"}, timeout=12)
            r.raise_for_status()
            txt = r.text
            m_date = re.search(r"截止至：<font[^>]*>(\d{4}-\d{2}-\d{2})</font>", txt)
            asof = m_date.group(1) if m_date else ""
            first_tbl = txt.split("</table>")[0] if "</table>" in txt else ""
            rows = re.findall(r"<tr[^>]*>(.*?)</tr>", first_tbl, flags=re.S)
            holdings = []
            for row_html in rows[1:]:
                tds = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", td))).strip() for td in re.findall(r"<td[^>]*>(.*?)</td>", row_html, flags=re.S)]
                if len(tds) >= 7 and re.fullmatch(r"[0-9A-Za-z.]{1,10}", tds[1]):
                    pct = next((t for t in tds[3:] if t.endswith("%")), "")
                    holdings.append({"rank": tds[0], "code": tds[1], "name": tds[2], "weight": pct})
                if len(holdings) >= 10:
                    break
            if holdings:
                entry.update(status="ok", asof=asof, holdings=holdings, source=url)
            else:
                entry["status"] = "parsed_empty"
        except Exception as exc:
            entry["status"] = f"err_{type(exc).__name__}"
        results.append(entry)
        time.sleep(0.25)

    config.ETF_JSON.write_text(
        json.dumps(
            {"fetched_at": datetime.now(CN).isoformat(timespec="seconds"), "etfs": results},
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


def main():
    import sys

    if "--dynamic-only" in sys.argv:
        fetch_cninfo_filings(dynamic_only=True)
        return
    if "--bodies-only" in sys.argv:
        fetch_article_bodies(include_recall="--recall-bodies" in sys.argv)
        return
    if "--recall-bodies" in sys.argv:
        fetch_article_bodies(include_recall=True)
        return
    fetch_article_bodies(include_recall=True)
    fetch_cninfo_filings(dynamic_only=False)
    fetch_etf_holdings()


if __name__ == "__main__":
    main()
