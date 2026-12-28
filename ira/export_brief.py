"""Deterministic Markdown research brief generator -> `dist/brief_latest.md`."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from ira import config

CN = timezone(timedelta(hours=8))


def fp(v, unit="%", plus=True):
    if v is None:
        return "—"
    s = f"+{v}" if (plus and v > 0) else str(v)
    return f"{s}{unit}"


def main():
    radar = json.loads(config.RADAR_JSON.read_text(encoding="utf-8"))
    cards = json.loads(config.CARDS_JSON.read_text(encoding="utf-8"))
    mem = json.loads(config.MEMORY_SUMMARY_JSON.read_text(encoding="utf-8")) if config.MEMORY_SUMMARY_JSON.exists() else {}
    mc = cards.get("macro_commodities", {})
    mm = mc.get("macro", {})
    comms = mc.get("commodities", [])
    now_s = datetime.now(CN).strftime("%Y-%m-%d %H:%M")
    demo_tag = "（纯合成演示数据）" if radar.get("is_demo") else ""

    lines = [
        f"# Industry Radar · 行业与个股研究速览{demo_tag}",
        "",
        f"> 生成时间：{now_s}｜价格截至：`{radar['price_asof']}`｜样本：`{radar['cohort_count']}` 家（基础池 `{radar['base_count']}` + 扩展龙头 `{radar['extra_leaders_count']}`）｜仅作研究工程与方法论演示，不构成投资建议。",
        "",
        "## 一、宏观与商品景气锚",
        "",
        "| 指标 | 最新值 | 期间/备注 |",
        "| --- | ---: | --- |",
    ]
    if mm.get("cgb_yield"):
        y = mm["cgb_yield"]
        lines.append(f"| 10Y国债收益率 | `{y['latest_10y']}%` | {y['asof']}（2Y `{y['latest_2y']}%`，利差 `{y['spread_10_2']}`） |")
    for k, lbl, val_fn in (
        ("pmi", "制造业/非制造业 PMI", lambda x: f"`{x['latest']['mfg']} / {x['latest']['non_mfg']}`"),
        ("money", "M1−M2 剪刀差", lambda x: f"`{x['latest']['m1_minus_m2']}pp` (M2 `{x['latest']['m2_yoy']}%`)"),
        ("ppi_cpi", "PPI−CPI 剪刀差", lambda x: f"`{x['latest']['diff']}pp` (PPI `{x['latest']['ppi']}%` / CPI `{x['latest']['cpi']}%`)"),
        ("retail", "社零总额同比", lambda x: f"`{x['latest']['yoy']}%`"),
        ("industrial", "工业增加值同比", lambda x: f"`{x['latest']['yoy']}%`"),
        ("customs", "出口 / 进口同比", lambda x: f"`+{x['latest']['export_yoy']}% / +{x['latest']['import_yoy']}%`"),
    ):
        if mm.get(k) and mm[k].get("latest"):
            lines.append(f"| {lbl} | {val_fn(mm[k])} | {mm[k]['asof']} |")

    lines += ["", "**商品连续合约 60 日波动 Top（按绝对涨幅）**：", ""]
    top_c = sorted([c for c in comms if c.get("chg_60d") is not None], key=lambda x: abs(x["chg_60d"]), reverse=True)[:8]
    for c in top_c:
        lines.append(f"- **{c['name']} (`{c['symbol']}`)**：`{c['close']}` {c['unit']}｜60日 `{fp(c['chg_60d'])}`｜120日 `{fp(c['chg_120d'])}`｜3Y分位 `{c['pct_3y']}%`")

    early = [r for r in radar["l2"] if r["quadrant"] == "早期拐点（低拥挤）"][:8]
    lines += [
        "",
        "## 二、早期拐点（低拥挤）二级行业",
        "",
        "| 行业 | 样本 | 雷达分 | 基本面 | 估值空间 | 等权120日 | 市值加权120日 | 合同负债YoY | 股息率中位 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for x in early:
        lines.append(
            f"| {x['industry']} | {x['n_stocks']} | {x['radar_score']} | {x['fund_score']} | {x['val_room']} | "
            f"{fp(x.get('ret_120d'))} | {fp(x.get('cap_ret_120d'))} | {fp(x.get('contr_liab_yoy_med'))} | {fp(x.get('dy_med'), plus=False)} |"
        )

    if cards["themes"]:
        lines += [
            "",
            "## 三、跨子树主题 vs 实盘 ETF 基准",
            "",
            "| 主题 | 样本 | 雷达分 | 等权120日 | 市值加权120日 | ETF 120日 | 公告/预警 |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for t in cards["themes"]:
            eb = t.get("etf_comparison")
            es = f"`{eb['code']}` {fp(eb['etf_ret_120d'])}" if eb else "—"
            fs = t.get("filing_stats", {})
            lines.append(
                f"| {t['name']} | {t['n_stocks']} | {t['radar_score']} | {fp(t.get('ret_120d'))} | "
                f"{fp(t.get('cap_ret_120d'))} | {es} | {fs.get('total', 0)} / {fs.get('warn', 0)} |"
            )

    ub = radar["replay"].get("unbiased_base_only", {}).get("ablation", [])
    if ub:
        lines += [
            "",
            f"## 四、历史有效性锚（无偏基础样本 `{radar['base_count']}` 家）",
            "",
        ]
        for a in ub:
            lines.append(f"- **{a['label']}**：多空价差 `{fp(a['avg_spread_pct'])}`（{a['pos_periods']}/{a['n_periods']} 期正），Top 桶 vs 等权 `{fp(a['avg_top10_vs_ew_pct'])}`（胜率 `{a['win_top10_vs_ew_pct']}%`）")

    all_stocks = [{**s, "industry": ind["industry"]} for ind in radar["l2"] for s in ind["stocks"]]
    inflect = [
        s for s in all_stocks
        if (s.get("rev_q_yoy") or -999) >= 15
        and (s.get("prof_q_yoy") or -999) >= 20
        and (s.get("gm_chg_pp") or -999) > 0
        and (s.get("pe_pct") is not None and s["pe_pct"] <= 35)
        and not s.get("wc_warn")
        and not s.get("gw_warn")
    ]
    inflect.sort(key=lambda x: x.get("prof_q_yoy") or 0, reverse=True)
    lines += [
        "",
        f"## 五、个股筛查：拐点低估候选（命中 {len(inflect)} 家，展示前 12 家）",
        "",
        "| 股票 | 行业 | 市值(亿) | Q营收 | Q盈利 | 毛利pp | PE(分位) | 合同负债YoY | 60日相对行业 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in inflect[:12]:
        code = s["symbol"].split(".")[-1]
        lines.append(
            f"| **{s['name']}** (`{code}`) | {s['industry']} | {s.get('tot_mv_yi') or '—'} | "
            f"{fp(s.get('rev_q_yoy'))} | {fp(s.get('prof_q_yoy'))} | {fp(s.get('gm_chg_pp'), '')} | "
            f"{s.get('pe') or '—'} ({s.get('pe_pct')}%) | {fp(s.get('contr_liab_yoy'))} | {fp(s.get('exc_60d_ind'))} |"
        )

    warns = []
    seen_fid = set()
    for c in cards["cards"]:
        for f in c.get("filings", []):
            if f.get("polarity") == "warn" and f["id"] not in seen_fid:
                seen_fid.add(f["id"])
                warns.append((f["date"], f["name"], f["category"], f["title"], f["url"]))
    warns.sort(reverse=True)
    lines += ["", "## 六、近期重点减持 / 风险监管公告", ""]
    for d, nm, cat, tt, u in warns[:10]:
        lines.append(f"- `[{d}]` **{nm}**（{cat}）：[{tt}]({u})")
    if not warns:
        lines.append("- 暂无命中的减持/风险类公告。")

    if mem.get("stats"):
        st = mem["stats"]
        inc_meta = radar.get("incremental_meta", {})
        delta_info = mem.get("delta", {})
        q_trans = delta_info.get("quadrant_transitions", [])
        a_delta = delta_info.get("anomaly_top10_delta", {})
        degraded_srcs = [x["source"] for x in mem.get("news_sources_health", []) if x.get("status") != "ok"]
        reg = mem.get("macro_regime") or {}
        disc_tc = mem.get("discovery_tier_counts") or {}
        disc_profs = mem.get("discovery_profiles") or []
        focus_cands = [p for p in disc_profs if p.get("discovery_tier") == "focus" and p.get("watch_status") != "dismissed"]

        lines += ["", "## 七、宏观情景摘要与重点待晋升行业候选", ""]
        if reg.get("regime_label"):
            b = reg.get("commodity_breadth") or {}
            lines.append(f"- **当前宏观情景标签（规则驱动、非预测性）**：`{reg['regime_label']}`｜大宗 60 日 breadth：涨 `{b.get('up_3pct', 0)}` / 跌 `{b.get('down_3pct', 0)}` / 震荡 `{b.get('flat', 0)}`")
            if reg.get("top_resonant"):
                lines += [
                    "",
                    "**当前数据共振度 Top 3 行业 / 主题**：",
                    "",
                    "| 名称 | 类型 | 象限 | 雷达分 | 共振分 | 指标依据 |",
                    "| --- | --- | --- | ---: | ---: | --- |",
                ]
                for it in reg["top_resonant"]:
                    k_lbl = "跨子树主题" if it["kind"] == "theme" else "L2档案"
                    lines.append(f"| **{it['name']}** | {k_lbl} | {it['quadrant']} | {it['radar_score']} | {it['resonance_score']} | {' · '.join(it.get('bases', []))} |")
        lines += [
            "",
            f"**未入档行业主动发现分层**：重点候选 `{disc_tc.get('focus', 0)}` / 早期观察 `{disc_tc.get('early_watch', 0)}` / 低置信或已忽略 `{disc_tc.get('low_conf', 0)}`。",
            "",
        ]
        if focus_cands:
            lines += [
                "| 重点待晋升行业 | 样本 | 雷达分(Δ) | 连续/高分 | 象限 | 证据 | 推荐晋升命令 |",
                "| --- | ---: | ---: | ---: | --- | ---: | --- |",
            ]
            for p in focus_cands[:8]:
                d_s = f"({fp(p.get('score_delta'), '')})" if p.get("score_delta") is not None else ""
                lines.append(
                    f"| **{p['industry']}** | {p['n_stocks']} | {p['radar_score']}{d_s} | {p['live_streak']}期/{p['high_score_freq']}次 | "
                    f"{p['quadrant']} | {p.get('news_count', 0)}新闻+{p.get('filings_count', 0)}公告 | `{p['promote_cmd']}` |"
                )
        else:
            lines.append("- 当前暂无同时满足重点候选规则阈值的未入档二级行业。")

        lines += [
            "",
            "## 八、SQLite 研究库、增量变化与后验归因",
            "",
            f"- **SQLite 持久化状态 (`data/{mem.get('db_file', 'research_memory.sqlite3')}`)**：累计行业快照 `{st['snapshots_total']}` 条（覆盖 `{st['snapshot_dates']}` 个截点），在轨研究档案 `{st['theses_active']}` 份（晋升 `{st.get('theses_promoted', 0)}` / 归档 `{st.get('theses_archived', 0)}` / 修订 `{st['thesis_revisions']}` 条），后验跟踪锚点 `{st['post_hoc_evaluated']}` 已评估 / `{st['post_hoc_pending']}` 待评估（本轮 `+{st.get('post_hoc_new_anchors', 0)}` 锚 / `+{st.get('post_hoc_new_evaluated', 0)}` 结算），催化关联 `{st.get('catalyst_total', 0)}` 条（`{st.get('catalyst_evaluated', 0)}` 已评估 / `{st.get('catalyst_pending', 0)}` 待评估）。",
            f"- **增量链路健康**：增量补齐 `+{inc_meta.get('extra_trading_days', 0)}` 个交易日（`price_asof={radar['price_asof']}`，对比上期 `{mem.get('prev_price_asof') or '—'}`，重叠对齐 `{inc_meta.get('stitched_stocks', 0)}` 股，新增 v101 财报 `{inc_meta.get('new_reports_101', 0)}` 条）；`events_norm` 共 `{st.get('events_norm_count', 0)}` 条（来源正常 `{st.get('news_sources_ok', 0)}` / 降级 `{st.get('news_sources_degraded', 0)}`{('：' + '、'.join(degraded_srcs[:5])) if degraded_srcs else ''}）。",
            f"- **本轮 Delta 概览**：象限跃迁 `{len(q_trans)}` 个二级行业，Top10 异动新进 `{len(a_delta.get('entered', []))}` / 退出 `{len(a_delta.get('exited', []))}`。",
        ]
        if q_trans:
            lines += ["", "**象限跃迁（较上期快照）**：", ""]
            for qt in q_trans[:10]:
                lines.append(f"- **{qt['industry']}**：`{qt['from_quadrant']}` → `{qt['to_quadrant']}`（分 `{qt['score_prev']}` → `{qt['score_curr']}`，Δ `{fp(qt.get('score_delta'), '')}`）")
        ph_attr = mem.get("post_hoc_attribution", [])
        if ph_attr:
            lines += [
                "",
                "**后验胜率归因（按象限 × 窗口）**：",
                "",
                "| 象限 | 窗口 | 样本 | 胜率(vs基准) | 均值超额 | 胜率(vs等权) |",
                "| --- | ---: | ---: | ---: | ---: | ---: |",
            ]
            for p in ph_attr[:12]:
                lines.append(f"| {p['quadrant']} | +{p['horizon_days']}d | {p['n']} | {fp(p.get('win_csi_pct'), plus=False)} | {fp(p.get('avg_exc_csi_pct'))} | {fp(p.get('win_ew_pct'), plus=False)} |")
        cat_attr = mem.get("catalyst_attribution", [])
        if cat_attr:
            lines += [
                "",
                "**催化信号归因（新闻按 max(published, first_seen)；法定公告按披露日）**：",
                "",
                "| 类型 | 口径 | 窗口 | 已评估/总计 | 胜率(vs基准) | 均值超额 |",
                "| --- | --- | ---: | ---: | ---: | ---: |",
            ]
            for ca in cat_attr[:12]:
                b_lbl = "法定披露日" if ca["signal_basis"] == "cninfo_disclosure_date" else "PIT(pub/seen)"
                lines.append(f"| {ca['event_type']} | {b_lbl} | +{ca['horizon_days']}d | {ca['n_evaluated']}/{ca['n_total']} | {fp(ca.get('win_csi_pct'), plus=False)} | {fp(ca.get('avg_exc_csi_pct'))} |")
        lines += [
            "",
            "**未入档二级行业活跃异动清单（按雷达分排序）**：",
            "",
            "| 未入档行业 | 分层 | 样本 | 雷达分 | 象限 | 合同负债YoY | 市值加权120日 | 触发原因 |",
            "| --- | --- | ---: | ---: | --- | ---: | ---: | --- |",
        ]
        for a in mem.get("unwatched_anomalies", [])[:10]:
            lines.append(
                f"| **{a['industry']}** | {a.get('tier_label', '—')} | {a['n_stocks']} | {a['radar_score']} | {a['quadrant']} | "
                f"{fp(a.get('contr_liab_yoy_med'))} | {fp(a.get('cap_ret_120d'))} | {a['reason']} |"
            )

    out_md = config.DIST_DIR / "brief_latest.md"
    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Wrote {out_md} ({len(lines)} lines, inflection_hits={len(inflect)}, warn_filings={len(warns)})")


if __name__ == "__main__":
    main()
