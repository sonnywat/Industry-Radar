"""Deterministic 100% synthetic offline demo dataset generator (18 L2 x 6 = 108 stocks).

Safety guarantee:
  Forces `IRA_DEMO_MODE=1` BEFORE importing `config` and asserts inside `_reset_demo_outputs()`
  that every file deleted resides strictly inside `<repo>/demo/data_demo/`. Never reads `.env` or
  touches real local databases.

Generates:
  - 18 virtual L2 industries x 6 virtual companies = 108 stocks (`DEMO.000001`–`DEMO.000108`)
      * 90 base pool (`DEMO.000001`–`DEMO.000090`, 5/industry)
      * 18 extra leaders (`DEMO.000091`–`DEMO.000108`, 1/industry)
  - 12 initial active dossiers covering all 5 quadrants + 4 cross-tree themes (16 cards)
  - 6 unwatched anomaly industries (`focus=3`, `early_watch=2`, `low_conf=1` pre-dismissed)
  - 14 synthetic commodity futures + 9 macro series + 8 ETF benchmarks (4 with top-6 holdings)
  - 132 synthetic news events (with `published`/`first_seen` & excerpts) + 1 simulated 403 source
  - 64 synthetic announcements (including dynamic filings for all 3 `focus` candidates)
  - Pre-seeded matured & pending post-hoc anchors across all 5 quadrants
"""
from __future__ import annotations

import json
import math
import os
import shutil
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

os.environ["IRA_DEMO_MODE"] = "1"

import numpy as np  # noqa: E402

import sys
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ira import config  # noqa: E402
from adapters.gm_adapter import SCHEMA_SQL as INC_SCHEMA_SQL  # noqa: E402
from ira.research_memory import bootstrap_from_seed, init_db  # noqa: E402

DEMO_DATA_ROOT = (ROOT / "demo" / "data_demo").resolve()
CN = timezone(timedelta(hours=8))
BASE_CUTOFF = "2026-12-18"
FINAL_DATE = "2026-12-25"
BENCHMARK_SYM = "DEMO.BENCH"

# (l1, l2, profile_key, card_id_or_None, tier_or_None, watched_demo, names[6])
INDUSTRIES = [
    # --- 12 seeded active dossiers (uniform across 5 quadrants) ---
    ("先进制造", "工业机器人", "inflect_strong", "robotics", "core", True,
     ["示范重工", "启航智能", "精工伺服", "智控精密", "云枢传动", "锐科执行"]),
    ("高端装备", "数控机床", "inflect_mid", "cnc_tools", "core", False,
     ["华机数控", "精研主轴", "工匠母机", "星锐刀具", "中轴精机", "恒力精密"]),
    ("新能源链", "储能系统", "inflect_mild", "energy_storage", "expanded", False,
     ["储电先锋", "远景微网", "青蓝电池", "安能温控", "汇流电气", "曜石储能"]),

    ("能源材料", "特种金属", "res_strong", "spec_metals", "core", True,
     ["华岳合金", "青峰资源", "金川新材", "星辰特材", "远航有色", "赤霄金属"]),
    ("交运出海", "集装箱航运", "res_mid", "shipping", "core", False,
     ["蓝海远洋", "盛港集运", "东帆滚装", "通海航运", "海翼物流", "恒洋船务"]),
    ("智能终端", "精密光学", "res_mild", "optics", "expanded", False,
     ["晶瞳光学", "澄影模组", "灵镜传感", "光域精密", "锐视光电", "睿彩镜头"]),

    ("医疗健康", "医疗器械", "bottom_deep", "med_devices", "expanded", False,
     ["康宁影像", "安瑞诊断", "仁心医疗", "明德器械", "瑞博耗材", "博康生命"]),
    ("食品饮料", "乳品调味", "bottom_mid", "food_condiments", "core", False,
     ["丰味食品", "牧源乳业", "醇香调味", "禾润健康", "乐鲜厨房", "清源饮品"]),

    ("信息基建", "算力通信", "lead_high", "ai_comm", "core", True,
     ["数联光网", "天翼算力", "极速通信", "星河互联", "云桥交换", "光速模组"]),
    ("数字科技", "行业软件", "lead_mid", "ind_software", "core", True,
     ["智策软件", "云帆系统", "协同数科", "启明云端", "天工工业云", "数智平台"]),

    ("金融服务", "区域银行", "neutral_a", "regional_bank", "core", True,
     ["江淮银行", "海城农商", "青阳银行", "星港城商", "惠商银行", "瑞丰信贷"]),
    ("公用事业", "清洁电力", "neutral_b", "clean_power", "expanded", False,
     ["风华绿电", "清澜水电", "耀日核能", "恒风新能源", "云岭电力", "蓝天能源"]),

    # --- 6 unwatched anomaly industries (focus=3, early_watch=2, low_conf=1) ---
    ("基础化工", "特种材料", "unwatched_focus_a", None, None, False,
     ["示范新材", "蓝图聚合", "恒润硅材", "清源氟材", "卓创特化", "瑞泰高材"]),
    ("电力设备", "特高压装备", "unwatched_focus_b", None, None, False,
     ["宏电开关", "远大变压", "华能输电", "晶格绝缘", "稳压电气", "中电控保"]),
    ("环保科技", "工业水处理", "unwatched_focus_c", None, None, False,
     ["清流膜材", "净源环保", "润泽水务", "碧波再生", "环科过滤", "德清净水"]),

    ("消费服务", "连锁零售", "unwatched_early_a", None, None, False,
     ["邻里优选", "惠民连锁", "乐购百货", "鲜生活市", "优选驿站", "百顺便利"]),
    ("新材料类", "电子陶瓷", "unwatched_early_b", None, None, False,
     ["皓陶精密", "微晶电子", "恒瓷材料", "瓷韵科技", "睿陶介质", "星瓷股份"]),

    ("轻工包装", "纸制品", "unwatched_dismissed", None, None, False,
     ["森源包装", "绿野纸业", "雅印彩盒", "恒纸股份", "云包科技", "环艺纸品"]),
]

THEME_DEFS = [
    {
        "theme_id": "theme_smart_mfg",
        "name": "智能制造与工业母机（演示主题）",
        "l2_list": ["先进制造-工业机器人", "高端装备-数控机床"],
        "extra_symbols": ["DEMO.000016"],
        "etf_code": "900002",
        "etf_bm_code": "900002",
        "note": "合成演示主题：聚合工业机器人与数控机床，并联动特种金属龙头。",
    },
    {
        "theme_id": "theme_ai_infra",
        "name": "算力通信与软件云（演示主题）",
        "l2_list": ["信息基建-算力通信", "数字科技-行业软件"],
        "extra_symbols": ["DEMO.000026"],
        "etf_code": "900001",
        "etf_bm_code": "900001",
        "note": "合成演示主题：聚合算力通信、行业软件与精密光学龙头，对比示范 ETF 900001。",
    },
    {
        "theme_id": "theme_energy_cycle",
        "name": "资源周期与清洁电力（演示主题）",
        "l2_list": ["能源材料-特种金属", "公用事业-清洁电力"],
        "extra_symbols": ["DEMO.000021"],
        "etf_code": "900003",
        "etf_bm_code": "900003",
        "note": "合成演示主题：对比顺周期特种金属与稳健清洁电力，联动期货锚。",
    },
    {
        "theme_id": "theme_health_cons",
        "name": "医疗健康与大众消费（演示主题）",
        "l2_list": ["医疗健康-医疗器械", "食品饮料-乳品调味"],
        "extra_symbols": [],
        "etf_code": "900004",
        "etf_bm_code": "900004",
        "note": "合成演示主题：低估值防御与大众消费修复组合观察。",
    },
]

QUAD_PREV_LABELS = {
    "inflect_strong": "筑底观察（便宜未改善）",
    "inflect_mid": "早期拐点（低拥挤）",
    "inflect_mild": "中性分化",
    "res_strong": "早期拐点（低拥挤）",
    "res_mid": "景气共振（已启动）",
    "res_mild": "景气共振（已启动）",
    "bottom_deep": "筑底观察（便宜未改善）",
    "bottom_mid": "中性分化",
    "lead_high": "预期先行（基本面未跟）",
    "lead_mid": "中性分化",
    "neutral_a": "中性分化",
    "neutral_b": "筑底观察（便宜未改善）",
    "unwatched_focus_a": "早期拐点（低拥挤）",
    "unwatched_focus_b": "早期拐点（低拥挤）",
    "unwatched_focus_c": "景气共振（已启动）",
    "unwatched_early_a": "中性分化",
    "unwatched_early_b": "中性分化",
    "unwatched_dismissed": "中性分化",
}

NEWS_SOURCE_NAMES = [
    "示例央行动态源",
    "示例宏观统计源",
    "示例产业新闻源",
    "示例上市公司资讯源",
]


def _biz_days(start_s: str, end_s: str) -> list[str]:
    d = date.fromisoformat(start_s)
    end = date.fromisoformat(end_s)
    out = []
    while d <= end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def _quarter_dates(start_yr: int, end_yr: int) -> list[tuple[str, int, str]]:
    out = []
    mapping = [
        ("03-31", 1, (0, 4, 26)),
        ("06-30", 6, (0, 8, 24)),
        ("09-30", 9, (0, 10, 27)),
        ("12-31", 12, (1, 4, 15)),
    ]
    for yr in range(start_yr, end_yr + 1):
        for suf, rt, (dy, m, day) in mapping:
            rd = f"{yr}-{suf}"
            if rd > "2026-09-30":
                continue
            avail = date(yr + dy, m, day).isoformat()
            out.append((rd, rt, avail))
    return out


def _safe_remove(target: Path) -> None:
    resolved = target.resolve()
    assert resolved.is_relative_to(DEMO_DATA_ROOT), f"SAFETY ABORT: refusing to delete path outside demo/data_demo/: {resolved}"
    if resolved.is_dir():
        shutil.rmtree(resolved)
    elif resolved.exists():
        resolved.unlink()


def _reset_demo_outputs() -> None:
    actual_dir = config.DATA_DIR.resolve()
    assert actual_dir == DEMO_DATA_ROOT, (
        f"SAFETY ABORT: demo generator may only write inside {DEMO_DATA_ROOT}, got {actual_dir}"
    )
    DEMO_DATA_ROOT.mkdir(parents=True, exist_ok=True)
    for p in (
        config.BASE_MARKET_DB,
        config.EXTRA_LEADERS_DB,
        config.INC_DB,
        config.MEMORY_DB,
        config.INDUSTRIES_JSON,
        config.EXTRA_INDUSTRIES_JSON,
        config.BENCHMARKS_JSON,
        config.QUALITY_JSON,
        config.CNINFO_JSON,
        config.ETF_JSON,
        config.ETF_BM_JSON,
        config.MACRO_JSON,
        config.THEMES_CONFIG_JSON,
        DEMO_DATA_ROOT / "theses_seed.json",
        DEMO_DATA_ROOT / "etf_specs.json",
        config.RADAR_JSON,
        config.CARDS_JSON,
        config.EVAL_CURVES_JSON,
        config.MEMORY_SUMMARY_JSON,
        config.DELTA_JSON,
        DEMO_DATA_ROOT / "manifest.json",
        config.CACHE_DIR,
    ):
        _safe_remove(p)


def _build_companies():
    companies = []
    base_idx = 1
    extra_idx = 91
    for l1, l2, prof, card_id, tier, watched, names in INDUSTRIES:
        for j, name in enumerate(names):
            is_extra = (j == 5)
            num = extra_idx if is_extra else base_idx
            if is_extra:
                extra_idx += 1
            else:
                base_idx += 1
            sym = f"DEMO.{num:06d}"
            companies.append({
                "symbol": sym,
                "name": name,
                "l1": l1,
                "l2": l2,
                "industry": f"{l1}-{l2}",
                "profile": prof,
                "card_id": card_id,
                "tier": tier,
                "watched_demo": watched,
                "listed": "2016-06-15",
                "is_extra": is_extra,
                "member_idx": j,
            })
    return companies


def _generate_price_and_val_series(rng: np.random.Generator, days: list[str], profile: str, member_idx: int):
    n = len(days)
    t = np.linspace(0, 1, n)
    idx_120 = max(0, n - 125)
    idx_60 = max(0, n - 63)

    ret = rng.normal(0.0002, 0.013, size=n)
    val_mult = 1.0 + 0.28 * np.sin(2.7 * np.pi * t + member_idx * 0.35)
    base_pe, base_pb = 19.0, 2.4

    if profile in ("inflect_strong", "inflect_mid", "inflect_mild"):
        drift = {"inflect_strong": 0.00028, "inflect_mid": 0.00010, "inflect_mild": -0.00015}[profile]
        ret[idx_120:] = rng.normal(drift, 0.0105, size=n - idx_120)
        val_mult[:idx_120] = 1.06 + 0.30 * np.sin(3.2 * np.pi * t[:idx_120])
        v_end = {"inflect_strong": 0.78, "inflect_mid": 0.85, "inflect_mild": 0.90}[profile]
        val_mult[idx_120:] = np.linspace(0.95, v_end, n - idx_120)
        base_pe, base_pb = 18.0, 2.2
    elif profile in ("res_strong", "res_mid", "res_mild"):
        drift = {"res_strong": 0.0020, "res_mid": 0.0017, "res_mild": 0.0014}[profile]
        ret[idx_120:] = rng.normal(drift, 0.012, size=n - idx_120)
        ret[idx_60:] += 0.00045
        val_mult[:idx_120] = 0.96 + 0.24 * np.sin(3.0 * np.pi * t[:idx_120])
        v_end = {"res_strong": 1.22, "res_mid": 1.15, "res_mild": 1.10}[profile]
        val_mult[idx_120:] = np.linspace(1.00, v_end, n - idx_120)
        base_pe, base_pb = 24.0, 3.1
    elif profile in ("bottom_deep", "bottom_mid"):
        drift = -0.00065 if profile == "bottom_deep" else -0.00035
        ret[idx_120:] = rng.normal(drift, 0.010, size=n - idx_120)
        val_mult[:idx_120] = 1.08 + 0.28 * np.sin(3.0 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(0.90, 0.76 if profile == "bottom_deep" else 0.84, n - idx_120)
        base_pe, base_pb = 17.0, 1.9
    elif profile in ("lead_high", "lead_mid"):
        drift = 0.0024 if profile == "lead_high" else 0.0018
        ret[idx_120:] = rng.normal(drift, 0.014, size=n - idx_120)
        ret[idx_60:] += 0.0004
        val_mult[:idx_120] = 0.92 + 0.26 * np.sin(2.8 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(1.06, 1.25 if profile == "lead_high" else 1.18, n - idx_120)
        base_pe, base_pb = 36.0, 4.9
    elif profile in ("neutral_a", "neutral_b"):
        ret[idx_120:] = rng.normal(0.0001, 0.0095, size=n - idx_120)
        val_mult[:idx_120] = 1.00 + 0.25 * np.sin(3.0 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(1.02, 1.00 if profile == "neutral_a" else 1.04, n - idx_120)
        base_pe, base_pb = 11.5 if profile == "neutral_a" else 16.5, 0.95 if profile == "neutral_a" else 1.65
    elif profile in ("unwatched_focus_a", "unwatched_focus_b"):
        ret[idx_120:] = rng.normal(-0.00015, 0.010, size=n - idx_120)
        val_mult[:idx_120] = 1.07 + 0.30 * np.sin(3.1 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(0.93, 0.80 if profile == "unwatched_focus_a" else 0.84, n - idx_120)
        base_pe, base_pb = 16.0, 2.0
    elif profile == "unwatched_focus_c":
        ret[idx_120:] = rng.normal(0.0017, 0.011, size=n - idx_120)
        ret[idx_60:] += 0.0004
        val_mult[:idx_120] = 0.96 + 0.26 * np.sin(3.0 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(1.00, 1.12, n - idx_120)
        base_pe, base_pb = 21.0, 2.7
    elif profile in ("unwatched_early_a", "unwatched_early_b"):
        # Calibrated to stay in early_watch (radar_score ~ 60-64 < 65 focus threshold)
        ret[idx_120:] = rng.normal(-0.0002, 0.010, size=n - idx_120)
        val_mult[:idx_120] = 1.02 + 0.28 * np.sin(3.0 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(1.02, 0.99 if profile == "unwatched_early_a" else 0.97, n - idx_120)
        base_pe, base_pb = 17.5, 2.3
    else:  # unwatched_dismissed
        ret[idx_120:] = rng.normal(0.0002, 0.010, size=n - idx_120)
        val_mult[:idx_120] = 1.02 + 0.26 * np.sin(3.0 * np.pi * t[:idx_120])
        val_mult[idx_120:] = np.linspace(0.95, 0.88, n - idx_120)
        base_pe, base_pb = 15.0, 1.8

    ret = np.clip(ret, -0.09, 0.09)
    p0 = 11.0 + member_idx * 4.2
    adj_close = p0 * np.cumprod(1.0 + ret)
    pe = np.clip(base_pe * val_mult * (1.0 + rng.normal(0, 0.025, size=n)), 4.5, 120.0)
    pb = np.clip(base_pb * val_mult * (1.0 + rng.normal(0, 0.02, size=n)), 0.55, 18.0)
    return adj_close, pe, pb


def _generate_reports_for_company(rng: np.random.Generator, sym: str, profile: str, member_idx: int, q_list):
    rows = []
    contr_liab_latest = None
    contr_liab_prev = None
    base_rev_q = 4.2e8 + member_idx * 1.4e8

    cum_rev: dict[int, float] = {}
    cum_cost: dict[int, float] = {}
    cum_prof: dict[int, float] = {}
    cum_cfo: dict[int, float] = {}

    for rd, rt, avail in q_list:
        yr = int(rd[:4])
        if yr < 2026:
            g_rev = 0.07 + rng.uniform(-0.04, 0.05)
            gm = 0.275 + rng.uniform(-0.018, 0.018)
            cfo_sign = 1.0
            wc_spike = 1.02
            cliab_factor = 0.26
        else:
            wc_spike = 1.04
            cliab_factor = 0.26
            if profile in ("inflect_strong", "unwatched_focus_a", "unwatched_focus_b"):
                g_rev = 0.24 + member_idx * 0.015
                gm = 0.335
                cfo_sign = 1.0
                cliab_factor = 0.37
            elif profile == "inflect_mid":
                g_rev = 0.19 if member_idx < 5 else 0.08
                gm = 0.32 if member_idx < 5 else 0.275
                cfo_sign = 1.0
                cliab_factor = 0.33
            elif profile == "inflect_mild":
                g_rev = 0.16 if member_idx < 4 else -0.02
                gm = 0.31 if member_idx < 4 else 0.26
                cfo_sign = 1.0 if member_idx < 5 else -0.3
                cliab_factor = 0.31
            elif profile in ("res_strong", "res_mid", "res_mild", "unwatched_focus_c"):
                g_rev = 0.26 + member_idx * 0.015
                gm = 0.338
                cfo_sign = 1.0
                cliab_factor = 0.35
            elif profile in ("bottom_deep", "bottom_mid"):
                g_rev = -0.09 if member_idx < 5 else 0.03
                gm = 0.225
                cfo_sign = -0.4 if member_idx < 4 else 0.5
                wc_spike = 1.15
                cliab_factor = 0.19
            elif profile in ("lead_high", "lead_mid"):
                g_rev = -0.06 if member_idx < 4 else 0.05
                gm = 0.235
                cfo_sign = -0.5 if member_idx < 4 else 0.5
                wc_spike = 1.48 if member_idx == 1 else 1.08
                cliab_factor = 0.21
            elif profile in ("neutral_a", "neutral_b"):
                # ~52-55 fund_score -> 中性分化
                if member_idx < 3:
                    g_rev = 0.10
                    gm = 0.295
                    cfo_sign = 1.0
                else:
                    g_rev = -0.04
                    gm = 0.255
                    cfo_sign = -0.2
                cliab_factor = 0.27
            elif profile in ("unwatched_early_a", "unwatched_early_b"):
                # Mixed fundamentals (~62-66 fund_score) so radar_score stays ~60-64 (< 65 focus)
                if member_idx < 4:
                    g_rev = 0.13
                    gm = 0.295
                    cfo_sign = 1.0
                else:
                    g_rev = -0.05
                    gm = 0.24
                    cfo_sign = -0.3
                cliab_factor = 0.285
            else:  # unwatched_dismissed
                g_rev = 0.18 if member_idx < 5 else 0.02
                gm = 0.31
                cfo_sign = 1.0
                cliab_factor = 0.32

        scale = (1.0 + g_rev) ** max(1, yr - 2019) if yr < 2026 else ((1.0 + 0.07) ** 6) * (1.0 + g_rev)
        q_rev = base_rev_q * scale * rng.uniform(0.97, 1.03)
        q_cost = q_rev * (1.0 - gm)
        q_prof = q_rev * (gm - 0.14)
        q_cfo = abs(q_prof) * 1.18 * cfo_sign

        if rt == 1:
            cum_rev[yr] = q_rev
            cum_cost[yr] = q_cost
            cum_prof[yr] = q_prof
            cum_cfo[yr] = q_cfo
        else:
            cum_rev[yr] = cum_rev.get(yr, 0.0) + q_rev
            cum_cost[yr] = cum_cost.get(yr, 0.0) + q_cost
            cum_prof[yr] = cum_prof.get(yr, 0.0) + q_prof
            cum_cfo[yr] = cum_cfo.get(yr, 0.0) + q_cfo

        invt = q_rev * 0.45 * wc_spike
        acct_rcv = q_rev * 0.30
        cliab = q_rev * cliab_factor
        if rd == "2026-09-30":
            contr_liab_latest = cliab
        elif rd == "2025-09-30":
            contr_liab_prev = cliab

        eqy = base_rev_q * 10.0 * (1.0 + 0.06 * (yr - 2020))
        cash = eqy * (0.33 if profile.startswith(("inflect", "res", "unwatched_focus")) else 0.21)
        sln = eqy * 0.08
        lln = eqy * 0.05
        gw = eqy * (0.34 if (profile.startswith("lead") and member_idx == 2) else 0.04)
        exp_rd = cum_rev[yr] * 0.062
        capex = abs(cum_cfo[yr]) * 0.44
        roe = round((cum_prof[yr] / eqy) * 100.0 * (12.0 / rt), 2)
        roic = round(roe * 0.84, 2)

        rows.append({
            "symbol": sym, "rpt_date": rd, "version": 101, "rpt_type": rt, "available": avail,
            "inc_oper": round(cum_rev[yr], 2), "net_prof_pcom_cut": round(cum_prof[yr], 2),
            "net_prof_pcom": round(cum_prof[yr] * 1.03, 2), "cost_oper": round(cum_cost[yr], 2),
            "invt": round(invt, 2), "acct_rcv": round(acct_rcv, 2), "net_cf_oper": round(cum_cfo[yr], 2),
            "contr_liab": round(cliab, 2), "roe_weight_avg": roe, "roic": roic,
            "mny_cptl": round(cash, 2), "sht_ln": round(sln, 2), "lt_ln": round(lln, 2),
            "bnd_pay": 0.0, "gw": round(gw, 2), "exp_rd": round(exp_rd, 2),
            "pur_fix_intg_ast": round(capex, 2), "ttl_eqy_pcom": round(eqy, 2),
        })

    cl_yoy = round((contr_liab_latest / contr_liab_prev - 1.0) * 100.0, 1) if (contr_liab_latest and contr_liab_prev) else None
    return rows, contr_liab_latest, cl_yoy


def _build_macro_and_commodities(rng: np.random.Generator, all_days: list[str]) -> dict:
    months = sorted({d[:7] for d in all_days})
    t = np.linspace(0, 1, len(months))

    cgb_daily = []
    for i, d in enumerate(all_days):
        y10 = round(float(2.85 - 1.28 * (i / len(all_days)) + 0.04 * math.sin(i / 45.0)), 4)
        y2 = round(float(y10 - (0.36 + 0.11 * math.sin(i / 60.0))), 4)
        cgb_daily.append({"d": d, "y10": y10, "y2": y2, "spread": round(y10 - y2, 4)})
    m_cgb = {x["d"][:7]: x for x in cgb_daily}

    pmi_m = [{"ym": ym, "mfg": round(float(50.2 + 1.2 * math.sin(2 * np.pi * i / 18.0)), 1), "non_mfg": round(float(51.1 + 0.9 * math.cos(2 * np.pi * i / 20.0)), 1)} for i, ym in enumerate(months)]
    pmi_m[-1]["mfg"], pmi_m[-1]["non_mfg"] = 50.8, 51.3

    money_m = [{"ym": ym, "m2_yoy": round(float(8.5 - 1.1 * t[i] + 0.5 * math.sin(i / 5)), 2), "m1_yoy": round(float(4.6 - 0.8 * math.cos(i / 4)), 2)} for i, ym in enumerate(months)]
    for x in money_m:
        x["m1_minus_m2"] = round(x["m1_yoy"] - x["m2_yoy"], 2)

    cpi_m = [{"ym": ym, "yoy": round(float(0.6 + 0.7 * math.sin(i / 6)), 2), "mom": round(float(rng.normal(0.05, 0.2)), 2)} for i, ym in enumerate(months)]
    cpi_m[-1]["yoy"] = 0.5
    ppi_m = [{"ym": ym, "yoy": round(float(1.2 + 2.4 * math.sin(i / 7)), 2)} for i, ym in enumerate(months)]
    ppi_m[-1]["yoy"] = 3.2
    ppi_cpi_m = [{"ym": months[i], "ppi": ppi_m[i]["yoy"], "cpi": cpi_m[i]["yoy"], "diff": round(ppi_m[i]["yoy"] - cpi_m[i]["yoy"], 2)} for i in range(len(months))]

    retail_m = [{"ym": ym, "yoy": round(float(3.3 + 1.4 * math.sin(i / 5)), 2)} for i, ym in enumerate(months)]
    retail_m[-1]["yoy"] = 3.8
    ind_m = [{"ym": ym, "yoy": round(float(5.0 + 1.0 * math.cos(i / 6)), 2)} for i, ym in enumerate(months)]
    ind_m[-1]["yoy"] = 5.6
    cust_m = [{"ym": ym, "export_yoy": round(float(5.8 + 4.8 * t[i] + 1.8 * math.sin(i / 4)), 2), "import_yoy": round(float(4.0 + 3.0 * t[i]), 2)} for i, ym in enumerate(months)]
    cust_m[-1]["export_yoy"], cust_m[-1]["import_yoy"] = 12.6, 8.1

    macro = {
        "cgb_yield": {
            "name": "示范10Y/2Y国债收益率", "unit": "%", "status": "ok", "asof": cgb_daily[-1]["d"],
            "latest_10y": cgb_daily[-1]["y10"], "latest_2y": cgb_daily[-1]["y2"],
            "spread_10_2": cgb_daily[-1]["spread"], "chg_60d_bp": -7.2, "pct_since_2018": 11.5,
            "monthly": [{"ym": k, **m_cgb[k]} for k in sorted(m_cgb)], "recent_90": cgb_daily[-90:],
        },
        "pmi": {"name": "示范制造业 / 非制造业 PMI", "status": "ok", "asof": months[-1], "latest": pmi_m[-1], "prev": pmi_m[-2], "monthly": pmi_m},
        "money": {"name": "示范M2 / M1剪刀差", "status": "ok", "asof": months[-1], "latest": money_m[-1], "prev": money_m[-2], "monthly": money_m},
        "cpi": {"name": "示范CPI同比", "status": "ok", "asof": months[-1], "latest": cpi_m[-1], "prev": cpi_m[-2], "monthly": cpi_m},
        "ppi": {"name": "示范PPI同比", "status": "ok", "asof": months[-1], "latest": ppi_m[-1], "prev": ppi_m[-2], "monthly": ppi_m},
        "ppi_cpi": {"name": "示范PPI-CPI剪刀差", "status": "ok", "asof": months[-1], "latest": ppi_cpi_m[-1], "monthly": ppi_cpi_m},
        "retail": {"name": "示范社零总额同比", "status": "ok", "asof": months[-1], "latest": retail_m[-1], "prev": retail_m[-2], "monthly": retail_m},
        "industrial": {"name": "示范工业增加值同比", "status": "ok", "asof": months[-1], "latest": ind_m[-1], "prev": ind_m[-2], "monthly": ind_m},
        "customs": {"name": "示范出口 / 进口同比", "status": "ok", "asof": months[-1], "latest": cust_m[-1], "prev": cust_m[-2], "monthly": cust_m},
    }

    # 14 synthetic commodity futures: 6 rising (>=3%), 5 falling (<=-3%), 3 flat -> "大宗分化"
    fut_specs = [
        ("SCU0", "示范铜连续", "元/吨", 73200.0, 9.6, 14.8, ["能源材料-特种金属"]),
        ("SAL0", "示范铝连续", "元/吨", 20400.0, 4.3, 7.2, ["能源材料-特种金属"]),
        ("SAU0", "示范金连续", "元/克", 628.0, 5.8, 16.4, ["能源材料-特种金属"]),
        ("SAG0", "示范银连续", "元/千克", 7850.0, 6.2, 12.1, ["能源材料-特种金属"]),
        ("SEC0", "示范航运连续", "点", 2180.0, 11.4, 18.6, ["交运出海-集装箱航运"]),
        ("SLI0", "示范锂连续", "元/吨", 99500.0, 7.1, 9.4, ["新能源链-储能系统"]),
        ("SSI0", "示范硅连续", "元/吨", 12800.0, 1.4, 2.8, ["新能源链-储能系统"]),
        ("SPS0", "示范多晶硅连续", "元/吨", 41200.0, 0.8, -1.5, ["公用事业-清洁电力"]),
        ("SCR0", "示范原油连续", "元/桶", 502.0, -8.2, -11.4, ["基础化工-特种材料"]),
        ("SUR0", "示范尿素连续", "元/吨", 1920.0, -5.4, -7.1, ["基础化工-特种材料"]),
        ("STA0", "示范PTA连续", "元/吨", 4880.0, -4.6, -6.3, ["基础化工-特种材料"]),
        ("SV00", "示范PVC连续", "元/吨", 5360.0, -3.9, -5.8, ["基础化工-特种材料"]),
        ("SJM0", "示范焦煤连续", "元/吨", 1380.0, -6.1, -9.2, ["能源材料-特种金属"]),
        ("SRB0", "示范钢连续", "元/吨", 3360.0, 1.9, 0.6, ["高端装备-数控机床"]),
    ]
    commodities = []
    for sym, name, unit, base_px, chg60, chg120, inds in fut_specs:
        s90 = []
        p_start = base_px / (1.0 + chg60 / 100.0)
        for k in range(90):
            frac = k / 89.0
            px = p_start + (base_px - p_start) * frac + base_px * 0.012 * math.sin(k / 7.0)
            s90.append({"d": all_days[-90 + k], "c": round(float(px), 2)})
        monthly = []
        for i, ym in enumerate(months):
            px = base_px * (0.84 + 0.16 * (i / len(months)) + 0.08 * math.sin(i / 6.0))
            if i == len(months) - 1:
                px = base_px
            monthly.append({"ym": ym, "d": f"{ym}-25", "c": round(float(px), 2)})
        commodities.append({
            "symbol": sym, "name": name, "unit": unit, "status": "ok",
            "asof": all_days[-1], "start": all_days[0], "close": round(base_px, 2),
            "chg_20d": round(chg60 * 0.35, 2), "chg_60d": chg60, "chg_120d": chg120,
            "chg_250d": round(chg120 * 1.35, 2), "chg_ytd": round(chg120 * 1.15, 2),
            "pct_3y": 70.0 if chg60 >= 3 else (26.0 if chg60 <= -3 else 50.0),
            "pct_since_2018": 64.0 if chg60 >= 3 else (32.0 if chg60 <= -3 else 48.0),
            "industries": inds, "themes": [], "monthly": monthly, "recent_90": s90,
        })

    return {
        "fetched_at": datetime.now(CN).isoformat(timespec="seconds"),
        "note": "100% synthetic demo macro (9) & commodity futures (14) series (offline, deterministic).",
        "commodities": commodities,
        "macro": macro,
    }


def _build_seed_and_themes(companies: list[dict], ev_ids_by_card: dict[str, list[int]]):
    by_ind: dict[str, list[dict]] = {}
    for c in companies:
        by_ind.setdefault(c["industry"], []).append(c)

    card_templates = {
        "robotics": ("工业机器人（演示）：早期拐点低拥挤，象限由筑底跃迁", "值得深入",
                     "单季营收/盈利/毛利率同步改善，合同负债明显扩张，估值分位仍处于历史低位。",
                     "跟踪核心执行器与整机订单兑现节奏。", "若连续两期基本面扩散分回落或应收预警扩散。"),
        "cnc_tools": ("数控机床（演示）：设备更新共振，毛利稳步修复", "值得深入",
                      "下游高端制造资本开支企稳，五轴机床及主轴国产化率持续提升。",
                      "跟踪月度招标与合同负债 YoY。", "若制造业 PMI 回落且新增订单放缓。"),
        "energy_storage": ("储能系统（演示）：低估值拐点显现，关注海外订单", "值得深入",
                           "碳酸锂价格企稳叠加峰谷价差改善，头部系统集成商盈利修复。",
                           "跟踪海外项目交付与毛利率变化。", "若行业价格战重燃吞噬毛利。"),
        "spec_metals": ("特种金属（演示）：景气共振与商品期货同步走强", "继续观察",
                        "基本面扩散分高位运行，示范铜/铝/金/银期货 60 日同步走高，超额显著。",
                        "对照 SCU0 / SAL0 / SAU0 动量与拥挤度。", "若大宗价格高位破位或库存大幅累积。"),
        "shipping": ("集装箱航运（演示）：出口高景气带动运价与吞吐量", "继续观察",
                     "海关出口维持高增速，示范航运期货 SEC0 显著走强，龙头现金流充沛。",
                     "跟踪 SEC0 与周度吞吐量增速。", "若新船集中交付引发运价战。"),
        "optics": ("精密光学（演示）：终端规格升级驱动量价齐升", "继续观察",
                   "高端镜头与传感器渗透率抬升，订单饱满但估值分位渐近中高位。",
                   "跟踪核心客户出货指引与毛利率。", "若终端需求低于预期或竞争加剧。"),
        "med_devices": ("医疗器械（演示）：估值低位筑底，等待盈利拐点", "筑底核查",
                        "PE/PB 压缩至历史低分位，集采节奏趋稳，关注院端需求修复斜率。",
                        "等待单季盈利转正与 CFO 持续改善。", "若控费力度超预期或毛利率续降。"),
        "food_condiments": ("乳品调味（演示）：渠道去库尾声，高股息提供缓冲", "筑底核查",
                            "原材料成本平稳、分红率较高，仍待社零消费弹性进一步确认。",
                            "关注动销与社零同比修复。", "若终端持续折价促销压缩净利。"),
        "ai_comm": ("算力通信（演示）：预期先行，估值偏高需验证业绩", "预期先行",
                    "股价 120 日超额大幅领先，但当期基本面改善不均衡，谨防估值波动。",
                    "对照示范 ETF 900001 与龙头业绩兑现。", "若算力资本开支指引下修。"),
        "ind_software": ("行业软件（演示）：情绪领跑，关注商业化付费率", "预期先行",
                         "产业 AI 落地预期驱动股价先行，须重点跟踪续费率与合同负债。",
                         "核查政企招标落地与毛利率。", "若研发投入持续上升但营收不及预期。"),
        "regional_bank": ("区域银行（演示）：低利率环境下股息率具备韧性", "继续观察",
                          "信贷投放平稳、息差趋稳，在低利率环境中具备相对防御价值。",
                          "跟踪净息差、不良率与 M1-M2 剪刀差。", "若信用成本超预期抬升。"),
        "clean_power": ("清洁电力（演示）：现金流稳健，中性分化格局", "继续观察",
                        "装机规模稳步增长，电价与利用小时数波动有限，估值处于中枢附近。",
                        "跟踪利用小时数与绿证交易。", "若市场化电价显著承压。"),
    }

    comm_map = {
        "spec_metals": ["SCU0", "SAL0", "SAU0", "SAG0"],
        "shipping": ["SEC0"],
        "energy_storage": ["SLI0", "SSI0"],
        "clean_power": ["SPS0"],
        "cnc_tools": ["SRB0"],
        "theme_energy_cycle": ["SCU0", "SAU0", "SPS0"],
        "theme_smart_mfg": ["SCU0", "SRB0"],
    }
    macro_map = {
        "robotics": ["pmi", "industrial"],
        "cnc_tools": ["pmi", "industrial"],
        "energy_storage": ["ppi_cpi", "customs"],
        "spec_metals": ["ppi_cpi", "pmi"],
        "shipping": ["customs"],
        "optics": ["customs", "retail"],
        "med_devices": ["retail", "cpi"],
        "food_condiments": ["retail", "cpi"],
        "ai_comm": ["customs", "money"],
        "ind_software": ["money", "pmi"],
        "regional_bank": ["cgb_yield", "money"],
        "clean_power": ["cgb_yield", "industrial"],
    }
    etf_map = {
        "robotics": "900002",
        "cnc_tools": "900002",
        "spec_metals": "900003",
        "energy_storage": "900005",
        "shipping": "900006",
        "optics": "900007",
        "med_devices": "900004",
        "food_condiments": "900004",
        "ai_comm": "900001",
        "ind_software": "900001",
        "regional_bank": "900008",
        "clean_power": "900005",
    }

    cards = []
    recall_rules = {}
    extra_chains = {}
    for l1, l2, _prof, cid, tier, watched, names in INDUSTRIES:
        if not cid:
            continue
        ind = f"{l1}-{l2}"
        title, action, why_now, verify, inv = card_templates[cid]
        eids = ev_ids_by_card.get(cid, [])
        ev_items = []
        stances = ["support", "mixed", "counter", "context"]
        for k, eid in enumerate(eids[:3]):
            ev_items.append({
                "id": eid,
                "stance": stances[k % len(stances)],
                "stage": "演示线索",
                "note": f"{ind} 合成验证摘录 #{eid}（100% 虚构演示）。",
            })
        cards.append({
            "card_id": cid, "tier": tier, "industry": ind, "title": title,
            "action": action, "watched_demo": watched, "why_now": f"纯合成演示：{why_now}",
            "evidence": ev_items, "verify": verify, "invalidate": inv,
            "gap": "演示环境未接入真实高频产业数据库。",
        })
        recall_rules[cid] = {"include": [l2, names[0], names[1], names[2]], "exclude": ["扫地机器人", "奖牌"]}
        extra_chains[cid] = [{
            "upstream": f"{l2}核心原料 / 上游零部件",
            "downstream": f"{l2}整机与终端应用",
            "status": "演示假设",
            "hypothesis": f"{l2}景气传导假设：供需边际改善先体现于合同负债与单季毛利率。",
            "verify": verify,
            "invalidate": inv,
        }]

    for th in THEME_DEFS:
        recall_rules[th["theme_id"]] = {"include": [th["name"][:4], "演示", "订单", "景气"], "exclude": []}

    seed = {
        "schema_version": "1.0",
        "macro_context_ids": [1, 2, 3, 4],
        "multi_ind_leaders": {
            "DEMO.000016": ["能源材料-特种金属", "先进制造-工业机器人"],
            "DEMO.000026": ["智能终端-精密光学", "信息基建-算力通信"],
        },
        "commodity_anchors": comm_map,
        "macro_anchors": macro_map,
        "etf_bm_map": etf_map,
        "recall_rules": recall_rules,
        "extra_chains": extra_chains,
        "cards": cards,
    }
    return seed, {"themes": THEME_DEFS}


def _build_etf_and_filings(companies: list[dict], all_days: list[str]):
    months = sorted({d[:7] for d in all_days})
    etf_defs = [
        ("DEMO.ETF901", "900001", "算力通信示范ETF", ["信息基建-算力通信", "数字科技-行业软件"], ["theme_ai_infra"], 1.34, True),
        ("DEMO.ETF902", "900002", "工业机器人示范ETF", ["先进制造-工业机器人", "高端装备-数控机床"], ["theme_smart_mfg"], 1.15, True),
        ("DEMO.ETF903", "900003", "特种金属示范ETF", ["能源材料-特种金属"], ["theme_energy_cycle"], 1.28, True),
        ("DEMO.ETF904", "900004", "医疗消费示范ETF", ["医疗健康-医疗器械", "食品饮料-乳品调味"], ["theme_health_cons"], 0.91, True),
        ("DEMO.ETF905", "900005", "储能绿电示范ETF", ["新能源链-储能系统", "公用事业-清洁电力"], [], 1.09, False),
        ("DEMO.ETF906", "900006", "航运出海示范ETF", ["交运出海-集装箱航运"], [], 1.22, False),
        ("DEMO.ETF907", "900007", "精密光学示范ETF", ["智能终端-精密光学"], [], 1.18, False),
        ("DEMO.ETF908", "900008", "区域银行示范ETF", ["金融服务-区域银行"], [], 1.05, False),
    ]
    etf_bm = {"fetched_at": datetime.now(CN).isoformat(timespec="seconds"), "asof": all_days[-1], "source": "synthetic demo", "etfs": {}}
    etf_holdings = {"fetched_at": datetime.now(CN).isoformat(timespec="seconds"), "etfs": []}
    by_ind: dict[str, list[dict]] = {}
    for c in companies:
        by_ind.setdefault(c["industry"], []).append(c)

    for sym, code, name, inds, themes, mult, with_holdings in etf_defs:
        monthly = []
        for i, ym in enumerate(months):
            frac = i / max(1, len(months) - 1)
            px = round(1.0 + (mult - 1.0) * frac + 0.07 * math.sin(i / 5.0), 4)
            monthly.append({"ym": ym, "d": f"{ym}-25", "c": px})
        ret60 = round((mult - 1.0) * 42.0, 2)
        ret120 = round((mult - 1.0) * 80.0, 2)
        etf_bm["etfs"][code] = {
            "symbol": sym, "code": code, "name": name, "status": "ok",
            "start": all_days[0], "asof": all_days[-1], "close": monthly[-1]["c"],
            "ret_20d": round(ret60 * 0.3, 2), "ret_60d": ret60, "ret_120d": ret120,
            "ret_250d": round(ret120 * 1.25, 2), "industries": inds, "themes": themes, "monthly": monthly,
        }
        if with_holdings:
            mem = []
            for ind in inds:
                mem.extend(by_ind.get(ind, [])[:5])
            mem = mem[:10]
            weights = [13.2, 11.4, 9.8, 8.6, 7.5, 6.4, 5.5, 4.7, 4.1, 3.6]
            etf_holdings["etfs"].append({
                "code": code, "symbol": sym, "name": name, "status": "ok", "asof": "2026-09-30",
                "holdings": [{"rank": str(i + 1), "code": m["symbol"], "name": m["name"], "weight": f"{weights[i]:.1f}%"} for i, m in enumerate(mem)],
            })

    # 64+ synthetic filings covering all 12 watched leaders + dynamic filings for all 3 focus candidates
    filing_templates = [
        ("2026-10-28", "关于签署重大合同与产能扩建项目的公告（演示）", "扩产/订单", "pos"),
        ("2026-11-10", "关于发布四季度业绩预告同比增长的公告（演示）", "业绩/经营", "pos"),
        ("2026-11-14", "关于股份回购方案实施进展的公告（演示）", "回购/增持", "pos"),
        ("2026-12-08", "关于股东减持股份计划的风险提示公告（演示）", "减持/解禁", "warn"),
    ]
    focus_inds = {"基础化工-特种材料", "电力设备-特高压装备", "环保科技-工业水处理"}
    by_symbol = {}
    fid = 200001
    total_filings = 0
    dyn_count = 0
    fixed_count = 0
    for l1, l2, _prof, cid, _tier, _w, _names in INDUSTRIES:
        ind = f"{l1}-{l2}"
        is_focus = ind in focus_inds
        if not cid and not is_focus:
            continue
        leaders = by_ind[ind][:2 if is_focus else 1]
        for li, leader in enumerate(leaders):
            sym = leader["symbol"]
            filings = []
            for k, (dt, title, cat, pol) in enumerate(filing_templates):
                if not is_focus and k == 3 and (hash(ind) % 2 == 0):
                    pol, cat, title = "pos", "股权激励", "关于限制性股票激励计划授予完成的公告（演示）"
                # Add a mid-Dec update for focus industries & warn risk notices on leading industries
                if is_focus and k == 3:
                    dt, pol, cat, title = "2026-12-19", "pos", "扩产/订单", f"关于{l2}新签长期订单与产线投产的公告（演示）"
                if cid in ("ai_comm", "ind_software") and k == 2:
                    dt, pol, cat, title = "2026-12-16", "warn", "风险/监管", f"关于股票交易异常波动的风险提示公告（演示）"
                filings.append({
                    "id": str(fid), "date": dt, "title": f"{leader['name']}{title}",
                    "url": f"https://demo.example/filings/{fid}", "noise": False,
                    "category": cat, "polarity": pol,
                })
                fid += 1
                total_filings += 1
            if is_focus:
                dyn_count += 1
            else:
                fixed_count += 1
            by_symbol[sym] = {
                "symbol": sym, "name": leader["name"], "industry": ind,
                "org_id": f"demo_{sym.split('.')[1]}", "is_dynamic": is_focus,
                "total_45d": len(filings), "filings": sorted(filings, key=lambda x: x["date"], reverse=True),
            }

    cninfo = {
        "fetched_at": datetime.now(CN).isoformat(timespec="seconds"),
        "window": "2026-10-28~2026-12-25",
        "fixed_leaders_count": fixed_count,
        "dynamic_leaders_count": dyn_count,
        "dynamic_anomaly_industries": sorted(focus_inds),
        "leaders_count": len(by_symbol),
        "total_filings_45d": total_filings,
        "errors": [],
        "by_symbol": by_symbol,
    }
    return etf_bm, etf_holdings, cninfo


def _build_news_events(companies: list[dict]):
    events = []
    ev_ids_by_card: dict[str, list[int]] = {}
    eid = 1
    # 4 macro context events
    for pub, src, title in [
        ("2026-12-10", "示例央行动态源", "示范央行例会强调保持流动性合理充裕与融资成本低位（合成演示）"),
        ("2026-12-08", "示例宏观统计源", "示范制造业 PMI 连续扩张，出口景气回升（合成演示）"),
        ("2026-12-15", "示例产业新闻源", "大宗商品走势分化：金属偏强而能源化工承压（合成演示）"),
        ("2026-12-20", "示例宏观统计源", "示范社零同比温和修复，PPI-CPI 剪刀差走阔（合成演示）"),
    ]:
        events.append((eid, title, pub, f"{pub}T09:00:00+08:00", src))
        eid += 1

    # 7 synthetic events per industry across 18 industries = 126 + 4 = 130+ total events (spanning 2026-01 to 2026-12)
    months_seq = ["2026-02-18", "2026-04-22", "2026-06-19", "2026-08-25", "2026-10-29", "2026-11-12", "2026-12-21"]
    templates = [
        "{l2}龙头{n0}一季度产能利用率跟踪与需求回顾（合成演示）",
        "{l2}行业半年度业绩前瞻：{n1}订单稳步推进（合成演示）",
        "产业观察：{l2}核心环节毛利率变动与原料价差分析（合成演示）",
        "{n0}发布{l2}新技术路线验证进展，下游客户反馈积极（合成演示）",
        "政策简评：{l2}绿色制造与国产替代趋势持续深化（合成演示）",
        "{n2}披露{l2}新增大额订单及合同负债扩张提示（合成演示）",
        "市场焦点：{l2}四季度景气验证与估值拥挤度观察（合成演示）",
    ]
    by_ind: dict[str, list[dict]] = {}
    for c in companies:
        by_ind.setdefault(c["industry"], []).append(c)

    for idx_i, (l1, l2, _prof, cid, _tier, _w, names) in enumerate(INDUSTRIES):
        ind = f"{l1}-{l2}"
        card_eids = []
        for k in range(7):
            pub = months_seq[k]
            # Slight deterministic day offset across industries
            dt = date.fromisoformat(pub) + timedelta(days=(idx_i % 5) - 2)
            if dt > date.fromisoformat(FINAL_DATE):
                dt = date.fromisoformat(FINAL_DATE)
            pub_s = dt.isoformat()
            src = NEWS_SOURCE_NAMES[(idx_i + k) % len(NEWS_SOURCE_NAMES)]
            title = templates[k].format(l2=l2, n0=names[0], n1=names[1], n2=names[2])
            events.append((eid, title, pub_s, f"{pub_s}T10:30:00+08:00", src))
            if k >= 3:
                card_eids.append(eid)
            eid += 1
        if cid:
            ev_ids_by_card[cid] = card_eids
    return events, ev_ids_by_card


def _seed_memory_db(seed_path: Path, events: list[tuple], companies: list[dict]) -> None:
    bootstrap_from_seed(config.MEMORY_DB, seed_path)
    init_db(config.MEMORY_DB)
    ts = "2026-12-25T09:00:00+08:00"
    by_ind: dict[str, list[dict]] = {}
    for c in companies:
        by_ind.setdefault(c["industry"], []).append(c)

    with closing(sqlite3.connect(config.MEMORY_DB)) as db:
        db.executemany(
            """INSERT OR IGNORE INTO events_norm (
                id, dedup_key, legacy_event_id, version, title, url,
                published, first_seen, issuer, origin, source_name, tags, updated_at
            ) VALUES (?,?,?,1,?,?,?,?,?,?,?,?,?)""",
            [
                (eid, f"https://demo.example/news/{eid}", eid, title, f"https://demo.example/news/{eid}", pub, fs, org, org, org, "demo", ts)
                for eid, title, pub, fs, org in events
            ],
        )
        # Excerpts for curated evidence across core dossiers
        ex_rows = []
        for eid, title, pub, _fs, _org in events[:90]:
            if eid % 2 == 0:
                ex_rows.append((eid, f"https://demo.example/news/{eid}", f"sha_{eid}", pub, 1, f"纯合成示例摘录：{title}，核心指标与披露口径已按 PIT 对齐。", f"h_{eid}", "ok"))
        db.executemany(
            """INSERT OR IGNORE INTO event_evidence_norm (event_id, url, sha, seen, page, excerpt, excerpt_hash, status)
               VALUES (?,?,?,?,?,?,?,?)""",
            ex_rows,
        )

        # News source health: 4 healthy + 1 simulated HTTP 403 degraded source
        db.executemany(
            """INSERT INTO news_sources_health (
                source, status, http_status, last_attempt_at, last_success_at,
                last_fetched_count, last_new_count, last_error, consecutive_failures, total_runs, total_failures
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            [
                ("示例央行动态源", "ok", 200, ts, ts, 18, 4, "", 0, 12, 0),
                ("示例宏观统计源", "ok", 200, ts, ts, 26, 6, "", 0, 12, 0),
                ("示例产业新闻源", "ok", 200, ts, ts, 48, 12, "", 0, 12, 0),
                ("示例上市公司资讯源", "ok", 200, ts, ts, 38, 9, "", 0, 12, 0),
                ("示例监管公告源（模拟403）", "degraded_403", 403, ts, None, 0, 0, "HTTPError 403 Client Error: Forbidden (demo simulation)", 3, 12, 3),
            ],
        )

        # Seed prior live snapshot (2026-12-18) across all 18 industries
        prev_snaps = []
        for l1, l2, prof, _cid, _tier, _w, _names in INDUSTRIES:
            ind = f"{l1}-{l2}"
            pq = QUAD_PREV_LABELS[prof]
            prev_sc = 72.0 if "focus" in prof else (56.5 if prof == "inflect_strong" else 58.0)
            prev_snaps.append(("2026-12-18", "L2", ind, 6, prev_sc, 62.0, 68.0, 50.0, pq, 2.0, 4.0, 6.0, 20.0, 12.0, 16.0, "2026-12-18T16:00:00+08:00"))
        db.executemany(
            """INSERT INTO industry_snapshots (
                asof_date, level, industry, n_stocks, radar_score, fund_score, val_room,
                mom_score, quadrant, exc_60d, exc_120d, ret_120d, contr_liab_yoy_med,
                rev_med_pct, prof_med_pct, source_kind, recorded_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'live',?)""",
            prev_snaps,
        )

        # Seed prior anomaly_watch rows for the 3 focus candidates (so live_streak = 2!)
        for ind, sc, fs, vr, qd, cl in (
            ("基础化工-特种材料", 73.5, 86.0, 78.0, "早期拐点（低拥挤）", 28.0),
            ("电力设备-特高压装备", 71.2, 82.0, 74.0, "早期拐点（低拥挤）", 24.5),
            ("环保科技-工业水处理", 68.8, 84.0, 45.0, "景气共振（已启动）", 22.0),
        ):
            db.execute(
                """INSERT INTO anomaly_watch (
                    asof_date, industry, n_stocks, radar_score, fund_score, val_room,
                    quadrant, contr_liab_yoy_med, cap_ret_120d, dy_med,
                    rev_q_med_pct, prof_q_med_pct, reason, status, recorded_at
                ) VALUES ('2026-12-18', ?, 6, ?, ?, ?, ?, ?, 6.0, 2.8, 20.0, 26.0,
                          '多期连续在榜（合成演示）', 'new', '2026-12-18T16:00:00+08:00')""",
                (ind, sc, fs, vr, qd, cl),
            )

        # Pre-dismiss 1 unwatched industry (`轻工包装-纸制品`) -> populates `low_conf` / dismissed tier cleanly
        dismissed_meta = {
            "轻工包装-纸制品": {
                "note": "示例：一次性纸价脉冲已人工忽略，可执行 --restore-anomaly 恢复",
                "dismissed_at": "2026-12-20T10:00:00+08:00",
            }
        }
        db.execute(
            "INSERT INTO meta_config (key, value_json, updated_at) VALUES ('dismissed_anomalies', ?, ?) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
            (json.dumps(dismissed_meta, ensure_ascii=False), ts),
        )
        db.execute(
            """INSERT INTO anomaly_watch (
                asof_date, industry, n_stocks, radar_score, fund_score, val_room,
                quadrant, contr_liab_yoy_med, cap_ret_120d, dy_med,
                rev_q_med_pct, prof_q_med_pct, reason, status, recorded_at
            ) VALUES ('2026-12-18', '轻工包装-纸制品', 6, 63.0, 62.0, 60.0,
                      '早期拐点（低拥挤）', 12.0, 3.0, 2.4, 10.0, 12.0,
                      '一次性脉冲扰动', 'dismissed', '2026-12-18T16:00:00+08:00')"""
        )

        # Seed 12 matured pending post-hoc anchors across all 5 quadrants so sync settles them live
        matured_specs = [
            ("robotics", "先进制造-工业机器人", "2026-11-18", 30, "2026-12-18", "筑底观察（便宜未改善）", 56.5, "继续观察"),
            ("robotics", "先进制造-工业机器人", "2026-10-16", 60, "2026-12-15", "早期拐点（低拥挤）", 78.0, "值得深入"),
            ("cnc_tools", "高端装备-数控机床", "2026-11-12", 30, "2026-12-12", "早期拐点（低拥挤）", 74.0, "值得深入"),
            ("energy_storage", "新能源链-储能系统", "2026-11-05", 30, "2026-12-05", "早期拐点（低拥挤）", 71.0, "值得深入"),
            ("spec_metals", "能源材料-特种金属", "2026-11-10", 30, "2026-12-10", "景气共振（已启动）", 76.0, "继续观察"),
            ("spec_metals", "能源材料-特种金属", "2026-10-10", 60, "2026-12-09", "景气共振（已启动）", 72.0, "继续观察"),
            ("shipping", "交运出海-集装箱航运", "2026-11-08", 30, "2026-12-08", "景气共振（已启动）", 70.0, "继续观察"),
            ("med_devices", "医疗健康-医疗器械", "2026-11-02", 30, "2026-12-02", "筑底观察（便宜未改善）", 41.0, "筑底核查"),
            ("food_condiments", "食品饮料-乳品调味", "2026-10-20", 60, "2026-12-19", "筑底观察（便宜未改善）", 44.0, "筑底核查"),
            ("ai_comm", "信息基建-算力通信", "2026-11-14", 30, "2026-12-14", "预期先行（基本面未跟）", 32.0, "预期先行"),
            ("ind_software", "数字科技-行业软件", "2026-10-15", 60, "2026-12-14", "预期先行（基本面未跟）", 35.0, "预期先行"),
            ("regional_bank", "金融服务-区域银行", "2026-11-16", 30, "2026-12-16", "中性分化", 54.0, "继续观察"),
        ]
        for cid, ind, trig, h, due, qd, sc, act in matured_specs:
            syms = by_ind[ind]
            mv_json = json.dumps({syms[0]["symbol"]: 180.0, syms[1]["symbol"]: 140.0})
            ck = f"live_wk:{cid}:{trig}:{h}d"
            db.execute(
                """INSERT INTO post_hoc_checks (
                    check_key, card_id, industry, tier, anchor_kind, trigger_date,
                    horizon_days, due_date, trigger_quadrant, trigger_score,
                    trigger_action, trigger_summary, trigger_mv_json, status,
                    then_rev_med, then_prof_med
                ) VALUES (?,?,?,'core','weekly',?,?,?,?,?,?,?,?,'pending',10.0,12.0)""",
                (ck, cid, ind, trig, h, due, qd, sc, act, f"演示到期锚点 ({trig})", mv_json),
            )
        db.commit()


def generate_demo_dataset() -> dict:
    _reset_demo_outputs()
    rng = np.random.default_rng(20261228)
    companies = _build_companies()
    base_days_raw = _biz_days("2021-01-04", "2026-12-21")
    inc_days = _biz_days("2026-12-01", FINAL_DATE)
    all_days = sorted(set(base_days_raw[:-1]) | set(inc_days))
    assert base_days_raw[-2] == BASE_CUTOFF
    assert all_days[-1] == FINAL_DATE
    q_list = _quarter_dates(2020, 2026)

    b_ret = rng.normal(0.00018, 0.008, size=len(all_days))
    b_ret[-125:] = rng.normal(0.00015, 0.007, size=125)
    bench_curve = 3600.0 * np.cumprod(1.0 + b_ret)
    day_to_idx = {d: i for i, d in enumerate(all_days)}

    with closing(sqlite3.connect(config.BASE_MARKET_DB)) as bdb:
        bdb.executescript(
            """
            CREATE TABLE stock(symbol TEXT PRIMARY KEY, name TEXT, listed TEXT);
            CREATE TABLE market(symbol TEXT, trade_date TEXT, pre_close REAL, adj_factor REAL, pe_ttm REAL, pb_mrq REAL, suspended INTEGER, st INTEGER, PRIMARY KEY(symbol, trade_date));
            CREATE TABLE report(
                symbol TEXT, rpt_date TEXT, version INTEGER, rpt_type INTEGER, available TEXT,
                inc_oper REAL, net_prof_pcom_cut REAL, net_prof_pcom REAL, cost_oper REAL,
                invt REAL, acct_rcv REAL, net_cf_oper REAL, roe_weight_avg REAL, roic REAL,
                mny_cptl REAL, sht_ln REAL, lt_ln REAL, bnd_pay REAL, gw REAL, exp_rd REAL,
                pur_fix_intg_ast REAL, ttl_eqy_pcom REAL,
                PRIMARY KEY(symbol, rpt_date, version)
            );
            """
        )
        with closing(sqlite3.connect(config.EXTRA_LEADERS_DB)) as pdb:
            pdb.executescript(
                """
                CREATE TABLE stock(symbol TEXT PRIMARY KEY, name TEXT, topic TEXT, listed TEXT, fetched_at TEXT);
                CREATE TABLE market(symbol TEXT, trade_date TEXT, adj_close REAL, pe_ttm REAL, pb_mrq REAL, suspended INTEGER, PRIMARY KEY(symbol, trade_date));
                CREATE TABLE report(
                    symbol TEXT, rpt_date TEXT, version INTEGER, rpt_type INTEGER, available TEXT,
                    inc_oper REAL, net_prof_pcom_cut REAL, net_prof_pcom REAL, cost_oper REAL,
                    invt REAL, acct_rcv REAL, net_cf_oper REAL,
                    PRIMARY KEY(symbol, rpt_date, version)
                );
                """
            )
            with closing(sqlite3.connect(config.INC_DB)) as idb:
                idb.executescript(INC_SCHEMA_SQL)
                now_s = datetime.now(CN).isoformat(timespec="seconds")
                industries_map = {}
                extra_ind_map = {}
                qx_by_sym = {}
                patch_quality = {}

                idb.executemany(
                    "INSERT INTO index_daily (symbol, trade_date, close, fetched_at) VALUES (?,?,?,?)",
                    [(BENCHMARK_SYM, d, round(float(bench_curve[day_to_idx[d]]), 4), now_s) for d in inc_days],
                )

                for c in companies:
                    sym = c["symbol"]
                    adj_close, pe, pb = _generate_price_and_val_series(rng, all_days, c["profile"], c["member_idx"])
                    rpts, cl_latest, cl_yoy = _generate_reports_for_company(rng, sym, c["profile"], c["member_idx"], q_list)
                    tot_mv_yi = round(float(110.0 + (5 - c["member_idx"]) * 48.0 + rng.uniform(0, 35.0)), 1)
                    dy_ttm = round(float(4.1 if c["profile"] in ("neutral_a", "bottom_mid", "bottom_deep") else (3.1 if c["profile"].startswith(("inflect", "unwatched_focus")) else 1.4)), 2)
                    ps_ttm = round(float(2.0 if c["profile"].startswith(("inflect", "bottom", "unwatched_focus")) else 4.9), 2)
                    qx_by_sym[sym] = {
                        "tot_mv_yi": tot_mv_yi,
                        "tot_mv_jun_yi": round(tot_mv_yi * 0.94, 1),
                        "dy_ttm": dy_ttm,
                        "ps_ttm": ps_ttm,
                        "contr_liab_yi": round(float((cl_latest or 0.0) / 1e8), 2),
                        "contr_liab_rpt": "2026-09-30",
                        "contr_liab_yoy": cl_yoy,
                        "contr_liab_qoq": round((cl_yoy or 0.0) * 0.3, 1),
                    }
                    ind_entry = {
                        "vendor_name": c["name"],
                        "em_full": f"{c['l1']}-{c['l2']}-示范细分",
                        "em_l1": c["l1"],
                        "em_l2": c["l2"],
                        "em_l3": "示范细分",
                    }
                    if not c["is_extra"]:
                        industries_map[sym] = ind_entry
                        bdb.execute("INSERT INTO stock VALUES (?,?,?)", (sym, c["name"], c["listed"]))
                        mkt_rows = [
                            (sym, d, round(float(adj_close[max(0, day_to_idx.get(d, len(all_days) - 1) - 1)]), 4), 1.0,
                             round(float(pe[day_to_idx.get(d, len(all_days) - 1)]), 3),
                             round(float(pb[day_to_idx.get(d, len(all_days) - 1)]), 3), 0, 0)
                            for d in base_days_raw
                        ]
                        bdb.executemany("INSERT INTO market VALUES (?,?,?,?,?,?,?,?)", mkt_rows)
                        bdb.executemany(
                            "INSERT INTO report VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            [
                                (
                                    r["symbol"], r["rpt_date"], r["version"], r["rpt_type"], r["available"],
                                    r["inc_oper"], r["net_prof_pcom_cut"], r["net_prof_pcom"], r["cost_oper"],
                                    r["invt"], r["acct_rcv"], r["net_cf_oper"], r["roe_weight_avg"], r["roic"],
                                    r["mny_cptl"], r["sht_ln"], r["lt_ln"], r["bnd_pay"], r["gw"], r["exp_rd"],
                                    r["pur_fix_intg_ast"], r["ttl_eqy_pcom"],
                                )
                                for r in rpts
                            ],
                        )
                    else:
                        extra_ind_map[sym] = {**ind_entry, "origin_tag": "extra_leader"}
                        pdb.execute("INSERT INTO stock VALUES (?,?,?,?,?)", (sym, c["name"], c["l2"], c["listed"], now_s))
                        pdb.executemany(
                            "INSERT INTO market VALUES (?,?,?,?,?,?)",
                            [
                                (sym, d, round(float(adj_close[day_to_idx[d]]), 4), round(float(pe[day_to_idx[d]]), 3), round(float(pb[day_to_idx[d]]), 3), 0)
                                for d in base_days_raw[:-1]
                            ],
                        )
                        pdb.executemany(
                            "INSERT INTO report VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                            [
                                (
                                    r["symbol"], r["rpt_date"], r["version"], r["rpt_type"], r["available"],
                                    r["inc_oper"], r["net_prof_pcom_cut"], r["net_prof_pcom"], r["cost_oper"],
                                    r["invt"], r["acct_rcv"], r["net_cf_oper"],
                                )
                                for r in rpts
                            ],
                        )
                        patch_quality[sym] = dict(rpts[-1])

                    inc_scale = 0.5 if sym == "DEMO.000001" else 1.0
                    idb.executemany(
                        "INSERT INTO market_daily (symbol, trade_date, adj_close, volume, suspended, fetched_at) VALUES (?,?,?,?,0,?)",
                        [(sym, d, round(float(adj_close[day_to_idx[d]] * inc_scale), 4), 1000000.0, now_s) for d in inc_days],
                    )
                    idb.executemany(
                        "INSERT INTO valuation_daily (symbol, trade_date, pe_ttm, pb_mrq, dy_ttm, ps_ttm, tot_mv, a_mv_ex_ltd, fetched_at) VALUES (?,?,?,?,?,?,?,?,?)",
                        [
                            (sym, d, round(float(pe[day_to_idx[d]]), 3), round(float(pb[day_to_idx[d]]), 3), dy_ttm, ps_ttm, tot_mv_yi * 1e8, tot_mv_yi * 0.9 * 1e8, now_s)
                            for d in inc_days if d >= BASE_CUTOFF
                        ],
                    )

                for k, v in (("schema_version", "1.0"), ("latest_trade_date", FINAL_DATE), ("last_run_at", now_s)):
                    idb.execute("INSERT INTO meta (key, value, updated_at) VALUES (?,?,?)", (k, v, now_s))
                idb.commit()
            pdb.commit()
        bdb.commit()

    now_iso_s = datetime.now(CN).isoformat(timespec="seconds")
    config.INDUSTRIES_JSON.write_text(
        json.dumps({"schema_version": "1.0", "is_demo": True, "source": "synthetic demo", "fetched_at": now_iso_s, "industries": industries_map}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    config.EXTRA_INDUSTRIES_JSON.write_text(
        json.dumps({"schema_version": "1.0", "is_demo": True, "fetched_at": now_iso_s, "industries": extra_ind_map}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    config.BENCHMARKS_JSON.write_text(
        json.dumps({
            "schema_version": "1.0", "source": "synthetic demo", "fetched_at": now_iso_s,
            "primary_index": BENCHMARK_SYM, "start_date": all_days[0], "end_date": BASE_CUTOFF,
            "indices": {BENCHMARK_SYM: {"series": [{"d": d, "c": round(float(bench_curve[day_to_idx[d]]), 4)} for d in base_days_raw[:-1]]}},
        }, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    config.QUALITY_JSON.write_text(
        json.dumps({
            "fetched_at": now_iso_s, "asof": BASE_CUTOFF, "jun_asof": "2026-06-30",
            "total_symbols": len(companies),
            "coverage": {"tot_mv": len(companies), "contr_liab_yoy": len(companies), "dy_ttm": len(companies)},
            "by_symbol": qx_by_sym, "patch_quality": patch_quality,
        }, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    config.MACRO_JSON.write_text(json.dumps(_build_macro_and_commodities(rng, all_days), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    events, ev_ids_by_card = _build_news_events(companies)
    seed, themes_cfg = _build_seed_and_themes(companies, ev_ids_by_card)
    seed_path = DEMO_DATA_ROOT / "theses_seed.json"
    seed_path.write_text(json.dumps(seed, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    config.THEMES_CONFIG_JSON.write_text(json.dumps(themes_cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    etf_bm, etf_holdings, cninfo = _build_etf_and_filings(companies, all_days)
    config.ETF_BM_JSON.write_text(json.dumps(etf_bm, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    config.ETF_JSON.write_text(json.dumps(etf_holdings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    config.CNINFO_JSON.write_text(json.dumps(cninfo, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    _seed_memory_db(seed_path, events, companies)
    return {
        "companies": len(companies),
        "industries": len(INDUSTRIES),
        "news_events": len(events),
        "filings": cninfo["total_filings_45d"],
        "price_asof": FINAL_DATE,
    }


def main():
    res = generate_demo_dataset()
    print(f"Generated synthetic demo dataset under {config.DATA_DIR}: {res}")


if __name__ == "__main__":
    main()
