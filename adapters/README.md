# 数据源适配器与自有数据库挂载指南（`adapters/`）

本框架的核心雷达、研究记忆、发现引擎、后验闭环与前端工作台完全与底层数据源解耦。**一套代码支持双模式运行**：
- **开源演示模式**（`python -B run.py --demo`）：强制启用 `IRA_DEMO_MODE=1`，**跳过 `.env`**，严格在隔离目录 `demo/data_demo/` 与 `demo/dist_demo/` 内生成纯合成数据，并输出 `docs/index.html`，绝不触碰真实数据库。
- **本地真实研究模式**（`python -B run.py` / `--online`）：读取 `.env` 挂载你自己的本地 SQLite / JSON 数据库。

> **合规提示**：作者本地实盘研究默认通过 [gm_adapter.py](gm_adapter.py) 对接**东财掘金（`gm.api`）只读接口**（不接账户、不查持仓/资金、不下单撤单，仅读取行情、估值与 `101` 原版财报）。第三方原始商业数据严禁提交至公开仓库（`.gitignore` 已默认忽略 `data/`、`demo/data_demo/`、`dist/`、`demo/dist_demo/` 与 `.env`）。

---

## 一、最小标准 Schema（挂载自有数据库）

无论使用 **AkShare**、**BaoStock**、**Tushare**、**东财掘金 `gm.api`** 还是自有研究库，只要按以下最小字段落盘并在 `.env` 中指定路径即可跑通全部功能：

### 1. `base_market.sqlite3`（环境变量：`BASE_MARKET_DB`）

**表 `stock`**：基础样本池名录

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | :---: | --- |
| `symbol` | `TEXT PRIMARY KEY` | 是 | 标的唯一代码（如 `SHSE.600000` / `SZSE.000001`） |
| `name` | `TEXT` | 是 | 公司简称 |
| `listed` | `TEXT` | 是 | 上市日期（`YYYY-MM-DD`） |

**表 `market`**：日频行情与估值（`adj_close[t-1] = pre_close[t] * adj_factor[t]`）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | :---: | --- |
| `symbol` | `TEXT` | 是 | 标的代码（与 `trade_date` 组成联合主键） |
| `trade_date` | `TEXT` | 是 | 交易日（`YYYY-MM-DD`） |
| `pre_close` | `REAL` | 是 | 当日昨收价（用于复权对齐） |
| `adj_factor` | `REAL` | 是 | 对应后复权因子 |
| `pe_ttm` | `REAL` | 建议 | 滚动市盈率（`>0` 参与历史分位） |
| `pb_mrq` | `REAL` | 建议 | 最新市净率（`>0` 参与历史分位） |
| `suspended` | `INTEGER` | 是 | `0`=正常交易，`1`=停牌 |
| `st` | `INTEGER` | 建议 | `0`=非 ST，`1`=ST |

**表 `report`**：严格 PIT 定期财报（强烈建议保留 `version=101` 原始版）

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | :---: | --- |
| `symbol` | `TEXT` | 是 | 标的代码（联合主键之一） |
| `rpt_date` | `TEXT` | 是 | 报告期（`YYYY-03-31` / `06-30` / `09-30` / `12-31`） |
| `version` | `INTEGER` | 是 | `101`=原始披露未重述版（雷达默认读取 `version=101`） |
| `rpt_type` | `INTEGER` | 是 | `1`=Q1，`6`=H1，`9`=Q3，`12`=年报（用于计算单季拆解） |
| `available` | `TEXT` | **极关键** | **各报表最晚真实披露日（`YYYY-MM-DD`）**；历史截点严格按 `available <= asof_date` 准入，杜绝未来函数 |
| `inc_oper` | `REAL` | 是 | 累计营业收入 |
| `cost_oper` | `REAL` | 是 | 累计营业成本（用于毛利率变化） |
| `net_prof_pcom_cut` | `REAL` | 建议 | 扣非归母净利润（优先使用） |
| `net_prof_pcom` | `REAL` | 是 | 归母净利润（扣非缺失时回退） |
| `invt` / `acct_rcv` | `REAL` | 建议 | 存货 / 应收账款（用于营运资本风险预警） |
| `net_cf_oper` | `REAL` | 是 | 经营活动现金流量净额 |
| `roe_weight_avg` / `roic` | `REAL` | 可选 | 加权 ROE / ROIC |
| `mny_cptl` / `sht_ln` / `lt_ln` / `bnd_pay` | `REAL` | 可选 | 货币资金 / 短期借款 / 长期借款 / 应付债券（净现金比率） |
| `gw` / `exp_rd` / `pur_fix_intg_ast` / `ttl_eqy_pcom` | `REAL` | 可选 | 商誉 / 研发费用 / 资本开支 / 归母净资产（排雷与自由现金流） |

### 2. `industries.json`（环境变量：`INDUSTRIES_JSON`）

```json
{
  "schema_version": "1.0",
  "fetched_at": "2026-12-28T09:00:00+08:00",
  "industries": {
    "SHSE.600000": {
      "vendor_name": "示例公司",
      "em_l1": "一级行业",
      "em_l2": "二级行业",
      "em_full": "一级行业-二级行业-细分行业"
    }
  }
}
```

### 3. `benchmarks.json`（环境变量：`BENCHMARKS_JSON`）

```json
{
  "schema_version": "1.0",
  "primary_index": "SHSE.000300",
  "indices": {
    "SHSE.000300": {
      "series": [
        { "d": "2026-12-17", "c": 3980.12 },
        { "d": "2026-12-18", "c": 3990.70 }
      ]
    }
  }
}
```

### 4. 可选扩展文件

| 文件 / 环境变量 | 用途 |
| --- | --- |
| `incremental_market.sqlite3` (`INCREMENTAL_MARKET_DB`) | 增量日线（`market_daily` / `index_daily` / `valuation_daily` / `report` / `contr_liab_base` / `etf_daily`），自动按重叠交易日复权比值平滑外推 |
| `extra_leaders.sqlite3` (`EXTRA_LEADERS_DB`) + `extra_industries.json` | 可选补录龙头池（`market` 表直接存 `adj_close`），用于「无偏基础池 vs 全量扩展」双口径回放消融 |
| `quality_extras.json` | 市值、股息率、PS 与合同负债 YoY/QoQ 扩展字段 |
| `themes_config.json` (`THEMES_CONFIG_JSON`) | 跨子树主题篮子定义 |
| `etf_specs.json` / `filing_targets.json` | 自定义跟踪 ETF 与法定公告龙头列表 |

运行 `python -B -m demo.generate_demo_data` 可直接在 `demo/data_demo/` 下查看一份完全符合上述 Schema 的 108 家虚拟标的样本。

---

## 二、常见数据源接入示例

### 1. 通过 `.env` 挂载自有库

复制根目录 `.env.example` 为 `.env`：

```dotenv
BASE_MARKET_DB=/path/to/your/base_market.sqlite3
INDUSTRIES_JSON=/path/to/your/industries.json
BENCHMARKS_JSON=/path/to/your/benchmarks.json
INCREMENTAL_MARKET_DB=/path/to/your/incremental_market.sqlite3
RESEARCH_MEMORY_DB=/path/to/your/research_memory.sqlite3
THESES_SEED_PATH=/path/to/your/theses_seed.json
```

配置后直接运行 `python -B run.py` 即可纯离线构建。即便本机存在 `.env`，随时运行 `python -B run.py --demo` 也会强制进入 `demo/data_demo/` 隔离模式，绝不会读取或覆盖 `.env` 指向的真实文件。

### 2. AkShare（免费公开接口）

```python
# pip install akshare
import akshare as ak
df = ak.stock_zh_a_hist(symbol="000001", period="daily", start_date="20261201", adjust="hfq")
# 写入 incremental_market.sqlite3 的 market_daily 表，并在财报采集时自行存档首次披露日作为 available
```

### 3. BaoStock / Tushare

- **BaoStock**：`bs.query_history_k_data_plus(..., adjustflag="1")` 拉取后复权日线，`query_profit_data` / `query_balance_data` 含 `pubDate` 字段可直接映射到 `report.available`。
- **Tushare**：`pro.daily` + `pro.adj_factor` + `pro.daily_basic` 对应行情与估值，`pro.income` / `pro.balancesheet` / `pro.cashflow` 过滤 `update_flag == '0'` 并取最晚 `f_ann_date` 作为 `available`（避免重述前视偏差）。

### 4. 东财掘金 `gm.api`（作者本地默认只读适配器：`adapters/gm_adapter.py`）

1. 在独立 Python 环境（如 Conda）中安装 `gm`；
2. 在 `.env` 中配置：
   ```dotenv
   GM_PYTHON=/path/to/python-with-gm
   GM_TOKEN=your_read_only_token
   # Windows 用户也可改用 GM_CRED_TARGET 指向本机 Windows 凭据管理器条目名，避免明文落盘
   ```
3. 运行 `python -B -m adapters.gm_adapter --skip-macro` 或 `python -B run.py --online`。
