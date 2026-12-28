# Industry Radar

[![CI](https://github.com/sonnywat/industry-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/sonnywat/industry-radar/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-0f5c4d.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-1f4e8c.svg)](requirements.txt)

**一个我从未关注过的行业发生了重要变化，我怎样才能及时发现？**

这是我做 Industry Radar 的初衷。当一个陌生行业开始频繁出现在新闻里，我想弄清楚几个问题。变化从什么时候开始？哪些企业真正受益？股价又提前反映了多少？

Industry Radar 是一个可以在本地运行的个人行业研究工具。我用它横向比较行业的经营表现、估值和股价走势，把值得追踪的线索写进研究档案。几个月后再翻回来，看看当初的判断有哪些得到了验证，哪些需要修正。

项目仍在探索中。欢迎看看[我们想一起探讨的五个问题](#开放讨论)，也欢迎分享你在行业研究中的经验和困惑。

[页面预览](#页面预览) · [快速体验](#快速体验) · [研究方法与局限](#研究方法与局限) · [接入自己的数据](#数据源适配与挂载自有数据库)

> 本项目仅供学习和研究，不提供投资建议。程序不查询券商账户、持仓或资金，不执行交易，也不安装后台服务或计划任务。

## 页面预览

下面四张截图展示了工作台接入真实数据后的效果。行业评分、分组和对比图由本项目计算生成，数据来源见[数据源与接入说明](#数据源适配与挂载自有数据库)。**[在线演示](https://sonnywat.github.io/industry-radar/) 和本地 `--demo` 使用合成数据**，行业、公司和数值与截图不同。

**1. 从宏观环境看行业。** 首页把利率、物价、外贸和商品价格走势放在一起，列出与当前宏观条件相符的行业，供进一步核查。

![首页的宏观指标、商品价格走势和行业卡片](docs/assets/preview_dashboard.png)

**2. 横向比较行业。** 每个气泡代表一个二级行业。纵轴是基本面扩散分，横轴可以在估值空间和 120 日超额收益之间切换，气泡大小代表总市值。

![行业雷达中的基本面扩散分与估值空间](docs/assets/preview_radar.png)

**3. 查看行业档案。** 以半导体为例，可以切换累计和单季财务数据，对照相对沪深 300 的表现与历史估值分位，再查阅成分公司、公告和产业链假设。

![半导体行业档案中的经营表现、相对净值与估值分位](docs/assets/preview_dossier.png)

**4. 回看当时的判断。** 对比两次快照，查看哪些行业换了象限，再按观察期限查看后续经营数据和相对收益。页面上的新闻源状态来自最近一次采集记录。

![判断日志中的行业变化和历史复盘统计](docs/assets/preview_memory_discovery.png)

## 研究方法与局限

**哪些行业值得多看一眼？** 雷达按基本面扩散分（55%）、估值空间（30%）和相对动量（15%）给行业排序。基本面扩散分衡量行业内有多少家公司出现营收增长、盈利改善、毛利率提高等现象。未入档行业也参与筛选，候选分档主要看量化条件和历史表现。相关新闻与公告供人工核查，没有新消息的行业也可能成为重点候选。

**怎样跟踪一条判断？** 把候选加入档案后，可以写下看好它的理由、要验证的指标，以及什么情况会推翻判断。SQLite 保存行业快照、研究假设、修订和笔记。系统按周及象限、行动或版本变化记录观察起点，到期后对照市场表现和可用的基本面快照。研究者仍需判断原来的逻辑是否成立。

**怎样理解历史回放？** 项目尝试按当时可获得的信息做比较（Point-in-Time，PIT）。财报按 `available` 过滤，使用 `version=101` 的原始版本。新闻事件复盘在发布日期与首次采集日都可用时取较晚者，法定公告则按披露日计算。追溯补采的公告可能早于系统实际发现它的时间。

阅读图表时，有三点尤其值得留意。

- **“早期拐点”是筛选标签。** 当前规则看基本面水平、估值和相对涨幅，没有要求经营趋势已经从下降转为上升。比如，股价下跌带来的估值变化也可能让行业进入这个象限。
- **基础样本仍有选择偏差。** 截图中标为“无偏基础”的样本只剔除了后补的龙头。基础池本身由较晚时点的财务筛选产生，行业分类也没有逐期还原。跨行业主题的历史截点目前沿用了当前评分，不能据此判断当时的排名。
- **复盘结果需要对照。** 历史回放和实际记录后持续跟踪的判断要分开看。事件发生后的涨跌无法单独证明因果关系，现有样本也不足以说明综合评分能稳定优于简单的估值排序。

## 快速体验

下载仓库后，可以直接用浏览器打开 [`docs/index.html`](docs/index.html) 查看合成演示。也可以用 Python 3.11 或更高版本在本地重新生成。安装依赖后，演示可离线运行，无需行情账号或密钥。

```bash
git clone https://github.com/sonnywat/industry-radar.git
cd industry-radar
pip install -r requirements.txt
python -B run.py --demo --open
```

`--demo` 跳过本机 `.env`，在 `demo/data_demo/` 和 `demo/dist_demo/` 中重建演示数据与输出，并更新 `docs/index.html`。重跑会重置演示中的手工修改。生成后可打开交互式工作台 `demo/dist_demo/index.html` 或阅读研究速览 `demo/dist_demo/brief_latest.md`。

在 Windows 上，也可以双击根目录的 `双击启动IndustryRadar.cmd`，选择 `[4] 隔离 Demo`。

### 试着追踪一个陌生行业

演示使用固定随机种子，包含 18 个虚拟二级行业和 108 家虚拟公司，其中 12 个行业已有研究档案，另有 4 个跨行业主题。可先查看“先进制造-工业机器人”从“筑底观察”进入“早期拐点”时哪些指标发生了变化，再到未入档候选中找到“基础化工-特种材料”，检查新闻和公告能否支持继续跟踪的判断。

<details>
<summary>查看演示数据的范围</summary>

- 90 家基础样本公司和 18 家扩展龙头，虚拟代码从 `DEMO.000001` 到 `DEMO.000108`。
- 6 个未入档行业，涵盖 3 个重点候选、2 个早期观察和 1 个已忽略的例子。
- 14 个商品期货、9 项宏观指标、8 只 ETF 基准，其中 4 只附前十大持仓。
- 130 条合成新闻、60 多份合成公告，并模拟一个返回 HTTP 403 的新闻源。

</details>

想把“基础化工-特种材料”加入长期档案，可以在首次运行 `--demo` 后执行下面的命令。这里用 `IRA_DEMO_MODE=1` 指向隔离的演示库。

```powershell
# PowerShell
$env:IRA_DEMO_MODE="1"
python -B -m ira.research_memory --promote-industry "基础化工-特种材料" --card-id spec_materials --action "值得深入" --note "连续两期低拥挤拐点"
python -B run.py
```

```bash
# macOS / Linux
IRA_DEMO_MODE=1 python -B -m ira.research_memory --promote-industry "基础化工-特种材料" --card-id spec_materials --action "值得深入" --note "连续两期低拥挤拐点"
IRA_DEMO_MODE=1 python -B run.py
```

重新打开 `demo/dist_demo/index.html`，`基础化工-特种材料` 会自动出现在主档案墙（「主动晋升」筛选标签）并加入后验跟踪队列，所有历史快照完整保留。如需恢复原始演示状态，重跑 `python -B run.py --demo` 即可。

---

## 数据源适配与挂载自有数据库

本地研究模式需要自行准备有权使用的数据。参考 [.env.example](.env.example) 配置数据库路径后，用 `python -B run.py` 离线重建。配置好数据接口后，才可用 `python -B run.py --online` 联网更新。

- 我在本地通过 [adapters/gm_adapter.py](adapters/gm_adapter.py) 对接**东财掘金（`gm.api`）只读接口**（不接账户、不查持仓/资金、不下单撤单，仅读取公开行情、估值与 `101` 原版财报，原始商业数据不随仓库分发）。
- 自备数据库的最小表结构（`base_market.sqlite3` 的 `stock` / `market` / `report` 表及 `available` PIT 口径、`industries.json`、`benchmarks.json`）与 **AkShare / BaoStock / Tushare / `gm.api`** 接入说明见 [adapters/README.md](adapters/README.md)。
- `ira/fetch_macro_commodities.py` 提供公开只读抓取参考（可选依赖 `requests`），并支持通过 `data/futures_specs.json` 自定义映射。
- 要采集 RSS / Atom 新闻，请编辑 `config/sources_config.json`（默认全部 `enabled: false`），将合规可访问的公开订阅地址填入后运行 `python -B -m ira.fetch_news_incremental`，内置 URL 规范化去重与 HTTP 403/429 降级隔离。
- 初始研究档案可参考 [config/theses_seed.example.json](config/theses_seed.example.json)，复制为 `data/theses_seed.json`（已被 `.gitignore` 忽略）按需编辑。

---

## 目录结构

```text
industry-radar/
├── run.py                        # 统一启动入口（CLI 参数模式 + --menu 交互菜单）
├── 双击启动IndustryRadar.cmd     # Windows 双击启动器（纯 ASCII + CRLF，自动查找 Python）
├── README.md                     # 中文主文档
├── LICENSE                       # MIT 协议
├── requirements.txt              # 精简依赖清单
├── .env.example                  # 环境变量与本地库挂载模板
├── .gitignore                    # 忽略 data/*、demo/data_demo/、dist/、demo/dist_demo/、.env
├── ira/                          # 核心研究引擎包
│   ├── __init__.py
│   ├── config.py                 # 统一路径与 IRA_DEMO_MODE 严格隔离配置
│   ├── refresh.py                # 离线 / Demo / 在线编排器
│   ├── industry_radar.py         # PIT 跨行业雷达、单季财务、复权拼接、双口径回放与消融
│   ├── news_link.py              # 研究档案 ↔ 新闻池 / 公告 / ETF / 宏观锚点联动
│   ├── research_memory.py        # SQLite 长期记忆、后验评估、催化归因、主动发现与 CLI
│   ├── build_app.py              # 生成自包含单文件 HTML (dist/ 或 demo/dist_demo/ 与 docs/)
│   ├── export_brief.py           # 生成 Markdown 研究速览 (brief_latest.md)
│   ├── fetch_news_incremental.py # 独立 RSS/Atom 增量采集与来源健康降级
│   ├── fetch_evidence.py         # 网页摘录提取、公告分类与动态 Top-N 异动龙头选择
│   └── fetch_macro_commodities.py # 公开宏观统计与商品期货连续合约采集
├── web/
│   └── index.html                # 离线单文件前端模板（A 股红涨绿跌配色）
├── demo/
│   └── generate_demo_data.py     # 100% 合成离线演示数据集生成器（18 行业 / 108 标的）
├── config/
│   ├── sources_config.json       # 公开 RSS/Atom 源配置示例模板
│   └── theses_seed.example.json  # 脱敏研究档案种子 Schema 示例
├── adapters/
│   ├── __init__.py
│   ├── gm_adapter.py             # 可选只读东财掘金 gm.api 增量适配器
│   └── README.md                 # AkShare / BaoStock / Tushare / gm.api 接入说明
├── tests/
│   ├── test_core.py              # 核心算法、PIT、隔离防误删与 Demo E2E 单元测试
│   └── verify_and_ui.py          # 数据不变量校验 + 可选 Playwright 双宽(1280/390)检查
├── .github/workflows/ci.yml      # GitHub Actions 自动 Demo 构建与单元测试
└── docs/
    ├── ARCHITECTURE.md           # 架构数据流与 SQLite 表结构文档
    ├── index.html                # Demo 模式产出的静态单文件页面（GitHub Pages 就绪）
    └── assets/                   # README 展示截图（preview_*.png）
```

---

## 常用命令

```bash
# 1. 一键生成纯合成演示数据 + 全离线管线 + 单测 + docs/index.html（可选 --open）
python -B run.py --demo

# 2. 基于本地已有 data/ 纯离线重建（不覆盖手工晋升的档案或笔记）
python -B run.py

# 3. 单独运行单元测试
python -B -m unittest tests/test_core.py

# 4. 可选：安装 Playwright 后运行 1280 / 390 双宽零报错、零横向溢出检查
pip install playwright && playwright install chromium
python -B -m tests.verify_and_ui --demo --html docs/index.html

# 5. 无代码档案生命周期管理
python -B -m ira.research_memory --promote-industry "一级-二级" --card-id slug_name --action "值得深入"
python -B -m ira.research_memory --archive-thesis slug_name --note "逻辑证伪归档，保留历史"
python -B -m ira.research_memory --dismiss-anomaly "一级-二级" --note "已知干扰，暂不占榜"
python -B -m ira.research_memory --restore-anomaly "一级-二级"
python -B -m ira.research_memory --update-thesis robotics --action "高优先级跟踪" --note "更新理由"
python -B -m ira.research_memory --import-journal my_judgments.json
```

---

## 开放讨论

做这个项目时，我遇到了一些问题，想和大家一起交流探讨。这里先列出五个，抛砖引玉。讨论不限于这些话题，你在研究或使用工具时遇到的其他问题，也欢迎提出来一起聊。

### 1. 怎样在财报确认之前发现行业景气拐点？

看到产品涨价、库存下降，怎么判断是终端需求回暖、上游暂时停产，还是经销商在补库存？在你熟悉的行业里，订单、产销率、开工率和上下游资本开支中，哪些指标通常最先变化？哪些看起来很有用，却经常发出错误信号？

### 2. 在 A 股，行业景气拐点和股价拐点为什么会错位？

有时政策刚公布，相关板块就已经上涨。几个月后订单和利润兑现，股价反而回落。也有些行业经营持续改善，股价却迟迟没有反应。

个人投资者该怎样把政策预期、突发消息、资金偏好和题材炒作带来的投机情绪，放进产业研究的时间线里？如果把时间拨回公告发布当天，我们能用哪些当时看得到的证据，判断股价已经反映了多少增长预期？

### 3. 面对海量信息，怎样让 AI 帮我们提高判断质量？

一项扩产计划可能出现在政策文件、公司公告、新闻和十几份研报里。AI 能否把同源转述合并，保留原文和时间，分清哪些是计划、哪些已经开工、哪些已经带来订单，再把它们整理成可持续更新的行业档案？

当新消息与原有判断冲突时，怎样让 AI 主动找出反证，指出哪条假设需要重审、还缺什么数据？如果让两组人分别阅读原始材料和 AI 整理的档案，怎么衡量哪一组更早发现风险、误判更少？

### 4. 个人投资者怎样低成本地建立长期投研数据库？

如果从今天开始积累财报、行情、产业和政策数据，哪些公开来源适合长期使用？遇到财报更正、行业分类调整或数据源中断时，怎样保留旧版本和缺失记录，让几年后的自己仍能还原当时知道什么、还不知道什么？

### 5. 怎样验证一套研究方法是否真的有效？

如果看好的行业后来涨了，但预期中的订单并没有兑现，同期大多数行业也都上涨，这次判断该怎么算？

除了收益和回撤，能否同时记录发现变化的提前量、经营预期的兑现情况、误报和漏掉的机会？在每周只能深入研究几个行业的条件下，怎样比较综合评分、简单估值排序和自己原来的研究方法？

欢迎在 GitHub Discussions 或 [Issues](https://github.com/sonnywat/industry-radar/issues) 交流。尤其欢迎分享一次具体经历。**当时你看到了什么，做出了什么判断，后来哪条证据让你改变了想法？**

---

## 设计灵感与致谢

以下开源项目为行业回放、新闻筛选和数据接入提供了参考。

- **[Zipline Reloaded](https://github.com/stefan-jansen/zipline-reloaded)**（Apache-2.0） — 按历史时点组织数据、减少未来信息影响的设计思路。
- **[AIHOT](https://github.com/KKKKhazix/AIHOT)**（MIT） — 新闻去重、时间衰减、同源仅计一次与报道价值分层的信息筛选思路。
- **[AKShare](https://github.com/akfamily/akshare)**（MIT） — 行业分类口径解耦思路，以及为本地免费挂载行情与财报提供的开源数据生态。

---

## 开源协议

项目代码采用 [MIT License](LICENSE)。第三方数据的使用和公开展示须遵守相应数据源的授权条款。
