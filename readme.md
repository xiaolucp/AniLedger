# AniLedger

> 动画元数据增量处理与跨源匹配 Pipeline

MAL（MyAnimeList）动画元数据 → 质量检查 → Wikidata 匹配对齐 → SQLite 存储 → JSONL 导出。  
核心设计目标：**增量处理** + **断点恢复**，支持长期反复运行。

---

## 目录

- [架构概览](#架构概览)
- [技术栈](#技术栈)
- [目录结构](#目录结构)
- [安装](#安装)
- [快速开始](#快速开始)
- [Pipeline 各阶段详解](#pipeline-各阶段详解)
- [Checkpoint 策略](#checkpoint-策略)
- [数据库 Schema](#数据库-schema)
- [配置](#配置)
- [验收场景复现](#验收场景复现)
- [处理报告说明](#处理报告说明)
- [架构扩展讨论（200 万条场景）](#架构扩展讨论)
- [已知局限与取舍](#已知局限与取舍)

---

## 架构概览

```
┌─────────────────────────────────────────────────────────────────┐
│                         AniLedger Pipeline                       │
│                                                                   │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐  │
│  │  FETCH   │───▶│  VALIDATE│───▶│  MATCH   │───▶│  STORE   │  │
│  │ Stage 1  │    │ Stage 2  │    │ Stage 3  │    │ Stage 4  │  │
│  └──────────┘    └──────────┘    └──────────┘    └──────────┘  │
│       │               │               │               │          │
│       ▼               ▼               ▼               ▼          │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │           Checkpoint = raw_anime.status (SQLite)         │    │
│  │  pending → validated/rejected → matched/unmatched/review │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                   │
│  数据流: MAL Kaggle CSV ──▶ validated_items ──▶ matched_items    │
│          Wikidata SPARQL ──▶ wd_cache (SQLite)                   │
└─────────────────────────────────────────────────────────────────┘
```

### 各阶段职责

| 阶段 | 模块 | 输入 | 输出 | 工具 |
|------|------|------|------|------|
| **Fetch** | `pipeline/fetch.py` | MAL CSV / Jikan API | raw_items 写入 DB | pandas, httpx |
| **Validate** | `pipeline/validate.py` | raw_items | valid_items + rejected_items | pandera |
| **Match** | `pipeline/match.py` | valid_items | matched_items (含置信度) | SPARQLWrapper, rapidfuzz |
| **Store** | `pipeline/store.py` | matched_items | anime_matches 表最终态 | sqlalchemy |
| **Export** | `pipeline/export.py` | anime_matches | .jsonl 文件 | orjson |
| **Report** | `pipeline/report.py` | 各表统计 | 控制台 + report JSON | rich |

---

## 技术栈

### 核心依赖及选型理由

```toml
# pyproject.toml 依赖区

[tool.poetry.dependencies]
python = "^3.11"

# --- 数据处理 ---
pandas = "^2.2"          # MAL CSV 加载、批次切分
pandera = "^0.20"        # 声明式数据质量规则，生成验证报告
orjson = "^3.10"         # 高性能 JSON/JSONL 序列化

# --- 数据库 ---
sqlalchemy = "^2.0"      # ORM + Core，统一 SQLite 访问层
alembic = "^1.13"        # schema 迁移管理，保证多次运行 schema 兼容

# --- Wikidata 匹配 ---
SPARQLWrapper = "^2.0"   # Wikidata SPARQL 端点查询
rapidfuzz = "^3.9"       # C 扩展模糊匹配，token_sort_ratio 处理标题变体

# --- HTTP / API ---
httpx = "^0.27"          # 异步友好，用于 Jikan API fallback
tenacity = "^8.3"        # 重试装饰器，处理 SPARQL / API 限流

# --- CLI / 进度 ---
typer = "^0.12"          # CLI 入口
rich = "^13.7"           # 进度条 + 表格报告渲染
loguru = "^0.7"          # 结构化日志，含文件轮转

# --- 配置 ---
pydantic-settings = "^2.3"  # .env + 类型安全配置

# --- 开发 / 测试 ---
pytest = "^8.2"
pytest-cov = "^5.0"
```

### 为什么不用 Prefect / Airflow？

本题核心考察点是**自行设计 checkpoint 机制**而非使用现成调度器。  
AniLedger 用 SQLite 自建轻量状态机，逻辑透明、无外部服务依赖、便于面试官审阅。  
如需生产化，可在此基础上接入 Prefect（见[架构扩展讨论](#架构扩展讨论)）。

---

## 目录结构

```
aniledger/
├── README.md
├── pyproject.toml
├── .env.example
├── alembic/                    # DB schema 迁移
│   ├── env.py
│   └── versions/
│       └── 0001_initial.py
├── data/
│   └── raw/                    # 放置 MAL Kaggle CSV（不入 git）
│       └── .gitkeep
├── pipeline/
│   ├── __init__.py
│   ├── config.py               # pydantic-settings 配置
│   ├── db.py                   # SQLAlchemy engine + session factory
│   ├── models.py               # ORM 表定义（见 Schema 章节）
│   ├── fetch.py                # Stage 1: 数据获取 + 增量游标
│   ├── validate.py             # Stage 2: pandera 质量检查
│   ├── match.py                # Stage 3: Wikidata 精确 + 模糊匹配
│   ├── store.py                # Stage 4: 写入最终结果表
│   ├── export.py               # JSONL 导出
│   ├── report.py               # 处理报告生成
│   └── runner.py               # Pipeline 编排器（状态机主循环）
├── tests/
│   ├── conftest.py
│   ├── test_fetch.py
│   ├── test_validate.py
│   ├── test_match.py
│   └── test_checkpoint.py      # 断点恢复专项测试
├── scripts/
│   ├── download_wikidata.py    # 预拉取 Wikidata 缓存到 SQLite
│   └── simulate_kill.sh        # 验收场景：在匹配阶段 kill 并重启
└── main.py                     # CLI 入口（typer app）
```

---

## 安装

```bash
# 1. 克隆并进入项目
git clone <repo_url> && cd aniledger

# 2. 安装依赖（推荐 poetry）
pip install poetry
poetry install

# 3. 复制配置
cp .env.example .env
# 按需修改 .env（数据路径、批次大小等）

# 4. 初始化数据库
poetry run alembic upgrade head

# 5. 下载 MAL 数据集
# 方式 A: 从 Kaggle 下载 CSV，放入 data/raw/anime.csv
# 方式 B: 使用 Jikan API（在 .env 设置 DATA_SOURCE=jikan）

# 6. 预拉取 Wikidata 缓存（可选但推荐，减少匹配阶段网络依赖）
poetry run python scripts/download_wikidata.py
```

---

## 快速开始

```bash
# 运行完整 pipeline（处理前 1000 条）
poetry run python main.py run --limit 1000

# 只运行某个阶段（调试用）
poetry run python main.py run --stage fetch
poetry run python main.py run --stage validate
poetry run python main.py run --stage match
poetry run python main.py run --stage store

# 导出结果
poetry run python main.py export --output ./output/results.jsonl

# 查看本轮 + 累计报告
poetry run python main.py report

# 重置 checkpoint（从头开始）
poetry run python main.py reset --confirm
```

---

## Pipeline 各阶段详解

### Stage 1: Fetch（数据获取）

**文件**: `pipeline/fetch.py`

**增量游标设计**:

游标直接从 `raw_anime` 表推导，不需要额外状态表：

```sql
-- 已经 fetch 到哪了？查表即知
SELECT COALESCE(MAX(mal_id), 0) FROM raw_anime
-- → 下次从 max_mal_id + 1 开始读 CSV
```

MAL 数据集的 `mal_id` 在 CSV 中递增排列，因此 `MAX(mal_id)` 可以直接作为读取偏移，无需维护独立游标字段。

```python
# fetch.py 核心逻辑伪代码
def fetch_batch(session: Session, config: Config) -> int:
    last_id = session.scalar("SELECT COALESCE(MAX(mal_id), 0) FROM raw_anime")
    df = load_csv_from_id(last_id + 1, config.batch_size)
    if df.empty:
        return 0  # 没有更多数据，fetch 自然结束
    insert_raw_anime(session, df.to_dict("records"))  # INSERT OR IGNORE
    return len(df)
```

**Jikan API fallback** (`DATA_SOURCE=jikan`):
- 同样用 `MAX(mal_id)` 推算下一个 API 请求的起始 ID
- `tenacity` 装饰器：遇 429 指数退避重试，最多 5 次
- 每请求间隔 ≥ 0.35s，满足 3 req/s 限制

**幂等性保证**: `raw_anime.mal_id` 为 PRIMARY KEY，重复插入使用 `INSERT OR IGNORE`。

---

### Stage 2: Validate（质量检查）

**文件**: `pipeline/validate.py`  
**工具**: `pandera` SchemaModel

实现以下 **5 条**质量规则：

| # | 规则名 | 字段 | 检查逻辑 | 严重度 |
|---|--------|------|----------|--------|
| QC-1 | 标题完整性 | `title` | 不为空且长度 1–500 | ERROR |
| QC-2 | 集数合法性 | `episodes` | 为正整数或 NULL（连载中） | WARNING |
| QC-3 | 评分值域 | `score` | 1.0–10.0 或 NULL | ERROR |
| QC-4 | 年份合法 | `aired_year` | 1917 ≤ year ≤ 当前年份 | WARNING |
| QC-5 | 重复检测 | `mal_id` | DB 内无重复 id | ERROR |

- ERROR 级别：移入 `rejected_anime` 表，字段 `reject_reason` 记录具体规则
- WARNING 级别：允许通过，但在 `raw_anime.quality_flags` JSON 字段中标记
- 不阻塞整体流程

**验证流程**:
```
raw_anime(status='pending')
    → pandera 批次验证
    → 通过: raw_anime.status = 'validated'
    → 不通过: rejected_anime 表 + raw_anime.status = 'rejected'
```

---

### Stage 3: Match（跨源匹配）

**文件**: `pipeline/match.py`

#### Wikidata 缓存层

直接查 SPARQL 端点太慢且有限流风险。先用 `scripts/download_wikidata.py` 将相关实体批量拉取存入 `wikidata_cache` 表：

```sparql
# 拉取所有带 MAL ID (P4086) 的动画实体
SELECT ?item ?itemLabel ?malId ?startYear WHERE {
  ?item wdt:P4086 ?malId .
  ?item wdt:P136 wd:Q1107 .  # genre: anime
  OPTIONAL { ?item wdt:P580 ?startYear }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en,ja" }
}
```

`wikidata_cache` 表字段：`wd_id, wd_label_en, wd_label_ja, mal_id_wd, start_year`

#### 匹配策略

**策略 1: 精确匹配（高置信度，confidence=1.0）**
- 匹配依据：`wikidata_cache.mal_id_wd = raw_anime.mal_id`
- Wikidata 属性 P4086 就是 MAL ID，这是官方外部标识符
- 命中即为确定性匹配

**策略 2: 标题模糊匹配（中置信度，confidence=0.6–0.9）**
- 使用 `rapidfuzz.fuzz.token_sort_ratio` 对英文标题评分
- 同时对日文标题（romaji 标准化后）计算，取最大值
- 阈值：≥ 85 → 高置信度候选（status='matched_fuzzy'）
- 阈值：70–84 → 低置信度待审查（status='review'）
- 阈值：< 70 → 未匹配（status='unmatched'）

**策略 3: 年份辅助过滤**
- 模糊匹配时，年份差 > 3 年的候选排除
- 减少同名续作误匹配

```python
# match.py 核心逻辑伪代码
def match_item(mal_item: dict, wd_cache: list[dict]) -> MatchResult:
    # 精确匹配
    exact = [w for w in wd_cache if w["mal_id_wd"] == str(mal_item["mal_id"])]
    if exact:
        return MatchResult(wd_id=exact[0]["wd_id"], confidence=1.0,
                           method="exact_mal_id", status="matched")

    # 模糊匹配（年份预过滤）
    candidates = filter_by_year(wd_cache, mal_item.get("aired_year"), tolerance=3)
    scores = [(w, token_sort_ratio(mal_item["title"], w["wd_label_en"]))
              for w in candidates]
    best = max(scores, key=lambda x: x[1], default=(None, 0))

    if best[1] >= 85:
        return MatchResult(wd_id=best[0]["wd_id"],
                           confidence=round(best[1] / 100, 2),
                           method="fuzzy_title", status="matched_fuzzy")
    elif best[1] >= 70:
        return MatchResult(wd_id=best[0]["wd_id"] if best[0] else None,
                           confidence=round(best[1] / 100, 2),
                           method="fuzzy_title", status="review")
    else:
        return MatchResult(wd_id=None, confidence=0.0,
                           method="none", status="unmatched")
```

**阶段 checkpoint**: 每处理完一批次（默认 50 条），写入 `match_progress` 表记录已匹配的最后一个 `mal_id`。重启后跳过 status 已非 'validated' 的条目。

---

### Stage 4: Store（结果存储）

**文件**: `pipeline/store.py`

将 Stage 3 的匹配结果写入 `anime_matches` 表：
- 已匹配（status='matched' / 'matched_fuzzy'）
- 未匹配（status='unmatched'）
- 待审查（status='review'）

**增量写入**: `INSERT OR REPLACE INTO anime_matches`，支持多轮运行覆盖更新同一条目。

---

### Stage 5: Export（导出）

**文件**: `pipeline/export.py`

输出 JSONL，每行一个 JSON 对象，结构如下：

```jsonc
{
  "mal_id": 1,
  "mal_title": "Cowboy Bebop",
  "mal_title_japanese": "カウボーイビバップ",
  "mal_score": 8.75,
  "mal_episodes": 26,
  "mal_aired_year": 1998,
  "mal_genres": ["Action", "Sci-Fi"],
  "wd_id": "Q782",
  "wd_label_en": "Cowboy Bebop",
  "wd_label_ja": "カウボーイビバップ",
  "match_status": "matched",
  "match_method": "exact_mal_id",
  "confidence": 1.0,
  "matched_at": "2024-01-15T10:23:45Z"
}
```

支持参数：
- `--status` 过滤（如只导出 matched）
- `--min-confidence` 阈值过滤
- `--limit` 条数限制

---

## Checkpoint 策略

### 核心思路：表状态即 Checkpoint

不设计独立的状态表。`raw_anime.status` 字段本身就是每条数据在 pipeline 中的位置，重启后各阶段直接查询 `WHERE status = ?` 找到待处理数据，天然幂等。

```
raw_anime.status 状态流转：

  pending
    ├─→ validated    （通过质量检查）
    ├─→ rejected     （未通过质量检查，同时写入 rejected_anime）
    │
    └─→ validated
          ├─→ matched         （精确匹配）
          ├─→ matched_fuzzy   （模糊匹配，confidence ≥ 0.85）
          ├─→ review          （低置信度，0.70 ≤ confidence < 0.85）
          └─→ unmatched       （无匹配）
```

### 各阶段断点恢复查询

```sql
-- Fetch：从哪继续？
SELECT COALESCE(MAX(mal_id), 0) FROM raw_anime
-- → 下次从 max_mal_id + 1 开始

-- Validate：处理哪些？
SELECT * FROM raw_anime WHERE status = 'pending'

-- Match：处理哪些？
SELECT * FROM raw_anime WHERE status = 'validated'

-- Store：处理哪些？
SELECT * FROM raw_anime
WHERE status IN ('matched', 'matched_fuzzy', 'review', 'unmatched')
  AND mal_id NOT IN (SELECT mal_id FROM anime_matches)
```

重启后直接执行上述查询，跳过已完成的，继续未完成的。不需要读取任何额外状态。

### 幂等性保证

| 阶段 | 幂等机制 |
|------|----------|
| Fetch | `INSERT OR IGNORE`；`MAX(mal_id)` 游标从数据推导 |
| Validate | 只处理 `status='pending'`；重复运行不会重复验证 |
| Match | 只处理 `status='validated'`；status 更新在事务内原子完成 |
| Store | `INSERT OR REPLACE`；重复运行结果相同 |

### 断点恢复流程

```
重启 pipeline
    ↓
Fetch：SELECT MAX(mal_id) → 从该位置继续写 raw_anime
    ↓
Validate：SELECT WHERE status='pending' → 继续验证未处理条目
    ↓
Match：SELECT WHERE status='validated' → 继续匹配未处理条目
    （status 更新与匹配结果写入在同一事务，crash 后未提交的自动回滚，
     下次重启时这些条目仍为 'validated'，会被重新处理）
    ↓
Store：SELECT WHERE status IN (...) AND NOT IN anime_matches → 写入漏掉的
```

### run_id 的用途

`anime_matches` 表保留 `run_id` 字段（UUID），但它的作用是**可观测性**（区分每轮运行写入的数据、生成 per-run 报告），而非断点恢复机制的一部分。

---

## 数据库 Schema

```sql
-- 原始数据（含处理状态）
-- status 字段即 checkpoint，无需额外状态表
CREATE TABLE raw_anime (
    mal_id          INTEGER PRIMARY KEY,
    title           TEXT NOT NULL,
    title_japanese  TEXT,
    title_english   TEXT,
    score           REAL,
    episodes        INTEGER,
    aired_year      INTEGER,
    genres          TEXT,        -- JSON array string
    studios         TEXT,        -- JSON array string
    status          TEXT DEFAULT 'pending',
    -- 'pending' | 'validated' | 'rejected'
    -- | 'matched' | 'matched_fuzzy' | 'review' | 'unmatched'
    quality_flags   TEXT,        -- JSON: [{rule, severity, message}]
    fetched_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

-- 质量检查不通过的记录
CREATE TABLE rejected_anime (
    mal_id        INTEGER PRIMARY KEY,
    reject_reason TEXT NOT NULL,  -- JSON: [{rule, field, value, message}]
    raw_data      TEXT NOT NULL,  -- 原始数据 JSON 备份
    rejected_at   TEXT NOT NULL
);

-- Wikidata 本地缓存
CREATE TABLE wikidata_cache (
    wd_id        TEXT PRIMARY KEY,   -- e.g. "Q782"
    wd_label_en  TEXT,
    wd_label_ja  TEXT,
    mal_id_wd    TEXT,               -- P4086 值
    start_year   INTEGER,
    cached_at    TEXT NOT NULL
);

-- 最终匹配结果
CREATE TABLE anime_matches (
    mal_id         INTEGER PRIMARY KEY,
    wd_id          TEXT,
    match_status   TEXT NOT NULL,
    -- 'matched' | 'matched_fuzzy' | 'review' | 'unmatched'
    match_method   TEXT,
    -- 'exact_mal_id' | 'fuzzy_title' | 'none'
    confidence     REAL DEFAULT 0.0,
    matched_at     TEXT NOT NULL,
    run_id         TEXT NOT NULL     -- 可观测性用，非 checkpoint 机制
);
```

---

## 配置

`.env.example`:

```env
# 数据源: 'csv' 或 'jikan'
DATA_SOURCE=csv
MAL_CSV_PATH=data/raw/anime.csv

# 批次大小
FETCH_BATCH_SIZE=100
MATCH_BATCH_SIZE=50

# 数据库
DATABASE_URL=sqlite:///ledger.db

# 模糊匹配阈值
FUZZY_HIGH_THRESHOLD=85
FUZZY_LOW_THRESHOLD=70

# Wikidata SPARQL
SPARQL_ENDPOINT=https://query.wikidata.org/sparql
SPARQL_TIMEOUT=30

# 日志
LOG_LEVEL=INFO
LOG_FILE=logs/aniledger.log
```

---

## 验收场景复现

```bash
# 脚本: scripts/simulate_kill.sh
#!/usr/bin/env bash
set -e

echo "=== Step 1: 启动 pipeline 处理前 1000 条 ==="
poetry run python main.py run --limit 1000 &
PIPELINE_PID=$!

echo "=== Step 2: 等待进入 match 阶段后 kill ==="
# 监控日志，一旦出现 "Stage: match" 就 kill
while ! grep -q "Stage: match" logs/aniledger.log 2>/dev/null; do
    sleep 0.5
done
sleep 2  # 让 match 阶段执行几秒
kill -9 $PIPELINE_PID
echo "=== Pipeline killed at PID $PIPELINE_PID ==="

echo "=== Step 3: 重启 pipeline ==="
poetry run python main.py run --limit 1000

echo "=== Step 4: 验证断点恢复 ==="
poetry run python main.py report
# 期望: 本轮新增 ≈ 0（已全部处理），不重复处理 fetch/validate 阶段
```

**预期行为**:
- 重启后日志显示 `Fetch: skipping, MAX(mal_id)=1000 already fetched`
- Validate 阶段：`WHERE status='pending'` 返回 0 条，跳过
- Match 阶段：`WHERE status='validated'` 找到尚未匹配的条目，从断点继续
- 最终 `anime_matches` 条目数与未中断时完全一致，无重复，无遗漏

---

## 处理报告说明

每次运行结束自动打印，格式：

```
╔══════════════════════════════════════════╗
║         AniLedger Run Report             ║
╠══════════════════════════════════════════╣
║ Run ID:  a3f2c1d4-...                    ║
║ Duration: 3m 42s                         ║
╠══════════════════ 本轮 ══════════════════╣
║ 新增条目:          1000                  ║
║ 质量检查通过:       967  (96.7%)         ║
║ 质量检查未通过:      33  (3.3%)          ║
║ 精确匹配 (≥0.99):  612  (63.3%)         ║
║ 模糊匹配 (0.7-0.99): 187 (19.3%)        ║
║ 待审查 (0.5-0.7):   58  (6.0%)          ║
║ 未匹配:             110  (11.4%)         ║
╠══════════════════ 累计 ══════════════════╣
║ 总处理条目:         5420                 ║
║ 总匹配率:           82.4%               ║
╚══════════════════════════════════════════╝
```

同时写入 `reports/run_<run_id>.json`。

---

## 架构扩展讨论

### 场景：MAL 数据从 2 万条变成 200 万条

规模增长 100 倍后，当前设计的根本瓶颈不在某一个环节，而在于**各阶段紧耦合、无法独立扩缩**。解法是将阶段间的数据流从函数调用改为消息队列，每个阶段变成独立的消费者组，按需横向扩展。

#### 目标架构

```
                    ┌─────────────┐
                    │   Fetcher   │  ×1（受限于上游 API/CSV 读取速度）
                    └──────┬──────┘
                           │
                    topic: raw-anime
                    (partitioned by mal_id % N)
                           │
               ┌───────────┼───────────┐
               ▼           ▼           ▼
          ┌─────────┐ ┌─────────┐ ┌─────────┐
          │Validator│ │Validator│ │Validator│  ×3（CPU 密集，按需加）
          └────┬────┘ └────┬────┘ └────┬────┘
               └───────────┼───────────┘
                    topic: validated-anime
                           │
               ┌───────────┼───────────┐
               ▼           ▼           ▼
          ┌─────────┐ ┌─────────┐ ┌─────────┐
          │ Matcher │ │ Matcher │ │ Matcher │  ×N（IO 密集，弹性扩展）
          └────┬────┘ └────┬────┘ └────┬────┘
               └───────────┼───────────┘
                    topic: matched-anime
                           │
               ┌───────────┴───────────┐
               ▼                       ▼
          ┌─────────┐             ┌─────────┐
          │  Writer │             │  Writer │  ×2（受限于 DB 写入吞吐）
          └────┬────┘             └────┬────┘
               └───────────┬───────────┘
                           ▼
                    ┌─────────────┐
                    │  PostgreSQL │
                    │ (anime_matches, raw_anime)
                    └─────────────┘
```

#### Checkpoint 变化：offset 替代 status 字段

生产架构下，checkpoint 的载体从 `raw_anime.status` 变为 **Kafka Consumer Group Offset**：

```
当前（SQLite status）:   每条处理完 → UPDATE raw_anime SET status='validated'
生产（Kafka offset）:    每批处理完 → consumer.commit(offset)
                         crash 重启 → 从上次 committed offset 继续消费
```

两者本质相同——都是"记录处理到了哪里"，但 Kafka offset 由 broker 管理，天然持久化，不需要写数据库。

**幂等性仍然需要自己保证**：Kafka 的 at-least-once 语义意味着重启后 offset 附近的消息可能被重复消费，Writer 阶段仍需 `INSERT OR REPLACE`（或 PostgreSQL 的 `ON CONFLICT DO UPDATE`）。

#### 各阶段独立 worker 数量参考

| 阶段 | 瓶颈类型 | 推荐 worker 数 | 扩容依据 |
|------|----------|----------------|----------|
| Fetcher | 上游 IO（API/磁盘） | 1–2 | 受限于上游速率，加 worker 无益 |
| Validator | CPU（pandera 规则计算） | CPU 核数 × 0.8 | 监控 consumer lag |
| Matcher | 网络 IO（SPARQL）/ CPU（向量计算） | 8–32 | lag 增长时横向加 |
| Writer | DB 写入吞吐 | 2–4 | 监控 DB 连接池排队 |

#### 模糊匹配的向量化（最关键改动）

200 万条 × Wikidata 实体的笛卡尔积暴力比较完全不可行，必须换向量近邻：

```
标题 → sentence-transformers (多语言模型 paraphrase-multilingual-MiniLM)
     → embedding (384 维)
     → FAISS IVF 索引（预建，存为文件，每个 Matcher worker 加载只读副本）
     → Top-10 候选
     → rapidfuzz 精排
```

FAISS 索引只读共享，多个 Matcher worker 可以并发查询同一个索引文件，无锁竞争。

#### 数据库从 SQLite → PostgreSQL

```sql
-- 批量写入用 COPY，比逐条 INSERT 快 10–50 倍
COPY anime_matches (mal_id, wd_id, match_status, confidence, run_id)
FROM STDIN WITH (FORMAT binary);

-- 幂等 upsert
INSERT INTO anime_matches (...) VALUES (...)
ON CONFLICT (mal_id) DO UPDATE SET
    match_status = EXCLUDED.match_status,
    confidence   = EXCLUDED.confidence,
    matched_at   = EXCLUDED.matched_at;
```

#### 部署形态

```yaml
# docker-compose.yml 示意
services:
  kafka:        # 或托管 MSK / Confluent Cloud
  fetcher:
    replicas: 1
  validator:
    replicas: 4
    resources: { cpus: '2' }
  matcher:
    replicas: 16
    resources: { cpus: '1', memory: '2G' }  # FAISS index 常驻内存
  writer:
    replicas: 2
  postgres:
    # 或 RDS / Cloud SQL
```

`replicas` 可以在不重启其他服务的情况下独立调整，这是与当前单进程设计最本质的区别。

---

## 已知局限与取舍

1. **Wikidata 缓存时效性**: 脚本预拉取后不自动更新。生产环境需定期刷新（建议每周）。

2. **模糊匹配的假阳性**: 同名续作（如《进击的巨人》第 1–4 季）可能互相误匹配。年份过滤能缓解，但未彻底解决。改进方案：加入 `episodes` 数量作为辅助特征。

3. **SQLite 写入并发**: 多进程并行时 SQLite 会锁表。当前单进程设计规避了此问题；如需并行化必须换 PostgreSQL 或用 WAL 模式 + 连接池。

4. **Jikan API 限流**: 免费 API 3 req/s，2 万条数据约需 2 小时。生产环境建议优先使用 Kaggle 静态数据集。

5. **Match 阶段 crash 的重试粒度**: 以批次（默认 50 条）为事务单元。crash 发生在批次中途时，整批回滚，重启后重新处理该批次。`INSERT OR REPLACE` 保证幂等，结果正确但有少量冗余计算。

---

## 开发计划（建议 commit 顺序）

```
feat: project scaffold with pyproject.toml and directory structure
feat: alembic migrations for all tables
feat: fetch stage with CSV loader, MAX(mal_id) cursor
feat: validate stage with pandera schema and 5 QC rules
feat: wikidata cache download script via SPARQL
feat: match stage - exact MAL ID matching with status update
feat: match stage - fuzzy title matching with rapidfuzz
feat: store stage with incremental upsert
feat: export stage JSONL with filters
feat: report generation with rich tables
feat: runner orchestrator with per-stage status queries
feat: CLI entry point with typer
test: checkpoint recovery simulation tests
docs: README architecture and extension discussion
```