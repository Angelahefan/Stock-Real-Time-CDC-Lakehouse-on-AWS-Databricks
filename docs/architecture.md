# ASX 200 五分钟指数数据 Pipeline — Architecture

> **项目仓库**：`Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`  
> **文档状态**：Architecture baseline（开发基线）  
> **版本日期**：2026-12-07  
> **目标环境**：仅 `dev`  
> **主要区域**：AWS `ap-southeast-2`（Sydney）

本文档定义项目的业务目标、技术架构、数据流、模块边界、接口契约、可靠性、数据质量、测试和部署原则。它是整个项目的架构基线；各阶段的具体任务、文件级实现步骤和验收清单放在 `docs/plans/phase-*.md`。

---

## 1. 项目目标与范围

### 1.1 业务目标

构建一个可持续运行的 ASX 200 指数（Yahoo Finance symbol：`^AXJO`）五分钟 K 线数据 Pipeline：

- 每个澳大利亚交易日，在悉尼时间约 10:00–16:00 的交易时段获取五分钟数据。
- 将数据发布到 Kafka topic `asx_index_5m`。
- 使用 Databricks Structured Streaming 将 Kafka 数据写入 Bronze，再解析、去重并写入 Silver。
- 从 Silver 构建 Gold 事实表、均线聚合和日汇总。
- 保留运行记录、数据质量结果、隔离数据、freshness 和 reconciliation 结果。
- 使用 GitHub 管理源代码，使用 Databricks Declarative Automation Bundles（DAB）部署 Databricks 资源。

### 1.2 本项目范围内

- 单一指数：`^AXJO`，不是 1,200 只 ASX 股票。
- 单一 Kafka topic：`asx_index_5m`。
- 五分钟 OHLCV 数据。
- Bronze / Silver / Gold / Ops 数据层。
- Kafka ingestion、Structured Streaming、CDF 增量处理。
- 单元测试和 Databricks 集成测试。
- Cluster Policy、DAB、GitHub Actions。
- 仅开发环境 `dev`。

### 1.3 明确不做

- 不接入 Postgres + Debezium。
- 不实现 CDC、SCD1、SCD2 或订单类业务逻辑。
- 不使用 Airflow。
- 不使用 Azure Data Factory、Azure SQL、Azure DevOps 或 Azure OIDC。
- 不创建 `prod` target。
- 不在本阶段引入 Terraform。现有 S3 bucket 和 IAM Role 继续按已确认方式手动管理。
- 不将整个项目写在一个 Notebook 中；业务逻辑放在可测试的 Python 模块中。

---

## 2. 架构概览

### 2.1 端到端数据流

```text
Yahoo Finance API
  yfinance / ^AXJO / 5-minute bars
  polling during ASX trading session
          |
          v
Python ingestion producer
  intraday_index_ingest.py
  key = symbol|bar_ts
  value = OHLCV JSON
          |
          v
Kafka topic: asx_index_5m
          |
          v
Databricks Structured Streaming
  Bronze: asx_dev.bronze.kafka_asx_index
  raw Kafka envelope, append-only
          |
          v
Silver processing
  parse JSON + schema enforcement + deduplication
  valid rows -> asx_dev.silver.asx_index_5m
  invalid rows -> asx_dev.ops.quarantine
          |
          +-----------------------------+
          |                             |
          v                             v
Gold CDF incremental batch        Gold CDF incremental batch
MA5 / MA20                         fact / daily + ops.watermarks
          |                             |
          v                             v
agg_asx_index_5m_ma                fact_asx_index_5m
                                  agg_daily_asx_index
                                  dim_index
                                  dim_date
          |
          v
Ops / Observability
pipeline_runs, watermarks, quarantine, dq_results,
alerts, dq_gate_results, freshness_results, integrity_results,
monitoring_metrics
```

### 2.2 数据层职责

| Layer | 目标表 | 写入方式 | 主要职责 |
|---|---|---|---|
| Bronze | `asx_dev.bronze.kafka_asx_index` | Structured Streaming append | 保留 Kafka 原始消息及 Kafka 元数据；不在 Bronze 做业务解析 |
| Silver | `asx_dev.silver.asx_index_5m` | Structured Streaming / micro-batch | JSON 解析、类型转换、数据质量分类、按 `symbol + bar_ts` 去重 |
| Gold | `asx_dev.gold.fact_asx_index_5m` | CDF + watermark 增量批处理 | 五分钟事实数据 |
| Gold | `asx_dev.gold.agg_asx_index_5m_ma` | CDF 增量 batch（初始每小时） | 按 `close` 计算 MA5 / MA20 |
| Gold | `asx_dev.gold.agg_daily_asx_index` | CDF + watermark 增量批处理 | 日线 OHLCV 汇总 |
| Gold | `asx_dev.gold.dim_index` | 初始化 / 维护 | 指数维度，当前只有 `^AXJO` 一行 |
| Gold | `asx_dev.gold.dim_date` | 初始化 | 2020–2030 日期维度 |
| Ops | `asx_dev.ops.*` | Batch / micro-batch | 运行日志、watermark、隔离、DQ、告警、freshness、integrity |

### 2.3 Streaming 与 batch 的边界

本项目整体属于近实时数据 Pipeline，但不是每一段都采用连续 streaming：

| 环节 | 处理类型 | 说明 |
|---|---|---|
| Yahoo Finance → Kafka | 定时 polling | API 由程序主动轮询，不是源端 push stream |
| Kafka → Bronze | Structured Streaming | `readStream.format("kafka")`，checkpoint 持久化 |
| Bronze → Silver | Structured Streaming | `readStream.table(...)`，通过 micro-batch 处理、解析和去重 |
| Silver → Gold MA | CDF 增量 batch（初始每小时） | `gold_ma` 独立 CDF cursor；统一 MA5/MA20 重算，不使用流式状态 watermark |
| Silver → Gold fact / daily | 增量 batch | 使用 Delta Change Data Feed（CDF）和 Ops watermark 只读取变化 |
| DQ gate / freshness / reconciliation | Batch | 按计划执行质量关卡和完整性检查 |

**重要定义**：源头每五分钟轮询一次；Kafka → Bronze → Silver 使用 Structured Streaming；Gold fact / daily / MA 均采用 CDF 增量 batch（初始每小时），各自维护独立的 Delta commit-version cursor。

---

## 3. 数据源与 ingestion 设计

### 3.1 数据源

| 项目 | 设置 |
|---|---|
| Provider | Yahoo Finance |
| Python library | `yfinance` |
| Symbol | `^AXJO` |
| Interval | `5m` |
| 数据字段 | `symbol, bar_ts, open, high, low, close, volume` |
| 时区 | 时间处理以交易所时间为依据；统一存储和比较规则须在实现阶段明确 |
| API key | 当前方案不需要单独 API key |

Yahoo Finance 免费数据服务并非正式交易所级 SLA 数据源。项目应容忍延迟、缺失、重复和历史数据修订，不应将 API 可用性视为有保证。

### 3.2 Ingestion producer

文件：`src/ingestion/intraday_index_ingest.py`

职责：

1. 调用 yfinance 获取 `^AXJO` 五分钟 K 线。
2. 将来源字段映射为统一消息 schema。
3. 规范化 `bar_ts`，确保五分钟时间槽对齐。
4. 构造 Kafka key：`symbol|bar_ts`。
5. 将 JSON 消息发送到 `asx_index_5m`。
6. 提供 `--dry-run`，仅输出待发送数据，不写 Kafka。
7. 提供 `--replay`，按配置获取最近五个交易日数据并重放。
8. 记录获取、发送、失败和重试信息。

该脚本是 Python producer，不是 Databricks Notebook。VS Code 用于开发和本地调试；生产调度时必须由可访问 Yahoo Finance 和 Kafka 的运行环境执行。

### 3.3 调度约定

目标调度频率为每五分钟一次，交易时段按悉尼时间配置。收盘 reconciliation 独立执行。

**需要在部署阶段最终确认的运行位置**：项目结构说明中同时出现了“在本地电脑 / VS Code 终端运行 producer”和“由 Databricks Jobs 每五分钟触发 ingestion”。这两种描述不能自动等同。若由 Databricks Jobs 运行，必须将 producer 作为可部署的 Python task / wheel task 放到 Databricks 可访问的计算环境，并确认该环境可以访问 Yahoo Finance 和 Kafka；若 producer 保持在本地电脑运行，则需要本地或外部 scheduler，Databricks Job 不能直接启动用户电脑上的脚本。开发阶段先支持本地 dry-run / 手动运行，部署阶段必须选定一种生产运行方式并更新本架构文档。

### 3.4 Kafka 消息契约

- Topic：`asx_index_5m`
- Key：`symbol|bar_ts`
- Value：JSON object

```json
{
  "symbol": "^AXJO",
  "bar_ts": "2026-12-07T10:05:00+11:00",
  "open":  ...,
  "high":  ...,
  "low":   ...,
  "close": ...,
  "volume": ...
}
```

实际数值由源数据提供。消息字段类型和 timestamp 标准必须由 schema / parser 统一，不允许不同模块各自猜测格式。

---

## 4. Schema 与核心数据规则

### 4.1 Silver 标准 schema

文件：`src/asx_index/schema.py`

| Field | 类型 | 说明 |
|---|---|---|
| `symbol` | STRING | 指数代码，当前为 `^AXJO` |
| `bar_ts` | TIMESTAMP | 五分钟 K 线的事件时间 |
| `open` | DOUBLE | 开盘价 |
| `high` | DOUBLE | 最高价 |
| `low` | DOUBLE | 最低价 |
| `close` | DOUBLE | 收盘价 |
| `volume` | LONG | 成交量 |

Bronze 还应保留 Kafka 来源元数据，例如 `topic`、`partition`、`offset`、Kafka message timestamp，以及原始 `key` / `value`。Silver 的业务 schema 不应丢失用于追踪和 reconciliation 的必要元数据；如不放入 Silver 主表，应在处理日志或相关 Ops 表中保留可关联信息。

### 4.2 主键与去重

业务去重键：

```text
(symbol, bar_ts)
```

同一指数同一五分钟时间槽最多保留一条有效记录。Kafka offset 去重和业务键去重是两个不同层面的检查：

- Kafka offset 检查：检测同一 topic / partition 的消息缺口或重复消费证据。
- 业务键检查：检测相同 `symbol + bar_ts` 是否重复。

不能仅依赖 Kafka message key 就假设 Delta 表一定不会出现重复行；Silver 写入必须显式实现幂等去重策略。

### 4.3 行级 Data Quality 规则

目标规则：

- `symbol` 非空。
- `bar_ts` 非空且符合五分钟时间槽规则。
- `open / high / low / close` 非空。
- `volume` 允许 NULL；非 NULL 时必须 `volume >= 0`，不得将缺失值伪造为 0。
- `high >= low`。
- `high >= close >= low`。
- 如业务规则确认需要，再增加 `high >= open >= low`。
- 对异常价格、零成交量或超出合理范围的值，先按规则定义为 warning 或 quarantine，不可未经确认直接丢弃。

规则动作：

| Action | 行为 |
|---|---|
| `quarantine` | 将坏行和失败规则写入 `ops.quarantine`，不进入正常 Silver 输出 |
| `warn` | 保留记录并写质量指标 / warning |
| `fail` | 触发 `DataQualityError`，使当前任务失败并记录原因 |

---

## 5. 模块职责与边界

### 5.1 Source code：`src/`

| 文件 | 职责 | 不负责 |
|---|---|---|
| `src/ingestion/intraday_index_ingest.py` | 拉取 yfinance 数据并发布 Kafka | Spark Bronze / Silver / Gold 转换 |
| `src/asx_index/schema.py` | 定义统一字段和类型 | 读取外部数据 |
| `src/asx_index/parse.py` | 解析 Kafka JSON、转换字段类型、处理坏消息 | 创建 Job 或调度 |
| `src/asx_index/tables.py` | 集中定义表名 / 表初始化辅助逻辑 | 承载业务转换流程 |
| `src/asx_index/dq.py` | `Rule`、`apply_rules()`、隔离坏行、写 DQ metrics | Gold 业务聚合 |
| `src/asx_index/ops.py` | Ops 表初始化、运行记录、watermark 辅助、告警去重、必要的 SQL retry | 替代 Databricks Job 调度 |
| `ops/*.py` | DQ gate、quarantine review、freshness、reconciliation、integrity、replay、recovery、rollback 等运维逻辑 | 主业务数据解析模块 |

### 5.2 Databricks notebooks：`notebooks/`

Notebook 文件以 Databricks source 格式保存为 `.py`，开头使用 `# Databricks notebook source`，单元格以 `# COMMAND ----------` 分隔。它们由 VS Code 编写并纳入 Git，不要求在 Databricks UI 中从零创建。

| Notebook | 主要职责 |
|---|---|
| `bronze_kafka_stream.py` | 读取 Kafka topic 并 append 到 Bronze，维护 checkpoint |
| `silver_events.py` | 读取 Bronze，解析 JSON、应用 DQ、去重并写 Silver / quarantine |
| `gold_star_schema.py` | 使用 CDF + watermark 更新事实表、日汇总和维度 |
| `gold_streaming_aggregates.py` | 保留原文件名，但作为 CDF 增量 batch 入口调用统一 MA5/MA20 重算函数；不运行连续 MA streaming |
| `maintenance.py` | 执行经批准的 OPTIMIZE / VACUUM 维护操作 |

Notebook 负责组织 Spark 执行步骤、读取参数、调用模块和展示运行结果；可复用的业务规则应放在 `src/` 或 `ops/` 中。

### 5.3 Ops modules：`ops/`

| 文件 | 职责 |
|---|---|
| `dq_gate.py` | 发布前运行阻断性 SQL / DQ 检查；block 失败时阻止后续发布任务 |
| `quarantine_review.py` | 汇总隔离记录；支持修复后重处理并标记处理状态 |
| `freshness_checks.py` | 检查各层数据新鲜度，区分交易时段和非交易时段 |
| `recon_eod.py` | 收盘后按交易日检查预期五分钟时间槽，必要时触发回填 |
| `pipeline_integrity_checks.py` | 检查 Kafka offset 完整性和 Silver 业务键重复 |
| `backfill_replay.py` | 从 Bronze / 指定时间范围执行可控回放或补数 |
| `checkpoint_recovery.py` | 记录 checkpoint 丢失或重建时的恢复流程 |
| `rollback_restore.py` | 使用 Delta history / time travel 执行受控恢复 |

### 5.4 Tests

| 路径 | 职责 |
|---|---|
| `tests/unit/conftest.py` | 本地 Spark fixture |
| `tests/unit/test_parse.py` | JSON 解析、字段类型、坏 JSON |
| `tests/unit/test_dq.py` | valid / quarantine / warn / fail 规则 |
| `tests/unit/test_dedup.py` | `symbol + bar_ts` 去重 |
| `tests/integration/test_silver_to_gold_on_databricks.py` | 在 Databricks 环境验证 Silver → Gold 表读写、行数和去重结果 |

---

## 6. 模块接口契约

接口变更必须先评估对上下游、测试和数据表的影响，并同步更新本文件及相关阶段计划。

| 接口 | 上游 → 下游 | 契约 | 失败行为 |
|---|---|---|---|
| Kafka message | producer → `asx_index_5m` | key 为 `symbol|bar_ts`；value 为约定 OHLCV JSON | 获取或发送失败须记录；不得发布字段不完整的半成品消息 |
| Bronze → Silver | `bronze.kafka_asx_index` → `silver.asx_index_5m` | 保留原始 Kafka envelope；按 `schema.py` 解析；业务键 `symbol + bar_ts` | 无法解析的消息进入 quarantine；checkpoint 支持重启恢复 |
| Silver → Gold | `silver.asx_index_5m` → Gold tables | fact / daily / MA 均采用 CDF 增量 batch；每个 consumer 独立 cursor；Candidate → DQ PASS → MERGE → 自身 cursor | Gate FAIL/ERROR 不得写入该目标；自身 cursor 不推进；重跑必须幂等 |
| DQ rule | `dq.py` | `Rule(name, condition, action)`；动作限定为 `quarantine / warn / fail` | fail 触发任务失败；quarantine / warn 写质量结果 |
| Run logging | `ops.py` | `log_run(...)` 写 `ops.pipeline_runs`；`raise_alert(...)` 做告警去重 | 日志写入失败不能静默；至少输出可从 Job logs 获取的错误 |
| Configuration | `config/*.json` | 非机密业务参数、topic、表名、时间窗口、SLA | 缺少必需配置时启动即失败 |
| Secrets | Databricks secret / GitHub Secrets | Kafka bootstrap、认证信息、workspace 认证等机密 | 不允许将 secret 写入源码、配置文件或日志 |

### 6.1 CDF 与 watermark 处理原则

- CDF 读取范围由已保存的 watermark 决定。
- 只有 Gold 目标表成功提交后，才能推进对应 watermark。
- 若写入失败，下一次运行应能重读同一范围。
- 写入操作应采用幂等策略，避免重跑产生重复事实记录。
- CDF retention、checkpoint retention 和恢复窗口必须在部署 / 运维计划中明确并验证。

### 6.2 时间和交易日约定

- 交易时段和每日时间槽以 `Australia/Sydney` 为业务时区。
- 时间戳应采用明确的时区转换规则；不要混用无时区本地时间和 UTC。
- ASX 夏令时会改变 UTC offset，不能把固定 UTC 时间当作全年交易时间。
- 项目当前预期每个完整交易日 10:00–16:00 共 72 个五分钟槽（10:00 至 15:55）。该规则必须通过实际 Yahoo Finance bar timestamp 验证；如 provider 时间戳的 bar label 语义不同，应在 `recon_eod.py` 中明确调整，不能静默改变预期数量。

---

## 7. Gold 数据模型

### 7.1 `fact_asx_index_5m`

- 粒度：每个 `symbol + bar_ts` 一条五分钟事实记录。
- 数据来源：Silver。
- 写入：CDF + watermark 增量处理。
- 主要字段：`symbol, bar_ts, open, high, low, close, volume`。

### 7.2 `agg_asx_index_5m_ma`

- 粒度：指数五分钟时间槽。
- 指标：MA5、MA20，均基于 `close`。
- 采用 CDF 增量 batch（初始每小时），`gold_ma` 独立 cursor；不使用 10 分钟 event-time watermark 限制历史修正。每根有效 Silver bar 输出一行，少于 5 根时 MA5 为 NULL，少于 20 根时 MA20 为 NULL，不计算部分均值。

### 7.3 `agg_daily_asx_index`

- 粒度：每个指数、每个交易日。
- 指标：open（当日首根）、high（当日最高）、low（当日最低）、close（当日末根）；`volume`：只要任何参与 bar 的 volume 为 NULL，日 volume 就为 NULL，否则 SUM；`volume_data_complete BOOLEAN` 仅在全部 volume 非 NULL 时为 true；零根 bar 不创建虚构日行。
- 使用 CDF + watermark 增量处理。
- 必须定义迟到 / 修订 bar 对日汇总的更新策略；若源端历史数据会修订，不能只做不可修订的 append。

### 7.4 Dimensions

- `dim_index`：当前只有一行 `^AXJO`。
- `dim_date`：日期范围 2020–2030，作为日期维度保留。

---

## 8. Ops、Data Quality 与 Reconciliation

### 8.1 Ops 表

目标表：

- `asx_dev.ops.pipeline_runs`
- `asx_dev.ops.watermarks`
- `asx_dev.ops.quarantine`
- `asx_dev.ops.dq_results`
- `asx_dev.ops.alerts`
- `asx_dev.ops.dq_gate_results`
- `asx_dev.ops.freshness_results`
- `asx_dev.ops.integrity_results`
- `asx_dev.ops.monitoring_metrics` — persisted lateness/backlog aggregation (Phase 6 audit M1, approved 2026-12-09; see ADR-005 §6.13)

运行记录至少包括：`run_id, pipeline, task, status, started_at, ended_at, duration_s, rows_in, rows_out, rows_rejected, batch_id, error, details`。

### 8.2 三层质量控制

1. **行级 DQ**：在 Silver 处理时执行；坏行隔离，warning 保留，fail 规则阻断任务。
2. **发布 gate**：对 Gold 发布前的关键业务约束进行检查；block 级失败时写结果、告警并失败退出。
3. **持续监控与复查**：freshness、quarantine review、integrity 和 reconciliation 独立运行。

### 8.3 收盘 reconciliation

文件：`ops/recon_eod.py`

- 不使用股票池的 `MIN_TICKER_COUNTS = 1200`；本项目只有一个指数。
- 对每个完整交易日检查预期时间槽数量、实际 bar 数、去重后 bar 数、最早 / 最晚 `bar_ts` 和缺失槽。
- 当前初始预期：每天 72 根五分钟 bar。
- 结果分类：`OK / BACKFILLED / GAP`。
- 对最近五个交易日执行检查；有缺口时可触发受控 replay / backfill。
- 若回填后仍有缺口，记录 GAP 并让 reconciliation 任务失败或按明确策略告警。

### 8.4 Freshness

`config/data_slas.json` 初始目标：

- Silver 盘中 freshness：最多约 5 分钟。
- Gold fact freshness：最多约 120 分钟。
- 收盘后及非交易日不应因为没有新 bar 而产生错误告警。
- 交易日历、节假日、半日市和 DST 处理应在计划阶段补充。

### 8.5 告警

- 告警结果写入 `ops.alerts`。
- 同类告警 24 小时内去重。
- 关键任务失败、DQ gate 阻断、持续 stale、reconciliation GAP 应产生告警。
- 机密、完整 payload 或个人凭证不得写入告警内容。

---

## 9. 错误处理、重试与恢复

### 9.1 Ingestion

- yfinance 请求失败：有限次数重试（初始建议 3 次），记录错误和时间范围。
- Kafka publish 失败：检查 producer delivery result；不得将“已调用 send”误认为“已成功投递”。
- 对同一 `symbol + bar_ts` 的重发必须可幂等处理。
- 不得仅依赖“下一轮再发”而不保存失败 bar；如要求不丢数据，必须有明确的本地持久化 / replay 机制或从源端重新拉取的恢复策略。

### 9.2 Streaming

- Bronze 和 Silver 使用持久化 checkpoint。
- 处理失败时允许 micro-batch 重试；写入目标应支持幂等。
- checkpoint 路径按环境隔离，不能让不同 Job 或不同逻辑共享同一 checkpoint。
- checkpoint 丢失时按恢复 runbook 处理，不能随意删除后直接重启。

### 9.3 CDF batch

- Gold 写入成功后才更新 watermark。
- 失败时保留旧 watermark，使下一次可重试。
- MERGE / 写冲突按有限次数和指数退避重试。
- 对超出 CDF retention 的恢复场景，必须有 full rebuild / backfill 方案。

### 9.4 Quarantine 与 replay

- 每条隔离记录应能追踪来源、失败规则、原始 payload、batch / run 标识和处理状态。
- 修复后重处理应保留审计信息，不覆盖原始失败记录。
- 回放操作应支持指定时间范围，并避免重复写入。

### 9.5 Rollback

- 使用 Delta history / time travel 评估和执行受控恢复。
- 对生产数据的恢复操作需要审批；当前项目仅 dev，但仍应记录恢复前后的版本和原因。

---

## 10. 配置与机密管理

### 10.1 非机密配置

`config/asx_index.json`：

- symbol
- interval
- 交易时段 / timezone
- Kafka topic
- Bronze / Silver / Gold 表名
- 去重键
- replay lookback 等业务参数

`config/data_slas.json`：

- 各表 freshness SLA
- 交易时段适用规则
- 非交易时段告警抑制规则

### 10.2 机密

Kafka bootstrap / credentials、Databricks authentication、GitHub deployment credentials 等必须放在适当的 secret store / GitHub Secrets 中。禁止提交到 GitHub，禁止写进 JSON / YAML 明文配置，禁止输出到日志。

---

## 11. 项目目录结构

```text
Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks/
│
├── README.md
├── databricks.yml
├── requirements.txt
├── requirements-dev.txt
│
├── docs/
│   ├── architecture.md
│   └── plans/
│       ├── phase-1-foundation.md
│       ├── phase-2-ingestion.md
│       ├── phase-3-transformation.md
│       ├── phase-4-data-quality.md
│       ├── phase-5-error-handling.md
│       ├── phase-6-monitoring.md
│       └── phase-7-deployment.md
│
├── config/
│   ├── asx_index.json
│   └── data_slas.json
│
├── setup/
│   └── setup_unity_catalog.sql
│
├── src/
│   ├── ingestion/
│   │   └── intraday_index_ingest.py
│   └── asx_index/
│       ├── schema.py
│       ├── parse.py
│       ├── tables.py
│       ├── dq.py
│       └── ops.py
│
├── notebooks/
│   ├── bronze_kafka_stream.py
│   ├── silver_events.py
│   ├── gold_star_schema.py
│   ├── gold_streaming_aggregates.py
│   └── maintenance.py
│
├── ops/
│   ├── dq_gate.py
│   ├── quarantine_review.py
│   ├── freshness_checks.py
│   ├── recon_eod.py
│   ├── pipeline_integrity_checks.py
│   ├── backfill_replay.py
│   ├── checkpoint_recovery.py
│   └── rollback_restore.py
│
├── sql/
│   └── monitoring.sql
│
├── tests/
│   ├── unit/
│   │   ├── conftest.py
│   │   ├── test_parse.py
│   │   ├── test_dq.py
│   │   └── test_dedup.py
│   └── integration/
│       └── test_silver_to_gold_on_databricks.py
│
├── resources/
│   ├── asx_index.jobs.yml
│   └── cluster_policy.json
│
└── .github/
    └── workflows/
        └── ci-cd.yml
```

### 11.1 文件开发位置

- **VS Code / GitHub**：所有 `.py`、`.sql`、`.json`、`.yml`、`.md`、测试和配置文件。
- **Databricks 运行**：通过 DAB 部署后，在 Databricks Compute / Jobs 中运行 Notebook、SQL 和任务。
- 不要求在 Databricks UI 里手工创建 Notebook 文件；Notebook source 存在仓库中。

---

## 12. Databricks 与 AWS 环境

### 12.1 已确认环境

| 项目 | 值 |
|---|---|
| Cloud | AWS |
| Region | `ap-southeast-2` |
| Catalog | `asx_dev` |
| Schemas | `bronze`, `silver`, `gold`, `ops` |
| S3 bucket | `databricks-stock-stream` |
| Managed location | `s3://databricks-stock-stream/asx_dev/` |
| Storage Credential | `cred_asx_s3` |
| IAM Role | `s3-databricks` |
| External Location | `el_asx_dev` |
| Volumes | `ops.checkpoints`, `ops.schemas` |

### 12.2 Unity Catalog

`setup/setup_unity_catalog.sql` 保存可审查、可重复执行的 SQL setup 定义。Catalog、schemas、external location、volumes 的现状以 Databricks 实际环境为准；已完成的 setup 应记录执行结果，避免重复创建或覆盖现有对象。

Storage Credential 已通过 Databricks UI 建立，不在 SQL 文件中创建凭证。

### 12.3 Compute

- 当前交互式 SQL 可使用已连接的 Serverless Starter Warehouse。
- **工作区只支持 Serverless（2026-12-10 部署时发现）**：`bundle deploy` 会拒绝任何 job cluster（"Only serverless compute is supported in the workspace"）。`resources/asx_index.jobs.yml` 不定义 job cluster；`resources/cluster_policy.json` 是未使用的旧设计产物，不创建、不应用。
- Notebook 任务不写 cluster 配置即跑在 Serverless 上；`spark_python_task` 任务需要 `environment_key` 加 job 级 `environments`（`environment_version: "2"`）。
- 部署的 Bronze/Silver 不是 continuous 流，而是每 5 分钟一次的 `available_now` 定时微批（Serverless 不支持 continuous trigger）；checkpoint 跨 run 保留，每次从上次停的地方继续。

---

## 13. Job 编排

通过 `resources/asx_index.jobs.yml` 定义 Databricks Jobs，并由 DAB 部署。

目标逻辑分为：

### 13.1 Streaming workflow

逻辑顺序：

1. `bronze_kafka_stream.py`
2. `silver_events.py`
3. `gold_streaming_aggregates.py`

负责 Kafka → Bronze → Silver；MA 不属于持续 Streaming workflow，而由小时级 Gold CDF batch 触发。部署的 Bronze/Silver 是每 5 分钟一次的 `available_now` 定时微批（工作区只支持 Serverless，continuous trigger 不可用），不是常驻流；每次运行靠 checkpoint 从上次停的地方继续。Streaming task 的运行模式、trigger、continuous / available-now 行为和任务依赖必须在 Job YAML 中明确。不能仅凭文件名推断 Job 会自动持续运行。

### 13.2 Batch workflow

目标任务包括：

1. `gold_star_schema.py`
2. `dq_gate.py`
3. `freshness_checks.py`
4. `pipeline_integrity_checks.py`
5. `recon_eod.py`（按收盘后时点运行）

Batch Job 初始设计包含小时级增量任务和收盘后 reconciliation。收盘任务应使用正确的 `Australia/Sydney` 时区 / 交易日判断，不能把 UTC cron 误当作全年固定的悉尼时间。

### 13.3 Job 运行原则

- `max_concurrent_runs` 按任务性质设置，避免同一 watermark / 目标表并发竞争。
- 失败重试要有次数上限和退避策略。
- 关键失败配置邮件或其他告警。
- Streaming 与 batch 的 checkpoint、watermark 和目标表写入边界要清楚。
- Job task 的依赖关系必须表达 gate 约束，DQ gate 失败时不得执行后续发布任务。

---

## 14. DAB 与 GitHub CI/CD

### 14.1 DAB

项目使用 Databricks Declarative Automation Bundles（DAB）部署 Databricks 项目资源。

`databricks.yml` 负责：

- Bundle 名称和 include 规则。
- dev target。
- workspace / artifact 配置。
- 非机密变量（例如 catalog、env、alert email）。
- 从安全位置引用 Kafka 等 secret，不在 YAML 中写入 secret 值。

`resources/asx_index.jobs.yml` 定义 Jobs；`resources/cluster_policy.json` 保存 Cluster Policy 定义或相关配置，并按实际 DAB / workspace 支持方式部署。

仅配置 `dev` target；不创建 `prod` target。Tag `v*.*.*` 不触发生产部署。

### 14.2 GitHub Actions

Workflow：`.github/workflows/ci-cd.yml`

| Trigger | Actions |
|---|---|
| Pull Request → `main` | Ruff lint、pytest unit tests、DAB bundle validation |
| Push → `main` | 通过 CI 后部署到 `dev`，然后运行 Databricks integration test Job |
| Tag `v*.*.*` | 仅标记版本；不部署 prod |

### 14.3 Authentication

- AWS 访问使用 GitHub Actions → AWS IAM Role 的 OIDC federation。
- Databricks CLI / DAB 使用 workspace 支持的 service principal / OAuth 等认证方式。
- Workspace host、client credentials、token（如采用）和其他 secrets 存放在 GitHub Secrets / 对应安全配置中。
- 不使用 Azure OIDC、Entra ID、Azure Key Vault 或 Azure DevOps。

---

## 15. 测试策略

单元测试和集成测试从项目早期就建立，不等到功能全部完成才补。

### 15.1 Unit tests

本地执行：

```bash
pytest tests/unit -q
ruff check src tests/unit
```

覆盖：

- JSON parse / schema mapping。
- DQ rule 行为。
- `quarantine / warn / fail` 结果。
- `symbol + bar_ts` 去重。
- 关键配置验证和边界情况。

单元测试应尽量使用本地 Spark fixture，不依赖真实 Kafka 或 Databricks Workspace。

### 15.2 Integration tests

`tests/integration/test_silver_to_gold_on_databricks.py` 在 Databricks dev 环境执行，验证：

- 测试输入能写入 / 读取相关 Delta 表。
- Silver → Gold 处理结果符合预期。
- 行数、主键唯一性和聚合结果正确。
- watermark 更新与任务成功状态一致。
- 重跑不会造成重复数据。

集成测试应使用隔离的测试数据或专用测试表 / schema，并在结束后清理测试资源；不得直接污染正式 dev 数据表。

### 15.3 MVP 验证

MVP 通过条件：

- Kafka 中可以看到 `^AXJO` 五分钟消息。
- Bronze 表成功接收数据。
- Silver 表解析成功且业务键去重正确。
- Gold fact 表成功生成数据。
- 新数据到来时可增量处理，而不是每次全量重算。
- 核心 schema 和结果可验证。

---

## 16. 开发方法与 AI 协作规则

本项目采用“先架构、再分阶段、再拆最小任务”的方式开发。

### 16.1 文档层级

1. `docs/architecture.md`：整体架构基线，定义目标、边界、数据流、模块、接口和非功能要求。
2. `docs/plans/phase-*.md`：每个开发阶段一份计划，定义范围、文件、步骤、依赖和验收标准。
3. Task MD：复杂模块可再拆成更小的任务说明，明确输入、输出、接口、测试和验收标准。

### 16.2 七个开发阶段

| 阶段 | 内容 | 主要交付物 |
|---|---|---|
| Phase 1 | Foundation：项目骨架、配置、schema、基础入口 | Project skeleton |
| Phase 2 | Ingestion：yfinance → Kafka | 可验证的 producer |
| Phase 3 | Transformation：Bronze → Silver → Gold 主数据流 | MVP data pipeline |
| Phase 4 | Data Quality：行级规则、quarantine、DQ metrics、gate | DQ capability |
| Phase 5 | Error Handling：重试、恢复、replay、rollback | Recovery capability |
| Phase 6 | Monitoring：run logs、freshness、reconciliation、alerts | Observability |
| Phase 7 | Deployment：DAB、GitHub Actions、dev integration test | Automated dev deployment |

**测试不是最后才添加的功能**：Phase 1 起就建立测试目录和测试约定；每个模块开发时同步编写 unit tests；MVP 阶段执行集成测试。Phase 4 的 Data Quality checks 是运行时数据质量能力，不等同于软件测试。

### 16.3 每个阶段的固定循环

1. 编写阶段 MD：目标、范围、依赖、涉及文件、接口、验收标准。
2. 拆分最小任务：一次处理一个模块或一组紧密相关的文件。
3. AI 开发代码：遵循已确认的架构和接口。
4. 测试与 review：执行 lint、unit tests、必要的 Databricks integration tests，并核对验收标准。
5. 更新文档和 Git：记录实际实现、测试结果和未解决问题；阶段完成后 Git commit。

### 16.4 AI 修改架构的规则

AI 不得未经确认擅自改变数据流、表名、接口契约、技术选型或部署边界。若发现架构问题：

1. 说明冲突和影响范围。
2. 提出修改方案及取舍。
3. 等待项目负责人确认。
4. 先更新 `docs/architecture.md` 和相关 phase plan。
5. 再修改代码和测试。

### 16.5 Definition of Done

一个阶段不能仅凭“代码已生成”视为完成。至少需要：

- 该阶段 MD 中的验收标准全部检查。
- 代码 review / lint 通过。
- 相关 unit tests 通过。
- 需要的集成测试通过，或明确记录尚未执行的原因。
- 文档与实际代码一致。
- 无未说明的接口变化。
- Git commit 已创建。

---

## 17. 当前已知状态与待验证事项

### 17.1 已确认 / 已完成

- 仅使用 `dev` 环境。
- 需要 `cluster_policy.json`。
- 需要 unit tests 和 integration tests。
- CI/CD 使用 AWS + Databricks + GitHub Actions。
- 不使用 Azure OIDC / Azure DevOps。
- `asx_dev` catalog 及 `bronze / silver / gold / ops` schemas 已建立。
- S3 bucket、Storage Credential、IAM Role、External Location 和相关 volumes 已有配置。
- `intraday_index_ingest.py` 已有草稿，但尚未完成端到端验证。

### 17.2 开发前 / 开发中必须验证

1. **Producer 的生产执行位置**：本地脚本运行与 Databricks Job 定时触发之间的执行环境冲突，必须在 Phase 2 / Phase 7 解决。
2. **Kafka 连接方式**：bootstrap 地址、认证、网络连通性、topic 配置和 secret 管理。
3. **yfinance 数据语义**：实际 timestamp label、交易时段边界、缺失 bar、历史修订和可用性。
4. **交易日历**：澳大利亚交易日、节假日、半日市和 DST。
5. **72 根预期 bar 的定义**：确认 Yahoo Finance 对 10:00 与 15:55 bar 的实际标记方式。
6. **Kafka producer 可靠性**：delivery callback、重试、失败消息恢复和重复发布。
7. **Structured Streaming checkpoint**：Volume 路径、权限、隔离和恢复测试。
8. **CDF 与 watermark**：启用 CDF、保留期限、首次启动、失败重跑和 retention 超期恢复。
9. **迟到 / 修订数据**：Gold fact 与 daily aggregate 如何处理历史 bar 的修订。
10. **DAB Job compute**：已确认——工作区只支持 Serverless（2026-12-10 部署时发现），不定义 job cluster，Cluster Policy 不适用。
11. **Cluster Policy schema**：不适用。`resources/cluster_policy.json` 是未使用的旧设计产物。
12. **Integration test isolation**：测试 schema / 表、并发运行和清理策略。
13. **GitHub → AWS OIDC 与 Databricks 身份认证**：角色信任策略、权限最小化和 secret 配置。

---

## 18. 架构变更记录

| 日期 | 变更 |
|---|---|
| 2026-12-07 | 建立 ASX 200 五分钟指数 Pipeline 架构基线；确定仅 dev、Cluster Policy、unit + integration tests、AWS + Databricks + GitHub Actions。 |
| 2026-12-07 | 确定先建立整体架构，再按阶段 MD 和最小任务逐步开发；每个阶段测试、更新文档并 Git commit。 |

## 19. 最小一致性修订：Gold Gate、CDF、MA、Replay 与 Jobs（2026-12-07）

以下规则覆盖本文中任何仍把 MA 视为连续 Streaming、或把 Gold gate 放在写入之后的历史描述；其他章节不变。具体数据契约见 `docs/architecture-decisions.md`。

1. **DQ Candidate**：对 `gold_fact`、`gold_daily`、`gold_ma` 各自固定 Silver Delta/CDF 版本范围，在 Job 内构造确定性 Candidate DataFrame（**不是新增永久表**），记录 `candidate_id` 与输入版本。若无法稳定重建同一 Candidate，才使用隔离的临时 staging snapshot。严格顺序：**CDF → Candidate → Validate → DQ Gate PASS → Gold MERGE → 该 Consumer Cursor**。FAIL/ERROR 时不写 Gold、不推进 cursor；目标写入后 cursor 失败时必须可幂等重试。
2. **独立 CDF Cursor**：`ops.watermarks` 三行 `gold_fact`、`gold_daily`、`gold_ma`；各自仅在**自身**目标写入和对应 gate 成功后推进，不能等待其他消费者。`fully_published_version` 定义为三个消费者均已初始化、对应 gate 有效时其 `last_committed_version` 的最小值；否则 `NOT_READY`。它表示读取就绪边界，**不保证跨表原子性**。
3. **MA 执行方式**：MA5/MA20 是每小时 CDF incremental batch；保留 `notebooks/gold_streaming_aggregates.py` 文件名但任务类型是 batch。统一重算函数处理正常更新和 Backfill。每个 Silver bar 保留一行 MA 结果：不足 5/20 根分别输出 NULL，不能用部分均值。
4. **日 Volume**：任何参与 bar 的 volume 为 NULL → daily volume 为 NULL、`volume_data_complete=false`；全部有值才 SUM 且标记 true。
5. **Last Arrival Wins / Replay**：正常新 Kafka 消息在固定单 Partition 中按原始 Offset 判断；Bronze replay 保留原 Offset。重新向 Kafka 发布旧 Yahoo bar 会获得**新 Offset**，不能据此认定为权威修正；Yahoo 历史 Backfill 无 Kafka Offset，必须走经审批的限定范围、可审计 Override（记录操作人、incident、来源、before/after、稳定 replay ID），复用 DQ 和 Silver MERGE，重复执行幂等。Silver 和受影响 Gold writer 暂停、Bronze 继续，验证后恢复原 Checkpoint/Cursor。
6. **Job 资源映射**：`resources/asx_index.jobs.yml` 计划固定以下 **7 个独立 Jobs 的 resource key**：`asx_bronze_stream`、`asx_silver_stream`、`asx_gold_batch`（内部 fact/daily/MA 各自 Gate/Cursor）、`asx_monitoring`、`asx_eod_reconciliation`、`asx_historical_backfill`（无 schedule，手动审批）、`asx_integration_test`。这些是待创建的配置键，不是已部署的 Job ID。Phase 7 负责写 YAML 并验证任务依赖和运行权限。
