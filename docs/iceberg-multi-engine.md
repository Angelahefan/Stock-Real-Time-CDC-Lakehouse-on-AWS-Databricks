# ASX Pipeline Iceberg 多引擎架构设计

日期：2026-12-27（状态更新 2026-12-29）
状态：路线 C 已实施。2026-12-29 手动 dispatch 首次发布成功，Athena 与 Snowflake 均已读到 `asx_gold.agg_daily_asx_index`（Snowflake 经 external volume `asx_iceberg_vol` + Glue catalog integration `asx_glue_int` + linked database `asx_lake`，只读）。定时发布（17:30 Sydney）尚未验证——首次为手动触发，schedule 触发待观察。
对象：`Angelahefan/Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks`，本地 `~/workspace/asx-skeleton`

## 1. 结论先行

目标不是把 ASX pipeline 搬走，也不是让 Snowflake/Azure 写同一张表。目标是：

> Databricks 继续是唯一 writer；Gold 数据以 Iceberg 形式开放给 Snowflake（和可选 Azure）只读查询。一份数据，多引擎读。

推荐分两步，不要一步到位：

1. **Phase 0 spike（先验证，再决定）**：在测试表上开 Delta UniForm Iceberg reads，试 Snowflake 能否经 Unity Catalog Iceberg REST endpoint 读到。原因是 AWS 侧 Databricks 几乎肯定是 Free Edition，而 Free Edition 没有 account console、metastore 不在自己手里，外部数据访问（external data access）开关大概率开不了。这一点没有验证之前，不能承诺 UC REST 路线能走通。
2. **主路线（不依赖 UC 外部访问）**：Gold 每日发布一份 native Iceberg 镜像到现有 S3 bucket，注册在 AWS Glue Data Catalog；Snowflake 用 catalog integration 读 Glue，Athena 也能读同一张表。这条路绕开 Free Edition 限制，catalog 独立于 Databricks，面试时也更能讲清"catalog 是谁、谁能写、谁只能读"。

如果 Phase 0 证明 UC REST 能通，UniForm 是更优解（一份 Parquet、零复制、零同步任务），镜像路线作废。两条路的取舍见第 5 节。

## 2. 现状（repo 实际对象）

| 项 | 值 |
|---|---|
| 平台 | Databricks on AWS，serverless-only，几乎肯定 Free Edition（$0） |
| Catalog | `asx_dev`，schemas `bronze/silver/gold/ops` |
| S3 | bucket `databricks-stock-stream`，`ap-southeast-2`，managed location `s3://databricks-stock-stream/asx_dev/` |
| External location | `el_asx_dev` → `s3://databricks-stock-stream/asx_dev/`，storage credential `cred_asx_s3`，IAM role `s3-databricks` |
| Bronze | `asx_dev.bronze.kafka_asx_index`（`notebooks/bronze_kafka_stream.py`，每 5 分钟 available_now 微批） |
| Silver | `asx_dev.silver.asx_index_5m`（`notebooks/silver_events.py`，CDF 开启） |
| Gold fact | `asx_dev.gold.fact_asx_index_5m`（symbol, bar_ts, OHLCV, topic/partition/offset, fingerprint） |
| Gold daily | `asx_dev.gold.agg_daily_asx_index`（symbol, trading_date, OHLC, volume, volume_data_complete, bar_count） |
| Gold MA | `asx_dev.gold.agg_asx_index_5m_ma`（symbol, bar_ts, ma5, ma20） |
| Gold dims | `asx_dev.gold.dim_index`（一行 `^AXJO`）、`asx_dev.gold.dim_date`（2020–2030） |
| Gold 写入 | `notebooks/gold_star_schema.py` + `notebooks/gold_streaming_aggregates.py`，Job `asx_gold_batch` 每小时，CDF + `ops.watermarks` 独立 cursor，逻辑在 `src/asx_index/tables.py` |
| 编排 | `resources/asx_index.jobs.yml`（7 个 job），bundle `asx_index`，target dev only |
| EOD | Job `asx_eod_reconciliation` 周一至周五 17:00 Sydney，`ops/recon_eod.py` |

数据量极小：`agg_daily_asx_index` 每天 1 行；`fact_asx_index_5m` 正常交易日 72 行、提前收盘日 50 行。这个量级决定了所有成本结论——存储和扫描都是分级以下，真正的成本只有 Snowflake warehouse 的最小计费单位和人的配置时间。

## 3. 开放范围：只开 Gold，不开 Bronze/Silver

| 表 | 开放？ | 理由 |
|---|---|---|
| `gold.agg_daily_asx_index` | 第一期 | 日线汇总，最适合跨引擎演示和 BI 查询；每天 1 行，验证最简单 |
| `gold.fact_asx_index_5m` | 第二期 | 5 分钟事实，证明不是只开放了一张玩具表；含 topic/partition/offset/fingerprint 等内部字段，开放前决定是否裁剪列 |
| `gold.agg_asx_index_5m_ma` | 可选 | 与 fact 同粒度，价值低，最后再说 |
| `gold.dim_index` / `dim_date` | 不开 | 维度表跨引擎无意义，需要时在读端重建 |
| Silver / Bronze | 不开 | 内部加工层，含 Kafka 元数据和 quarantine 语义；公司标准也是只开放 Gold/serving 层 |

原则：**单 writer**。Databricks 是唯一写入方；Snowflake、Athena、Azure 全部只读。任何引擎都不许回写 Iceberg 表——UniForm 路线下 Iceberg 客户端本来就只读；Glue 镜像路线下靠 IAM 权限强制只读（见第 7 节）。

## 4. Iceberg 是什么（一句话版）

Iceberg 是开源表格式（Apache 项目）：数据仍是 Parquet 文件，上面加一层 metadata（metadata.json → manifest list → manifest → data files），记录"这张表当前版本由哪些文件组成"。引擎先问 catalog"当前 metadata 在哪"，再按 metadata 读 Parquet。所以"一份数据多引擎"的关键不在文件，在 **catalog**：谁保管当前版本指针，谁就是这张表的权威。

Delta 同理（Parquet + `_delta_log`）。UniForm 就是让一张 Delta 表同时生成 Iceberg metadata，同一批 Parquet 文件被两种 metadata 描述。

## 5. 三条路线对比

### 路线 A：Delta UniForm + Unity Catalog Iceberg REST（理想，但 Free Edition 存疑）

做法：对 Gold 表开 Iceberg reads：

```sql
ALTER TABLE asx_dev.gold.agg_daily_asx_index SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg');
```

Databricks 在每次 Delta commit 后异步生成 Iceberg metadata（同一批 Parquet，零复制）。Snowflake 建 ICEBERG_REST catalog integration 指向 workspace 的 `/api/2.1/unity-catalog/iceberg-rest` endpoint，catalog-linked database 自动发现表。

前置条件（官方文档）：表在 UC 注册（满足）、column mapping（ALTER 时开）、`minReaderVersion >= 2` / `minWriterVersion >= 7`（需查 `DESCRIBE DETAIL`）、写入 runtime >= 14.3 LTS（serverless 满足）、IcebergCompatV2 下不能有 deletion vectors（需查表属性；Gold 表由 `src/asx_index/tables.py` 建表，未显式开 DV，但 Predictive Optimization 可能开过，要查）。

外部访问前置条件（这才是卡点）：metastore 级 external data access 开关 + schema 级 `EXTERNAL USE SCHEMA` grant + 一个能给 Snowflake 用的 Databricks 身份（PAT 或 OAuth service principal）。Free Edition 无 account console、无 account-level API、metastore 由 Databricks 托管，公开资料显示 Free Edition 开不了 external data access。她的 workspace 又有自己的 S3 external location 和 200+ job runs，与公开 Free Edition 限制不完全吻合，所以**不能断言不行，必须 spike 实测**。

注意 ALTER 的不可逆性：开 IcebergCompatV2 后 writer protocol 升级，`columnMapping` 和 `IcebergCompatV2` table feature 不能再 drop（`delta.universalFormat.enabledFormats` 可以 unset 停生成 metadata，但协议升级退不回）。所以先在测试表上做，不直接动生产 Gold。

### 路线 B：UniForm + Snowflake 直读 S3 metadata.json（绕行，半自动）

她的 Gold 表文件就在自己的 S3 bucket 里。UniForm 生成的 Iceberg metadata 在表目录下 `metadata/<version>-<uuid>.metadata.json`。Snowflake 支持 OBJECT_STORE catalog integration + external volume 直接指向 metadata 文件读 Iceberg 表，完全不经过 UC。

缺点：OBJECT_STORE + Iceberg 没有 auto-refresh（auto-refresh 只支持 Delta 格式的 object store integration 和 REST/Glue catalog）。每次 Gold 更新后 metadata 文件名变，Snowflake 侧要手动 `ALTER ICEBERG TABLE ... REFRESH '<新路径>'`。Gold 每小时更新，手动刷新不可接受；除非加一个小任务每天 EOD 后自动刷新（GitHub Actions 调 Snowflake SQL），那就变成"每天一份快照"，新鲜度降级。适合做 Phase 0 的旁证（证明 UniForm metadata 本身 Snowflake 能读），不适合做最终形态。

### 路线 C：Native Iceberg 镜像 + AWS Glue catalog（推荐主路线，不依赖 UC）

每日 EOD 后，一个发布任务把 Gold 读出来，写成 native Iceberg 表到同一 bucket 的新前缀，注册在 Glue Data Catalog：

```
s3://databricks-stock-stream/iceberg/asx/gold/agg_daily_asx_index/
  metadata/  data/
```

注意前缀放在 `asx_dev/` 之外：`el_asx_dev` 只覆盖 `asx_dev/`，镜像表不归 UC 管，避免 UC 路径重叠规则和权限纠缠；也避免 Databricks 侧误以为是自己的表。

读端：
- Snowflake：catalog integration（Glue 原生 `CATALOG_SOURCE = GLUE` 或 Glue Iceberg REST endpoint `https://glue.ap-southeast-2.amazonaws.com/iceberg`，SigV4）+ external volume（S3 只读 IAM role）+ catalog-linked database 自动发现、auto-refresh 轮询。
- Athena：Glue catalog 原生可查，零额外配置，是免费的第二引擎验证。
- Azure：见第 9 节。

写端选型：发布任务跑在哪？
- **GitHub Actions + PyIceberg**（推荐）：读 Gold 用 Databricks SQL Statement Execution API 或 SQL connector（已有 `DATABRICKS_HOST`/`DATABRICKS_TOKEN` secret 模式，web-tracking 项目用过）；写 Iceberg 用 PyIceberg 的 Glue catalog（`pyiceberg[catalog-glue,s3fs]`），AWS 侧用 OIDC role（Salesforce/web-tracking 已有同款模式，注意 immutable sub 带数字 ID 的坑）。数据量每天几十行，Actions 免费额度内。
- Databricks notebook 内写 Iceberg：serverless 不能随便加 Iceberg Spark jar，且 Databricks 对非 UC catalog 的 Iceberg 表是 foreign/read-only 定位，这条路在 Free Edition 上更不确定。不选。

代价：多一份数据副本（几 KB，忽略）、多一个同步任务（要做幂等和对账，见第 8 节）、新鲜度是"每日 EOD 后"而非小时级。换来：catalog 独立、任何 Iceberg 引擎都能读、不受 Free Edition 限制、面试可讲完整的 catalog/IAM/同步设计。

### 对比表

| | A: UniForm + UC REST | B: UniForm + 直读 metadata | C: Glue 镜像 |
|---|---|---|---|
| 数据副本 | 1 份 | 1 份 | 2 份（镜像几 KB） |
| 同步任务 | 无（异步生成 metadata） | 需刷新任务 | 有（每日发布） |
| 新鲜度 | 分钟级（metadata 异步生成后） | 每日 | 每日 EOD 后 |
| Free Edition 可行性 | 存疑，必须 spike | 可行（文件在自己 S3） | 可行 |
| Catalog 权威 | Unity Catalog | 无（文件指针） | AWS Glue |
| Snowflake auto-refresh | 支持 | 不支持（Iceberg OBJECT_STORE） | 支持 |
| Athena 可读 | 否（UC REST 需配置且受限） | 否 | 是，原生 |
| 不可逆改动 | Gold 表协议升级 | 同 A | 无（不动 Gold 表） |
| 面试讲述价值 | UniForm 概念 | 低 | catalog 选型、IAM、幂等发布、对账 |

## 6. 推荐架构（路线 C 为主，A 为 spike）

```
Yahoo Finance -> Kafka -> Bronze -> Silver -> Gold (Delta, Databricks 唯一 writer)
                                                    |
                                          每日 17:30 Sydney 后
                                          GitHub Actions 发布任务
                                          (读 Gold SQL API, PyIceberg 写)
                                                    |
                              s3://databricks-stock-stream/iceberg/asx/gold/agg_daily_asx_index
                              catalog: AWS Glue Data Catalog (db: asx_gold)
                                                    |
                          +-------------------------+-------------------------+
                          |                         |                         |
                     Snowflake                 Athena                  Azure (可选)
                  catalog integration       Glue 原生查询          OneLake shortcut /
                  + external volume                                ADLS 复制后读
                  只读                      只读                   只读
```

设计要点：

- **发布时间**：EOD reconciliation 17:00 跑完之后。发布任务先查 `asx_dev.ops.reconciliation_results` 当日 status = OK 才发布；GAP/ERROR 时不发布、任务失败告警。等于把已有 DQ gate 延伸到发布环节——数据没对平就不对外开放。
- **发布粒度**：按 `trading_date` 分区替换（Iceberg partition overwrite），每次发布重写最近 N 天（建议 5 个交易日），覆盖迟到/修订 bar 引起的 Gold 修正。幂等：同一天重跑结果一致。
- **Schema**：镜像表 schema 与 Gold 一致，`trading_date` 做 partition field（day transform 或 identity，数据量小用 identity）。`fact_asx_index_5m` 第二期开放时裁掉 topic/partition/offset/fingerprint，只留 symbol/bar_ts/OHLCV。
- **Catalog 命名**：Glue database `asx_gold`，表名与 Gold 同名 `agg_daily_asx_index`，方便两边对账 SQL 对照。
- **版本与回滚**：Iceberg snapshot 天然保留历史；发布出问题时 Snowflake/Athena 可 time travel 到上一 snapshot，修复后重新发布。Snapshot 过期清理由发布任务顺带做（保留 30 天）。

## 7. 权限设计（IAM 最小权限）

新增三个 IAM role，互不复用现有 `s3-databricks`：

| Role | 谁用 | 权限 |
|---|---|---|
| `asx-iceberg-publisher` | GitHub Actions OIDC | S3 `iceberg/asx/*` 读写删；Glue `asx_gold` 库表读写。Trust policy 用 immutable sub：`repo:Angelahefan@60181005/Stock-Real-Time-CDC-Lakehouse-on-AWS-Databricks@<repo-id>:*`（repo id 实施时查 API 确认，不猜） |
| `snowflake-asx-iceberg-read` | Snowflake external volume + catalog integration | S3 `iceberg/asx/*` 只读（GetObject/ListBucket）；Glue 只读（GetTable/GetDatabase 等）。Trust 给 Snowflake 生成的 IAM user ARN + external ID（建 external volume 后 `DESC` 拿到再回填） |
| （Athena） | 她本人 AWS 身份 | 已有权限即可，Glue + S3 读 |

Databricks token：发布任务读 Gold 用的 token 只需 SQL 执行权限，单独建一个、设过期、放 GitHub secret，不复用 bundle deploy 的 token（那个 scope 刚在 2026-12-27 扩过 workspace+jobs+pipelines+clusters，权限过大）。

Snowflake 侧对象（实施时在她的 trial 账号 `aurqkjy-jr25425` 建，注意 trial 到期约 2027-01-14，过期前决定去留）：

```sql
CREATE EXTERNAL VOLUME asx_iceberg_vol
  STORAGE_LOCATIONS = ((NAME='asx-s3' STORAGE_PROVIDER='S3'
    STORAGE_BASE_URL='s3://databricks-stock-stream/iceberg/asx/'
    STORAGE_AWS_ROLE_ARN='arn:aws:iam::<account>:role/snowflake-asx-iceberg-read'));
CREATE CATALOG INTEGRATION asx_glue_int
  CATALOG_SOURCE = GLUE TABLE_FORMAT = ICEBERG
  GLUE_AWS_ROLE_ARN = '...' GLUE_CATALOG_ID = '<account>' ENABLED = TRUE;
CREATE DATABASE asx_lake LINKED_CATALOG = (CATALOG = 'asx_glue_int');
```

以上是形态示意，参数名实施时以 Snowflake 当时文档为准逐条核对，不凭记忆下生产 SQL。

## 8. 同步、对账与新鲜度

- **Watermark**：发布任务把每次发布记录写回 Databricks `asx_dev.ops.pipeline_runs`（或新表 `ops.iceberg_publish_runs`）：run_id、trading_date 范围、rows、source Gold 行数、Iceberg snapshot id、status。沿用现有 ops 模式，不另发明日志系统。
- **对账**：发布后任务内校验——Gold 侧 `SELECT count(*), sum(close), max(trading_date)` 与 Iceberg 侧（PyIceberg scan 或 Athena 查询）比对，不一致则任务失败、不推进 watermark。面试可讲：发布不是"写完就算"，是"写完对平才算"。
- **新鲜度口径**：对外承诺"交易日 17:30 Sydney 后可见当日日线"。Snowflake auto-refresh 轮询间隔设 3600 秒足够（默认 30 秒轮询对每日更新是浪费，且轮询本身有 serverless 计费）。
- **迟到修正**：Gold 被 backfill/修订后，下一次发布重写最近 5 个交易日自动覆盖；超过 5 天的历史修正走手动发布指定日期范围（workflow_dispatch 参数 start/end）。

## 9. Azure 选项（可选，第三期）

数据在 AWS S3，Azure 读有三条路，按推荐顺序：

1. **Microsoft Fabric OneLake shortcut**：OneLake 可建指向 S3 Iceberg 表的 shortcut，Fabric 内直接查，不复制数据。需要 Fabric capacity——她的 RMIT 账号是 Power BI Pro，无 Premium/PPU/Fabric，此路在 RMIT tenant 走不通；个人 Fabric trial 可演示但有期限。
2. **Azure Databricks 读 S3**：她已有 Azure Databricks Premium（学生 credit，healthcare 项目，当前暂停省钱）。建 external location 指向 S3 `iceberg/asx/`（跨云 credential），Spark 以 Iceberg foreign table 读。缺点：烧学生 credit，且为演示重启 Azure 环境不划算；只在面试需要"三云都读过"证据时做一次性验证，查完即停。
3. **复制到 ADLS Gen2**：发布任务同时写一份到 ADLS（`stctdev2026b`），Azure 侧 Synapse Spark / Fabric 读 ADLS 上的 Iceberg。跨云流量每天几 KB，分级费用；但多一份副本多一份对账，架构上从"一份数据多引擎"退化成"多份副本"，讲述时要诚实区分。

结论：Azure 不是第一期目标。Snowflake + Athena 两个引擎读同一张 Glue Iceberg 表，已经完整证明"一份数据多引擎"；Azure 作为可选扩展写进架构，不承诺实施。

## 10. 成本

| 项 | 估算 | 说明 |
|---|---|---|
| Databricks | $0 | Free Edition 现状不变；发布任务读 Gold 走 SQL API，serverless warehouse 用量极小，在免费额度内（额度不公开，超限当天停机是已知风险） |
| S3 存储 | < $0.01/月 | 镜像表 + metadata，KB 级；请求数每日个位数 |
| Glue Data Catalog | $0 | 每月前 100 万对象/请求免费，本项目用量可忽略 |
| GitHub Actions | $0 | 每日一次、分钟级，免费额度内 |
| Snowflake | trial credit 内 | 查询用 X-Small warehouse，60 秒最小计费/次；auto-refresh 轮询设长间隔。Trial 到期 2027-01-14 后若转付费，按次查询成本仍是分级，但账号本身要决定去留 |
| Azure（若做） | 学生 credit | 一次性验证，查完停；不做常驻 |
| 跨云流量 | 分级 | 仅 Azure 路线 2/3 有，每天 KB 级 |

总增量成本：约 $0/月（trial 期内）。真正的约束不是钱，是 Snowflake trial 到期日和 Free Edition 额度。

## 11. 实施步骤

### Phase 0：Spike（约 1 小时，先做）

1. 查 Gold 表现状：`DESCRIBE DETAIL asx_dev.gold.agg_daily_asx_index`（protocol 版本、location、是否有 deletion vectors 相关属性）、`SHOW TBLPROPERTIES`。
2. 建测试表 `asx_dev.gold.agg_daily_iceberg_test`（CTAS 复制 agg_daily），在它上面开 UniForm（第 5 节 ALTER），确认 `DESCRIBE EXTENDED` 出现 Delta Uniform Iceberg 段、`converted_delta_version` 有值。
3. 试 external access：Catalog 设置里找 external data access 开关；试 `GRANT EXTERNAL USE SCHEMA ON SCHEMA asx_dev.gold TO ...`。开不了/无权限 → 路线 A 判定不可行，记录证据，转路线 C，不纠结。
4. 若 A 可行：Snowflake 建 ICEBERG_REST catalog integration 指向 UC endpoint，查测试表，成功则改走 A，本文档更新。
5. 旁证（可选）：S3 里找到测试表 `metadata/*.metadata.json`，Snowflake OBJECT_STORE 方式读一次，证明 UniForm metadata 本身兼容。

### Phase 1：Glue 镜像发布（约 2 小时）

1. AWS：建 Glue database `asx_gold`；建 IAM role `asx-iceberg-publisher`（OIDC trust，immutable sub 先查 repo id）与 `snowflake-asx-iceberg-read`（先建 role，trust 待 Snowflake 回填）。
2. 代码（Muse 写、推 GitHub）：`ops/publish_iceberg_mirror.py`——读 reconciliation status → SQL API 读 Gold 最近 5 个交易日 → PyIceberg 按 trading_date overwrite 分区 → 对账校验 → 写 publish 记录；`tests/unit/test_publish_iceberg_mirror.py` 覆盖幂等、GAP 时拒绝发布、对账不一致失败。
3. Workflow 文件由 Angela 在 GitHub 手动创建（Muse App 无 workflows 写权限）：`.github/workflows/publish-iceberg.yml`，cron 周一至周五 17:30 Sydney 对应 UTC（注意夏令时，GitHub cron 是 UTC，AEDT/AEST 切换要处理——或用现有 Lambda/EventBridge 触发模式，她 Salesforce 项目已用过 EventBridge Scheduler 带时区）。Secrets：`DATABRICKS_HOST`、`DATABRICKS_TOKEN`（专用小权限 token）、`AWS_ROLE_ARN`。
4. 首次手动 dispatch 发布全量历史，Athena 查 `asx_gold.agg_daily_asx_index` 验证。

### Phase 2：Snowflake 接入（约 1 小时）

1. Snowflake 建 external volume + catalog integration + catalog-linked database（第 7 节形态，参数逐条核对当时文档）。
2. `DESC EXTERNAL VOLUME` / `DESC CATALOG INTEGRATION` 拿 Snowflake IAM 身份，回填 AWS role trust policy。
3. 查表、与 Databricks Gold 对账（行数、sum(close)、最新 trading_date 三方一致：Databricks / Athena / Snowflake）。
4. auto-refresh 间隔设 3600 秒；warehouse auto-suspend 60 秒。

### Phase 3（可选）：fact 表开放 / Azure 验证

按第 3、9 节，单独决策，不默认做。

## 12. 验证标准（做完才算数）

- [ ] Athena 与 Snowflake 查到同一张 `agg_daily_asx_index`，行数/sum(close)/max(trading_date) 与 Databricks Gold 一致
- [ ] 次日 EOD 后镜像自动更新到新交易日，无手动干预
- [ ] 发布任务重跑幂等（行数不变）
- [ ] reconciliation GAP 时发布任务拒绝发布并失败可见（可用测试日期模拟）
- [ ] Snowflake 侧尝试 INSERT 被权限拒绝（只读强制生效）
- [ ] 成本复查：AWS 账单无新增可见项，Snowflake credit 消耗可忽略

未验证前不对外宣称"已实现多引擎"；Phase 0 结果出来前不宣称 UC REST 可用。

## 13. 风险与未决问题

1. **Free Edition 外部访问**：路线 A 的生死项，Phase 0 实测决定。即使 spike 成功，Free Edition 无 SLA、额度不公开，面试讲述要诚实标注环境等级。
2. **UniForm 协议升级不可逆**：只在测试表上试；生产 Gold 开不开，spike 后单独决策。
3. **Snowflake trial 到期（约 2027-01-14）**：镜像和 Glue catalog 在 AWS 侧不受影响；Snowflake 读端到期后失效，Athena 仍可读。决定是否续费/迁移前，架构不依赖 Snowflake 存活。
4. **Gold 每小时更新 vs 每日发布**：镜像新鲜度是日级。若将来要小时级，发布任务改每小时跑即可（成本仍可忽略），但要重新评估 reconciliation gate 的适用时点。
5. **PyIceberg Glue catalog 成熟度**：实施时锁定版本并实测 partition overwrite 语义；若 PyIceberg 写 Glue 有坑，备选是 Athena `INSERT INTO` Iceberg 表（Athena 原生支持 Iceberg DML）由 Actions 调 Athena API。
6. **Token 管理**：新增一个 Databricks token 和两个 IAM role，纳入现有 PAT 轮换清单；token 设过期并记录到期日。
7. **fact 表内部字段**：开放前裁列决策未定（topic/partition/offset/fingerprint 是否暴露）。

## 14. 面试讲述口径（实施并验证后）

可以说：Gold 层以 Iceberg 开放、Databricks 单 writer、Glue 做 catalog、Snowflake 与 Athena 只读同一张表、发布带 reconciliation gate 和对账校验、IAM 最小权限分 publisher/reader。

不能说：Snowflake/Azure 能写这张表；UC Iceberg REST 已打通（除非 Phase 0 证明）；实时多引擎（新鲜度是日级）；Azure 已接入（除非 Phase 3 做了）。

一句话版：*"The Gold layer is published as Apache Iceberg on S3 with Glue as the catalog, so Snowflake and Athena read the same table Databricks writes — one copy, multiple engines, single writer."*
