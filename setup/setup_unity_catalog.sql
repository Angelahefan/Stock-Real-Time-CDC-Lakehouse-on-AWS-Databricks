-- ASX 大盘指数 pipeline：第 1 步，建 catalog 和 schema
-- 改自 ShopStream 的 setup_unity_catalog.sql
-- 这个版本改成 AWS S3 存储：asx_dev 的数据存在你自己的 S3 桶里，
-- 不是 Databricks 默认的 managed storage，也不是原来 Azure 的 abfss://。
--
-- 先填下面 3 处 TODO，再跑（没填之前跑了会报错，这是故意的）：
--   1. S3 桶名：databricks-stock-stream（已填）
--   2. S3 区域：ap-southeast-2（悉尼，已填）
--   3. IAM Role ARN：arn:aws:iam::597656881242:role/s3-databricks（已填）
--      注意：这个 Role 必须有 databricks-stock-stream 这个桶的读写权限，
--      并且信任关系里要允许 Databricks assume 它。建完 Storage Credential 后，
--      Databricks 会给你一个 External ID，要回填到 Role 的信任策略里，
--      否则跑到 CREATE EXTERNAL LOCATION / 建表那一步会报权限错。
--
-- 用法：在 Databricks 里新建一个 SQL notebook 或 SQL 查询，把这段粘贴进去，全部跑一遍。
-- 跑完验证：SHOW SCHEMAS IN asx_dev; 应该看到 bronze、silver、gold、ops。
-- 再验证存储位置：DESCRIBE CATALOG asx_dev; 看到的 MANAGED LOCATION 应该是 s3://...
--
-- 注意：Storage Credential 不要用 SQL 建 —— 你在 SQL 里跑
--   CREATE STORAGE CREDENTIAL ...
-- 会报 [PARSE_SYNTAX_ERROR] Syntax error at or near 'STORAGE'，
-- 说明你现在连的那个计算（cluster / SQL warehouse）不认 Unity Catalog 的这条命令，
-- 常见原因是 cluster 没开 Unity Catalog，或者版本太旧。
-- 所以这一步改在 UI 里做（下面第 0 步），建好之后再跑下面这段 SQL。
-- 第 0 步（在 Databricks UI 里做，不用写代码）：
--   左边点 Catalog > 顶部点 Connect > Credentials > Create credential
--   Credential Type 选 AWS IAM Role
--   Name 填 cred_asx_s3
--   IAM Role ARN 填 arn:aws:iam::597656881242:role/s3-databricks
--   点 Create，弹出来的对话框里复制 External ID，保存好。
--   然后再去 AWS，把这个 External ID 回填到 s3-databricks 这个 Role 的信任策略里
--   （还要让 Role 信任它自己，见官方文档 Step 3），否则后面会报权限错。
--   回到 Databricks，在 Credentials 里点这个 credential，点 Validate Configuration，
--   通过之后再跑下面这段 SQL。
-- 如果 UI 里也找不到 Credentials 入口，说明你的账号没有 CREATE STORAGE CREDENTIAL
-- 权限（需要 metastore admin），要找 workspace / metastore 管理员帮你建。
-- 备选（在 Python notebook 里跑，不用 SQL）：
--   from databricks.sdk import WorkspaceClient
--   from databricks.sdk.service.catalog import AwsIamRole
--   w = WorkspaceClient()
--   w.storage_credentials.create(
--       name="cred_asx_s3",
--       aws_iam_role=AwsIamRole(role_arn="arn:aws:iam::597656881242:role/s3-databricks"))
--   跑完同样要复制 External ID，回填到 Role 的信任策略里，再 Validate。

-- 再把 S3 桶注册成 External Location。
CREATE EXTERNAL LOCATION IF NOT EXISTS el_asx_dev
  URL 's3://databricks-stock-stream/asx_dev/'
  WITH (STORAGE CREDENTIAL cred_asx_s3)
  COMMENT 'Root of the ASX index dev lakehouse on S3';

CREATE CATALOG IF NOT EXISTS asx_dev
  MANAGED LOCATION 's3://databricks-stock-stream/asx_dev/'
  COMMENT 'ASX 200 index pipeline (dev): Yahoo Finance 5-minute bars, ^AXJO, via Kafka';

USE CATALOG asx_dev;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw, append-only, replayable copies of sources';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Cleaned, de-duplicated 5-minute index bars';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Business-level fact, moving averages, daily aggregates';
CREATE SCHEMA IF NOT EXISTS ops    COMMENT 'Pipeline audit, watermarks, DQ results, checkpoints';

-- COMMAND ----------

-- Bronze 的 landing volume 原来是指向 Azure 的外部路径，这里先不建外部 volume，
-- 只建 ops 下面的 checkpoint volume，Bronze / Silver / Gold 的表都用 Delta 表，不依赖外部文件。
CREATE VOLUME IF NOT EXISTS ops.checkpoints COMMENT 'Structured Streaming checkpoints';
CREATE VOLUME IF NOT EXISTS ops.schemas     COMMENT 'Auto Loader schema locations';

-- COMMAND ----------

-- 授权这段先注释掉：原文件是授权给 data-engineers、data-analysts 这两个组，
-- 和 sp-shopstream-jobs 这个服务账号，如果你的 workspace 里没有这些组或账号，跑了会报错。
-- 等你确认了组名和账号名，再把下面这段取消注释，组名换成你自己的。
-- GRANT USE CATALOG ON CATALOG asx_dev TO `data-engineers`;
-- GRANT USE CATALOG ON CATALOG asx_dev TO `data-analysts`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA bronze TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA silver TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA gold   TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA ops    TO `data-engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `data-analysts`;

-- COMMAND ----------

SHOW SCHEMAS IN asx_dev;
