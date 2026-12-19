-- ASX market index pipeline: step 1, create the catalog and schemas
-- Adapted from ShopStream's setup_unity_catalog.sql
-- This version uses AWS S3 storage: asx_dev data lives in your own S3 bucket,
-- not Databricks default managed storage, and not the original Azure abfss://.
--
-- Fill in the 3 TODOs below before running (running before that errors, by design):
--   1. S3 bucket: databricks-stock-stream (filled)
--   2. S3 region: ap-southeast-2 (Sydney, filled)
--   3. IAM Role ARN: arn:aws:iam::597656881242:role/s3-databricks (filled)
--      Note: this role must have read/write access to the databricks-stock-stream bucket,
--      and its trust policy must allow Databricks to assume it. After creating the
--      Storage Credential, Databricks gives you an External ID to add back into the
--      role's trust policy, otherwise CREATE EXTERNAL LOCATION / table creation
--      fails with a permission error.
--
-- Usage: create a SQL notebook or SQL query in Databricks, paste this in, run it all.
-- Verify after running: SHOW SCHEMAS IN asx_dev; should show bronze, silver, gold, ops.
-- Verify storage location: DESCRIBE CATALOG asx_dev; MANAGED LOCATION should be s3://...
--
-- Note: do not create the Storage Credential with SQL -- running
--   CREATE STORAGE CREDENTIAL ...
-- in SQL gives [PARSE_SYNTAX_ERROR] Syntax error at or near 'STORAGE',
-- meaning the compute you are connected to (cluster / SQL warehouse) does not
-- recognise this Unity Catalog command, commonly because the cluster does not
-- have Unity Catalog enabled, or the version is too old.
-- So do this step in the UI instead (step 0 below), then run the SQL below.
-- Step 0 (in the Databricks UI, no code):
--   Left side: Catalog > top: Connect > Credentials > Create credential
--   Credential Type: AWS IAM Role
--   Name: cred_asx_s3
--   IAM Role ARN: arn:aws:iam::597656881242:role/s3-databricks
--   Click Create, copy the External ID from the dialog and save it.
--   Then in AWS, add that External ID to the s3-databricks role's trust policy
--   (the role must also trust itself, see official docs Step 3), otherwise
--   later steps fail with permission errors.
--   Back in Databricks, open the credential under Credentials, click
--   Validate Configuration, and only run the SQL below after it passes.
-- If there is no Credentials entry in the UI either, your account lacks
-- CREATE STORAGE CREDENTIAL permission (needs metastore admin); ask a
-- workspace / metastore admin to create it for you.
-- Alternative (run in a Python notebook, no SQL):
--   from databricks.sdk import WorkspaceClient
--   from databricks.sdk.service.catalog import AwsIamRole
--   w = WorkspaceClient()
--   w.storage_credentials.create(
--       name="cred_asx_s3",
--       aws_iam_role=AwsIamRole(role_arn="arn:aws:iam::597656881242:role/s3-databricks"))
--   After running, still copy the External ID into the role trust policy, then Validate.

-- Register the S3 bucket as an External Location.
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

-- The Bronze landing volume originally pointed at an external Azure path; no external
-- volume is created here for now, only the checkpoint volume under ops. Bronze / Silver /
-- Gold tables are all Delta tables and do not depend on external files.
CREATE VOLUME IF NOT EXISTS ops.checkpoints COMMENT 'Structured Streaming checkpoints';
CREATE VOLUME IF NOT EXISTS ops.schemas     COMMENT 'Auto Loader schema locations';

-- COMMAND ----------

-- Grants are commented out for now: the original file granted to the data-engineers
-- and data-analysts groups and the sp-shopstream-jobs service account; if your
-- workspace does not have those groups or account, running this errors.
-- Once you confirm the group and account names, uncomment below and use your own names.
-- GRANT USE CATALOG ON CATALOG asx_dev TO `data-engineers`;
-- GRANT USE CATALOG ON CATALOG asx_dev TO `data-analysts`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA bronze TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA silver TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA gold   TO `data-engineers`;
-- GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA ops    TO `data-engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `data-analysts`;

-- COMMAND ----------

SHOW SCHEMAS IN asx_dev;
