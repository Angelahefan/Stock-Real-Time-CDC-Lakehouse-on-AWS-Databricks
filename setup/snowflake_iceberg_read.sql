-- Snowflake read side for the Iceberg Gold mirror.
-- Verified live 2026-12-29: Snowflake read asx_gold.agg_daily_asx_index
-- through this external volume + Glue catalog integration.
-- Replace <AWS_ACCOUNT_ID> before running.
--
-- Trust backfill (aws/iceberg/snowflake-read-trust.json): after creating
-- the volume and the catalog integration, DESC both and put BOTH external
-- IDs into the snowflake-asx-iceberg-read role trust policy:
--   DESC EXTERNAL VOLUME asx_iceberg_vol
--     -> STORAGE_AWS_IAM_USER_ARN, STORAGE_AWS_EXTERNAL_ID
--   DESC CATALOG INTEGRATION asx_glue_int
--     -> GLUE_AWS_IAM_USER_ARN, GLUE_AWS_EXTERNAL_ID
-- Both share the same Snowflake IAM user but have different external IDs;
-- the trust condition must list both, or AssumeRole fails with 403.
-- The read policy must also allow glue:GetCatalog, or queries fail with
-- "not authorized to perform: glue:GetCatalog".

CREATE EXTERNAL VOLUME asx_iceberg_vol
  STORAGE_LOCATIONS = ((
    NAME = 'asx-s3'
    STORAGE_PROVIDER = 'S3'
    STORAGE_BASE_URL = 's3://databricks-stock-stream/iceberg/asx/'
    STORAGE_AWS_ROLE_ARN =
      'arn:aws:iam::<AWS_ACCOUNT_ID>:role/snowflake-asx-iceberg-read'
  ))
  ALLOW_WRITES = FALSE;

CREATE CATALOG INTEGRATION asx_glue_int
  CATALOG_SOURCE = GLUE
  TABLE_FORMAT = ICEBERG
  GLUE_AWS_ROLE_ARN =
    'arn:aws:iam::<AWS_ACCOUNT_ID>:role/snowflake-asx-iceberg-read'
  GLUE_CATALOG_ID = '<AWS_ACCOUNT_ID>'
  ENABLED = TRUE;

-- EXTERNAL_VOLUME is required here: without credential vending on the
-- catalog integration, omitting it fails validation.
CREATE DATABASE asx_lake
  LINKED_CATALOG = (CATALOG = 'asx_glue_int')
  EXTERNAL_VOLUME = asx_iceberg_vol;

-- Verify (allow ~30s for catalog sync after creating the database):
-- SELECT * FROM asx_lake.asx_gold.agg_daily_asx_index
-- ORDER BY trading_date DESC LIMIT 5;
