-- Snowflake read side for the Iceberg Gold mirror. NOT run yet.
-- Replace <AWS_ACCOUNT_ID> before running; verify parameter names
-- against current Snowflake docs at implementation time.
-- After creating, DESC the volume/integration and backfill the
-- Snowflake IAM identity into aws/iceberg/snowflake-read-trust.json.

CREATE EXTERNAL VOLUME asx_iceberg_vol
  STORAGE_LOCATIONS = ((
    NAME = 'asx-s3'
    STORAGE_PROVIDER = 'S3'
    STORAGE_BASE_URL = 's3://databricks-stock-stream/iceberg/asx/'
    STORAGE_AWS_ROLE_ARN =
      'arn:aws:iam::<AWS_ACCOUNT_ID>:role/snowflake-asx-iceberg-read'
  ));

CREATE CATALOG INTEGRATION asx_glue_int
  CATALOG_SOURCE = GLUE
  TABLE_FORMAT = ICEBERG
  GLUE_AWS_ROLE_ARN =
    'arn:aws:iam::<AWS_ACCOUNT_ID>:role/snowflake-asx-iceberg-read'
  GLUE_CATALOG_ID = '<AWS_ACCOUNT_ID>'
  ENABLED = TRUE;

CREATE DATABASE asx_lake
  LINKED_CATALOG = (CATALOG = 'asx_glue_int');
