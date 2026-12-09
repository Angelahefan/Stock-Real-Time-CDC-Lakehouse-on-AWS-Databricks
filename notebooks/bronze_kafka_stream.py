# Databricks notebook source
# Kafka -> Bronze: Structured Streaming append of raw Kafka records.
# Thin entrypoint only — shared logic lives in src/asx_index/.
#
# Broker address and credentials (Aiven for Apache Kafka, free tier):
# the bootstrap address must be reachable from the Databricks workspace.
# The widget defaults below point at the Aiven dev broker; override them
# via the widgets for any other broker. The Phase 2 local-dev default
# localhost:9092 does NOT apply on Databricks — a broker on Angela's
# laptop is not reachable from the workspace without network exposure.
# Never hardcode a credential here: the SASL password comes only from
# the secret scope.
# Aiven's broker certificate is signed by the Aiven project CA, which the
# JVM does not trust by default. Upload ca.pem to the path in the
# kafka_ssl_ca_location widget (default /Volumes/asx_dev/ops/schemas/ca.pem)
# and the Kafka client uses it as a PEM truststore (Kafka 3.0+, KIP-651).
#
# SASL (Aiven): set the kafka_sasl_username widget to the Aiven service
# user (e.g. avnadmin). The password is NEVER a widget value: it is read
# from a Databricks secret scope (default scope "asx-kafka", default key
# "sasl-password"). Create the scope/key first, e.g. with the
# Databricks CLI: databricks secrets create-scope asx-kafka, then
# databricks secrets put-secret asx-kafka sasl-password. With no
# username set, the stream stays plaintext (non-SASL broker only).

# COMMAND ----------

import sys
from pathlib import Path

# Databricks runtime provides spark/dbutils; make them explicit so local
# lint (ruff) does not flag undefined names.
spark = globals().get("spark")
dbutils = globals().get("dbutils")

# Resolve the repo root: DAB jobs run with the repo root as the working
# directory, but an ad-hoc run from a Databricks Git folder runs with the
# notebook's own directory (notebooks/) as cwd. Walk up from cwd to the
# ancestor that holds src/asx_index so imports work in both cases.
def _repo_root() -> Path:
    for candidate in (Path.cwd(), *Path.cwd().parents):
        if (candidate / "src" / "asx_index").is_dir():
            return candidate
    return Path.cwd()


sys.path.insert(0, str(_repo_root() / "src"))

# COMMAND ----------

# Widgets: env (dev), mode (continuous / available_now), catalog, topic,
# kafka_bootstrap_servers (required on Databricks — see header note),
# kafka_sasl_username ("" = plaintext; Aiven service user otherwise),
# kafka_secret_scope / kafka_secret_password_key (Databricks secret scope
# holding the SASL password; only read when a username is set),
# kafka_ssl_ca_location (Aiven CA cert; "" = JVM default truststore).
dbutils.widgets.text("env", "dev")
# Default available_now: ad-hoc runs on Serverless cannot use a
# ProcessingTime trigger; the DAB jobs pin mode=continuous via
# base_parameters in resources/asx_index.jobs.yml.
dbutils.widgets.text("mode", "available_now")
dbutils.widgets.text("catalog", "asx_dev")
dbutils.widgets.text("kafka_topic", "asx_index_5m")
dbutils.widgets.text("kafka_bootstrap_servers", "kafka-stock-toangelamail-2b09.g.aivencloud.com:22753")
dbutils.widgets.text("kafka_sasl_username", "avnadmin")
dbutils.widgets.text("kafka_secret_scope", "asx-kafka")
dbutils.widgets.text("kafka_secret_password_key", "sasl-password")
dbutils.widgets.text("kafka_ssl_ca_location", "/Volumes/asx_dev/ops/schemas/ca.pem")

# COMMAND ----------

from asx_index.tables import ensure_tables

ENV = dbutils.widgets.get("env")
MODE = dbutils.widgets.get("mode")
CATALOG = dbutils.widgets.get("catalog")
TOPIC = dbutils.widgets.get("kafka_topic")
BOOTSTRAP = dbutils.widgets.get("kafka_bootstrap_servers")
if not BOOTSTRAP:
    raise ValueError(
        "kafka_bootstrap_servers widget is empty: set it to a broker "
        "reachable from this Databricks workspace (localhost:9092 only "
        "works for a broker on this same machine)."
    )

ensure_tables(spark, CATALOG)

# Kafka connection options. SASL credentials come from the secret scope,
# never from a widget value or from this file.
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": BOOTSTRAP,
    "subscribe": TOPIC,
    "startingOffsets": "latest",
    "failOnDataLoss": "false",
}
SASL_USERNAME = dbutils.widgets.get("kafka_sasl_username")
if SASL_USERNAME:
    # Password comes only from the secret scope, never from a widget or
    # this file. Fails visibly here when the scope/key is missing.
    SASL_PASSWORD = dbutils.secrets.get(
        scope=dbutils.widgets.get("kafka_secret_scope"),
        key=dbutils.widgets.get("kafka_secret_password_key"),
    )
    KAFKA_OPTIONS["kafka.security.protocol"] = "SASL_SSL"
    KAFKA_OPTIONS["kafka.sasl.mechanism"] = "PLAIN"
    # Databricks shades the Kafka client under the kafkashaded package, so
    # the JAAS login module must use the shaded class name — the unshaded
    # org.apache.kafka... class fails with "No LoginModule found".
    KAFKA_OPTIONS["kafka.sasl.jaas.config"] = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{SASL_USERNAME}" password="{SASL_PASSWORD}";'
    )
    # Aiven's broker certificate chains to the Aiven project CA, which is
    # not in the JVM default truststore. Use the uploaded ca.pem as a PEM
    # truststore (Kafka 3.0+, KIP-651; no password needed for PEM).
    CA_LOCATION = dbutils.widgets.get("kafka_ssl_ca_location")
    if CA_LOCATION:
        try:
            dbutils.fs.ls(CA_LOCATION)
        except Exception as exc:
            raise ValueError(
                "kafka_ssl_ca_location file not found: "
                f"{CA_LOCATION}. Upload ca.pem to that path first "
                "(Catalog Explorer > asx_dev > ops > schemas volume > Upload)."
            ) from exc
        KAFKA_OPTIONS["kafka.ssl.truststore.type"] = "PEM"
        KAFKA_OPTIONS["kafka.ssl.truststore.location"] = CA_LOCATION

stream = spark.readStream.format("kafka").options(**KAFKA_OPTIONS).load()
bronze = stream.selectExpr(
    "key",
    "value",
    "topic",
    "partition",
    "offset",
    "timestamp",
    "timestampType",
    "current_timestamp() AS ingested_at",
)
writer = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        f"/Volumes/{CATALOG}/ops/checkpoints/bronze_kafka",
    )
)
if MODE == "available_now":
    writer = writer.trigger(availableNow=True)
else:
    writer = writer.trigger(processingTime="30 seconds")
query = writer.toTable(f"{CATALOG}.bronze.kafka_asx_index")
print(f"Bronze stream started (env={ENV}, mode={MODE}, topic={TOPIC})")
if MODE == "available_now":
    query.awaitTermination()
