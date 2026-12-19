# %% [markdown]
# Step 5 — Bronze Delta ingestion. Run the first code cell before connecting
# the Eventstream destination. Run the second cell after replaying the data.

# %%
# Explicit storage schema matching the 24-field Kafka bridge payload.
bronze_table = "bronze.model_calls_raw_v1"
bronze_ddl = """
    event_id STRING,
    session_id STRING,
    turn_id STRING,
    call_index BIGINT,
    message_id STRING,
    source_partition_date STRING,
    event_time_utc STRING,
    model STRING,
    initiator_type STRING,
    result STRING,
    status_code STRING,
    duration_ms DOUBLE,
    prompt_tokens BIGINT,
    cached_tokens BIGINT,
    completion_tokens BIGINT,
    total_tokens BIGINT,
    source_shard STRING,
    schema_version BIGINT,
    replay_run_id STRING,
    produced_at_utc STRING,
    kafka_source_topic STRING,
    kafka_source_partition BIGINT,
    kafka_source_offset BIGINT,
    fabric_forwarded_at_utc STRING
"""
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {bronze_table} ({bronze_ddl}) USING DELTA
TBLPROPERTIES ('delta.minReaderVersion'='1', 'delta.minWriterVersion'='2',
               'delta.enableDeletionVectors'='false', 'delta.columnMapping.mode'='none')""")
expected_schema = spark.createDataFrame([], bronze_ddl).schema
actual_schema = spark.table(bronze_table).schema
assert actual_schema.simpleString() == expected_schema.simpleString(), "Bronze schema mismatch"
print(f"Ready: {bronze_table}, {len(actual_schema.fields)} fields")
detail = spark.sql(f"DESCRIBE DETAIL {bronze_table}").first()
assert (detail.minReaderVersion, detail.minWriterVersion) == (1, 2)
print("Delta protocol", detail.minReaderVersion, detail.minWriterVersion)

# %%
# Inspect the complete replay against the original public shard. The Bronze
# table is append-only; both original records and replay duplicates are retained.
from pyspark.sql import functions as F

bronze_table = "bronze.model_calls_raw_v1"
spark.catalog.refreshTable(bronze_table)
bronze = spark.table(bronze_table)
source_path = "Files/raw/shard-0000.jsonl.gz"
release = "ghcp-coding-agent-2026"

sessions = spark.read.json(source_path)
turns = sessions.select("session_id", "date", F.explode("turns").alias("turn"))
calls = turns.select("session_id", "date", F.col("turn.turn_id").alias("turn_id"),
                     F.posexplode("turn.llm_calls").alias("call_index", "call"))
source = calls.select(
    F.sha2(F.concat_ws("|", F.lit(release), "session_id", "turn_id",
                       F.col("call_index").cast("string")), 256).alias("event_id"),
    "session_id", "turn_id", F.col("call_index").cast("long"),
    F.col("call.message_id").alias("message_id"),
    F.col("date").alias("source_partition_date"),
    F.col("call.timestamp").alias("event_time_utc"),
    F.col("call.model").alias("model"),
    F.col("call.initiator_type").alias("initiator_type"),
    F.col("call.result").alias("result"),
    F.col("call.status_code").alias("status_code"),
    F.col("call.duration_ms").cast("double").alias("duration_ms"),
    F.col("call.tokens.prompt").cast("long").alias("prompt_tokens"),
    F.col("call.tokens.cached").cast("long").alias("cached_tokens"),
    F.col("call.tokens.completion").cast("long").alias("completion_tokens"),
    F.col("call.tokens.total").cast("long").alias("total_tokens"),
    F.lit("date=2026-06-06/shard-0000.jsonl.gz").alias("source_shard"),
)

# Remove duplicate payloads only in this read-only validation view. Bronze keeps them.
payloads = bronze.select(*source.columns).distinct()
metrics = bronze.agg(
    F.count("*").alias("raw_rows"),
    F.countDistinct("event_id").alias("distinct_event_ids"),
    F.countDistinct("session_id").alias("sessions"),
    F.countDistinct(F.struct("kafka_source_topic", "kafka_source_partition",
                             "kafka_source_offset")).alias("distinct_kafka_addresses"),
    F.sum(F.when(F.col("total_tokens").isNull(), 1).otherwise(0)).alias("raw_missing_tokens"),
    F.sum("total_tokens").alias("raw_known_tokens"),
).first().asDict()
unique_metrics = payloads.agg(
    F.count("*").alias("distinct_payloads"),
    F.countDistinct("message_id").alias("distinct_message_ids"),
    F.sum(F.when(F.col("total_tokens").isNull(), 1).otherwise(0)).alias("missing_tokens"),
    F.sum("total_tokens").alias("known_tokens"),
).first().asDict()
missing_payloads = source.exceptAll(payloads).count()
unexpected_payloads = payloads.exceptAll(source).count()
print(metrics)
print(unique_metrics)
print({"missing_payloads": missing_payloads, "unexpected_payloads": unexpected_payloads})
bronze.groupBy("kafka_source_partition").agg(
    F.count("*").alias("raw_rows"),
    F.countDistinct("kafka_source_offset").alias("distinct_offsets"),
    F.min("kafka_source_offset").alias("first_offset"),
    F.max("kafka_source_offset").alias("last_offset"),
).orderBy("kafka_source_partition").show()
spark.sql(f"DESCRIBE DETAIL {bronze_table}").select("format", "numFiles", "sizeInBytes").show()
assert metrics["distinct_event_ids"] == 14697
assert metrics["sessions"] == 500
assert metrics["distinct_kafka_addresses"] == 14697
assert unique_metrics == {"distinct_payloads": 14697, "distinct_message_ids": 1837,
                          "missing_tokens": 421, "known_tokens": 972672197}
assert missing_payloads == unexpected_payloads == 0
print("PASS: every original call is present in Bronze with its full payload intact")

# %%
# Compare delivery time windows across the original and recovery replays.
from pyspark.sql import functions as F
bronze_table = "bronze.model_calls_raw_v1"
spark.catalog.refreshTable(bronze_table)
spark.table(bronze_table).groupBy(F.substring("fabric_forwarded_at_utc", 1, 16).alias("forwarded_minute_utc")).agg(
    F.count("*").alias("deliveries"), F.countDistinct("event_id").alias("distinct_calls")
).orderBy("forwarded_minute_utc").show(truncate=False)
