# %%
# Fabric PySpark: validate Bronze deliveries and merge unique calls into Silver.
from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
bronze_table = "bronze.model_calls_raw_v1"
silver_table = "silver.model_calls"
reject_table = "silver.model_calls_quarantine"
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

# Pin this run to one Bronze version while Eventstream continues to append.
bronze_version = DeltaTable.forName(spark, bronze_table).history(1).first().version
bronze = spark.read.option("versionAsOf", bronze_version).table(bronze_table)
raw_columns = bronze.columns
payload_columns = raw_columns[:17]
token_columns = ["prompt_tokens", "cached_tokens", "completion_tokens", "total_tokens"]

def fingerprint(columns):
    return F.sha2(F.to_json(F.struct(*columns), {"ignoreNullFields": "false"}), 256)

def blank(name):
    return F.col(name).isNull() | (F.length(F.trim(F.col(name))) == 0)

staged = (bronze
    .withColumn("source_payload_hash", fingerprint(payload_columns))
    .withColumn("event_timestamp_utc", F.expr("try_cast(event_time_utc AS TIMESTAMP)"))
    .withColumn("event_date_utc", F.to_date("event_timestamp_utc"))
    .withColumn("parsed_source_date", F.expr("try_cast(source_partition_date AS DATE)"))
    .withColumn("produced_timestamp_utc", F.expr("try_cast(produced_at_utc AS TIMESTAMP)"))
    .withColumn("forwarded_timestamp_utc", F.expr("try_cast(fabric_forwarded_at_utc AS TIMESTAMP)")))

expected_id = F.sha2(F.concat_ws("|", F.lit("ghcp-coding-agent-2026"), "session_id", "turn_id",
                                 F.col("call_index").cast("string")), 256)
bad_identity = (blank("event_id") | blank("session_id") | blank("turn_id") | blank("message_id") |
                F.col("call_index").isNull() | (F.col("call_index") < 0) |
                (F.col("event_id") != expected_id))
bad_metadata = (blank("model") | blank("result") | blank("source_shard") |
                F.col("schema_version").isNull() | (F.col("schema_version") != 1))
bad_time = (F.col("event_timestamp_utc").isNull() | F.col("parsed_source_date").isNull() |
            F.col("produced_timestamp_utc").isNull() | F.col("forwarded_timestamp_utc").isNull())
bad_delivery = (blank("kafka_source_topic") | blank("replay_run_id") |
                F.col("kafka_source_partition").isNull() | (F.col("kafka_source_partition") < 0) |
                F.col("kafka_source_offset").isNull() | (F.col("kafka_source_offset") < 0))
bad_duration = (F.col("duration_ms").isNull() | F.isnan("duration_ms") |
                (F.col("duration_ms") < 0) | (F.col("duration_ms") == float("inf")))
bad_tokens = F.lit(False)
tokens_complete = F.lit(True)
for name in token_columns:
    bad_tokens = bad_tokens | F.coalesce(F.col(name) < 0, F.lit(False))
    tokens_complete = tokens_complete & F.col(name).isNotNull()
bad_tokens = (bad_tokens |
              F.coalesce(F.col("cached_tokens") > F.col("prompt_tokens"), F.lit(False)) |
              F.coalesce(F.col("total_tokens") != F.col("prompt_tokens") + F.col("completion_tokens"), F.lit(False)))

checks = [(bad_identity, "INVALID_IDENTITY"), (bad_metadata, "INVALID_METADATA"),
          (bad_time, "INVALID_TIMESTAMP"), (bad_delivery, "INVALID_KAFKA_ADDRESS"),
          (bad_duration, "INVALID_DURATION"), (bad_tokens, "INVALID_TOKEN_COUNTS")]
checked = staged.withColumn("quality_errors", F.concat_ws("|", *[
    F.when(condition, F.lit(reason)) for condition, reason in checks
])).cache()

# Invalid deliveries remain traceable to Bronze and go to a retry-safe quarantine.
rejected = (checked.filter(F.col("quality_errors") != "")
    .select(*raw_columns, "quality_errors")
    .withColumn("delivery_hash", fingerprint(raw_columns))
    .dropDuplicates(["delivery_hash"]))
rejected.limit(0).write.format("delta").mode("ignore").saveAsTable(reject_table)
if rejected.take(1):
    (DeltaTable.forName(spark, reject_table).alias("t").merge(rejected.alias("s"),
        "t.delivery_hash = s.delivery_hash").whenNotMatchedInsertAll().execute())

valid = checked.filter(F.col("quality_errors") == "").drop("quality_errors")
# Identical event IDs with different business payloads indicate an upstream bug.
conflicts = valid.groupBy("event_id").agg(F.countDistinct("source_payload_hash").alias("versions"))
assert conflicts.filter(F.col("versions") > 1).limit(1).count() == 0, "Conflicting source payloads in Bronze"

# A stable window keeps the earliest observed delivery of each logical call.
delivery_order = Window.partitionBy("event_id").orderBy(
    "forwarded_timestamp_utc", "kafka_source_topic", "kafka_source_partition",
    "kafka_source_offset", "produced_timestamp_utc", "replay_run_id")
silver_input = (valid.withColumn("row_num", F.row_number().over(delivery_order))
    .filter(F.col("row_num") == 1).drop("row_num")
    .withColumn("source_partition_date", F.col("parsed_source_date")).drop("parsed_source_date")
    .withColumn("initiator_type", F.when(~blank("initiator_type"), F.col("initiator_type")))
    .withColumn("status_code", F.when(~blank("status_code"), F.col("status_code")))
    .withColumn("tokens_complete", tokens_complete)).cache()

silver_input.limit(0).write.format("delta").mode("ignore").saveAsTable(silver_table)

def merge_calls():
    target = DeltaTable.forName(spark, silver_table)
    changed = (silver_input.alias("s").join(target.toDF().alias("t"), "event_id")
               .where(F.col("s.source_payload_hash") != F.col("t.source_payload_hash")))
    assert changed.limit(1).count() == 0, "Existing event ID has a different payload"
    (target.alias("t").merge(silver_input.alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll().execute())

merge_calls()
bronze_rows = checked.count()
invalid_rows = checked.filter(F.col("quality_errors") != "").count()
unique_rows = silver_input.count()
print({"bronze_version": bronze_version, "bronze_rows": bronze_rows,
       "invalid_deliveries": invalid_rows, "duplicate_valid_deliveries": bronze_rows - invalid_rows - unique_rows,
       "unique_valid_calls": unique_rows})

# %%
# Step 6 acceptance check: independently reconcile the output, then replay the merge.
def silver_metrics():
    spark.catalog.refreshTable(silver_table)
    output = spark.table(silver_table)
    return output.agg(F.count("*").alias("rows"), F.countDistinct("event_id").alias("events"),
        F.countDistinct("session_id").alias("sessions"), F.countDistinct("message_id").alias("messages"),
        F.sum(F.when(~F.col("tokens_complete"), 1).otherwise(0)).alias("missing_token_calls"),
        F.sum("total_tokens").alias("known_tokens")).first().asDict()

before = silver_metrics()
merge_calls()
after = silver_metrics()
print("First merge:", before)
print("Repeated merge:", after)
assert before == after, "Repeated merge changed Silver metrics"
assert after == {"rows": 14697, "events": 14697, "sessions": 500, "messages": 1837,
                 "missing_token_calls": 421, "known_tokens": 972672197}, "Silver reconciliation mismatch"
assert invalid_rows == 0
keys = ["event_id", "source_payload_hash"]
actual = spark.table(silver_table).select(*keys)
expected = silver_input.select(*keys)
assert expected.exceptAll(actual).count() == actual.exceptAll(expected).count() == 0
print("PASS: all 14,697 calls preserved, duplicate delivery removed, repeated merge is idempotent")
checked.unpersist()
silver_input.unpersist()
