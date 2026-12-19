# %%
# AI BlackBox | Gold reporting tables. All rates are simulated USD per million tokens.
from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.conf.set('spark.sql.session.timeZone', 'UTC')
spark.sql('CREATE SCHEMA IF NOT EXISTS gold')
version = DeltaTable.forName(spark, 'silver.model_calls').history(1).first().version
source = spark.read.option('versionAsOf', version).table('silver.model_calls')


# Integer nano-USD prevents per-call rounding. Cached input is a subset of prompt tokens.
def price_calls(df):
    amount = ((F.col('prompt_tokens') - F.col('cached_tokens')) * 2000
              + F.col('cached_tokens') * 500 + F.col('completion_tokens') * 8000)
    return (df.withColumn('estimated_nano_usd', F.when(F.col('tokens_complete'), amount))
        .withColumn('estimated_usd', F.expr('CAST(estimated_nano_usd / 1000000000.0 AS DECIMAL(20,9))'))
        .withColumn('hour_utc', F.date_trunc('hour', 'event_timestamp_utc'))
        .withColumn('pricing_scenario', F.lit('demo_v1'))
        .withColumn('silver_version', F.lit(version))
        .withColumn('calls', F.lit(1))
        .withColumn('failures', (F.col('result') == 'Failure').cast('int'))
        .withColumn('priced_calls', F.col('tokens_complete').cast('int')))


def summarize(df, *keys):
    return (df.groupBy(*keys).agg(
        F.count('*').alias('calls'), F.sum('failures').alias('failures'),
        F.sum('priced_calls').alias('priced_calls'), F.sum('total_tokens').alias('known_tokens'),
        F.sum('estimated_usd').alias('estimated_usd'), F.avg('duration_ms').alias('mean_ms'),
        F.expr('percentile(duration_ms, 0.95)').alias('p95_ms'),
        F.sum((F.col('result') == 'UserCancel').cast('int')).alias('cancellations'),
        F.sum((F.col('result') == 'UserFault').cast('int')).alias('user_faults'))
        .withColumn('unpriced_calls', F.col('calls') - F.col('priced_calls'))
        .withColumn('silver_version', F.lit(version)))


calls = price_calls(source).cache()
metrics = calls.agg(F.count('*'), F.countDistinct('event_id'), F.sum('total_tokens'),
                    F.sum('priced_calls'), F.sum('failures'), F.sum('estimated_nano_usd')).first()
assert metrics[0] == metrics[1] and metrics[0] > 0
assert calls.filter('estimated_nano_usd < 0 OR (estimated_usd IS NULL) = tokens_complete').count() == 0
print('Silver version, calls, tokens, priced, failures, nano-USD', version, list(metrics))

# Rebuild each small snapshot atomically. A rerun includes late calls in the original hour.
for table, frame in [('call_cost', calls), ('model_usage', summarize(calls, 'model')),
                     ('hourly_usage', summarize(calls, 'hour_utc', 'model'))]:
    frame.write.format('delta').mode('overwrite').saveAsTable('gold.' + table)
    saved = spark.table('gold.' + table)
    token_field = 'total_tokens' if table == 'call_cost' else 'known_tokens'
    totals = saved.agg(F.sum('calls'), F.sum(token_field), F.sum('priced_calls'),
                       F.sum('failures'), F.sum('estimated_usd')).first()
    assert list(totals[:4]) == [metrics[0], metrics[2], metrics[3], metrics[4]]
    assert totals[4] * 1000000000 == metrics[5]
    print(table, saved.count(), 'rows, estimated USD', totals[4])

spark.sql('''SELECT model, calls, failures, unpriced_calls, round(p95_ms, 1) AS p95_ms,
             round(estimated_usd, 2) AS demo_usd FROM gold.model_usage
             ORDER BY estimated_usd DESC LIMIT 5''').show()
calls.unpersist()
print('PASS | Gold metrics reconciled to Silver')

# %%
# Regression fixture is isolated from production tables. Reuse Gold pricing and rollups.
from datetime import datetime
from uuid import uuid4

fixture = spark.createDataFrame([
    ('early', datetime(2026, 6, 5, 23, 59), 100, 40, 10, 110, True, 'Success', 120.0),
    ('late', datetime(2026, 6, 5, 23, 44), 80, 0, 5, 85, True, 'Success', 300.0),
    ('next', datetime(2026, 6, 6, 0, 3), None, None, None, None, False, 'Failure', 80.0)
], 'event_id string, event_timestamp_utc timestamp, prompt_tokens long, cached_tokens long, completion_tokens long, total_tokens long, tokens_complete boolean, result string, duration_ms double')
path = 'Files/tests/ai_blackbox_' + uuid4().hex
initial = fixture.filter("event_id <> 'late'")
initial.write.format('delta').mode('errorifexists').save(path)


def deliver(batch, interrupt=False):
    target = DeltaTable.forPath(spark, path)
    (target.alias('t').merge(batch.dropDuplicates(['event_id']).alias('s'), 't.event_id = s.event_id')
        .whenNotMatchedInsertAll().execute())
    if interrupt:
        raise InterruptedError('Simulated failure after commit, before acknowledgement')


try:
    try:
        deliver(fixture.unionByName(initial), interrupt=True)
    except InterruptedError:
        deliver(fixture)
    restored = spark.read.format('delta').load(path)
    assert restored.count() == 3 and restored.exceptAll(fixture).count() == 0
    hourly = summarize(price_calls(restored), 'hour_utc').orderBy('hour_utc').collect()
    assert len(hourly) == 2 and hourly[0].hour_utc.hour == 23
    assert hourly[0].calls == 2 and hourly[0].known_tokens == 195
    assert hourly[0].estimated_usd * 1000000000 == 420000
    assert hourly[1].failures == hourly[1].unpriced_calls == 1
    assert hourly[1].estimated_usd is None
    print('PASS | Late hour corrected, retry after commit, duplicate batch, missing tokens, cached pricing')
finally:
    notebookutils.fs.rm(path, True)
