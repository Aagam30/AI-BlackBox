# AI BlackBox — implementation guide

An AI usage observability and estimated-cost engineering project built with Microsoft Fabric.
The goal is to trace a cost spike to individual AI calls and prove that duplicate delivery,
late events, and pipeline restarts do not distort usage reports.

[Two-minute demo](DEMO.md) · [DAX measures](notebooks/report_measures.dax) · [Pipeline deployment](notebooks/deploy_pipeline.py)

The [local demo](scripts/demo.py) runs on the public sample alone.

```mermaid
flowchart LR
    A[Public agent traces] --> B[Kafka]
    B --> C[Python bridge]
    C --> D[Fabric Eventstream]
    D --> E[Bronze deliveries]
    E --> F[Silver unique calls]
    F --> G[Gold usage and cost]
    G --> H[Direct Lake and Power BI]
    E --> I[Validation and quarantine]
```

The reference run retained **29,394 deliveries** and counted **14,697 calls** once. Of these, **14,276** had complete usage, with **$727.98** estimated under demo pricing. The sample contains 61 failures. All 61 failures are among the 421 calls with unknown cost.

## Project roadmap

- [x] 1. Acquire and profile the dataset
- [x] 2. Set up a dedicated Fabric workspace and Lakehouse
- [x] 3. Run an Apache Kafka producer and consumer
- [x] 4. Connect a Fabric Eventstream
- [x] 5. Build the Bronze raw-event layer
- [x] 6. Build the Silver validated and deduplicated call layer with PySpark and Delta
- [x] 7. Build the Gold cost, usage, and reporting tables
- [x] 8. Orchestrate processing with Fabric Data Factory
- [x] 9. Test replay, late events, recovery, data quality, and reconciliation
- [x] 10. Build a Power BI report and create a reproducible portfolio demo

## Step 1. Explore the data

Source: [Azure Public Dataset, GitHub Copilot Coding Agent Traces](https://github.com/Azure/AzurePublicDataset/blob/master/GitHubCopilotCodingAgentDataset2026.md).
The sample comes from the [June 2026 release](https://github.com/Azure/AzurePublicDataset/releases/tag/ghcp-coding-agent-2026),
specifically `date=2026-06-06/shard-0000.jsonl.gz`.
The dataset is distributed under CC BY. Generated data and the original sample are ignored by Git.

From PowerShell in the project folder:

```powershell
python -m pip install -r requirements.txt
python scripts/fetch_sample.py
python scripts/profile_sample.py
python -m pytest -q
```

The fetch command downloads the published archive and verifies the selected shard against a pinned SHA-256.
The profile command writes `data/processed/calls.parquet` and `data/processed/summary.json`.
The integration test uses the original pinned shard.

### Understand the grain

Each source JSON line describes one session. Each session contains turns.
Each turn contains model calls and a separate list of tool batches.
Our first analytical table contains one row for every model call, including
failed calls and calls with incomplete token information. The original gzip file remains intact.

The source `message_id` can recur across calls. We derive an event ID from
the dataset release, session ID, turn ID and call position using SHA-256.
When a producer replays a call, it must preserve this ID.
In production, instrumented producers would ideally emit a unique call identifier.

The source partition date describes the archived session, while the call's UTC
timestamp records when it occurred. They can fall on different calendar dates.
Missing token information remains null and will be tracked separately.

Expected results for the first verified shard:

| Metric | Value |
|---|---:|
| Sessions | 500 |
| Turns | 1,774 |
| Individual model calls | 14,697 |
| Distinct message IDs | 1,837 |
| Distinct stable event IDs | 14,697 |
| Calls with missing token information | 421 |
| Sum of reported total tokens | 972,672,197 |

Model names are anonymized. Pricing is simulated. The project replays historical traces as a stream.

## Step 2. Microsoft Fabric foundation

Create a workspace named `AI BlackBox` on a Fabric capacity.
We created a schema-enabled Lakehouse named `lh_ai_blackbox` and Fabric created
its SQL analytics endpoint.

| Item | Purpose |
|---|---|
| Workspace | Organizes the project's items, compute capacity, and access |
| OneLake | The shared cloud storage underlying the Lakehouse |
| Lakehouse Files | Stores the original compressed source at `Files/raw/shard-0000.jsonl.gz` |
| Lakehouse Tables | Contains Delta tables for the Bronze, Silver and Gold layers |
| Spark notebook | Runs code with the Lakehouse attached as its data source |
| SQL analytics endpoint | Makes the registered Delta tables queryable with T-SQL |

The notebook `01_setup_and_validate_source` contains the code in
[`notebooks/01_setup_and_validate_source.py`](notebooks/01_setup_and_validate_source.py).
To reproduce it in a different Fabric workspace, create a schema-enabled Lakehouse,
open a PySpark notebook with that Lakehouse attached as its default, paste the
source into a cell and run it.

The notebook retrieves the pinned public shard, verifies its SHA-256 before
storing it, and checks the persisted bytes on every run. Spark then uses
`explode()` to expand turns and model calls. The input has session-level grain,
and the expanded data has call-level grain.

The Fabric run completed successfully and independently reproduced the local
results: 500 sessions, 1,774 turns, 14,697 model calls, 1,837 distinct message IDs,
and 972,672,197 reported total tokens. The Spark session was stopped after
validation. The following steps create Bronze, Silver and Gold.

## Step 3. Apache Kafka stream and local audit consumer

The producer replays the historical call table as a stream of individual JSON
events. Kafka persists the events independently of the producer and consumer.
The local audit consumer lets us validate the stream before connecting Fabric.
The intended cloud destination is the Fabric Eventstream in Step 4.

| Component | Role in this project |
|---|---|
| Broker | Apache Kafka 4.1.2, running locally in Docker with KRaft metadata management |
| Topic | `ai-blackbox.model-calls.v1`, the log of model-call events |
| Partition | One of three independent ordered logs within the topic |
| Message key | `session_id` so calls for a particular session are routed to the same partition |
| Offset | The position of a record within its partition |
| Consumer group | `ai-blackbox-audit-v1`, which tracks reading progress by partition |
| Audit store | SQLite stores delivered payloads and their original Kafka addresses |

The broker uses one node, replication factor one, and a named Docker volume to
retain its data across container restarts. The host listener is bound to
loopback because this is a local learning environment.

### Run the stream

From PowerShell in the project folder, with Docker Desktop running, and Step 1
already completed:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic ai-blackbox.model-calls.v1 --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic ai-blackbox.model-calls.v1
```

Run the producer, then stop the consumer after five records and restart it
using the same group and audit store. These counts assume a fresh, empty topic
and a new consumer group.

```powershell
.\.venv\Scripts\python.exe scripts/kafka_producer.py --run-id step3-full-replay
.\.venv\Scripts\python.exe scripts/kafka_consumer.py --max-messages 5
.\.venv\Scripts\python.exe scripts/kafka_consumer.py --max-messages 14692
.\.venv\Scripts\python.exe scripts/verify_kafka.py --run-id step3-full-replay
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group ai-blackbox-audit-v1
```

You can simulate a continuous stream using `--rate 50` or send a small batch
using `--limit 100`. Use a distinct replay ID for each new run. To repeat the
full five-record restart exercise in a populated broker, create a separate
topic and supply its name to both scripts using `--topic`, a new `--group` to
the consumer, and a fresh `--output` SQLite path. Pass that path as `--audit`
to the verifier.

### Delivery and replay semantics

Each Kafka record includes the original event ID and fields, a schema version,
the replay run ID, and the UTC publication time. The stable event ID identifies
the original call across repeated producer runs. Kafka's topic, partition and
offset identify an individual delivery stored in its log.

The producer uses idempotent delivery and waits for broker acknowledgements.
The consumer commits its offsets after the SQLite transaction succeeds. If it
crashes between the two commits, Kafka can redeliver the record. The audit
store uses the Kafka address as its primary key so a redelivered record is
safe to store again. A fresh replay creates new offsets for the same event IDs;
we deduplicate those application-level events in the Silver layer.

The verifier compares the full payload of every original call with the received
events, checks uniqueness within that replay, and reconciles token totals and
per-session event order. The consumer-group command reports committed offsets,
latest offsets and lag.

### Verified results

Apache Kafka 4.1.2 successfully started and acknowledged all 14,697 events.
The broker was recreated with its named data volume, then the consumer read
five records and stopped. Its restart using the same group resumed at offset 5
in partition 2 and processed the remaining 14,692 records.

| Partition | Received records | Committed next offset | Final lag |
|---|---:|---:|---:|
| 0 | 3,592 | 3,592 | 0 |
| 1 | 4,601 | 4,601 | 0 |
| 2 | 6,504 | 6,504 | 0 |
| Total | 14,697 | | 0 |

Reconciliation found 14,697 distinct event IDs, zero missing IDs, zero extra IDs,
zero duplicates, and zero payload mismatches. All 500 sessions stayed within
their assigned partitions with no event-order violations. The known token total
was 972,672,197 and all 421 null total-token values were preserved.

## Step 4. Connect local Kafka to Microsoft Fabric Eventstream

The local Kafka broker advertises a loopback address. Fabric's native Apache
Kafka source requires a broker it can reach over a public or configured private
network. We used a Fabric custom endpoint with Kafka protocol support and a
Python relay initiated from the local machine.

```mermaid
flowchart LR
    A[Python producer] --> B[Local Kafka topic]
    B --> C[Python relay consumer]
    C --> D[Fabric Kafka endpoint over SASL_SSL]
    D --> E[Fabric Eventstream]
```

In the `AI BlackBox` workspace, create an Eventstream named `es_ai_blackbox`, add
a custom endpoint source called `kafka_model_calls`, then publish the topology.
The endpoint feeds the default stream, `es_ai_blackbox-stream`.

The bridge uses separate local consumer-group progress (`ai-blackbox-fabric-v1`)
and the Fabric endpoint's SASL/SSL authentication. It retains the original call
payload and the Kafka key. It adds four audit fields:

| Field | Purpose |
|---|---|
| `kafka_source_topic` | Identifies the input stream |
| `kafka_source_partition` | Identifies the source partition |
| `kafka_source_offset` | Identifies the record's position within that partition |
| `fabric_forwarded_at_utc` | Records when the relay prepared to send the event |

Local offsets are committed only after every record in a batch receives a
Fabric endpoint acknowledgement. If delivery succeeds but the local commit
fails, the batch can be delivered again. The existing stable `event_id` will
allow the Silver layer to deduplicate application events.

### Run the bridge

1. Open the published Eventstream source. Select the Kafka protocol and SAS Key
   Authentication. Copy the primary connection string. The published sample
   code also contains the SAS connection string.
2. From PowerShell, with the local Kafka broker running, execute:

```powershell
.\.venv\Scripts\python.exe scripts/fabric_bridge.py --gui-auth --max-messages 100
```

3. Paste the connection string into the masked prompt. If the string omits the
   `EntityPath` field, pass the displayed Fabric topic with `--fabric-topic`.
   The bridge also supports `FABRIC_KAFKA_CONNECTION_STRING` and
   `FABRIC_KAFKA_TOPIC` environment variables for unattended execution.
4. In the Fabric Eventstream, select the default stream and refresh the JSON
   Data preview. The preview shows a recent sample of the incoming records.

The connection string is used in memory and is excluded from project files.
The bridge can be restarted with the same consumer group to resume from the
committed source offsets. Use a fresh group after the Bronze destination is
configured to replay the complete set retained in the local Kafka topic.

### Verified results

The custom endpoint was published and 100 events from the Step 3 topic were
acknowledged by Fabric in 3.09 seconds. Local consumer group metadata showed
partition 2 committed at offset 100. Fabric's live JSON preview displayed all
24 payload fields, including the source Kafka partition and offset. Two visible
events were independently checked against the local Kafka audit store:

| Source partition | Source offset | Event ID prefix | Reported total tokens |
|---:|---:|---|---:|
| 2 | 79 | `0ce6f7cfe417` | 69,632 |
| 2 | 99 | `f3a7de397932` | 85,316 |

Both event IDs, original timestamps, models and token counts matched. The
full sample was replayed into Bronze using a fresh bridge group after setup.

Microsoft references: [Apache Kafka source network requirements](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-source-apache-kafka)
and [Eventstream custom Kafka endpoint tutorial](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/stream-consume-events-use-kafka-endpoint).

See the [Apache Kafka 4.1 quickstart](https://kafka.apache.org/41/getting-started/quickstart/)
and [Confluent Python client guide](https://docs.confluent.io/kafka-clients/python/current/overview.html).


## Step 5. Bronze raw-event layer

The published Eventstream routes JSON from its default stream to the Lakehouse
destination `bronze_model_calls_sink`. The target Delta table is
`lh_ai_blackbox.bronze.model_calls_raw_v1`. It preserves the 24 payload and audit
fields, including null token counts, the original event ID, and Kafka offsets.
The destination batches up to the configured 60-second duration with a minimum
of 1,000 rows per file.

Fabric Eventstream reported an unsupported writer feature when the initial empty
table `bronze.model_calls_raw` used Spark's default Delta reader 3/writer 7
protocol. We created the compatible `model_calls_raw_v1` table with reader 1,
writer 2, and deletion vectors disabled, then republished the destination.
The original empty table remains available as a diagnostic artifact. The live
pipeline and subsequent layers must use `bronze.model_calls_raw_v1`.

Use the [Bronze notebook source](notebooks/02_bronze_create_and_validate.py). Run its setup
cell before connecting the destination, then the two read-only validation cells
after ingestion. With a fresh consumer group, the full recovery replay was:

```powershell
.\.venv\Scripts\python.exe scripts/fabric_bridge.py --gui-auth --group ai-blackbox-bronze-recovery-v1 --max-messages 14697 --batch-size 500 --idle-timeout 45
```

### Verified results

The recovery bridge acknowledged and committed 14,697 records in 17.34 seconds.
The consumer group had zero lag in all three partitions. Spark then independently
confirmed every original payload in the Delta table using bidirectional set
comparison on the complete original call fields.

| Metric | Observed at verification |
|---|---:|
| Raw Delta rows (including replay deliveries) | 26,376 |
| Distinct event IDs | 14,697 |
| Distinct Kafka addresses | 14,697 |
| Sessions | 500 |
| Missing original payloads | 0 |
| Unexpected original payloads | 0 |
| Unique calls with missing token counts | 421 |
| Known total tokens across unique calls | 972,672,197 |

The original replay contributed all 14,697 calls and the recovery replay had
already added 11,679 duplicate deliveries at the time of verification. The raw
row count can grow as pending deliveries arrive. Bronze retains these deliveries
so Silver can demonstrate deduplication with a stable event ID.

Microsoft reference: [Delta Lake interoperability in Fabric](https://learn.microsoft.com/fabric/fundamentals/delta-lake-interoperability).


## Step 6. Silver validated call layer

The [Silver notebook](notebooks/03_silver_validate_and_merge.py) reads a pinned Delta version of `bronze.model_calls_raw_v1` and create two managed Delta tables:

- `silver.model_calls` contains one validated row per stable `event_id`.
- `silver.model_calls_quarantine` stores malformed deliveries and their validation errors. A deterministic delivery hash makes repeated quarantine writes idempotent.

PySpark validates the stable ID, required source metadata, UTC timestamps, Kafka addresses, duration, and reported token relationships. Missing token values remain null with a `tokens_complete` flag. Blank optional status and initiator fields are normalized to null. Parsed UTC timestamps and dates support analytics while original event timestamps and Kafka lineage are preserved.

A `row_number` window chooses the earliest observed delivery per event ID in the pinned snapshot. A source payload fingerprint detects conflicting business payloads before the insert-only Delta `MERGE`. The notebook fails explicitly if a stable ID conflicts with an existing Silver payload. For the current sample, each run scans the pinned Bronze snapshot. The same merge can be retried safely and insert newly arrived unique IDs.

The acceptance cell repeats the merge and compares the full event ID and payload-hash sets against the deduplicated input. Both runs produced the same metrics:

| Metric | Verified result |
|---|---:|
| Bronze snapshot version | 14 |
| Bronze deliveries | 29,394 |
| Duplicate valid deliveries excluded | 14,697 |
| Invalid deliveries | 0 |
| Silver rows and distinct event IDs | 14,697 |
| Sessions | 500 |
| Distinct message IDs | 1,837 |
| Calls with missing token counts | 421 |
| Total reported tokens | 972,672,197 |
| Payload-hash set differences | 0 |
| Added rows on repeated merge | 0 |

The validation cell passed in Fabric Spark, and the session was stopped after verification. Gold reads `silver.model_calls` for trustworthy usage, latency, failure, and estimated-cost aggregations.

## Step 7. Gold usage and cost

Attach the project Lakehouse to [04_gold_usage_and_cost](notebooks/04_gold_usage_and_cost.py) and run both cells in order. The notebook reads one Silver Delta version and rebuilds three tables. Each write is atomic within its table. The version column lets readers identify a partial refresh across tables.

| Table | Grain | Rows in reference run |
|---|---|---:|
| gold.call_cost | One unique event ID | 14,697 |
| gold.model_usage | One model | 21 |
| gold.hourly_usage | One nonempty UTC event hour and model | 269 |

The demo_v1 scenario prices a million uncached input tokens at $2, cached input at $0.50 and output at $8. Cached input is subtracted from prompt tokens first. Integer nano-USD preserves precision until display. Estimated total for complete calls was $727.976437. Actual provider prices and invoices are unknown.

## Step 8. Orchestration

Create notebooks 03 and 04 using the exact filenames without extensions and attach the Lakehouse. Run [deploy_pipeline.py](notebooks/deploy_pipeline.py) once from a separate Fabric notebook in the same workspace. It skips an existing pipeline with the same name. Open **pl_ai_blackbox_refresh** and choose **Run**. Only a successful Silver check starts Gold. Each activity has a 20-minute timeout and one retry after 30 seconds.

The verified run succeeded for both activities. The pipeline is on demand. Kafka ingestion and the bridge run separately. The sample acceptance assertions are pinned to this shard. Adjust these before onboarding another day of data. Gold uses full snapshot rebuilds for the sample.

## Step 9. Reliability checks

- Real replay delivered the same 14,697 events twice. Silver merged again with zero new rows and zero payload differences.
- An isolated temporary Delta table tested a late call across UTC midnight, a duplicate batch and a retry after a simulated interruption immediately after commit. The prior hour recovered to two calls and 195 tokens. The next hour retained one unpriced failure. The fixture is removed in a finally block.
- Gold reconciles counts, known tokens, failures, price coverage and cost against Silver. Local Python independently checks the pinned sample. See [the runnable demo](DEMO.md).

## Step 10. Power BI

Create a Direct Lake semantic model called **AI BlackBox Gold** using only `gold.call_cost`. In DAX query view run [the seven measures](notebooks/report_measures.dax), check the row and choose **Update model with changes**. Use the same call-level table for all visuals so filter context recalculates p95 and failure rate correctly.

1. Add a card with Model calls, Est. cost (USD), Unpriced, Failed calls, Failure rate (%) and P95 latency (s). Set Model calls display units to None.
2. Use a clustered bar chart with model and estimated cost, a line chart with hour_utc and Model calls, and a table with result, Model calls, Unpriced, Tokens (M), estimated cost and p95.
3. Save **AI BlackBox - Cost and Reliability**, page **Usage and reliability**. Pin the live page to **AI BlackBox Monitor**. Verify totals and select Model F using [the demo guide](DEMO.md).
