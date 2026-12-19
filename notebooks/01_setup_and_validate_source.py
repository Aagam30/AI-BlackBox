# Step 2: bring the verified public source into OneLake and check Spark access.
from pathlib import Path
from urllib.request import Request, urlopen
import hashlib
import tarfile
from pyspark.sql import functions as F

release = "https://github.com/Azure/AzurePublicDataset/releases/download/ghcp-coding-agent-2026/date.2026-06-06.tar.gz"
member_name = "date=2026-06-06/shard-0000.jsonl.gz"
expected_sha = "60c39f3898487fc6efadb5cbac10935fa485c911811854e113cf5b8e4c958db6"
relative_path = "Files/raw/shard-0000.jsonl.gz"
destination = Path("/lakehouse/default") / relative_path

# Preserve the original compressed shard; a rerun verifies existing bytes.
if not destination.exists():
    request = Request(release, headers={"Range": "bytes=0-8388607"})
    with urlopen(request, timeout=60) as response:
        with tarfile.open(fileobj=response, mode="r|gz") as archive:
            member = next(item for item in archive if item.name == member_name and item.isfile())
            with archive.extractfile(member) as source:
                sample = source.read()
    assert hashlib.sha256(sample).hexdigest() == expected_sha, "Source checksum mismatch"
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(sample)
assert hashlib.sha256(destination.read_bytes()).hexdigest() == expected_sha

# Spark reads from the attached Lakehouse. Each source row is one session.
sessions = spark.read.json(relative_path)
turns = sessions.select(F.explode("turns").alias("turn"))
calls = turns.select(F.explode("turn.llm_calls").alias("call"))
metrics = calls.agg(F.count("*").alias("model_calls"), F.countDistinct("call.message_id").alias("distinct_message_ids"), F.sum("call.tokens.total").alias("known_token_total")).first()
assert sessions.count() == 500
assert turns.count() == 1774
assert metrics.model_calls == 14697
assert metrics.distinct_message_ids == 1837
assert metrics.known_token_total == 972672197
print("Source SHA-256 verified; 500 sessions; 1,774 turns")
print(metrics.asDict())
