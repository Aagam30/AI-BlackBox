# AI BlackBox · 2-minute demo

Use the local demo on its own or follow [the setup instructions](IMPLEMENTATION.md) to recreate the Fabric pipeline, report and dashboard in your workspace.

## 0:00–0:25 | Explain the problem

"If an AI call gets delivered twice after a retry, our usage report could double the estimated spend. I built a pipeline that keeps every delivery for audit and counts each original call once."

The source is a historical public Azure GitHub Copilot Coding Agent trace. Models are anonymized. Rates are simulated.

## 0:25–0:55 | Show the replay

In the project folder, run this read-only walkthrough after Step 1 in the implementation guide. Press Enter to advance.

```powershell
.\.venv\Scripts\python.exe scripts/demo.py --pause
```

The local script simulates two deliveries of the real sample in memory. The second pass adds zero new calls. The actual Fabric run produced the same result with Delta MERGE. Open the pipeline Output to show **Validate Silver → Build and test Gold**. The saved run is sufficient for the demo.

## 0:55–1:35 | Investigate a cost spike

Open the report. Point out 14,697 calls, 61 failures, 33.93 s p95 and $727.98 estimated. Click the longest blue bar, **Model F**. The cards and outcome table should show 3,749 calls, 23 failures, 63 unpriced calls, $156.00 and 24.64 s p95. Click the bar again to reset.

"Model F accounts for about 21% of estimated spend and 38% of failures. I'd inspect its failed calls next. Missing token counts mean the total estimate excludes 421 calls."

## 1:35–2:00 | Trace one call

The local script prints the most expensive priced Model F event. In the Lakehouse SQL analytics endpoint, use this read-only query to trace the same event back to its raw deliveries.

```sql
SELECT g.event_id, g.model, g.result, g.estimated_usd, COUNT(*) AS bronze_deliveries
FROM gold.call_cost AS g
JOIN bronze.model_calls_raw_v1 AS b ON b.event_id = g.event_id
WHERE g.event_id = '640cd567af9b1dfdd7d14dc4deea4a47fd7661eac684180d2bbf5ba7e1424881'
GROUP BY g.event_id, g.model, g.result, g.estimated_usd
```

The demo shows an end-to-end historical replay. The local producer and bridge feed Eventstream. Data Factory refreshes Silver and Gold on demand. Ongoing production ingestion, real billing and scheduled refresh are outside the verified setup.
