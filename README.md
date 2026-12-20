# AI BlackBox

An AI usage observability pipeline on Microsoft Fabric that traces cost spikes back to individual model calls and handles duplicate deliveries, late-arriving events and repeat processing.

[Two-minute demo](DEMO.md) · [Implementation and reproduction guide](IMPLEMENTATION.md) · [Power BI DAX](notebooks/report_measures.dax)

## Architecture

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

## Verified Fabric results

| Metric | Result |
| --- | ---: |
| Raw deliveries retained | 29,394 |
| Unique model calls | 14,697 |
| Priced calls | 14,276 |
| Calls with unknown cost | 421 |
| Failures | 61 |
| Estimated cost under demo pricing | $727.98 |

The second delivery of the original sample added zero new calls. The project uses historical public [Azure GitHub Copilot Coding Agent traces](https://github.com/Azure/AzurePublicDataset/blob/master/GitHubCopilotCodingAgentDataset2026.md), anonymized model names and simulated prices.

## How it works

- Kafka delivers historical trace events to Fabric Eventstream through a Python bridge.
- Bronze preserves raw deliveries. Silver deduplicates by a stable event ID with Delta MERGE.
- Gold reconciles usage and estimated costs and feeds the analytical report.
- Fabric Data Factory orchestrates validation and refresh. Replay, late events and recovery checks are documented.

## Run the local demo

```bash
python -m pip install -r requirements.txt
python scripts/fetch_sample.py
python scripts/profile_sample.py
python scripts/demo.py
python -m pytest -q
```

For the Fabric notebooks, deployment commands, verification queries, pricing semantics and Power BI setup, follow the [implementation guide](IMPLEMENTATION.md).

[Portfolio](https://aagamportfolio.vercel.app/)
