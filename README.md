# Madad • Order-Event Mini-Lakehouse

A small, auditable data pipeline built in one Colab notebook with **PySpark 4.0.1** and **Delta Lake 4.0.0**.

[Open in Colab](https://colab.research.google.com/github/Eman-x/Madad/blob/main/Madad.ipynb)

## Business question

The fulfilment team wants reliable shipment signals. Which orders created on a given day were known, and what was their state, **as of 09:00 UTC** that day?

The output is a point-in-time feature table a modelling team could later use to predict late shipments. No model is trained here.

## Layers

```
raw JSON lines ──▶ Bronze ──▶ Silver ──▶ Gold
 (files/inbox)     (Delta)    (Delta)    (Delta)
                     │           │
                     │           └──▶ Quarantine (bad records + reason)
                     └── every arrival kept as received, with source file
```

| Layer | What it holds |
|---|---|
| **Bronze** | Every arrival exactly as received, incl. duplicates and malformed rows. Append-only. |
| **Silver** | One valid event per `event_id`. Typed timestamps. |
| **Quarantine** | Rejected rows with a source reference and a reason (`missing_key`, `unknown_warehouse`, `unknown_event_type`, `invalid_time`). Changed payloads under an existing ID land here too. |
| **Gold** | One snapshot row per order per day at the 09:00 UTC cutoff. |

## Clean run

1. Open the notebook in Colab on a **CPU** runtime.
2. Run **Setup** and wait for `Setup OK` (needs Java 17/21 and internet for pip + Delta JARs).
3. Run **Day 1 → Day 2 → Day 3** top to bottom.
4. Run the **Technical self-check** cell last.

Restarted the runtime? Run Setup again, then replay all days. Everything is synthetic: no API keys, GPU, Docker or Drive.

## Snapshot cutoff

- Cutoff is **09:00:00 UTC** on the snapshot day.
- An event counts only if **both** `event_time` and `arrival_time` are strictly before the cutoff.
- Eligible orders: created on the snapshot date and known before the cutoff.
- Exactly 09:00 is **outside** the snapshot (strict `<`).

## Checks

- **Day 1:** Bronze keeps all 12 arrivals. ETL and ELT paths both return O1, O2, O3 for 10 Nov.
- **Day 2:** 12 arrivals = 9 unique + 2 quarantined + 1 replay. A broken fixture (delivery before shipment) is rejected and Gold stays on its previous version. Targeted backfill of one day leaves the other day untouched.
- **Day 3:** Structured Streaming with a persistent checkpoint ingests `[2, 3]` rows. A rerun on the same checkpoint reads 0. Final: 17 arrivals = 12 unique + 3 quarantined + 2 replays, 5 Gold snapshots. Streamed results match an independent batch read.

## Key decisions

**Why a replay is not a second event.** A replay (e.g. A16) carries the same `event_id` and the same business fields as an event already accepted. Only arrival metadata differs. It is the same fact delivered twice, so Silver keeps one row and the replay is recorded as `exact_replay`. If the payload had changed, it would be quarantined, never silently overwrite.

**Why E15 is not in the 09:00 Gold row.** E15 happened before 09:00 but **arrived** at 10:05. At 09:00 nobody could have known about it. Including it would leak future information into the features. It is in Silver (it is valid), but not in the 09:00 snapshot.

## Quality report

<!-- Paste the report printed by the Technical self-check cell (also saved as run_report.json) -->
_To be added after a full clean run._

## Limitations

- Tiny synthetic fixture. Timings are not a performance benchmark.
- Local file source, not a production broker. No live SLA.
- Bronze ingest has no watermark on purpose, so all arrivals stay auditable.
- Two warehouses (North, South) and three event types only.
- Delta tables live in a temp folder in the runtime and are not committed.
