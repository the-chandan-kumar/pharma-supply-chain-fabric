# Power Automate flow: Daily supply-chain alerts

**Purpose:** every morning, once the data is refreshed, email each depot manager only when their depot needs attention (a cold-chain excursion yesterday, or rolling 7-day OTIF below 70%). Also post a one-line summary to the Supply Chain channel in Teams.

## Flow outline

```
Recurrence (daily 07:15 IST, after the Fabric pipeline finishes)
 └─ Power BI: Run a query against a dataset
        Workspace: Pharma Supply Chain | Dataset: sm_pharma_supply_chain
        Query: alerts_query.dax  (yesterday's rows from gold_daily_alerts where alert_any = TRUE)
 └─ Parse JSON  (results[0].tables[0].rows)
 └─ Condition: length(rows) > 0
      ├─ Yes:
      │    └─ Apply to each row
      │         ├─ Get item (SharePoint list "Depot Managers", filter depot_code) → manager email
      │         ├─ Compose HTML email (template below)
      │         └─ Send an email (V2) → manager, CC supply-chain head, Importance = High
      │    └─ Post message in a chat or channel (Teams) → "#supply-chain: N depot(s) flagged today"
      └─ No:
           └─ Post message (Teams) → "All depots within thresholds for <date>"
```

Error handling: a parallel branch configured to "run after: has failed / has timed out" emails the data team if the dataset query fails. This usually means the pipeline didn't refresh the model.

## DAX query used by the flow (`alerts_query.dax`)

```dax
DEFINE
    VAR _yesterday = VALUE ( FORMAT ( TODAY () - 1, "yyyyMMdd" ) )
EVALUATE
SELECTCOLUMNS (
    FILTER ( gold_daily_alerts, gold_daily_alerts[date_key] = _yesterday && gold_daily_alerts[alert_any] = TRUE () ),
    "Depot", gold_daily_alerts[depot_code],
    "Shipments", gold_daily_alerts[shipments],
    "OTIF %", gold_daily_alerts[otif_pct],
    "OTIF 7-day %", gold_daily_alerts[otif_7d_pct],
    "Excursion shipments", gold_daily_alerts[excursion_shipments],
    "Excursion minutes", gold_daily_alerts[excursion_minutes]
)
```

## Email template

> **Subject:** ⚠ DEP-KOL needs attention: 2 cold-chain excursions, OTIF 50%
>
> Yesterday (dispatches on 14-Nov-2025):
> - Shipments: 2
> - OTIF: 50% yesterday, **39.4% over the last 7 dispatch days** (target 90%, alert below 70%)
> - Cold-chain excursions: **2 shipments, 90 minutes outside 2–8 °C**
>
> [Open the Cold chain page →](link to report page filtered to the depot)
>
> Please confirm the stability assessment for affected batches with QA before release.

*(Figures from the synthetic gold data for DEP-KOL on 14-Nov-2025.)*

## Why Power Automate rather than Power BI data alerts

Power BI data alerts work on a single card or KPI visual and notify the alert owner only. This flow sends a **different email to each depot manager**, includes several metrics in one message, and skips the email entirely on good days, so managers aren't trained to ignore it. OTIF is judged on a rolling 7 dispatch days because a single day at one depot can have only 2–3 shipments, where one late delivery would swing OTIF by 30+ points.
