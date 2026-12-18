# Pharma Supply Chain Analytics on Microsoft Fabric

**End-to-end data platform for a pharmaceutical distributor:** Azure Data Factory ingestion, a medallion Lakehouse on OneLake, a data-quality gate, a Direct Lake Power BI model, and Power Automate alerts for cold-chain excursions and missed deliveries.

![Architecture](architecture/architecture.png)

> **About the data:** "Contoso Pharma" is fictional. All products, distributors and figures are synthetic, produced by [`data_generator/generate_data.py`](data_generator/generate_data.py) to mimic real ERP, warehouse and cold-chain logger feeds, including their data-quality problems. The design mirrors patterns I use in production work; no client data is included.

---

## Business problem

A pharma company ships 36 products from 6 regional depots to 89 distributors across India. About half of its shipments contain temperature-sensitive products (insulin, vaccines) that must stay between 2 and 8 °C.

The supply-chain team had three blind spots:

| Question | Before | After |
|---|---|---|
| Are we delivering on time and in full? | Measured monthly in Excel, per order line | **OTIF per shipment, daily, by depot, distributor and carrier** |
| Did any cold-chain shipment go out of range? | Logger files checked manually, often after the stock was sold | **Excursions flagged the next morning, emailed to the depot manager** |
| How much stock will expire before we sell it? | Known only at year-end write-off | **Near-expiry value tracked weekly, by batch** |

## What the data shows (FY 2025-26, synthetic)

| KPI | Value |
|---|---|
| Net revenue | ₹37.25 Cr from 10,094 orders / 45,554 order lines (net of 273 return lines) |
| Gross margin | 54.3% |
| Fill rate (units) | 98.8% |
| **OTIF (shipment level)** | **77.2%** against a 90% target (on time 88.5%, in full 87.0%) |
| Cold-chain excursion rate | 4.9% (271 of 5,517 cold-chain shipments) |
| Stock value at year-end | ₹3.13 Cr, of which **₹37.4 L near expiry (≤ 90 days)** and ₹6.5 L expired |

**Insights the dashboards surface:**
- **The Kolkata depot is the weakest link.** Its OTIF is 61% against 87% at Ahmedabad, and it fell to **33–37% in November and December**. Those months are the peak season for respiratory drugs, and Kolkata ran short of them, so orders shipped incomplete.
- **Kolkata also has the highest cold-chain excursion rate,** at 7.5% against 4.1–4.5% elsewhere. This points at the lane, not just the stock.
- **Strict OTIF is the honest number.** The unit fill rate looks healthy at 98.8%, but **only 87% of orders arrive complete.** One short line makes the whole delivery incomplete for the distributor.

## Architecture

| Layer | Technology | What happens |
|---|---|---|
| Ingestion | **Azure Data Factory** + Self-hosted IR + **Key Vault** | ERP CSVs are copied from SFTP incrementally, using each file's LastModified time against a watermark. Warehouse and cold-chain REST APIs are called with pagination. Everything lands in **ADLS Gen2**. |
| Landing | **OneLake shortcut** | The ADLS `landing` container appears as `Files/landing` in the Lakehouse with no second copy. |
| Bronze | Fabric notebook (PySpark), Delta | Raw rows as strings, with lineage columns (`_source_file`, `_ingested_at`, `_batch_id`). A control table makes ingestion incremental, so re-running loads no file twice. |
| Silver | Fabric notebook (PySpark), Delta **MERGE** | The notebook removes duplicates, parses mixed date formats, normalises codes and sets aside invalid rows in `silver_rejected_order_lines` with a reason. It also explodes telemetry arrays to calculate excursions, transit time and on-time status. |
| Gold | Fabric notebook (PySpark), Delta | Star schema: `dim_date` (Indian fiscal year), `dim_product`, `dim_distributor`, `dim_depot`, `fact_sales_line`, `fact_shipment`, `fact_inventory_batch`, plus `gold_daily_alerts`. |
| Quality gate | Fabric notebook | 15 checks: unique keys, foreign keys, business rules, freshness. Results go to `dq_check_results`. **The semantic model refreshes only if no critical check fails.** |
| Orchestration | **Fabric Data Pipeline** | Bronze → Silver → Gold → DQ → *If passed:* refresh model, *else:* email. A single failure handler catches any failed or skipped step. |
| Serving | **Direct Lake** semantic model, SQL analytics endpoint | 29 DAX measures, row-level security by region, T-SQL views for Excel users. |
| Consumption | **Power BI** + **Power Automate** | A 5-page report, plus a daily flow that emails only the depot managers whose depot crossed a threshold. |

## Repository layout

```
├── adf/                          Azure Data Factory (ARM-style JSON)
│   ├── linkedService/            SFTP, REST x2, ADLS Gen2, Key Vault
│   ├── dataset/
│   ├── pipeline/pl_ingest_pharma_sources.json
│   └── trigger/tr_daily_0530_ist.json
├── fabric/
│   ├── lib/pharma_utils.py       shared helpers (custom library in the Fabric Environment)
│   ├── notebooks/                nb_01_bronze_ingest … nb_04_data_quality
│   └── pipelines/pl_pharma_medallion_daily.json
├── powerbi/
│   ├── measures.dax              29 measures
│   └── semantic_model.md         relationships, RLS, report pages
├── power-automate/               alert flow design + DAX query
├── sql/analytics_views.sql       T-SQL views on the SQL analytics endpoint
├── data_generator/               synthetic source-data generator
├── Files/landing/                generated raw files (what ADF would land)
├── data/gold_sample/             gold tables exported as CSV
├── tests/run_local.py            runs all 4 notebooks locally with PySpark
├── docs/deployment_guide.md      step-by-step Fabric setup
└── screenshots/
```

## Engineering decisions

- **Shortcut instead of copy.** ADF already lands files in ADLS for other consumers. A OneLake shortcut lets Fabric read them in place: one copy, one set of permissions.
- **Bronze keeps strings.** Typing in bronze would make a bad row fail the load. Keeping raw strings means every source row is stored, and silver decides what's valid.
- **Quarantine, don't drop.** Invalid rows go to a rejected table with a reason (138 rows here: 92 with no distributor, 46 with an unknown product), so the business can fix them at source.
- **MERGE on business keys** makes silver idempotent: re-running a batch updates rows instead of duplicating them.
- **A DQ gate before refresh.** If checks fail, reports keep showing yesterday's correct numbers rather than today's wrong ones.
- **One failure handler.** In Fabric and ADF pipelines, several dependencies on one activity are combined with AND, so "on failure" arrows from each notebook would fire only if all of them failed. The handler instead depends on the final step being *Failed or Skipped* (OR, because it's the same source activity), so any upstream failure triggers it.
- **Semi-additive inventory.** Stock measures take the last snapshot in the period, never a sum of weekly snapshots.

## Run it

**Locally (no Fabric needed):**
```bash
pip install -r requirements.txt          # pyspark, pandas, numpy; Java 11+ required
python data_generator/generate_data.py   # writes Files/landing/
python tests/run_local.py                # runs all 4 notebooks, exports data/gold_sample/
```
The local run uses Parquet instead of Delta and finishes in about a minute. It ends with a second bronze run that finds `0 new file(s)`, which proves the incremental logic.

**In Microsoft Fabric:** follow [docs/deployment_guide.md](docs/deployment_guide.md). It works on a free Fabric trial capacity.

## Screenshots

*(Captured from my Fabric trial workspace. See [docs/deployment_guide.md](docs/deployment_guide.md#screenshots-to-capture).)*

| | |
|---|---|
| Pipeline run | `screenshots/01_pipeline_run.png` |
| Lakehouse tables | `screenshots/02_lakehouse.png` |
| Executive overview | `screenshots/03_report_overview.png` |
| Cold chain page | `screenshots/04_report_coldchain.png` |
| Alert email | `screenshots/05_alert_email.png` |

## Skills demonstrated

Azure Data Factory · ADLS Gen2 · Key Vault · Microsoft Fabric (Lakehouse, OneLake shortcuts, Notebooks, Data Pipelines, SQL analytics endpoint, Direct Lake) · PySpark · Delta Lake MERGE · medallion architecture · incremental ingestion · data-quality engineering · dimensional modelling · DAX · row-level security · Power BI · Power Automate · T-SQL

---

**Chandan Kumar**, Azure Data Engineer · Microsoft Certified: Fabric Data Engineer Associate (DP-700) and Fabric Analytics Engineer Associate (DP-600)
[LinkedIn](https://www.linkedin.com/in/the-chandan-kumar)
