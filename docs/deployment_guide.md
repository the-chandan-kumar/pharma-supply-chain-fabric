# Deploying the project in Microsoft Fabric

These steps take about 1–2 hours on a **Fabric trial capacity** (free for 60 days at app.fabric.microsoft.com). The Azure Data Factory part is optional: without Azure, upload the generated files straight into the Lakehouse (step 3, option B).

## 1. Workspace and Lakehouse
1. Create a workspace **Pharma Supply Chain** on the trial capacity.
2. Create a Lakehouse **lh_pharma**.

## 2. Environment with the shared library
1. Create an Environment **env_pharma** (Spark runtime 1.3).
2. Custom libraries → upload `fabric/lib/pharma_utils.py` → Publish.
3. Workspace settings → Data Engineering → set **env_pharma** as the default environment.

## 3. Get the raw files into `Files/landing`
- **Option A (full Azure path):** deploy the `adf/` JSON into a Data Factory, either through Git integration or by recreating the linked services and pipeline. Create a storage account with a `landing` container and give the factory's managed identity *Storage Blob Data Contributor*. Then in the Lakehouse: Files → New shortcut → Azure Data Lake Storage Gen2 → point it at `landing`.
- **Option B (Fabric only):** run `python data_generator/generate_data.py` locally and upload the `Files/landing` folder into the Lakehouse Files area.

## 4. Notebooks
1. Import the four notebooks from `fabric/notebooks/` (Workspace → Import → Notebook → From this computer). Fabric accepts `.py` files. If a notebook opens as one cell, split it at each `# CELL` marker.
2. Attach each notebook to **lh_pharma** as its default Lakehouse.
3. In each notebook, mark the cell under `# PARAMETERS` as a parameter cell (… → Toggle parameter cell).
4. Run `nb_01` → `nb_04` once by hand with `batch_id = "b001"` and check the tables appear under **Tables**.

## 5. Pipeline
1. Create a Data pipeline **pl_pharma_medallion_daily**.
2. Rebuild it from `fabric/pipelines/pl_pharma_medallion_daily.json`: a Set variable activity, four Notebook activities, If condition, Semantic model refresh and Office 365 Outlook activities. Replace the `<…-id>` placeholders by picking the items in the activity settings.
3. Schedule it daily at 06:30 (India Standard Time).

## 6. SQL views
Open the Lakehouse **SQL analytics endpoint** → New SQL query → run `sql/analytics_views.sql`.

## 7. Semantic model and report
1. Lakehouse → **New semantic model** → `sm_pharma_supply_chain` → select the 4 dim tables, 3 fact tables and `gold_daily_alerts`.
2. Create the relationships listed in `powerbi/semantic_model.md` and mark `dim_date` as the date table.
3. Add a `_Measures` table and paste the measures from `powerbi/measures.dax`.
4. Add the `Depot Manager` RLS role.
5. Build the 5 report pages described in `semantic_model.md`.

## 8. Power Automate
Build the flow described in `power-automate/flow_daily_supply_chain_alerts.md`. The trigger is Recurrence; then Power BI's *Run a query against a dataset* action → Condition → *Send an email (V2)*. To test it, temporarily change the DAX query's date to one that has alerts (for example, 14 November 2025 for DEP-KOL).

## Screenshots to capture
Save these into `screenshots/` with the names the README expects:

| File | What to show |
|---|---|
| `01_pipeline_run.png` | Monitoring hub: a successful run of `pl_pharma_medallion_daily` with all activities green and their durations |
| `02_lakehouse.png` | Lakehouse explorer with bronze, silver and gold tables, plus the `landing` shortcut |
| `03_report_overview.png` | Executive overview page |
| `04_report_coldchain.png` | Cold chain page filtered to DEP-KOL |
| `05_alert_email.png` | The alert email in Outlook (hide your own email address) |
| *optional* `06_dq_results.png` | `dq_check_results` in the SQL endpoint |
| *optional* `demo.gif` | A 60–90 second screen recording: pipeline run → Lakehouse → report → email |
