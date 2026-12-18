# Semantic model: `sm_pharma_supply_chain`

**Storage mode:** Direct Lake on `lh_pharma`. The model reads the gold Delta tables straight from OneLake, so there's no import refresh to schedule. The pipeline's "Refresh semantic model" step only reframes the model onto the newest Delta version, and only after the data-quality gate passes.

## Star schema

```
                    dim_date (date_key)
          ┌──────────────┼──────────────────┐
          │ order_date_key│ dispatch_date_key │ snapshot_date_key
   fact_sales_line   fact_shipment   fact_inventory_batch
          │   │            │   │             │   │
 dim_product  │      dim_depot  │       dim_product  dim_depot
        dim_distributor   dim_distributor
```

| From (many) | To (one) | Column | Notes |
|---|---|---|---|
| fact_sales_line | dim_date | order_date_key → date_key | |
| fact_sales_line | dim_product | product_code | |
| fact_sales_line | dim_distributor | distributor_id | |
| fact_sales_line | dim_depot | depot_code | |
| fact_shipment | dim_date | dispatch_date_key → date_key | |
| fact_shipment | dim_distributor | distributor_id | |
| fact_shipment | dim_depot | depot_code | |
| fact_inventory_batch | dim_date | snapshot_date_key → date_key | Inventory is semi-additive. Measures take the last snapshot in the selected period. |
| fact_inventory_batch | dim_product | product_code | |
| fact_inventory_batch | dim_depot | depot_code | |

All relationships are single-direction, one-to-many. `dim_date` is marked as the date table.

## Measures

The 29 measures are in [`measures.dax`](measures.dax), in folders: Sales, Service level, Cold chain, Inventory, Formatting.

Notable choices:
- **OTIF** is calculated per shipment (one per order). An order is "in full" only if every line was invoiced in full, which is stricter and more honest than a line-level fill rate. Both are reported.
- **Inventory measures** take the last snapshot in the filter context, so a month shows month-end stock rather than the sum of four weekly snapshots.
- **Fiscal year** runs April to March (`TOTALYTD(..., "31/3")`, `dim_date[fiscal_year]`).

## Row-level security

| Role | Table | DAX filter | Who |
|---|---|---|---|
| `Depot Manager` | dim_depot | `[region] = LOOKUPVALUE ( map_user_region[region], map_user_region[upn], USERPRINCIPALNAME () )` | Regional depot managers see only their region's depots, shipments and stock |
| `Supply Chain Head` | none | no filter | Full access |

`map_user_region` is a small table (UPN → region) maintained by the business in a SharePoint list and loaded into the Lakehouse.

## Report pages (`rpt_pharma_supply_chain`)

1. **Executive overview:** revenue, gross margin %, OTIF % against the 90% target, fill rate, excursion rate and near-expiry value as cards; monthly revenue trend; OTIF by depot.
2. **Service level:** OTIF / on-time / in-full by depot and month (matrix with conditional colour from `[OTIF Status Colour]`); worst 10 distributors by OTIF; transit-time distribution.
3. **Cold chain:** excursion rate by depot and carrier; excursion shipments table with min/max temperature and drill-through to the shipment.
4. **Inventory health:** stock value by expiry bucket (stacked bar), near-expiry batches table, weeks of cover by therapeutic area.
5. **Data quality:** latest `dq_check_results` and the rejected order lines by reason, so business users can see what was excluded and why.
