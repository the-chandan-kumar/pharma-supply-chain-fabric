-- ============================================================================
-- Contoso Pharma - views on the Lakehouse SQL analytics endpoint (T-SQL)
-- Used for ad-hoc analysis by the planning team and as a lightweight source
-- for Excel users who don't need the full semantic model.
-- ============================================================================

-- OTIF and fill rate by depot and fiscal month ------------------------------
CREATE OR ALTER VIEW dbo.vw_otif_by_depot_month AS
SELECT
    d.fiscal_year,
    d.fiscal_month_no,
    d.month_name,
    s.depot_code,
    COUNT(*)                                                     AS shipments,
    SUM(CASE WHEN s.is_on_time = 1 THEN 1 ELSE 0 END)            AS on_time_shipments,
    SUM(CASE WHEN s.is_in_full = 1 THEN 1 ELSE 0 END)            AS in_full_shipments,
    SUM(CASE WHEN s.is_otif    = 1 THEN 1 ELSE 0 END)            AS otif_shipments,
    CAST(100.0 * SUM(CASE WHEN s.is_otif = 1 THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(5,1)) AS otif_pct,
    CAST(100.0 * SUM(s.invoiced_qty) / NULLIF(SUM(s.ordered_qty), 0)       AS DECIMAL(5,1)) AS fill_rate_pct
FROM dbo.fact_shipment AS s
JOIN dbo.dim_date      AS d ON d.date_key = s.dispatch_date_key
GROUP BY d.fiscal_year, d.fiscal_month_no, d.month_name, s.depot_code;
GO

-- Stock at risk on the latest snapshot ----------------------------------------
CREATE OR ALTER VIEW dbo.vw_stock_at_risk AS
WITH latest AS (
    SELECT MAX(snapshot_date_key) AS snapshot_date_key FROM dbo.fact_inventory_batch
)
SELECT
    i.depot_code,
    p.therapeutic_area,
    p.product_code,
    p.brand_name,
    i.batch_no,
    i.expiry_date,
    i.days_to_expiry,
    i.expiry_bucket,
    i.qty_on_hand,
    i.stock_value_inr
FROM dbo.fact_inventory_batch AS i
JOIN latest                    AS l ON l.snapshot_date_key = i.snapshot_date_key
JOIN dbo.dim_product           AS p ON p.product_code = i.product_code
WHERE i.is_near_expiry = 1 OR i.is_expired = 1;
GO

-- Cold-chain excursions with the distributor that received the goods ---------
CREATE OR ALTER VIEW dbo.vw_coldchain_excursions AS
SELECT
    s.shipment_id,
    s.order_id,
    s.depot_code,
    dd.distributor_name,
    dd.city,
    s.carrier,
    s.dispatch_ts,
    s.delivered_ts,
    s.min_temp_c,
    s.max_temp_c,
    s.excursion_minutes
FROM dbo.fact_shipment     AS s
JOIN dbo.dim_distributor   AS dd ON dd.distributor_id = s.distributor_id
WHERE s.has_excursion = 1;
GO

-- Example analysis: carriers ranked by excursion rate on cold-chain loads ------
SELECT
    carrier,
    COUNT(*)                                                    AS cold_chain_shipments,
    SUM(CASE WHEN has_excursion = 1 THEN 1 ELSE 0 END)          AS excursions,
    CAST(100.0 * SUM(CASE WHEN has_excursion = 1 THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(5,2)) AS excursion_rate_pct,
    AVG(transit_hours)                                          AS avg_transit_hours
FROM dbo.fact_shipment
WHERE is_cold_chain = 1
GROUP BY carrier
ORDER BY excursion_rate_pct DESC;
