# Pipelines and source tables (generated)

| Pipeline | Job · notebook | Schedule | Source tables | Target | Load pattern |
|---|---|---|---|---|---|
| Bronze · high | `erp_bronze_high` · 03 | */15 * * * * | journal_header, journal_line, sales_order_line, ar_invoice_line | `erp_bronze.<same name>` | incremental_watermark |
| Bronze · high | `erp_bronze_high` · 03 | */15 * * * * | inventory_transaction | `erp_bronze.<same name>` | append_only |
| Bronze · moderate | `erp_bronze_moderate` · 03 | 0 * * * * | exchange_rate, sales_order_header, shipment_line, ar_invoice_header, ar_receipt, ar_receipt_application, purchase_order_header, purchase_order_line, goods_receipt_line, ap_invoice_header, ap_invoice_line, ap_payment, ap_payment_application | `erp_bronze.<same name>` | incremental_watermark |
| Bronze · moderate | `erp_bronze_moderate` · 03 | 0 * * * * | inventory_onhand_snapshot | `erp_bronze.<same name>` | append_only |
| Bronze · low | `erp_bronze_low` · 03 | 30 1 * * * | company, cost_center, chart_of_accounts, fiscal_period, currency, customer, vendor, item, item_category, warehouse, payment_terms, budget_line | `erp_bronze.<same name>` | full_snapshot |
| GL full load (existing) | `erp_bronze_low` task 1 · 02 | daily | journal_header, journal_line, chart_of_accounts, fiscal_period | bronze + `gl_journal_line_enriched` + P&L gold | full snapshot, hash MERGE (retire once 03 covers GL) |
| Silver · gl_journal_line_enriched | `erp_silver_dw` · 04 | hourly | journal_header, journal_line, chart_of_accounts, fiscal_period | `erp_silver.gl_journal_line_enriched` | overwrite by notebook 02 (pure twin in silver.py) |
| Silver · o2c_order_line_lifecycle | `erp_silver_dw` · 04 | hourly | sales_order_header, sales_order_line, shipment_line, ar_invoice_header, ar_invoice_line | `erp_silver.o2c_order_line_lifecycle` | MERGE of order lines touched since last run (CDF keys) |
| Silver · ar_open_items | `erp_silver_dw` · 04 | hourly | ar_invoice_header, ar_invoice_line, ar_receipt_application | `erp_silver.ar_open_items` | INSERT ... REPLACE WHERE as_of_date |
| Silver · p2p_po_line_lifecycle | `erp_silver_dw` · 04 | hourly | purchase_order_header, purchase_order_line, goods_receipt_line, ap_invoice_line | `erp_silver.p2p_po_line_lifecycle` | MERGE by po_line_id |
| Silver · ap_open_items | `erp_silver_dw` · 04 | hourly | ap_invoice_header, ap_invoice_line, ap_payment_application | `erp_silver.ap_open_items` | INSERT ... REPLACE WHERE as_of_date |
| Silver · inventory_movement | `erp_silver_dw` · 04 | hourly | inventory_transaction | `erp_silver.inventory_movement` | insert-only MERGE |
| DW dim · dim_company | `erp_silver_dw` · 05 | hourly | bronze.company | `erp_dw.dim_company` | SCD1 upsert |
| DW dim · dim_fiscal_period | `erp_silver_dw` · 05 | hourly | bronze.fiscal_period | `erp_dw.dim_fiscal_period` | SCD1 upsert |
| DW dim · dim_account | `erp_silver_dw` · 05 | hourly | bronze.chart_of_accounts | `erp_dw.dim_account` | SCD1 upsert |
| DW dim · dim_cost_center | `erp_silver_dw` · 05 | hourly | bronze.cost_center | `erp_dw.dim_cost_center` | SCD2 close-and-insert + fact re-key |
| DW dim · dim_customer | `erp_silver_dw` · 05 | hourly | bronze.customer | `erp_dw.dim_customer` | SCD2 close-and-insert + fact re-key |
| DW dim · dim_vendor | `erp_silver_dw` · 05 | hourly | bronze.vendor | `erp_dw.dim_vendor` | SCD2 close-and-insert + fact re-key |
| DW dim · dim_item | `erp_silver_dw` · 05 | hourly | bronze.item | `erp_dw.dim_item` | SCD2 close-and-insert + fact re-key |
| DW dim · dim_warehouse | `erp_silver_dw` · 05 | hourly | bronze.warehouse | `erp_dw.dim_warehouse` | SCD1 upsert |
| DW fact · fct_gl_journal_line | `erp_silver_dw` · 05 | hourly | silver.gl_journal_line_enriched + dims | `erp_dw.fct_gl_journal_line` | merge |
| DW fact · fct_sales_order_line | `erp_silver_dw` · 05 | hourly | silver.o2c_order_line_lifecycle + dims | `erp_dw.fct_sales_order_line` | merge |
| DW fact · fct_ar_open_item_snapshot | `erp_silver_dw` · 05 | hourly | silver.ar_open_items + dims | `erp_dw.fct_ar_open_item_snapshot` | snapshot_replace |
| DW fact · fct_po_line | `erp_silver_dw` · 05 | hourly | silver.p2p_po_line_lifecycle + dims | `erp_dw.fct_po_line` | merge |
| DW fact · fct_ap_open_item_snapshot | `erp_silver_dw` · 05 | hourly | silver.ap_open_items + dims | `erp_dw.fct_ap_open_item_snapshot` | snapshot_replace |
| DW fact · fct_inventory_movement | `erp_silver_dw` · 05 | hourly | silver.inventory_movement + dims | `erp_dw.fct_inventory_movement` | insert_only |
| Marts | `erp_silver_dw` · 05 | hourly | DW facts + dims | `erp_mart.*` | materialized views |
| Redshift DW (option) | COPY + sql/redshift | hourly | `_dw_stage` Parquet | Redshift `dw.*` | change-only temp table, DELETE+INSERT / SCD2 UPDATE+INSERT |
| DuckDB DW | `duckdb_dw/dw_duckdb.py` | on demand / hourly | bronze masters + silver (Delta on S3) | `.duckdb` / DuckLake | one transaction per entity |
