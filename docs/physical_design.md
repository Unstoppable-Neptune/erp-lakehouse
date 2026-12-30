# Physical design per table (generated)

| Table | Delta CLUSTER BY | Redshift DISTSTYLE (DISTKEY) | Redshift SORTKEY | DuckDB load order | Why |
|---|---|---|---|---|---|
| fct_gl_journal_line | journal_date, account_sk | KEY (journal_id) | compound (journal_date, account_sk) | journal_date, account_sk | GL is read by period then account; distributing on account would skew (a few accounts hold most lines), journal_id is high-cardinality and keeps a journal's lines together for balance checks |
| fct_sales_order_line | order_date, customer_sk | KEY (customer_sk) | compound (order_date, customer_sk) | order_date, customer_sk | most queries filter a date range then group/join by customer: date leads the compound sort, customer_sk is the DISTKEY shared with dim_customer |
| fct_ar_open_item_snapshot | as_of_date, customer_sk | KEY (customer_sk) | compound (as_of_date, customer_sk) | as_of_date, customer_sk | every query picks one as_of_date: it leads the sort; co-located with dim_customer |
| fct_po_line | po_date, vendor_sk | KEY (po_id) | compound (po_date, vendor_sk) | po_date, vendor_sk | vendor and item dims are small (ALL), so no dim needs co-location; po_id spreads evenly and keeps a PO's lines on one slice for PO-level rollups |
| fct_ap_open_item_snapshot | as_of_date, vendor_sk | AUTO | compound (as_of_date, vendor_sk) | as_of_date, vendor_sk | small and only joined to ALL dims: let Redshift choose distribution (AUTO) |
| fct_inventory_movement | txn_day, item_sk | KEY (item_sk) | compound (txn_day, item_sk) | txn_day, item_sk | append-only by day; on-hand rollups group by item: co-located with dim_item |
| dim_company | company_sk | ALL | compound (company_id) | company_id | small dimension: copy on every node, sorted by business key |
| dim_fiscal_period | fiscal_period_sk | ALL | compound (period_id) | period_id | small dimension: copy on every node, sorted by business key |
| dim_account | account_sk | ALL | compound (account_id) | account_id | small dimension: copy on every node, sorted by business key |
| dim_cost_center | cost_center_sk | ALL | compound (cost_center_id, valid_from) | cost_center_id, valid_from | small dimension: copy on every node, sorted by business key |
| dim_customer | customer_sk | KEY (customer_sk) | interleaved (segment, region, customer_group) | segment, region, customer_id, valid_from | largest dimension joined by the O2C facts: same DISTKEY as those facts (co-located join). BI slicers filter segment / region / group with equal weight and none is monotonic: the one place an INTERLEAVED sort key fits |
| dim_vendor | vendor_sk | ALL | compound (vendor_id, valid_from) | vendor_id, valid_from | small dimension: copy on every node, sorted by business key |
| dim_item | item_sk | KEY (item_sk) | compound (item_category_id, item_id, valid_from) | item_category_id, item_id, valid_from | largest dimension of the inventory fact: co-located on item_sk with fct_inventory_movement |
| dim_warehouse | warehouse_sk | ALL | compound (warehouse_id) | warehouse_id | small dimension: copy on every node, sorted by business key |
