# erp_lakehouse on Lakeflow Spark Declarative Pipelines

The pipeline files declare datasets only (`from pyspark import pipelines as dp`). The business rules come from
the same pure functions the imperative notebooks use (`silver.py`, `dw_model.py`). The registry→pattern mapping and
the dimension and fact frames live in `sdp_defs.py`.

## Pipelines

| Pipeline | Files | Owns | Trigger |
|---|---|---|---|
| `erp_sdp_bronze_high` | `transformations/bronze/` (`erp.tier=high`) | `erp_bronze.*` of the high tier | every 15 min |
| `erp_sdp_bronze_moderate` | same file, `erp.tier=moderate` | moderate-tier bronze | hourly |
| `erp_sdp_bronze_low` | same file, `erp.tier=low` | masters + `erp_dw.dim_*_history` | daily |
| `erp_sdp_silver_dw` | `transformations/dw/` | `erp_silver.*`, `erp_dw.dim_*`, `erp_dw.fct_*`, `erp_mart.*`, private DQ checks | after bronze (hourly / daily) |

## Imperative → declarative

| Imperative (notebooks 03–05) | Declarative |
|---|---|
| Watermark table, lookback, staging, hash-guarded MERGE | `create_auto_cdc_flow` over the source change feed. The checkpoint is the watermark; replays are no-ops. |
| `full_snapshot` hash-diff + delete-missing keys | Same AUTO CDC over CDF (`uc_cdf`), or `create_auto_cdc_from_snapshot_flow` for `jdbc` / `uc_snapshot` sources |
| Weekly key-only delete reconcile | CDF delete events (`apply_as_deletes`) |
| `append_only` insert-only MERGE | Streaming table (`skipChangeCommits`) |
| Delete+insert of the same key in one commit (overwrite) | `sequence_by = (commit version, insert > delete)` (OPT-57) |
| `max_delete_pct` guard | Empty-snapshot guard in the snapshot callable (OPT-58) |
| SCD2 "NULL merge key" MERGE | AUTO CDC SCD2 fed by the bronze table's change feed, sequenced by `updated_at` (OPT-60/61). The dimension MV adds SKs, LOW/HIGH dates, `is_deleted` and the -1/-2 members. |
| Fact MERGE + `fact_rekey_sql` | Materialized view. Incremental refresh re-keys the rows a retroactive version affects (OPT-59). |
| Silver CDF-keyed MERGE (OPT-43) | Materialized view, incremental refresh (OPT-62) |
| `INSERT … REPLACE WHERE as_of_date` | REPLACE WHERE flow (`erp.as_of_date` backfills one date) |
| DQ gates + pytest QC | Expectations: warn / drop / fail on datasets, plus private check MVs (balanced journals, FK→dimension, unknown-member rate) |
| Job task ordering | Dependency graph inferred from reads |

## What stays imperative

- The DuckDB and Redshift loaders (`duckdb_dw/`, `dw_model` Redshift renderer). They read the same Delta tables.
- `notebooks/02` (the GL full load) until the bronze pipelines replace it.

Do not schedule both implementations against the same `erp_*` schemas. Pipeline tables are managed by the
pipeline. Deploy to a new catalog or schemas, compare (the QC tests run against either), then retire the jobs.

## Prerequisites and checks on first deploy

- `uc_cdf` needs `delta.enableChangeDataFeed = true` on the source tables. Otherwise, set `source_mode=uc_snapshot`
  (full scan per update; fine for low and moderate tiers).
- Dimension history reads the change feed of an AUTO CDC target. This needs DBR 15.2+ and a pipeline published
  to Unity Catalog.
- Keep data on S3: create the `erp_*` schemas with `MANAGED LOCATION 's3://your-lakehouse-bucket/erp_delta_lake/…'`.
- `databricks bundle validate`, then use a dry run (validate-only update) before the first real update.
  These were not run here: the Databricks CLI is not installed in this sandbox.

## Tested locally

`tests/test_sdp_pipelines.py` runs the actual pipeline files through `tests/sdp_harness.py`, a fake `pyspark.pipelines`
with AUTO CDC, snapshot, REPLACE WHERE and expectation semantics, on synthetic ERP data. The tests prove:

- First-update parity with the imperative DuckDB DW: row counts, measure sums, -1/-2 counts and the working-capital KPIs.
- SKs equal to the imperative Databricks expression.
- A rerun with no source changes is a no-op.
- SCD2 change, delete, as-of joins, and a fact update all flow through.
- An overwrite in one commit loses no rows.
- Snapshot mode detects deletes, and the empty-source guard fires.
- REPLACE WHERE keeps history.
- Expectations drop null keys and fail unbalanced journals.

The harness is a test double. A real `databricks bundle deploy` and dry run are still the final check.
