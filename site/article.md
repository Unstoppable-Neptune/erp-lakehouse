---
title: "From ERP tables to a tested lakehouse: tiered Spark ingestion, a Kimball warehouse and Lakeflow declarative pipelines"
description: "A registry-driven medallion lakehouse on Databricks and S3 Delta, with a star schema rendered for Databricks SQL, DuckDB and Redshift, 62 documented Spark optimizations, and the AI-assisted workflow used to build it."
tags: databricks, spark, data-engineering, lakehouse
---

# From ERP tables to a tested lakehouse

*Tiered Spark ingestion, a Kimball warehouse in three engines, Lakeflow declarative pipelines, and the AI-assisted
workflow that built them.*

**Code:** [{{REPO}}]({{REPO_URL}}). Everything in this article is in the repo: code, generated SQL, notebooks,
docs and tests. You can run the tests on a laptop with no cluster.

---

## The starting point

Most ERP analytics projects start the same way. Someone has written one good notebook that loads one subject area,
here a full load of GL journals into Delta. Then the business asks for everything else: orders, invoices,
receipts, purchasing, stock, all incremental, all reconciled, with a warehouse on top.

The source here is 31 ERP tables in Unity Catalog. Their volume and velocity differ a lot:

| Tier | Tables | Examples | Load cadence |
|---|---|---|---|
| High | 5 | journal lines, sales order lines, AR invoice lines, inventory transactions | every 15 min |
| Moderate | 14 | headers, shipments, receipts, AP invoices, applications | hourly |
| Low | 12 | customers, vendors, items, chart of accounts, periods, FX rates | daily |

The goal was not 31 pipelines. It was **one framework, driven by a registry**, where adding a table means adding
a YAML entry.

```yaml
# conf/source_registry.yaml (one entry)
sales_order_line:
  tier: high
  load_mode: incremental_watermark      # full_snapshot | incremental_watermark | append_only | cdc_files
  pk: [sales_order_line_id]
  watermark_column: updated_at
  cluster_by: [order_date, customer_id]
  data_products: [order_to_cash]
```

## Data products first, tables second

Before writing any Spark, the tables were grouped into the five data products the finance and supply-chain
teams actually ask about. Each product is a business process, and each feeds one fact table:

```mermaid
flowchart LR
  subgraph R2R[Record to Report]
    JH[journal_header] --> GL[gl_journal_line_enriched]
    JL[journal_line] --> GL
    COA[chart_of_accounts] --> GL
    FP[fiscal_period] --> GL
  end
  subgraph O2C[Order to Cash]
    SOH[sales_order_header] --> O2CL[o2c_order_line_lifecycle]
    SOL[sales_order_line] --> O2CL
    SHP[shipment_line] --> O2CL
    ARL[ar_invoice_line] --> O2CL
  end
  subgraph P2P[Procure to Pay]
    POL[purchase_order_line] --> P2PL[p2p_po_line_lifecycle]
    GRL[goods_receipt_line] --> P2PL
    APL[ap_invoice_line] --> P2PL
  end
  GL --> F1[fct_gl_journal_line]
  O2CL --> F2[fct_sales_order_line]
  P2PL --> F3[fct_po_line]
  F1 & F2 & F3 --> WC[working_capital_kpis: DSO / DPO / DIO]
```

The fifth product, *working capital*, combines AR and AP open-item snapshots with inventory valuation. It is the
reason all of this has to reconcile: DSO computed from a fact table that disagrees with the GL ends the project.

## Architecture

```mermaid
flowchart LR
  SRC[(ERP schema in Unity Catalog<br/>or JDBC)] -->|tiered loads| B[(erp_bronze<br/>S3 Delta)]
  B -->|pure business rules| S[(erp_silver<br/>data products)]
  S -->|SCD1/SCD2 dims, facts| DW[(erp_dw<br/>star schema)]
  DW --> M[(erp_mart)]
  DW -->|CDF reads| DUCK[DuckDB DW]
  DW -->|COPY| RS[Redshift]
  OPS[(erp_ops<br/>watermarks, run log, DQ)] -.- B & S & DW
```

All tables are Delta on S3 and registered in Unity Catalog. The same star schema is rendered as DDL and load SQL
for three engines: Databricks SQL, DuckDB and Redshift. That made it possible to test warehouse logic locally in
DuckDB, then deploy it unchanged in meaning to the others.

## Idempotency is the whole design

Every incremental pipeline has to survive one failure: the job dies halfway and runs again. The framework follows
a few rules, which are written down in `CLAUDE.md` as invariants:

1. **Commit the watermark after the data.** If the MERGE fails, the watermark stays put and the next run
   re-reads the same window.
2. **Replays are no-ops.** Every MERGE is guarded by a row hash. The hash excludes `updated_at`, so a source
   "touch" that changes nothing does not rewrite files.
3. **Use a lookback on timestamp watermarks** (120 minutes for late commits), and none on monotonic IDs.
4. **Deletes are explicit.** Snapshot tables delete missing keys with a guard (`max_delete_pct`). Incremental
   tables get a weekly key-only reconcile.
5. **Snapshot facts replace whole dates.** `INSERT ... REPLACE WHERE as_of_date = ...` is idempotent per date.

The warehouse reads bronze through Delta's **Change Data Feed**, using the commit version as its watermark. One
lesson from testing: an `INSERT OVERWRITE` emits a delete *and* an insert for the same key in the same commit.
If you apply them in the wrong order, the row disappears. Within one commit, the insert must win.

## 62 Spark optimizations, each with a reason

The original notebook had 29 commented optimizations. The rule for the rest of the code was the same: every
optimization gets an `[OPT-nn]` tag and one line saying **what it does and why it is faster or cheaper**. The ones
that mattered most:

| OPT | What | Why it pays |
|---|---|---|
| 06–09 | Parallel JDBC reads by PK range or date slice, connections sized from row counts, `fetchsize` | Oracle-style default fetch of 10 rows means 100k round trips per 1M rows |
| 13 | One 64-bit hash of non-key columns | Change detection is a single comparison, not N column comparisons |
| 22 | Salted composite key for hot journals | Spreads one giant journal across tasks |
| 24 | Aggregate before joining | Millions of lines become one row per company × period × account |
| 31 | Row tracking on every table | Materialized views refresh incrementally |
| 35 | Key-range pruning in the MERGE `ON` clause | Delta skips files outside the batch's key range |
| 36 | Insert-only MERGE for append tables | Runs as anti-join + append, with no rewrite |
| 42 | Densify, then equi-join for as-of FX lookups | Replaces a range join that cannot broadcast |
| 44 | Hash surrogate keys | No sequence or identity lookups; the same key in every engine |
| 45 | SCD2 in one MERGE ("union with a NULL merge key") | Closes the old version and inserts the new one atomically |
| 52–54 | Same physical key in Delta `CLUSTER BY`, Redshift DIST/SORT keys, DuckDB load order | Joins and date-range scans prune the same way in every engine |
| 57–62 | Declarative versions of the above (next section) | The engine does the bookkeeping |

The full list is in the code, next to the line it describes.

## One star schema, three physical designs

The dimensional model is defined once, in Python (`dw_model.py`). There are 8 dimensions and 6 facts. Customer,
vendor, item and cost center are SCD2. Every dimension has two special members: **-1 Unknown** (the fact has a
key that the dimension does not, which is a data-quality signal) and **-2 Not applicable** (the fact has no key).

```mermaid
erDiagram
  dim_customer ||--o{ fct_sales_order_line : customer_sk
  dim_item ||--o{ fct_sales_order_line : item_sk
  dim_company ||--o{ fct_sales_order_line : company_sk
  dim_warehouse ||--o{ fct_sales_order_line : warehouse_sk
  dim_date ||--o{ fct_sales_order_line : order_date
  dim_customer ||--o{ fct_ar_open_item_snapshot : customer_sk
  dim_customer {
    bigint customer_sk PK
    bigint customer_id
    string segment
    timestamp valid_from
    timestamp valid_to
    boolean is_current
  }
  fct_sales_order_line {
    bigint sales_order_line_id PK
    bigint customer_sk FK
    bigint item_sk FK
    date order_date
    decimal quantity
    decimal line_amount
    boolean is_otif
  }
```

Each fact or dimension also carries a `Physical` spec. Renderers turn it into engine-specific layout:

| Table | Delta (Databricks) | Redshift | DuckDB |
|---|---|---|---|
| `fct_sales_order_line` | `CLUSTER BY (order_date, customer_sk)` | `DISTKEY(customer_sk)`, `COMPOUND SORTKEY(order_date, customer_sk)` | load ordered by `(order_date, customer_sk)`; zone maps do the rest |
| `dim_customer` | `CLUSTER BY (customer_sk)` | `DISTKEY(customer_sk)`, `INTERLEAVED SORTKEY(segment, region, customer_group)` | ordered by `(segment, region, customer_id, valid_from)` |
| small dims | `CLUSTER BY (sk)` | `DISTSTYLE ALL` | ordered load |

For DuckDB there are no sort or distribution keys. Ordering the load and exporting Hive-partitioned Parquet gives
the same pruning.

Redshift needed one rewrite worth knowing about. Its `MERGE` allows only one matched action. So the loads stage
**only changed rows** into a temp table, then do `DELETE` + `INSERT`. SCD2 becomes `UPDATE` then `INSERT`. To keep
that honest, a test runs the Redshift SQL *on DuckDB*, with small macros for `FNV_HASH` and `GETDATE`. It checks
that the result matches the DuckDB path, including on replay.

## Going declarative: Lakeflow Spark Declarative Pipelines

The imperative framework works, but much of it is bookkeeping that Databricks can now do itself. The second
implementation uses **Lakeflow Spark Declarative Pipelines** (formerly DLT). The pipeline files only *declare*
datasets. The business rules come from the same pure functions the notebooks use.

| Imperative | Declarative |
|---|---|
| Watermark table, lookback, staging, hash-guarded MERGE | `create_auto_cdc_flow` over the source change feed; the checkpoint is the watermark |
| Snapshot hash-diff + delete-missing keys | Same, or `create_auto_cdc_from_snapshot_flow` for JDBC sources |
| Weekly delete reconcile | CDF delete events (`apply_as_deletes`) |
| SCD2 MERGE | AUTO CDC `stored_as_scd_type=2`, fed by the bronze table's change feed |
| Fact MERGE + re-key after retroactive SCD2 versions | Materialized view; incremental refresh re-keys only affected rows |
| DQ gates + pytest QC | Expectations (warn / drop / fail) and private check views |
| Job task ordering | Dependency graph inferred from reads |

Bronze is still registry-driven. One file is deployed as three pipelines, one per tier:

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

def define_cdf_auto_cdc(p):
    @dp.temporary_view(name=f"{p.table}_changes")
    @dp.expect_all_or_drop(p.expectations)           # rows without a key cannot be keyed
    def changes():
        return cdf_change_rows(spark.readStream.option("readChangeFeed", "true")
                               .table(source_table(p.table)))

    target = ds("bronze", p.table)
    dp.create_streaming_table(name=target, cluster_by=p.cluster_by, table_properties=TABLE_PROPS)
    dp.create_auto_cdc_flow(target=target, source=f"{p.table}_changes", keys=p.keys,
                            sequence_by="_seq",       # (commit version, insert outranks delete)
                            apply_as_deletes=F.expr("_change_type = 'delete'"),
                            except_column_list=CDF_META + SEQ_COLS, stored_as_scd_type=1)

for plan in plan_bronze(REGISTRY, TIER, SOURCE_MODE):
    DEFINE[plan.pattern](plan)
```

Two design choices are worth calling out:

- **Sequence by `(commit version, op rank)`.** That fixes the overwrite problem described earlier in one
  expression.
- **Dimension history reads the bronze table's change feed, not the source's.** The source is read once per
  update, and anomalies bronze already absorbed never reach the dimension. Versions start at the record's
  `updated_at` even when the source is a JDBC snapshot.

## Testing without a cluster

The whole suite (73 tests) runs on a laptop: PySpark, delta-rs and DuckDB, with synthetic ERP data.

- **Business rules** are pure DataFrame functions, so tests pin them directly: OTIF, 3-way match, open items, P&L
  sections.
- **Warehouse idempotency:** load twice and compare. Then change a customer's segment, delete one, and check
  that SCD2 versions, as-of joins and soft deletes are right.
- **Source-to-target QC** checks (row counts, sums, key coverage, orphans, balance) are generated from the
  registry. They run locally, and against a live warehouse with a `databricks` marker.
- **Declarative pipelines:** open-source Spark has no AUTO CDC or expectations, so a small harness gives the
  pipeline files a fake `pyspark.pipelines` module. It records every dataset and flow, then executes them with
  the documented semantics. The real pipeline files then have to match the imperative DuckDB warehouse: row
  counts, measure totals, unknown-member counts and the working-capital KPIs.

The harness is a test double, not Databricks. A `bundle validate`, a dry run and a first real update on Databricks
are still the final check.

## The bugs the tests found

Most of the value came from tests that failed:

- **Retroactive SCD2.** A version created for a past date left facts pointing at the old version. The fix was a
  re-key step in the imperative path; materialized views make it automatic in the declarative one.
- **Delete versus insert in one commit.** Described above. It hit both the DuckDB loader and the declarative
  sequencing.
- **Wall-clock `valid_to` on deletes.** Two renderings of the same load disagreed by milliseconds. Closing at the
  commit timestamp made the output deterministic.
- **Foreign-key checks against bronze.** A master deleted at the source failed the FK check, even though its
  historical transactions are valid. The check now targets the dimension, where deleted masters are kept and
  flagged.
- **An empty-snapshot guard that was too eager.** It fired on tables that are legitimately empty. It now fails
  only if the source is empty while the target still has rows.

## How AI tools were used

The project was built with Claude as the main coding agent. A few things made that work well:

- **A clean agent context.** `CLAUDE.md` holds the map of the repo, the commands and ten invariants (watermark
  after data, pure silver builders, the OPT tagging rule, quoting hyphenated catalog names, and so on). A change
  that breaks an invariant is wrong even if the tests pass.
- **Narrow subagents** (`.claude/agents/`): a Spark optimizer, a DW modeler, a DQ/QC engineer and a pipeline
  reviewer, each with a short brief. There are also two commands: *add a source table* and *add a KPI*.
- **Guardrails in settings.** Agents cannot deploy to production, read `.env` files or delete from S3. A hook
  regenerates SQL, notebooks and docs after every code change, so generated files never drift.
- **Run time stays deterministic.** Orchestration is a LangGraph state graph. The only LLM step is a
  Pydantic AI triage agent whose output must validate as a `TriageDecision`. Anything destructive waits for a
  human via `interrupt()`.

What didn't help: generating the whole framework in one pass. The useful loop was *spec → test → code →
failing test → fix*, one entity at a time.

## Try it

```bash
git clone {{REPO_URL}}.git && cd erp-lakehouse
pip install -e ".[dev,agents]"
pytest -q                      # 73 tests, local Spark + DuckDB, no cluster
python tools/render_sql.py     # DDL + loads for databricks / duckdb / redshift
databricks bundle validate -t dev
```

The repo uses placeholder names (`erp-demo` catalog, `s3://your-lakehouse-bucket`). Set your own in `common.py`,
`conf/` and `resources/`. The schedules in the bundle start paused.

*If you build on it, I'd like to hear what broke first.*
