"""Assemble self-contained Databricks notebooks (like notebook 02) from the tested modules in src/.

Each notebook = markdown cells + one code cell per module, with the package-internal imports removed
(the names are already defined by earlier cells). The notebooks therefore run with nothing installed,
and are byte-for-byte the code that pytest exercises. Re-run after editing src/:

    python tools/build_notebooks.py
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "erp_lakehouse"
INTERNAL = re.compile(r"^from erp_lakehouse\.[\w.]+ import (\([^)]*\)|[^\n]*)\n", re.M)


def module_cell(name: str) -> str:
    code = (SRC / f"{name}.py").read_text()
    code = INTERNAL.sub("", code)
    code = re.sub(r"^__all__ = \[[^\]]*\]\n", "", code, flags=re.M)
    code = code.replace("from __future__ import annotations\n", "")
    return f"# ---- module: src/erp_lakehouse/{name}.py (generated cell: edit the module, then rebuild) ----\n" + code.strip() + "\n"


def nb(cells: list[tuple[str, str]]) -> dict:
    out = []
    for kind, text in cells:
        lines = text.splitlines(keepends=True)
        c = {"cell_type": kind, "metadata": {}, "source": lines}
        if kind == "code":
            c.update(execution_count=None, outputs=[])
        out.append(c)
    return {"cells": out, "metadata": {"language_info": {"name": "python"},
                                        "application/vnd.databricks.v1+notebook": {"language": "python"}},
            "nbformat": 4, "nbformat_minor": 5}


PRELUDE = '''from __future__ import annotations
import os, sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
try:
    dbutils  # noqa: F821  (pre-defined in notebooks)
except NameError:
    from pyspark.dbutils import DBUtils
    dbutils = DBUtils(spark)
%s
# Repo root (Git folder): the registry YAML is read from conf/
REPO_ROOT = os.path.dirname(os.getcwd()) if os.path.basename(os.getcwd()) == "notebooks" else os.getcwd()
'''

OPT_BRONZE = """### Optimization index (continues notebook 02: OPT-01..29 live there and are reused here)
| Tag | Optimization | Where | Effect |
|---|---|---|---|
| OPT-30 | Tier-specific Spark overlays | `TIER_SPARK_CONF` | 15-min batches write right-sized files; daily small tables use bigger splits |
| OPT-31 | Row tracking | `delta_props` | Materialized views over these tables refresh incrementally |
| OPT-32 | File sizes tuned for rewrites | `delta_props` | Frequent MERGEs rewrite small files, not 1 GB ones |
| OPT-33 | Stats only on useful columns | `stats_columns_prop` | File skipping on keys/dates/watermark; no stats cost on free text |
| OPT-34 | Watermark-bounded extract | `incremental_predicate`, `extract_jdbc` | Source filters by its index; only changed rows travel |
| OPT-35 | Key-range pruning in MERGE ON | `merge_sql` | Target files outside the batch's key range are skipped before the join |
| OPT-36 | Insert-only MERGE for immutable rows | `merge_sql` | Anti-join + append, no file rewrites, still idempotent |
| OPT-37 | One-pass staging stats | `staging_stats` | Count, new watermark and key range in one scan |
| OPT-38 | Parallelism sized per tier | `load_tier` | Source sessions bounded: tables x connections per tier |
| OPT-39 | Auto Loader `availableNow` | `load_cdc_files` | Incremental file discovery, batch cost, near-real-time |
| OPT-40 | Idempotent foreachBatch (txnAppId/txnVersion) | `load_cdc_files` | A replayed micro-batch is a no-op |
| OPT-41 | Key-only delete reconciliation | `delete_reconcile` | Finds hard deletes reading only the PK column |
"""


def build():
    bronze = nb([
        ("markdown", """# 03 · ERP bronze ingestion by tier (all source tables)
Phase 2 of notebook 02's plan: every table in `conf/source_registry.yaml`, incremental, by tier.

| Tier | Tables | Load modes | Schedule | Compute |
|---|---|---|---|---|
| high | journal_header, journal_line, sales_order_line, ar_invoice_line, inventory_transaction | incremental_watermark, append_only (cdc_files when DMS/Lakeflow Connect lands CDC) | every 15 min | serverless PERFORMANCE_OPTIMIZED |
| moderate | O2C/P2P headers, shipments, receipts, payments, applications, FX | incremental_watermark | hourly | serverless STANDARD |
| low | company, COA, periods, customers, vendors, items, warehouses, terms, budget | full_snapshot (hash-diff + delete guard) | daily 01:30 | serverless STANDARD |

**Source** (prototype): Unity Catalog tables in Databricks. `source_type="uc"` reads them directly when they are in
this workspace/metastore; `source_type="jdbc"` uses the Databricks JDBC driver against another workspace's SQL warehouse.

**Idempotency**: watermark committed only after the MERGE; lookback re-read; hash-guarded MERGE; deterministic batch id.

**Join-key alignment**: every table is liquid-clustered on the key it is joined/merged on downstream (headers on their
PK, lines on the parent key, e.g. journal_header and journal_line both on `journal_id`), so the MERGE and dynamic file
pruning touch few files on both sides. Delta has no persistent bucketing, so the shuffle itself is avoided by
broadcast / salting / AQE (OPT-04, 21, 22), not by layout.
Re-running any window changes nothing that already landed.

Widgets: `tier` (high|moderate|low), `full_refresh` (true = ignore watermarks), `reconcile_deletes` (true = weekly key check).
"""),
        ("markdown", OPT_BRONZE),
        ("code", PRELUDE % 'dbutils.widgets.dropdown("tier", "high", ["high", "moderate", "low"])\n'
                           'dbutils.widgets.dropdown("full_refresh", "false", ["true", "false"])\n'
                           'dbutils.widgets.dropdown("reconcile_deletes", "false", ["true", "false"])'),
        ("markdown", "## Contracts (Pydantic): registry and run inputs/outputs"),
        ("code", module_cell("contracts")),
        ("markdown", "## Config, naming, logging, Spark/Delta tuning, audit log"),
        ("code", module_cell("common")),
        ("markdown", "## Ingestion engine: watermark, extract, prepare, MERGE, CDC files, delete reconcile"),
        ("code", module_cell("ingest")),
        ("markdown", "## Run"),
        ("code", '''REG = load_registry(os.path.join(REPO_ROOT, CONF["registry_path"]))
TIER = dbutils.widgets.get("tier")
ensure_schemas(spark)
results = load_tier(spark, REG, TIER, full_refresh=dbutils.widgets.get("full_refresh") == "true", dbutils=dbutils)
if dbutils.widgets.get("reconcile_deletes") == "true":
    for name, spec in REG.by_tier(TIER).items():
        if spec.load_mode.value == "incremental_watermark":
            delete_reconcile(spark, spec, dbutils)
display(spark.createDataFrame([r.model_dump() for r in results]))  # noqa: F821
failed = [r for r in results if r.status.value == "FAILED"]
if failed:
    raise RuntimeError(f"{len(failed)} table(s) failed: " + "; ".join(f"{r.table_name}: {r.message}" for r in failed))
'''),
    ])
    silver = nb([
        ("markdown", """# 04 · Silver data products (business logic)
| Dataset | Grain | Data product | Rules |
|---|---|---|---|
| `o2c_order_line_lifecycle` | order line | Order to Cash | shipped/invoiced qty, OTIF, fill rate, cycle days |
| `ar_open_items` / `ap_open_items` | invoice x as_of_date | O2C / P2P / Working capital | invoice − applied cash, aging buckets |
| `p2p_po_line_lifecycle` | PO line | Procure to Pay | 3-way match (2% qty, 5% price tolerance) |
| `inventory_movement` | inventory txn | Inventory | signed qty and value by movement type |
| `gl_journal_line_enriched` | journal line | Record to Report | built by notebook 02 |

New tags: **OPT-42** densify FX then broadcast equi-join, **OPT-43** CDF-driven key refresh, **OPT-52** write layout
(compound sort within partitions in hive mode; liquid clustering otherwise). Reused: OPT-18 (semi join),
OPT-23 (broadcast dims), OPT-24 (aggregate children before joining: no fan-out), OPT-36, OPT-47.
"""),
        ("code", PRELUDE % 'dbutils.widgets.text("as_of_date", "")'),
        ("code", module_cell("contracts")),
        ("code", module_cell("common")),
        ("code", module_cell("silver")),
        ("code", '''from datetime import date
as_of = dbutils.widgets.get("as_of_date")
build_all_silver(spark, date.fromisoformat(as_of) if as_of else None)
'''),
    ])
    dw = nb([
        ("markdown", """# 05 · Data warehouse: dimensional model on Databricks SQL
`dw_model.py` defines the bus matrix once; this notebook renders it in Databricks SQL (DuckDB gets the same model
from `duckdb_dw/dw_duckdb.py`).

* **Dimensions**: SCD1 (company, warehouse, account) and SCD2 (customer, vendor, item, cost center) with an unknown member (-1)
* **Facts**: sales order line (accumulating), AR/AP open-item snapshots (periodic), PO line (accumulating), inventory movement (transaction)
* **Marts**: AR aging, OTIF, 3-way-match exceptions, inventory on hand, working capital (DSO/DPO/DIO/CCC) as materialized views

Watermark = last source Delta **version** per entity (`erp_ops.watermark`, consumer `dw`), staging from `table_changes`.

| Tag | Optimization |
|---|---|
| OPT-44 | Hash surrogate keys: no sequence contention, reproducible on reload |
| OPT-45 | SCD2 in one MERGE (union with NULL merge key) |
| OPT-46 | Broadcast as-of lookups against small SCD2 dims |
| OPT-47 | Snapshot facts replaced by date (no row MERGE against history) |
| OPT-48 | Marts as materialized views: incremental refresh via row tracking + CDF |
| OPT-50 | Version watermark + CDF range: exact, replayable, no lookback |
| OPT-52 | Write layout = the lake's sort key: hive mode sorts within partitions (compound), liquid clusters on Hilbert curve (interleaved-like) |
| OPT-53 | Redshift DISTKEY shared by a fact and its largest joined dim; DISTSTYLE ALL for small dims (rendered DDL) |
| OPT-54 | Redshift COMPOUND sort key, date first; INTERLEAVED only on dim_customer's non-monotonic slicers |
| OPT-55 | Redshift change-only staging: temp table of changed rows, then UPDATE/DELETE/INSERT (no multi-clause MERGE) |

Physical design per table (Delta CLUSTER BY / Redshift DIST+SORT / DuckDB load order): `docs/physical_design.md`.

"""),
        ("code", PRELUDE % ""),
        ("code", module_cell("contracts")),
        ("code", module_cell("common")),
        ("code", module_cell("ingest")),
        ("code", module_cell("dw_model")),
        ("code", module_cell("dw_databricks")),
        ("code", 'display(spark.createDataFrame([{k: str(v) for k, v in r.items()} for r in run(spark)]))  # noqa: F821\n'),
    ])
    for name, book in [("03_bronze_tiered_ingestion", bronze), ("04_silver_data_products", silver),
                       ("05_dw_dimensional_model", dw)]:
        (ROOT / "notebooks" / f"{name}.ipynb").write_text(json.dumps(book, indent=1))
        print("built", name)


if __name__ == "__main__":
    build()
