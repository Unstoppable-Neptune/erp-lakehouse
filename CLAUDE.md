# ERP medallion lakehouse — agent context

ERP source tables (Unity Catalog `erp-demo.erp_src`, or Databricks JDBC) → S3 Delta (bronze/silver) → DW
(Databricks SQL `erp_dw` + DuckDB copy) → marts. Registry-driven: **`conf/source_registry.yaml` is the source
of truth** for tables, tiers, load modes, watermarks and data products.

## Map
| Path | What | Edit? |
|---|---|---|
| `conf/source_registry.yaml` | every source table: tier, load_mode, pk, columns, watermark, data products | yes |
| `src/erp_lakehouse/contracts.py` | Pydantic models: registry, RunRequest, StepResult, DQ results | yes |
| `src/erp_lakehouse/common.py` | CONF, names, logging, Spark/Delta tuning (OPT-30..33) | yes |
| `src/erp_lakehouse/ingest.py` | bronze: watermark, extract, MERGE, CDC files, delete reconcile (OPT-34..41) | yes |
| `src/erp_lakehouse/silver.py` | business rules per data product (pure DataFrame functions) | yes |
| `src/erp_lakehouse/dw_model.py` | dimensional model, physical design (`Physical`), SQL renderers for `databricks`, `duckdb`, `redshift` | yes |
| `src/erp_lakehouse/dw_databricks.py` / `duckdb_dw/dw_duckdb.py` | DW loaders | yes |
| `notebooks/03..05_*.ipynb` | **generated** by `tools/build_notebooks.py` from src/ | never by hand |
| `sql/databricks`, `sql/duckdb`, `sql/redshift` | **generated** by `tools/render_sql.py` | never by hand |
| `docs/*.md`, `docs/er_*.mmd` | **generated** by `tools/render_docs.py` (lineage, physical design, ER) | never by hand |
| `notebooks/02_elt_gl_journals_to_delta.ipynb` | original GL full-load notebook (OPT-01..29) | only if asked |
| `orchestration/pipeline_graph.py` | LangGraph run-time graph + Pydantic AI triage agent | yes |
| `pipelines/transformations/bronze/*.py`, `dw/*.py` | **Lakeflow Spark Declarative Pipelines** (default implementation): declare datasets only, logic comes from `sdp_defs`/`silver`/`dw_model` | yes |
| `src/erp_lakehouse/sdp_defs.py` | pure helpers for the pipelines: registry→pattern plan, CDF sequencing, dim/fact frames (OPT-57..62) | yes |
| `resources/erp_sdp.*.yml` | bundle: 4 pipelines (bronze per tier, silver+DW) and the jobs that trigger them | yes |
| `tests/sdp_harness.py` | local executor for the pipeline files (fake `pyspark.pipelines`, AUTO CDC/expectation emulation) | yes |
| `tests/` | pytest: contracts, ingest, silver rules, DW idempotency, source→target QC, orchestration | yes |

## Commands
```bash
pip install -e ".[dev,agents]"
pytest -q                                   # full local suite (local Spark + delta-rs + DuckDB), ~1 min
python tools/render_sql.py --check          # regenerate SQL, parse Databricks SQL with sqlglot
python tools/build_notebooks.py             # regenerate notebooks from src/
python tools/render_docs.py                 # regenerate lineage, physical design, ER diagrams
databricks bundle validate -t dev           # never deploy to prod from an agent session
```

## Invariants — a change that breaks one is wrong even if tests pass
1. **Watermark after data.** Commit the watermark only after the data commit succeeded (`commit_watermark` is last).
2. **Replays are no-ops.** Every MERGE is hash-guarded (`_row_hash` / `row_hash`); snapshot facts replace whole dates;
   append-only uses insert-only MERGE. Never use a plain `append` for source data.
3. **Lookback on timestamp watermarks**, none on monotonic ids. Hash excludes `updated_at`.
4. **No fan-out joins.** Aggregate child tables to the parent grain before joining (OPT-24). Existence checks use
   `left_semi`/`left_anti` (OPT-18).
5. **Silver builders stay pure** (DataFrames in, DataFrame out, no I/O) so tests can pin business rules.
6. **Every new optimization gets the next `[OPT-nn]` tag** with a one-line "what + why it is faster/cheaper" comment,
   and a row in the notebook's optimization index (tools/build_notebooks.py).
7. **Physical keys live in `Physical`** (Delta CLUSTER BY, Redshift DIST/SORT, DuckDB order), chosen from the join
   and filter pattern; never interleave on a monotonic column (dates, ids). **SCD2 changes re-key facts** (`fact_rekey_sql`) in the same unit of work as the dimension MERGE.
8. **Names with hyphens** (`erp-demo`) are always backtick-quoted via `qname()/fqn()`.
9. **Pipeline files only declare.** In `pipelines/`: `from pyspark import pipelines as dp`, `spark.read/readStream.table`,
   no `LIVE.`, no `apply_changes`, no `.collect/.count/.write/saveAsTable`, no `dlt` import (enforced by
   `test_pipeline_files_follow_sdp_rules`). Business logic goes in `src/` so both implementations share it.
   Never switch a dataset between streaming table and materialized view in place: new name + repoint readers.
   Full refresh is never automatic; a human chooses it.
10. Secrets only via `dbutils.secrets` / env vars. Never print, log or commit them.

## How to add things
- **New source table**: add a registry entry → `pytest tests/test_contracts_and_ingest.py` → extend `tools/synthetic_erp.py`
  so tests cover it. No ingestion code change should be needed.
- **New dimension / fact**: add a `DimSpec`/`FactSpec` in `dw_model.py` → `python tools/render_sql.py --check` →
  QC tests are generated automatically from the model → add a mart if it serves a KPI.
- **New business rule**: write the failing test in `tests/test_silver_transforms.py` first, then the builder change.

## Definition of done
`pytest -q` green · `ruff check src tools duckdb_dw orchestration tests` clean · SQL + notebooks regenerated
· OPT tags and notebook index updated · registry validated · no secrets in diff.
