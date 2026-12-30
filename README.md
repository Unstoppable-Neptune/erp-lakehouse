# ERP medallion lakehouse (S3 Delta on Databricks) + DW (Databricks SQL / DuckDB)

![tests](../../actions/workflows/tests.yml/badge.svg)

**Article:** [From ERP tables to a tested lakehouse](site/article.md), published on this repo's GitHub Pages site.
Names in this repo are placeholders: catalog `erp-demo`, source schema `erp_src`, bucket `s3://your-lakehouse-bucket`.
All data is synthetic (`tools/synthetic_erp.py`).

Registry-driven ingestion of every ERP table by volume/velocity tier, silver data products with tested business
rules, a Kimball dimensional model rendered to two warehouses, generated source→target QC, and an agentic run-time
graph. Extends `notebooks/02_elt_gl_journals_to_delta.ipynb` (GL full load, OPT-01..29) to all tables, incrementally.

```
conf/source_registry.yaml   31 ERP tables: tier, load mode, watermark, data product   <- start here
src/erp_lakehouse/          contracts · common · ingest · silver · dw_model · dw_databricks
notebooks/                  02 (yours) · 03 bronze by tier · 04 silver · 05 DW      (03-05 generated from src/)
sql/databricks|duckdb|redshift  rendered DDL (CLUSTER BY / DISTKEY+SORTKEY), SCD1/SCD2, fact loads, marts (generated)
docs/                       pipeline lineage, physical design, ER (Mermaid) per data product      (generated)
duckdb_dw/dw_duckdb.py      DuckDB DW over the S3 Delta lake (CDF version watermark, one txn per entity)
orchestration/              LangGraph graph + Pydantic AI triage agent (human approval for destructive actions)
tests/                      73 local tests (+6 live Databricks QC): contracts, ingest, silver rules, DW idempotency/SCD2, source→target QC, graph
tools/                      synthetic ERP data · SQL renderer · notebook builder · article site builder
site/                       the article (Markdown) -> GitHub Pages via .github/workflows/pages.yml
pipelines/transformations/  Lakeflow Spark Declarative Pipelines: bronze per tier, silver + DW + marts + DQ   <- default
resources/erp_sdp.*.yml     4 declarative pipelines + their schedules (bundle includes them)
databricks.yml              imperative jobs per tier (15 min / hourly / daily) + silver→DW
CLAUDE.md, .claude/, .mcp.json   agent context: invariants, subagents, commands, hooks, Databricks/AWS MCP
```

## Quick start
```bash
pip install -e ".[dev,agents]"
pytest -q                                          # runs locally: PySpark + delta-rs + DuckDB, no cluster
python tools/synthetic_erp.py --out /tmp/lake/bronze   # seed data (or a UC Volume path)
databricks bundle validate -t dev && databricks bundle deploy -t dev
python duckdb_dw/dw_duckdb.py --db erp.duckdb --lake s3://your-lakehouse-bucket/erp_delta_lake
```
Source for the prototype: Unity Catalog tables (`CONF["source_type"]="uc"`); for another workspace set
`"jdbc"` (Databricks JDBC driver, secret scope `erp_source`).
