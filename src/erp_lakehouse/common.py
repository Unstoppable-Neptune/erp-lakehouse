"""Shared helpers for every layer (bronze, silver, DW): config, naming, logging, Spark/Delta tuning,
table creation and the audit log. Same conventions as notebook 02 (CONF, fqn(), step(), run_sql(),
etl_run_log) so the GL notebook and this framework write to one ops schema.

Optimization tags continue notebook 02's index: OPT-01..29 are defined there (and re-used here),
OPT-30 onwards are new in this framework. Search the repo for "[OPT-" to find each one.
"""
from __future__ import annotations

import logging
import sys
import textwrap
import time
import uuid
from contextlib import contextmanager
from datetime import datetime

CONF = {
    "pipeline": "erp_medallion",
    "registry_path": "conf/source_registry.yaml",
    # ---- source: the ERP tables are Databricks (Unity Catalog) schemas/tables for this prototype ----
    # "uc"  : same workspace / metastore -> read the Delta tables directly (fastest: no JDBC hop, column
    #         pruning, file skipping on updated_at stats). DEFAULT.
    # "jdbc": source lives in ANOTHER workspace or SQL warehouse -> Databricks JDBC driver over a SQL
    #         warehouse HTTP path. Same code path as Oracle in notebook 02, Databricks dialect.
    #         (Alternative without JDBC: Lakehouse Federation or Delta Sharing, then use "uc".)
    "source_type": "uc",
    "uc_source_schema": "erp-demo.erp_src",
    "jdbc": {"secret_scope": "erp_source", "url_key": "jdbc_url", "user_key": "user",
             "password_key": "password",
             # url secret example: jdbc:databricks://<host>:443;httpPath=/sql/1.0/warehouses/<id>;AuthMech=3
             # user = "token", password = a service-principal PAT/OAuth token
             "driver": "com.databricks.client.jdbc.Driver",
             "dialect": "databricks",              # "databricks" quotes catalog.schema.table with backticks
             "source_schema": "erp-demo.erp_src",    # catalog.schema on the SOURCE workspace
             "min_rows_per_partition": 200_000, "fetchsize": 10_000},
    "cdc_landing_root": "s3://your-lakehouse-bucket/erp_cdc_landing",  # DMS / Lakeflow Connect output
    "target_catalog": "erp-demo",
    "schemas": {"bronze": "erp_bronze", "silver": "erp_silver", "dw": "erp_dw",
                "mart": "erp_mart", "ops": "erp_ops"},
    "lake_root": "s3://your-lakehouse-bucket/erp_delta_lake",
    "partition_strategy": "liquid",
    "logging": {"level": "INFO"},
}

RUN_ID = str(uuid.uuid4())
RUN_TS = datetime.now().replace(microsecond=0)
CAT = CONF["target_catalog"]


# ---------------------------------------------------------------- names

def qname(*parts: str) -> str:
    """Backtick-quote each name part so names like `erp-demo` work in SQL."""
    return ".".join(f"`{p}`" for p in parts)


def fqn(layer: str, table: str) -> str:
    return qname(CAT, CONF["schemas"][layer], table)


def source_fqn(table: str) -> str:
    return qname(*CONF["uc_source_schema"].split("."), table)


def lake_path(layer: str, table: str):
    if not CONF["lake_root"]:
        return None
    return f"{CONF['lake_root'].rstrip('/')}/{layer}/{table}"


# ---------------------------------------------------------------- logging

LOG_FORMAT = "%(asctime)s | %(levelname)-5s | %(threadName)-10s | %(message)s"


def get_logger(name: str = "erp_elt") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter(LOG_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))
        logger.addHandler(h)
        logger.propagate = False
    logger.setLevel(getattr(logging, CONF["logging"]["level"].upper(), logging.INFO))
    return logger


log = get_logger()


def first_line(e: Exception, limit: int = 300) -> str:
    return (str(e).strip().splitlines() or [repr(e)])[0][:limit]


@contextmanager
def step(name: str):
    """START / DONE / FAILED with elapsed seconds around a major operation (never hides errors)."""
    log.info("START  %s", name)
    t0 = time.time()
    try:
        yield
    except Exception as e:
        log.error("FAILED %s after %.1fs: %s", name, time.time() - t0, first_line(e))
        raise
    log.info("DONE   %s in %.1fs", name, time.time() - t0)


def run_sql(spark, sql: str, label: str = ""):
    log.debug("SQL %s\n%s", label, textwrap.indent(textwrap.dedent(sql).strip(), "    "))
    return spark.sql(sql)


# ---------------------------------------------------------------- Spark tuning

# Base settings: identical to notebook 02 (OPT-01..05). See its markdown for the full explanation.
SPARK_CONF = {
    "spark.sql.adaptive.enabled": "true",                                   # [OPT-01] AQE re-plans per stage
    "spark.sql.adaptive.coalescePartitions.enabled": "true",                # [OPT-02] merge tiny shuffle partitions
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128MB",
    "spark.sql.adaptive.skewJoin.enabled": "true",                          # [OPT-03] split skewed join partitions
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
    "spark.sql.autoBroadcastJoinThreshold": "64MB",                         # [OPT-04] broadcast small sides
    "spark.sql.shuffle.partitions": "auto",                                 # [OPT-05] size shuffles from data
}

# [OPT-30] Tier-specific overlays. One framework, three cost/latency profiles:
#   high    : many small 15-minute batches -> keep shuffles small and files right-sized at write time, so
#             the next MERGE (4x an hour) finds few, well-clustered files instead of thousands of tiny ones.
#   moderate: hourly batches of medium size -> defaults are right.
#   low     : daily full snapshots of small tables -> larger input splits = fewer tasks per tiny table.
TIER_SPARK_CONF = {
    "high": {
        "spark.databricks.delta.optimizeWrite.enabled": "true",   # write-time file sizing (OPT-15 at session level)
        "spark.databricks.delta.autoCompact.enabled": "true",     # compact small files right after each commit
    },
    "moderate": {},
    "low": {
        "spark.sql.files.maxPartitionBytes": "256MB",             # fewer, larger read tasks on small tables
    },
}


def apply_spark_conf(spark, tier: str | None = None):
    """Apply base + tier settings; serverless rejects most of them, which is normal and only logged."""
    applied, skipped = [], []
    for key, value in {**SPARK_CONF, **TIER_SPARK_CONF.get(tier or "", {})}.items():
        try:
            spark.conf.set(key, value)
            applied.append(key)
        except Exception:  # serverless manages these itself
            skipped.append(key)
    log.info("[conf] tier=%s: %d Spark settings applied, %d skipped%s", tier, len(applied), len(skipped),
             " (normal on serverless)" if skipped else "")


def delta_props(extra: dict | None = None) -> str:
    """Delta table properties used on every table (OPT-14/15/16 from notebook 02) plus OPT-31/32."""
    props = {
        "delta.enableChangeDataFeed": "true",          # [OPT-16] downstream reads only changed rows
        "delta.enableDeletionVectors": "true",         # [OPT-14] MERGE marks rows instead of rewriting files
        "delta.autoOptimize.optimizeWrite": "true",    # [OPT-15] ~128 MB files at write time
        "delta.autoOptimize.autoCompact": "true",      # [OPT-15] compact touched area after write
        # [OPT-31] Row tracking: stable row ids across MERGE/OPTIMIZE. Lets Databricks SQL materialized
        #          views over these tables refresh incrementally instead of recomputing from scratch.
        "delta.enableRowTracking": "true",
        # [OPT-32] Files sized for rewrites: tables that take frequent MERGEs get smaller target files, so a
        #          MERGE that touches a few keys rewrites a few small files, not a 1 GB one.
        "delta.tuneFileSizesForRewrites": "true",
    }
    props.update(extra or {})
    return "TBLPROPERTIES (" + ", ".join(f"'{k}' = '{v}'" for k, v in props.items()) + ")"


def stats_columns_prop(columns: list[str], first: list[str]) -> dict:
    """[OPT-33] Delta collects min/max stats only for the first 32 columns by default. Name the columns
    that filters and MERGE joins actually use (keys, dates, watermark) so file skipping works on them
    and wide tables don't pay to collect stats on free-text columns."""
    keep = list(dict.fromkeys([c for c in first if c in columns]))
    return {"delta.dataSkippingStatsColumns": ",".join(keep)} if keep else {}


def table_layout(cluster_by, partition_by=None) -> str:
    """[OPT-17] liquid clustering (default) or Hive partitions; mutually exclusive on a Delta table."""
    if CONF["partition_strategy"] == "liquid" and cluster_by:
        return f"CLUSTER BY ({', '.join(cluster_by)})"
    if CONF["partition_strategy"] == "hive" and partition_by:
        return f"PARTITIONED BY ({', '.join(partition_by)})"
    return ""


def layout_for_write(df, sort_by: list[str], partition_by: list[str] | None = None):
    """[OPT-52] Write-time layout = the lake's version of a sort key.

    Redshift COMPOUND sort key  ~  hive: repartition by the partition columns, then sortWithinPartitions(sort_by)
                                   (lexicographic: the leading column dominates, like a compound key)
    Redshift INTERLEAVED key    ~  liquid clustering / ZORDER: multi-column space-filling curve (Hilbert / Z),
                                   equal weight per column; applied incrementally by OPTIMIZE (and on large writes)
    In liquid mode this is a no-op: CLUSTER BY on the table owns the layout, and sorting here would only cost a
    shuffle that OPTIMIZE redoes anyway. Delta has no persistent bucketing, so join co-location (Redshift DISTKEY)
    has no lake equivalent: joins rely on broadcast / AQE / salting (OPT-04, 21, 22) at query time."""
    if CONF["partition_strategy"] != "hive":
        return df
    cols = [c for c in sort_by if c in df.columns]
    if partition_by:
        df = df.repartition(*partition_by)
    return df.sortWithinPartitions(*cols) if cols else df


def ensure_table(spark, layer, table, columns, cluster_by=None, partition_by=None, comment="",
                 extra_props: dict | None = None):
    """CREATE TABLE IF NOT EXISTS with contract, layout and properties (external on S3 when lake_root set).
    Moving misplaced tables is handled by notebook 02's prepare_table_location; run it once first."""
    name = fqn(layer, table)
    path = lake_path(layer, table)
    cols = ",\n  ".join(f"{c} {t}" for c, t in columns)
    run_sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {name} (
          {cols}
        )
        USING DELTA
        {table_layout(cluster_by, partition_by)}
        {f"LOCATION '{path}'" if path else ""}
        COMMENT '{comment.replace("'", "")}'
        {delta_props(extra_props)}
    """, label=f"ensure {layer}.{table}")


def ensure_schemas(spark):
    for schema in CONF["schemas"].values():
        run_sql(spark, f"CREATE SCHEMA IF NOT EXISTS {qname(CAT, schema)}", label="schema")
    ensure_table(spark, "ops", "etl_run_log", RUN_LOG_COLS, cluster_by=["table_name", "started_at"],
                 comment="ELT run audit (shared with notebook 02)")
    ensure_table(spark, "ops", "watermark", WATERMARK_COLS, cluster_by=["table_name"],
                 comment="One row per table+consumer: last committed watermark and the batch that set it")


RUN_LOG_COLS = [("run_id", "STRING"), ("pipeline", "STRING"), ("layer", "STRING"), ("table_name", "STRING"),
                ("load_type", "STRING"), ("status", "STRING"), ("rows_read", "BIGINT"), ("rows_inserted", "BIGINT"),
                ("rows_updated", "BIGINT"), ("rows_deleted", "BIGINT"), ("watermark", "STRING"),
                ("started_at", "TIMESTAMP"), ("ended_at", "TIMESTAMP"), ("message", "STRING")]

# consumer = who owns the watermark: "bronze" (source -> bronze, a source value) or "dw" (silver -> DW, a
# Delta commit version). One table can have both.
WATERMARK_COLS = [("table_name", "STRING"), ("consumer", "STRING"), ("column_name", "STRING"),
                  ("value", "STRING"), ("batch_id", "STRING"), ("run_id", "STRING"), ("updated_at", "TIMESTAMP")]


def log_run(spark, layer, table, status, started_at, load_type, rows_read=None, inserted=None, updated=None,
            deleted=None, watermark=None, message=None):
    """Blind append to etl_run_log: parallel threads never conflict (no read of the table)."""
    row = [(RUN_ID, CONF["pipeline"], layer, table, load_type, status, rows_read, inserted, updated, deleted,
            None if watermark is None else str(watermark), started_at, datetime.now(),
            None if message is None else str(message)[:4000])]
    schema = ", ".join(f"{c} {t}" for c, t in RUN_LOG_COLS)
    spark.createDataFrame(row, schema).write.format("delta").mode("append").saveAsTable(fqn("ops", "etl_run_log"))
