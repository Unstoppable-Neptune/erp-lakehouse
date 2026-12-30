"""Databricks DW loader: silver/bronze (Delta, CDF on) -> erp_dw dims/facts -> erp_mart materialized views.

Same model and SQL as the DuckDB DW (dw_model.py, dialect "databricks"). Watermark = the last source Delta
version applied, kept in erp_ops.watermark with consumer = 'dw'.

Idempotency on Databricks (no multi-table transaction is assumed):
  * staging is built from table_changes(source, last_version + 1, current_version): a fixed, replayable range
  * every MERGE is hash-guarded (re-applying the same staging changes nothing), the snapshot load replaces
    whole dates, the SCD2 MERGE re-inserts nothing when hashes match
  * the watermark is committed AFTER the MERGEs. A crash in between replays the same range next run, which
    by the two points above is a no-op for what already landed.
If your workspace has multi-statement transactions enabled, wrap stage+merge+watermark in one to get the
same all-or-nothing behaviour as DuckDB; the code path is otherwise identical.
"""
from __future__ import annotations

import hashlib
import time
from datetime import datetime

from pyspark.sql import functions as F

from erp_lakehouse.common import CAT, CONF, ensure_schemas, fqn, log, log_run, qname, run_sql, step
from erp_lakehouse.dw_model import (DIMS, FACTS, DimSpec, FactSpec, ddl, dim_date_sql, dim_load_sql,
                                    fact_load_sql, marts_sql, unknown_member_sql)
from erp_lakehouse.ingest import commit_watermark, read_watermark

DB = "databricks"
DW, MART = CONF["schemas"]["dw"], CONF["schemas"]["mart"]
STG = "erp_dw_stg"


def _dialect_names(sql: str) -> str:
    """dw_model renders `erp-demo`.dw.x / stg.x / mart.x; map them onto the configured schemas."""
    return (sql.replace(f"`{CAT}`.dw.", f"{qname(CAT, DW)}.")
               .replace(f"`{CAT}`.stg.", f"{qname(CAT, STG)}.")
               .replace(f"`{CAT}`.mart.", f"{qname(CAT, MART)}."))


def setup(spark):
    ensure_schemas(spark)
    run_sql(spark, f"CREATE SCHEMA IF NOT EXISTS {qname(CAT, STG)}")
    for s in ddl(DB) + [m for d in DIMS for m in unknown_member_sql(d, DB)] + [dim_date_sql(DB)]:
        run_sql(spark, _dialect_names(s), label="dw setup")


def stage(spark, source: str, layer: str, name: str, keys: list[str]) -> tuple[int | None, int, int, str]:
    """Build <stg>.<name> from the source's changes since the dw watermark. Returns (from, to, rows, mode)."""
    src = fqn(layer, source)
    to_v = spark.sql(f"DESCRIBE HISTORY {src} LIMIT 1").first()["version"]
    since = read_watermark(spark, name, consumer="dw")
    since = int(since) if since is not None else None
    if since is not None and since >= to_v:
        return since, to_v, 0, "noop"
    if since is None:
        df = (spark.sql(f"SELECT * FROM {src} VERSION AS OF {to_v}").withColumn("_op", F.lit("upsert"))
              .withColumn("_change_ts", F.lit(None).cast("timestamp")))
        mode = "full"
    else:
        # [OPT-50] CDF range read: only the _change_data files of commits (since, to_v]
        k = ", ".join(keys)
        df = spark.sql(f"""
            SELECT * EXCEPT (_change_type, _commit_version, _commit_timestamp, _rn),
                   _commit_timestamp AS _change_ts,
                   CASE WHEN _change_type = 'delete' THEN 'delete' ELSE 'upsert' END AS _op
            FROM (SELECT *, row_number() OVER (PARTITION BY {k} ORDER BY _commit_version DESC,
                         CASE _change_type WHEN 'delete' THEN 1 ELSE 0 END) AS _rn
                  FROM table_changes('{src}', {since + 1}, {to_v}) WHERE _change_type <> 'update_preimage')
            WHERE _rn = 1""")
        mode = "cdf"
    # staging is small and read by 1-3 statements: a Delta table (not a temp view) so every statement
    # sees the same snapshot and the Spark UI shows one scan of the CDF
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable(f"{qname(CAT, STG)}.{name}")
    n = spark.table(f"{qname(CAT, STG)}.{name}").count()
    return since, to_v, n, mode


def load_entity(spark, spec: DimSpec | FactSpec, layer: str, keys: list[str]) -> dict:
    started, t0 = datetime.now(), time.time()
    since, to_v, n, mode = stage(spark, spec.source, layer, spec.name, keys)
    if mode == "noop":
        return {"entity": spec.name, "mode": mode}
    bid = hashlib.sha1(f"{spec.name}|{since}|{to_v}".encode()).hexdigest()[:16]
    stmts = dim_load_sql(spec, DB, bid) if isinstance(spec, DimSpec) else fact_load_sql(spec, DB, bid)
    for s in stmts:
        run_sql(spark, _dialect_names(s), label=f"dw {spec.name}")
    commit_watermark(spark, spec.name, "_commit_version", to_v, bid, consumer="dw")      # LAST
    log_run(spark, "dw", spec.name, "SUCCESS", started, mode, n, watermark=to_v, message=f"batch={bid} from={since}")
    log.info("[dw] %s %s: %s staged rows, version %s -> %s (%.1fs)", spec.name, mode, n, since, to_v, time.time() - t0)
    return {"entity": spec.name, "mode": mode, "rows_staged": n, "from": since, "to": to_v}


def run(spark) -> list[dict]:
    with step("dw setup"):
        setup(spark)
    out = []
    with step("dw dimensions"):
        out += [load_entity(spark, d, "bronze", d.nk) for d in DIMS]
    with step("dw facts"):
        out += [load_entity(spark, f, "silver", f.grain) for f in FACTS]
    with step("layout: OPTIMIZE facts on their CLUSTER BY keys"):
        # [OPT-28/52] MERGE writes land unclustered; OPTIMIZE clusters only the new files (liquid, incremental)
        for f in FACTS:
            try:
                run_sql(spark, _dialect_names(f"OPTIMIZE `{CAT}`.dw.{f.name}"), label="optimize")
            except Exception as e:
                log.warning("[dw] OPTIMIZE %s skipped: %s", f.name, str(e)[:150])
    with step("marts (materialized views, incremental refresh)"):
        for s in marts_sql(DB):
            try:
                run_sql(spark, _dialect_names(s), label="mart")
            except Exception as e:   # MVs need a SQL warehouse or serverless; log and continue on classic
                log.warning("[mart] skipped (run 30_marts.sql on a SQL warehouse): %s", str(e)[:200])
    return out
