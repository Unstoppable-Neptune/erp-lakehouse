"""Bronze ingestion for every ERP table in conf/source_registry.yaml, by tier and load mode.

    source --(extract, bounded by watermark)--> _stg_<table> (Delta) --(MERGE)--> bronze.<table>
                                                     |                                   |
                                                     +-- one-pass stats ----------------+--> ops.watermark (commit LAST)

Idempotency contract (why a re-run or a retry never duplicates or loses data):
  1. The watermark is committed only AFTER the bronze MERGE commits. A crash between the two re-reads the
     same window next time.
  2. Every read starts `lookback_minutes` before the watermark, so rows that committed late in the source
     (long transactions, clock skew) are picked up. Re-reading rows is harmless because of 3.
  3. MERGE updates a row only when its `_row_hash` changed and inserts only unknown keys, so applying
     the same batch twice changes nothing (zero rows updated on the second run).
  4. batch_id = hash(table, watermark_from, window predicate) is deterministic: the audit log shows when the
     same window was applied twice.
"""
from __future__ import annotations

import hashlib
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from erp_lakehouse.common import (CONF, RUN_ID, RUN_TS, WATERMARK_COLS, apply_spark_conf, ensure_table,
                                  first_line, fqn, lake_path, log, log_run, qname, run_sql, source_fqn,
                                  stats_columns_prop, step)
from erp_lakehouse.contracts import LoadMode, SourceRegistry, StepResult, StepStatus, TableSpec, Tier

AUDIT_COLS = [("_row_hash", "BIGINT"), ("_extracted_at", "TIMESTAMP"), ("_run_id", "STRING"),
              ("_source", "STRING"), ("_batch_id", "STRING")]


# ======================================================================= watermarks (pure + Delta)

def watermark_type(spec: TableSpec) -> str:
    return dict(spec.columns)[spec.watermark_column]


def batch_id(table: str, wm_from, window) -> str:
    """Deterministic id of a load window (table + starting watermark + source predicate): re-running
    the same window always gets the same id, so the audit log shows replays."""
    return hashlib.sha1(f"{table}|{wm_from}|{window}".encode()).hexdigest()[:16]


def sql_literal(value: str, typ: str) -> str:
    if typ == "TIMESTAMP":
        return f"TIMESTAMP '{value}'"
    if typ == "DATE":
        return f"DATE '{value}'"
    if typ in ("INT", "BIGINT") or typ.startswith("DECIMAL"):
        return str(int(value)) if typ in ("INT", "BIGINT") else str(value)
    return "'" + value.replace("'", "''") + "'"


def incremental_predicate(spec: TableSpec, watermark: str | None, lookback_minutes: int) -> str | None:
    """Source filter for one batch. None = read everything (first run, full snapshot or full refresh).

    [OPT-34] Watermark-bounded extract: the predicate is pushed into the source query (JDBC subquery or the
             Delta scan), so the source uses its index on updated_at / the id and returns only the changed
             rows. A 200M-row journal_line table typically ships a few thousand rows per 15-minute batch.
    """
    if spec.load_mode == LoadMode.full_snapshot or watermark is None:
        return None
    col, typ = spec.watermark_column, watermark_type(spec)
    if spec.load_mode == LoadMode.append_only:
        # Immutable rows with a monotonic id/date: strictly greater, no lookback needed.
        return f"{col} > {sql_literal(watermark, typ)}"
    if typ == "TIMESTAMP":
        start = datetime.fromisoformat(watermark) - timedelta(minutes=lookback_minutes)
        return f"{col} >= {sql_literal(start.isoformat(sep=' '), typ)}"
    if typ == "DATE":
        start = datetime.fromisoformat(watermark).date() - timedelta(days=max(1, lookback_minutes // 1440))
        return f"{col} >= {sql_literal(start.isoformat(), typ)}"
    return f"{col} >= {sql_literal(watermark, typ)}"


def read_watermark(spark, table: str, consumer: str = "bronze") -> str | None:
    rows = (spark.table(fqn("ops", "watermark"))
            .where((F.col("table_name") == table) & (F.col("consumer") == consumer))
            .select("value").collect())
    return rows[0]["value"] if rows else None


def commit_watermark(spark, table: str, column: str, value, bid: str, consumer: str = "bronze"):
    """Upsert one watermark row. Called only after the data commit succeeded (idempotency rule 1).
    MERGE on (table_name, consumer): concurrent runs of different tables touch different rows; liquid
    clustering on table_name keeps them in different files, so they don't conflict."""
    if value is None:
        return
    schema = ", ".join(f"{c} {t}" for c, t in WATERMARK_COLS)
    spark.createDataFrame([(table, consumer, column, str(value), bid, RUN_ID, datetime.now())], schema) \
        .createOrReplaceTempView(f"_wm_{table}_{consumer}")
    run_sql(spark, f"""
        MERGE INTO {fqn('ops', 'watermark')} t
        USING _wm_{table}_{consumer} s
        ON t.table_name = s.table_name AND t.consumer = s.consumer
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """, label=f"watermark {table}")


# ======================================================================= extract

def jdbc_options(dbutils) -> dict:
    j = CONF["jdbc"]
    return {"url": dbutils.secrets.get(j["secret_scope"], j["url_key"]),
            "user": dbutils.secrets.get(j["secret_scope"], j["user_key"]),
            "password": dbutils.secrets.get(j["secret_scope"], j["password_key"]),
            "driver": j["driver"],
            "fetchsize": str(j["fetchsize"])}                     # [OPT-09] fewer network round trips


def extract_jdbc(spark, dbutils, spec: TableSpec, predicate: str | None, num_partitions: int) -> DataFrame:
    """Parallel JDBC read of only the rows in the window (notebook 02's OPT-06/07/08, now window-aware)."""
    opts = jdbc_options(dbutils)
    j = CONF["jdbc"]
    if j.get("dialect") == "databricks":
        # Databricks SQL needs `erp-demo` quoted; the SQL warehouse runs each partition's query in parallel
        src = qname(*j["source_schema"].split("."), spec.name)
    else:
        src = f"{j['source_schema']}.{spec.name}"
    # The predicate goes INSIDE the subquery, so the database filters before sending (OPT-34)
    dbtable = f"(SELECT * FROM {src} WHERE {predicate}) w" if predicate else src
    reader = spark.read.format("jdbc").options(**opts)
    part = spec.jdbc_partitioning
    if not part or num_partitions <= 1:
        return reader.option("dbtable", dbtable).load()

    if part.mode == "range":
        c = part.column
        r = (spark.read.format("jdbc").options(**opts)
             .option("query", f"SELECT MIN({c}) lo, MAX({c}) hi, COUNT(*) n FROM {dbtable}").load().collect()[0])
        lo, hi, n = int(r[0] or 0), int(r[1] or 0), int(r[2] or 0)
        # [OPT-08] connections sized from the WINDOW's row count: a 3,000-row 15-minute batch uses 1, a
        #          backfill of 50M rows uses the tier's maximum.
        num = max(1, min(num_partitions, n // CONF["jdbc"]["min_rows_per_partition"] + 1))
        log.info("[extract:%s] %s rows in window -> %d parallel range reads on %s", spec.name, f"{n:,}", num, c)
        return (reader.option("dbtable", dbtable).option("partitionColumn", c)
                .option("lowerBound", str(lo)).option("upperBound", str(hi + 1))
                .option("numPartitions", str(num)).load())

    # predicates mode: date slices (notebook 02's OPT-07), each AND-ed with the window predicate
    from dateutil.relativedelta import relativedelta
    c = part.date_column
    r = (spark.read.format("jdbc").options(**opts)
         .option("query", f"SELECT MIN({c}) lo, MAX({c}) hi FROM {dbtable}").load().collect()[0])
    if r[0] is None:
        return reader.option("dbtable", dbtable).load()
    lo = r[0].date() if isinstance(r[0], datetime) else r[0]
    hi = r[1].date() if isinstance(r[1], datetime) else r[1]
    preds, start = [], lo.replace(day=1)
    while start <= hi:
        nxt = start + relativedelta(months=part.months_per_slice)
        preds.append(f"{c} >= DATE '{start}' AND {c} < DATE '{nxt}'")
        start = nxt
    preds.append(f"{c} IS NULL")
    if predicate:
        preds = [f"({p}) AND ({predicate})" for p in preds]
    props = {k: v for k, v in opts.items() if k != "url"}
    return spark.read.jdbc(url=opts["url"], table=src, predicates=preds, properties=props)


def extract(spark, spec: TableSpec, predicate: str | None, num_partitions: int, dbutils=None) -> tuple[DataFrame, str]:
    """Lazy source DataFrame for the window + a lineage label."""
    if CONF["source_type"] == "uc":
        df = spark.table(source_fqn(spec.name))
        if predicate:
            df = df.where(predicate)   # pushed into the Delta scan: file skipping on updated_at / id stats
        return df, f"uc:{CONF['uc_source_schema']}.{spec.name}"
    if CONF["source_type"] == "jdbc":
        return (extract_jdbc(spark, dbutils, spec, predicate, num_partitions),
                f"jdbc:{CONF['jdbc']['source_schema']}.{spec.name}")
    raise ValueError(f"unknown source_type {CONF['source_type']}")


def prepare(df: DataFrame, spec: TableSpec, source: str, bid: str) -> DataFrame:
    """Contract check, cast, change hash, lineage, dedupe. Still lazy (notebook 02's OPT-11/12/13)."""
    df = df.toDF(*[c.lower() for c in df.columns])
    missing = [c for c in spec.column_names if c not in df.columns]
    if missing:
        raise ValueError(f"{spec.name}: source is missing columns {missing}")
    df = df.select(*[F.col(c).cast(t).alias(c) for c, t in spec.columns])            # [OPT-12] prune + cast
    # [OPT-13] One 64-bit hash of the non-key columns. The audit column updated_at is EXCLUDED: an ERP
    #          "touch" that rewrites updated_at without changing data must not cause a bronze update.
    hashed = [c for c in spec.non_pk if c != "updated_at"] or spec.non_pk
    df = (df.withColumn("_row_hash", F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in hashed]))
            .withColumn("_extracted_at", F.lit(RUN_TS).cast("timestamp"))
            .withColumn("_run_id", F.lit(RUN_ID))
            .withColumn("_source", F.lit(source))
            .withColumn("_batch_id", F.lit(bid)))
    # Dedupe by pk: an incremental window can return the same key twice (updated twice). Keep the latest.
    order = [F.col(spec.watermark_column).desc_nulls_last()] if spec.watermark_column else []
    w = Window.partitionBy(*spec.pk).orderBy(*order, F.col("_row_hash").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# ======================================================================= MERGE (pure SQL builder)

def merge_sql(spec: TableSpec, target: str, staging: str, delete_missing: bool,
              key_range: tuple | None = None) -> str:
    """Build the bronze MERGE for a table's load mode.

    full_snapshot          : update changed, insert new, delete keys missing from the snapshot
    incremental_watermark  : update changed, insert new (deletes come from delete_reconcile)
    append_only            : insert new only
    """
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.pk)
    if key_range and len(spec.pk) == 1 and not delete_missing:
        # [OPT-35] Key-range pruning in the ON clause. For a batch whose keys span [lo, hi], Delta skips
        #          every target file whose min/max pk stats fall outside that range, before the join.
        #          Monotonic keys (journal_line_id, inv_txn_id) make this prune almost the whole table.
        #          Not used with delete_missing: WHEN NOT MATCHED BY SOURCE must see the whole target.
        k = spec.pk[0]
        on += f" AND t.{k} BETWEEN {key_range[0]} AND {key_range[1]}"
    if spec.load_mode == LoadMode.append_only:
        # [OPT-36] Insert-only MERGE: with no MATCHED clause Delta runs it as an anti-join + append and
        #          rewrites no existing file. Unlike a plain append it is idempotent: a replayed batch inserts 0.
        return f"MERGE INTO {target} t USING {staging} s ON {on} WHEN NOT MATCHED THEN INSERT *"
    return (f"MERGE INTO {target} t USING {staging} s ON {on} "
            # [OPT-13/14] only rows whose content hash changed are rewritten; deletion vectors mark them
            f"WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET * "
            f"WHEN NOT MATCHED THEN INSERT *"
            + (" WHEN NOT MATCHED BY SOURCE THEN DELETE" if delete_missing else ""))


# ======================================================================= one table

def staging_stats(spark, stg: str, spec: TableSpec) -> dict:
    """[OPT-37] One aggregate pass over staging for everything the load needs (row count, new watermark,
    key range) instead of three separate actions (count(), max(), min/max) each re-scanning staging."""
    aggs = [F.count(F.lit(1)).alias("n")]
    if spec.watermark_column:
        aggs.append(F.max(spec.watermark_column).cast("string").alias("wm"))
    if len(spec.pk) == 1 and dict(spec.columns)[spec.pk[0]] in ("INT", "BIGINT"):
        aggs += [F.min(spec.pk[0]).alias("lo"), F.max(spec.pk[0]).alias("hi")]
    return spark.table(stg).agg(*aggs).collect()[0].asDict()


def load_table(spark, reg: SourceRegistry, spec: TableSpec, full_refresh: bool = False, dbutils=None) -> StepResult:
    """Extract one window, land it, MERGE it, then commit the watermark. Runs in a worker thread."""
    started, t0 = datetime.now(), time.time()
    tag = f"[bronze:{spec.name}]"
    target = fqn("bronze", spec.name)
    try:
        with step(f"bronze {spec.tier.value}/{spec.load_mode.value} {spec.name}"):
            extra = stats_columns_prop(spec.column_names,
                                       spec.pk + (spec.cluster_by or []) + [spec.watermark_column or ""])
            ensure_table(spark, "bronze", spec.name, spec.columns + AUDIT_COLS, spec.cluster_by or spec.pk,
                         comment=f"Bronze copy of ERP {spec.name} ({spec.tier.value}, {spec.load_mode.value})",
                         extra_props=extra)

            wm_from = None if full_refresh else (read_watermark(spark, spec.name) if spec.watermark_column else None)
            predicate = incremental_predicate(spec, wm_from, reg.lookback(spec))
            log.info("%s window: %s", tag, predicate or "FULL READ")

            # (1) land the window once (OPT-11): every later step reads staging, never the source again
            stg = fqn("bronze", f"_stg_{spec.name}")
            df, source = extract(spark, spec, predicate, reg.tiers[spec.tier].jdbc_partitions, dbutils)
            # batch id from the window START: re-running the same window always produces the same id
            bid = batch_id(spec.name, wm_from, predicate)
            writer = prepare(df, spec, source, bid).write.format("delta").mode("overwrite") \
                .option("overwriteSchema", "true")
            path = lake_path("_staging", spec.name)
            (writer.option("path", path) if path else writer).saveAsTable(stg)
            s = staging_stats(spark, stg, spec)
            rows_read, wm_to = s["n"], s.get("wm")
            log.info("%s landed %s rows, watermark %s -> %s, batch %s", tag, f"{rows_read:,}", wm_from, wm_to, bid)

            if rows_read == 0:
                log.info("%s nothing new; bronze and watermark unchanged", tag)
                log_run(spark, "bronze", spec.name, "SUCCESS", started, spec.load_mode.value, 0, 0, 0, 0, wm_from,
                        "empty window")
                return StepResult(layer="bronze", table_name=spec.name, status=StepStatus.success, rows_read=0,
                                  watermark_from=wm_from, watermark_to=wm_from, seconds=time.time() - t0)

            # (2) delete guard for snapshots (notebook 02): a truncated source must not wipe bronze
            full = spec.load_mode == LoadMode.full_snapshot
            if full:
                current = spark.table(target).count()
                if current and rows_read < current * (1 - reg.defaults.max_delete_pct):
                    raise RuntimeError(f"{spec.name}: snapshot has {rows_read:,} rows vs {current:,} in bronze; "
                                       f"refusing to delete more than {reg.defaults.max_delete_pct:.0%}")

            # (3) MERGE (rows carry _batch_id, so bronze shows which window last wrote each row)
            key_range = (s["lo"], s["hi"]) if s.get("lo") is not None else None
            m = run_sql(spark, merge_sql(spec, target, stg, delete_missing=full, key_range=key_range),
                        label=f"merge {spec.name}").collect()[0].asDict()
            ins, upd, dele = (m.get("num_inserted_rows"), m.get("num_updated_rows"), m.get("num_deleted_rows"))
            log.info("%s MERGE: inserted %s, updated %s, deleted %s", tag, ins, upd, dele)

            # (4) watermark LAST (idempotency rule 1)
            if spec.watermark_column:
                commit_watermark(spark, spec.name, spec.watermark_column, wm_to, bid)
            log_run(spark, "bronze", spec.name, "SUCCESS", started, spec.load_mode.value, rows_read, ins, upd, dele,
                    wm_to, f"batch={bid}; window={predicate}")
            return StepResult(layer="bronze", table_name=spec.name, status=StepStatus.success, rows_read=rows_read,
                              rows_inserted=ins, rows_updated=upd, rows_deleted=dele, watermark_from=wm_from,
                              watermark_to=wm_to, seconds=time.time() - t0, message=f"batch={bid}")
    except Exception as e:
        log_run(spark, "bronze", spec.name, "FAILED", started, spec.load_mode.value, message=traceback.format_exc())
        return StepResult(layer="bronze", table_name=spec.name, status=StepStatus.failed,
                          seconds=time.time() - t0, message=first_line(e))


def load_tier(spark, reg: SourceRegistry, tier: str, tables: list[str] | None = None,
              full_refresh: bool = False, dbutils=None) -> list[StepResult]:
    """[OPT-38] Parallelism per tier (notebook 02's OPT-10, now tier-sized): the thread pool size comes
    from tiers.<tier>.max_parallel_tables, so many small low-tier tables run 8 at a time while the few
    heavy high-tier tables run 4 at a time without exhausting source connections
    (total sessions <= max_parallel_tables x jdbc_partitions)."""
    apply_spark_conf(spark, tier)
    specs = {n: s for n, s in reg.by_tier(tier).items() if s.load_mode != LoadMode.cdc_files
             and (tables is None or n in tables)}
    workers = reg.tiers[Tier(tier)].max_parallel_tables
    log.info("[bronze] tier %s: %d tables, %d at a time", tier, len(specs), workers)
    results = []
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix=f"{tier}") as pool:
        futs = {pool.submit(load_table, spark, reg, s, full_refresh, dbutils): n for n, s in specs.items()}
        for f in as_completed(futs):
            results.append(f.result())     # load_table never raises; failures are StepResults
    failed = [r for r in results if r.status == StepStatus.failed]
    for r in failed:
        log.error("[bronze] %s failed: %s", r.table_name, r.message)
    return results


# ======================================================================= CDC files (DMS / Lakeflow Connect)

def load_cdc_files(spark, spec: TableSpec, op_col: str = "Op", seq_col: str = "_cdc_seq"):
    """High-velocity path when CDC files land on S3 (AWS DMS writes Parquet with an `Op` column I/U/D).

    [OPT-39] Auto Loader with trigger(availableNow): discovers only new files (checkpointed), processes
             everything available, then stops. A job, not an always-on cluster: near-real-time freshness
             at batch cost. For millions of files use file-notification mode (SQS) instead of listing.
    [OPT-40] Idempotent foreachBatch: Delta's txnAppId/txnVersion make a replayed micro-batch a no-op, and
             the MERGE applies only the LAST change per key in the batch (ordered by the CDC sequence), so
             out-of-order files inside one batch cannot resurrect a deleted row.
    Prefer Lakeflow Spark Declarative Pipelines AUTO CDC for this path when you adopt SDP; this function is
    the hand-written equivalent for plain jobs.
    """
    src = f"{CONF['cdc_landing_root'].rstrip('/')}/{spec.name}/"
    ckpt = f"{CONF['lake_root'].rstrip('/')}/_checkpoints/bronze/{spec.name}"
    target = fqn("bronze", spec.name)
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.pk)
    app_id = f"bronze_cdc_{spec.name}"

    def upsert(batch_df: DataFrame, batch_id_: int):
        w = Window.partitionBy(*spec.pk).orderBy(F.col(seq_col).desc())
        latest = (batch_df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
                  .select(*[F.col(c).cast(t).alias(c) for c, t in spec.columns], F.col(op_col).alias("_op"))
                  .withColumn("_row_hash", F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000"))
                                                       for c in spec.non_pk if c != "updated_at"]))
                  .withColumn("_extracted_at", F.current_timestamp())
                  .withColumn("_run_id", F.lit(RUN_ID)).withColumn("_source", F.lit(f"cdc:{src}"))
                  .withColumn("_batch_id", F.lit(f"{app_id}:{batch_id_}")))
        latest.createOrReplaceTempView(f"_cdc_{spec.name}")
        cols = spec.column_names + [c for c, _ in AUDIT_COLS]
        sets = ", ".join(f"t.{c} = s.{c}" for c in cols)
        vals = ", ".join(f"s.{c}" for c in cols)
        batch_df.sparkSession.conf.set("spark.databricks.delta.write.txnAppId", app_id)
        batch_df.sparkSession.conf.set("spark.databricks.delta.write.txnVersion", str(batch_id_))
        batch_df.sparkSession.sql(f"""
            MERGE INTO {target} t USING _cdc_{spec.name} s ON {on}
            WHEN MATCHED AND s._op = 'D' THEN DELETE
            WHEN MATCHED AND s._row_hash <> t._row_hash THEN UPDATE SET {sets}
            WHEN NOT MATCHED AND s._op <> 'D' THEN INSERT ({", ".join(cols)}) VALUES ({vals})
        """)

    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .load(src)
            .writeStream.foreachBatch(upsert)
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .start())


# ======================================================================= hard deletes for incremental tables

def delete_reconcile(spark, spec: TableSpec, dbutils=None) -> int:
    """Incremental watermarks cannot see hard deletes in the source. Weekly (registry defaults.delete_reconcile)
    read ONLY the primary keys from the source and delete bronze keys that no longer exist.

    [OPT-41] Key-only extract + left_anti join: a key column is a few % of the row width, and the anti join
             (notebook 02's OPT-18) never multiplies rows. The DELETE then touches only files holding those
             keys and marks them with deletion vectors.
    """
    df, _ = extract(spark, spec, None, 1, dbutils)
    src_keys = df.select(*[F.col(k.upper() if CONF["source_type"] == "jdbc" else k).alias(k) for k in spec.pk])
    gone = spark.table(fqn("bronze", spec.name)).select(*spec.pk).join(src_keys, spec.pk, "left_anti")
    n = gone.count()
    if n:
        gone.createOrReplaceTempView(f"_gone_{spec.name}")
        on = " AND ".join(f"t.{k} = g.{k}" for k in spec.pk)
        run_sql(spark, f"MERGE INTO {fqn('bronze', spec.name)} t USING _gone_{spec.name} g ON {on} "
                       f"WHEN MATCHED THEN DELETE", label=f"reconcile {spec.name}")
    log.info("[reconcile:%s] %s keys deleted in source -> removed from bronze (CDF carries the delete on)",
             spec.name, f"{n:,}")
    return n


__all__ = ["load_tier", "load_table", "load_cdc_files", "delete_reconcile", "merge_sql",
           "incremental_predicate", "prepare", "batch_id", "qname"]
