"""Pure building blocks for the Lakeflow Spark Declarative Pipelines (SDP, formerly DLT) version of erp_lakehouse.

The pipeline files under pipelines/transformations/ only DECLARE datasets (`from pyspark import pipelines as dp`)
and call the functions here. Everything in this module is plain PySpark with no `dp` import and no side effects,
so pytest runs it on a laptop (tests/test_sdp_*.py) and the same code runs inside the pipeline.

What the declarative version replaces (imperative module -> SDP construct):
  ingest.py watermark table + lookback + staging + MERGE   -> AUTO CDC flow over the source's change data feed
  ingest.py full_snapshot hash-diff + delete-missing keys  -> AUTO CDC FROM SNAPSHOT (jdbc / no-CDF sources)
  ingest.py weekly key-only delete reconcile               -> CDF delete events (apply_as_deletes)
  ingest.py append_only insert-only MERGE                  -> streaming table (exactly-once via checkpoint)
  dw_model.dim_merge_sql SCD2 "NULL merge key" MERGE       -> AUTO CDC ... STORED AS SCD TYPE 2 (+ a dim view)
  dw_model.fact_load_sql MERGE / fact_rekey_sql            -> materialized views (incremental refresh)
  silver.py REPLACE WHERE as_of_date                       -> REPLACE WHERE flow
  DQ gates in ingest/silver + pytest QC on prod            -> expectations (warn / drop / fail) + check MVs
  Jobs ordering per entity                                 -> the dependency graph SDP infers from reads

Tags continue the optimization index: [OPT-57] onwards are specific to the declarative version.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Callable, Literal

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from erp_lakehouse.contracts import LoadMode, SourceRegistry, TableSpec
from erp_lakehouse.dw_model import (
    DIMS,
    FACTS,
    HIGH_DATE,
    LOW_DATE,
    NA_SK,
    UNKNOWN_SK,
    DimSpec,
    FactSpec,
    dim_columns,
    marts_sql,
    sk_name,
)

SourceMode = Literal["uc_cdf", "uc_snapshot", "jdbc"]
Pattern = Literal["cdf_auto_cdc", "snapshot_auto_cdc", "append_stream", "autoloader_auto_cdc"]

SCHEMAS = {"bronze": "erp_bronze", "silver": "erp_silver", "dw": "erp_dw", "mart": "erp_mart"}
CDF_META = ["_change_type", "_commit_version", "_commit_timestamp"]
SEQ_COLS = ["_seq", "_seq_ts"]          # helper sequencing columns added by cdf_change_rows (never persisted)

# [OPT-31/16/14] same Delta properties as the imperative tables: row tracking + CDF let downstream MVs refresh
# incrementally (they read only changed rows), deletion vectors make AUTO CDC deletes/updates cheap.
TABLE_PROPS = {"delta.enableChangeDataFeed": "true", "delta.enableDeletionVectors": "true",
               "delta.enableRowTracking": "true"}

SILVER_LAYOUT = {   # liquid clustering per silver dataset (same keys as silver.build_all_silver)
    "gl_journal_line_enriched": ["journal_date", "account_id"],
    "o2c_order_line_lifecycle": ["order_date", "customer_id"],
    "p2p_po_line_lifecycle": ["po_date", "vendor_id"],
    "ar_open_items": ["as_of_date", "customer_id"],
    "ap_open_items": ["as_of_date", "vendor_id"],
    "inventory_movement": ["txn_day", "item_id"],
}


def ds(layer: str, name: str) -> str:
    """Dataset name inside the pipeline. Schema-qualified, catalog from the pipeline settings: one pipeline can
    publish to erp_bronze / erp_silver / erp_dw / erp_mart without sinks (it owns every dataset it defines)."""
    return f"{SCHEMAS[layer]}.{name}"


def quote(name: str) -> str:
    """`erp-demo`.erp_src.x : backtick-quote parts that need it (catalog names with '-')."""
    return ".".join(p if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) else f"`{p.strip('`')}`" for p in name.split("."))


# ======================================================================= bronze plan (registry -> patterns)

@dataclass(frozen=True)
class BronzePlan:
    table: str
    pattern: Pattern
    keys: list[str]
    cluster_by: list[str]
    expectations: dict[str, str] = field(default_factory=dict)
    dim: DimSpec | None = None          # master data that feeds a DW dimension history table


def pk_expectations(spec: TableSpec) -> dict[str, str]:
    """Rows without a primary key cannot be keyed by AUTO CDC: drop them (and count them in the event log)."""
    return {f"{k}_not_null": f"{k} IS NOT NULL" for k in spec.pk}


def plan_table(spec: TableSpec, source_mode: SourceMode) -> BronzePlan:
    """Map a registry entry to the declarative pattern that implements its load_mode.

    uc_cdf (default, source = UC Delta tables with delta.enableChangeDataFeed=true):
        full_snapshot / incremental_watermark -> AUTO CDC over the change feed. Same result as the watermark MERGE,
            but SDP owns the offset (checkpoint), there is no lookback window to tune, and source deletes arrive as
            delete events (no weekly reconcile).
        append_only -> streaming table (insert-only, exactly once).
        cdc_files   -> Auto Loader + AUTO CDC.
    uc_snapshot / jdbc (no change feed available): AUTO CDC FROM SNAPSHOT diffs a full read against the target
        each update. Correct (inserts, updates AND deletes) but a full source scan: fine for low/moderate tiers;
        for the high tier enable CDF on the source or use Lakeflow Connect instead.
    """
    dim = next((d for d in DIMS if d.source == spec.name), None)
    if spec.load_mode == LoadMode.cdc_files:
        pattern: Pattern = "autoloader_auto_cdc"
    elif source_mode != "uc_cdf":
        pattern = "snapshot_auto_cdc"
    elif spec.load_mode == LoadMode.append_only:
        pattern = "append_stream"
    else:
        pattern = "cdf_auto_cdc"
    return BronzePlan(table=spec.name, pattern=pattern, keys=list(spec.pk),
                      cluster_by=list(spec.cluster_by or spec.pk), expectations=pk_expectations(spec), dim=dim)


def plan_bronze(reg: SourceRegistry, tier: str | None, source_mode: SourceMode) -> list[BronzePlan]:
    """One bronze pipeline per tier (its own schedule and compute); tier=None/'all' plans every table."""
    return [plan_table(s, source_mode) for s in reg.tables.values()
            if tier in (None, "", "all") or s.tier.value == tier]


# ======================================================================= bronze transforms

def cdf_change_rows(changes: DataFrame, change_ts_col: str | None = "updated_at") -> DataFrame:
    """Normalize a Delta change-feed stream for AUTO CDC.

    - update_preimage rows are dropped (the postimage carries the new values).
    - _seq = (commit version, op rank): orders events per key. [OPT-57] Within ONE commit an overwrite emits a
      delete AND an insert for the same key; rank insert above delete so the row survives (the bug the imperative
      DW fixed by hand in dw_duckdb; here it is one sequencing expression).
    - _seq_ts = business time for SCD2 history: the row's updated_at for upserts, the commit time for deletes,
      so a dimension version starts when the master record changed, not when the pipeline happened to run.
      Known edge: a key deleted and later re-inserted with an updated_at OLDER than the delete is treated as
      out of order. ERP masters stamp updated_at on re-activation; if yours do not, sequence the history by
      _commit_timestamp instead (versions then start at load time).
    Used twice: on the SOURCE feed (bronze SCD1, ordered by _seq) and on the BRONZE feed (dim history, _seq_ts).
    """
    is_delete = F.col("_change_type") == "delete"
    biz = F.col(change_ts_col).cast("timestamp") if change_ts_col and change_ts_col in changes.columns else None
    seq_ts = F.when(is_delete, F.col("_commit_timestamp"))
    seq_ts = seq_ts.otherwise(F.coalesce(biz, F.col("_commit_timestamp"))) if biz is not None \
        else seq_ts.otherwise(F.col("_commit_timestamp"))
    return (changes.where(F.col("_change_type") != "update_preimage")
            .withColumn("_seq", F.struct(F.col("_commit_version").alias("v"),
                                         F.when(is_delete, F.lit(0)).otherwise(F.lit(1)).alias("op")))
            .withColumn("_seq_ts", seq_ts))


def snapshot_source(read_fn: Callable[[], DataFrame], version: int,
                    target_has_rows: Callable[[], bool] | None = None):
    """Callable for AUTO CDC FROM SNAPSHOT: one fresh snapshot per pipeline update, versioned by the update's
    start time (epoch seconds, strictly increasing across updates).

    [OPT-58] Empty-snapshot guard: a snapshot diff treats "source returned 0 rows" as "delete everything". The
             imperative loader refused deletes above max_delete_pct; here an empty read while the target still
             has rows fails the flow instead (the target keeps its rows). Tables that are legitimately empty pass. The percentage guard is the check MV in quality.py.
    """
    def next_snapshot(latest_version: int | None):
        if latest_version is not None and latest_version >= version:
            return None                                   # this update's snapshot is already applied
        df = read_fn()
        if (target_has_rows is not None and latest_version is not None and df.limit(1).count() == 0
                and target_has_rows()):
            raise RuntimeError("source snapshot is empty; refusing to delete every row (OPT-58)")
        return df, version
    return next_snapshot


def table_has_rows(spark, name: str) -> Callable[[], bool]:
    """For the OPT-58 guard (runs inside the snapshot callable at flow time, never inside a dataset query)."""
    return lambda: spark.read.table(name).limit(1).count() > 0


def run_epoch(now: datetime | None = None) -> int:
    return int((now or datetime.now(timezone.utc)).timestamp())


def jdbc_reader(spark, table: str, url: str, user: str, password: str, source_schema: str,
                driver: str = "com.databricks.client.jdbc.Driver", fetchsize: int = 10_000):
    """Batch JDBC read of one source table (Databricks SQL warehouse in another workspace)."""
    def read():
        return (spark.read.format("jdbc").option("url", url).option("driver", driver)
                .option("dbtable", f"{quote(source_schema)}.{table}").option("user", user)
                .option("password", password).option("fetchsize", fetchsize).load())
    return read


# ======================================================================= DW dimensions

def _hash(cols: list[str]):
    """Same expression as dw_model.hash_expr(..., 'databricks'): SKs and row hashes match the imperative DW."""
    return F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols])


def dim_history_columns(dim: DimSpec) -> list[str]:
    return dim.nk + [c for c, _ in dim.attributes]


def dim_frame(dim: DimSpec, history: DataFrame) -> DataFrame:
    """Dimension rows from the AUTO CDC SCD2 history table (every dimension keeps one; SCD1 dims show the latest).

    History columns: natural key, tracked attributes, __START_AT, __END_AT (NULL = current); the history is
    sequenced by _seq_ts (updated_at of the master record, commit time for deletes), so both are TIMESTAMPs.
    - valid_from: the first version of each key starts at LOW_DATE, so facts dated before the first load still
      resolve (same rule as the imperative MERGE); later versions start at __START_AT.
    - valid_to: __END_AT, or HIGH_DATE while current. Point-in-time join: valid_from <= t < valid_to.
    - is_deleted: the key's last version was closed by a delete (no successor). Kept, like the imperative soft
      delete, so facts that reference a deleted customer still find it.
    - SK = xxhash64(nk, valid_from) for SCD2 and xxhash64(nk) for SCD1: identical to dw_model.dim_merge_sql.
    """
    attrs = [c for c, _ in dim.attributes]
    conv = lambda c: c.cast("timestamp")  # noqa: E731  (__START_AT/__END_AT = the _seq_ts sequence values)
    w = Window.partitionBy(*dim.nk).orderBy(F.col("__START_AT"))
    h = (history.withColumn("_rn", F.row_number().over(w))
         .withColumn("_next", F.lead("__START_AT").over(w))
         .withColumn("valid_from", F.when(F.col("_rn") == 1, F.lit(LOW_DATE).cast("timestamp"))
                     .otherwise(conv(F.col("__START_AT"))))
         .withColumn("valid_to", F.coalesce(conv(F.col("__END_AT")), F.lit(HIGH_DATE).cast("timestamp")))
         .withColumn("is_current", F.col("__END_AT").isNull())
         .withColumn("is_deleted", F.col("__END_AT").isNotNull() & F.col("_next").isNull()))
    sk_col = dim_columns(dim)[0][0]
    if dim.scd == 1:   # latest version per key, history collapsed
        h = h.where(F.col("_next").isNull()).withColumn(sk_col, _hash(dim.nk))
        out = [sk_col] + dim.nk + attrs + ["row_hash", "is_deleted"]
    else:
        h = h.withColumn(sk_col, F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in dim.nk],
                                            F.coalesce(F.col("valid_from").cast("string"), F.lit("~"))))
        out = [sk_col] + dim.nk + attrs + ["valid_from", "valid_to", "is_current", "row_hash", "is_deleted"]
    h = h.withColumn("row_hash", _hash(attrs))
    typed = dict(dim_columns(dim))
    rows = h.select(*[F.col(c).cast(typed[c]).alias(c) for c in out])
    return rows.unionByName(special_members(dim, rows))


def special_members(dim: DimSpec, like: DataFrame) -> DataFrame:
    """-1 Unknown (fact key without a dimension row: a DQ signal) and -2 Not applicable (fact has no key)."""
    spark = like.sparkSession
    rows = []
    for sk, label in ((UNKNOWN_SK, "Unknown"), (NA_SK, "Not applicable")):
        r = {}
        for c, t in like.dtypes:
            if c.endswith("_sk") or c in dim.nk:
                r[c] = F.lit(sk)
            elif c == "valid_from":
                r[c] = F.lit(LOW_DATE)
            elif c == "valid_to":
                r[c] = F.lit(HIGH_DATE)
            elif c == "is_current":
                r[c] = F.lit(True)
            elif c == "is_deleted":
                r[c] = F.lit(False)
            elif c == "row_hash":
                r[c] = F.lit(0)
            elif t == "string":
                r[c] = F.lit(label)
            else:
                r[c] = F.lit(None)
            r[c] = r[c].cast(t).alias(c)
        rows.append(spark.range(1).select(*r.values()))
    return rows[0].unionByName(rows[1])


# ======================================================================= DW facts

def fact_frame(f: FactSpec, src: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """Fact rows with dimension SKs resolved (same rules as dw_model.fact_source_select).

    [OPT-59] As an MV the fact needs no re-key step: when a retroactive SCD2 version appears, the incremental
             refresh recomputes exactly the fact rows whose join result changed (fact_rekey_sql's job, for free).
    [OPT-46] Point-in-time lookup: natural key equality first, then valid_from <= t < valid_to. Dimensions are
             small, so they broadcast and the fact is never shuffled.
    No key on the fact -> -2 (not applicable); key without a dimension row -> -1 (unknown).
    """
    s = src.alias("s")
    sks = []
    for i, lk in enumerate(f.lookups):
        dim = next(d for d in DIMS if d.name == lk.dim)
        sk = dim_columns(dim)[0][0]
        a = f"d{i}"
        d = dims[lk.dim].where(~F.col(sk).isin(UNKNOWN_SK, NA_SK))
        d = d.select(*[F.col(c).alias(f"{a}_{c}") for c in d.columns])
        cond = None
        for dk, sc in lk.on.items():
            e = F.col(f"{a}_{dk}") == F.col(f"s.{sc}")
            cond = e if cond is None else cond & e
        if dim.scd == 2 and lk.as_of:
            t = F.col(f"s.{lk.as_of}").cast("timestamp")
            cond = cond & (t >= F.col(f"{a}_valid_from")) & (t < F.col(f"{a}_valid_to"))
        s = s.join(F.broadcast(d), cond, "left")
        missing = None
        for sc in lk.on.values():
            e = F.col(f"s.{sc}").isNull()
            missing = e if missing is None else missing | e
        sks.append(F.when(missing, F.lit(NA_SK)).otherwise(F.coalesce(F.col(f"{a}_{sk}"), F.lit(UNKNOWN_SK)))
                   .cast("bigint").alias(sk_name(lk)))
    grain = [F.col(f"s.{g}").cast("date" if g == f.snapshot_col else "bigint").alias(g) for g in f.grain]
    cols = [F.col(f"s.{c}").cast(t).alias(c) for c, t in f.measures + f.attributes]
    out = s.select(*grain, *sks, *cols)
    names = [c for c, _ in f.measures + f.attributes] + [sk_name(lk) for lk in f.lookups]
    return out.withColumn("row_hash", _hash(names))


def fact_by_name(name: str) -> FactSpec:
    return next(f for f in FACTS if f.name == name)


# ======================================================================= marts

_MART = re.compile(r"^CREATE OR REPLACE MATERIALIZED VIEW (\S+) AS\n(.*)$", re.S)


def mart_queries() -> dict[str, str]:
    """The six mart SELECTs from dw_model.marts_sql, with names resolved inside the pipeline (erp_dw.x)."""
    out = {}
    for sql in marts_sql("databricks", dw=SCHEMAS["dw"], mart=SCHEMAS["mart"]):
        m = _MART.match(sql.strip())
        name, body = m.group(1), m.group(2)
        out[name.replace("`erp-demo`.", "")] = body.replace("`erp-demo`.", "")
    return out


# ======================================================================= quality checks (aggregate expectations)

def gl_unbalanced_journals(gl: DataFrame) -> DataFrame:
    """Rows only for journals whose debits <> credits; the check MV's expect_or_fail flags any row."""
    return (gl.groupBy("journal_id").agg(F.sum("debit").alias("d"), F.sum("credit").alias("c"))
            .where(F.col("d") != F.col("c")).select("journal_id", F.lit(False).alias("is_balanced")))


def orphans(child: DataFrame, parent: DataFrame, key: str, name: str) -> DataFrame:
    """Foreign-key check: child keys with no parent row (left anti join). Empty while the data is valid."""
    return (child.where(F.col(key).isNotNull()).select(key).distinct()
            .join(parent.select(key), key, "left_anti").select(key, F.lit(False).alias(name)))


def unknown_member_rate(fact: DataFrame, f: FactSpec) -> DataFrame:
    """One row: share of fact rows with at least one -1 (unknown) dimension key. DECIMAL keeps it incremental."""
    any_unknown = None
    for lk in f.lookups:
        e = F.col(sk_name(lk)) == UNKNOWN_SK
        any_unknown = e if any_unknown is None else any_unknown | e
    return fact.agg(F.count(F.lit(1)).alias("fact_rows"),
                    F.sum(F.when(any_unknown, 1).otherwise(0)).cast("decimal(18,0)").alias("unknown_rows"))


def as_of_date(conf_value: str | None) -> date:
    """Snapshot date for the open-item REPLACE WHERE flows: pipeline setting erp.as_of_date, default today (UTC).
    Setting it re-runs a past date idempotently (that date's rows are replaced, others untouched)."""
    return date.fromisoformat(conf_value) if conf_value else datetime.now(timezone.utc).date()
