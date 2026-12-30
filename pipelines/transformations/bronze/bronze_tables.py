# Lakeflow Spark Declarative Pipeline: BRONZE (+ DW dimension history) for one tier.
#
# Deployed three times (resources/erp_sdp.pipelines.yml): erp_sdp_bronze_high / _moderate / _low, each with
# pipeline setting erp.tier. Every dataset below is generated from conf/source_registry.yaml: adding a source
# table is a registry entry, not code (same rule as the imperative framework).
#
# Pipeline settings read here (configuration block of the pipeline resource):
#   erp.registry_path   path of source_registry.yaml in the deployed bundle
#   erp.tier            high | moderate | low | all
#   erp.source_mode     uc_cdf (default) | uc_snapshot | jdbc
#   erp.source_schema   catalog.schema of the ERP source (default erp-demo.erp_src)
#   erp.cdc_landing     Auto Loader root for load_mode cdc_files
#   erp.jdbc_scope      secret scope holding jdbc_url / user / password (source_mode jdbc)
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from erp_lakehouse.contracts import load_registry
from erp_lakehouse.sdp_defs import (
    CDF_META,
    SEQ_COLS,
    TABLE_PROPS,
    BronzePlan,
    cdf_change_rows,
    dim_history_columns,
    ds,
    jdbc_reader,
    plan_bronze,
    quote,
    run_epoch,
    snapshot_source,
    table_has_rows,
)

REGISTRY = load_registry(spark.conf.get("erp.registry_path"))
TIER = spark.conf.get("erp.tier", "all")
SOURCE_MODE = spark.conf.get("erp.source_mode", "uc_cdf")
SOURCE_SCHEMA = spark.conf.get("erp.source_schema", "erp-demo.erp_src")
CDC_LANDING = spark.conf.get("erp.cdc_landing", "s3://your-lakehouse-bucket/erp_cdc_landing")
# one snapshot version per pipeline update (source code is evaluated at the start of every update)
SNAPSHOT_VERSION = run_epoch()


def source_table(table: str) -> str:
    return quote(f"{SOURCE_SCHEMA}.{table}")


def batch_reader(table: str):
    if SOURCE_MODE == "jdbc":
        scope = spark.conf.get("erp.jdbc_scope", "erp_source")
        get = lambda k: dbutils.secrets.get(scope, k)  # noqa: E731  (dbutils is provided by the runtime)
        return jdbc_reader(spark, table, get("jdbc_url"), get("user"), get("password"), SOURCE_SCHEMA)
    return lambda: spark.read.table(source_table(table))


# ---------------------------------------------------------------------------------------------- patterns

def define_cdf_auto_cdc(p: BronzePlan):
    """Source change feed -> SCD1 bronze table. The SDP checkpoint replaces the watermark table and lookback."""
    view = f"{p.table}_changes"

    @dp.temporary_view(name=view, comment=f"change feed of {p.table} (preimages dropped, sequenced)")
    @dp.expect_all_or_drop(p.expectations)
    def changes():
        return cdf_change_rows(spark.readStream.option("readChangeFeed", "true").table(source_table(p.table)))

    target = ds("bronze", p.table)
    dp.create_streaming_table(name=target, comment=f"bronze {p.table}: current state of the source (SCD1)",
                              cluster_by=p.cluster_by, table_properties=TABLE_PROPS)
    dp.create_auto_cdc_flow(target=target, source=view, keys=p.keys, sequence_by="_seq",
                            apply_as_deletes=F.expr("_change_type = 'delete'"),
                            except_column_list=CDF_META + SEQ_COLS, stored_as_scd_type=1)


def define_snapshot_auto_cdc(p: BronzePlan):
    """No change feed (jdbc, or UC source without CDF): diff one full snapshot per update against the target."""
    target = ds("bronze", p.table)
    dp.create_streaming_table(name=target, comment=f"bronze {p.table}: snapshot-diffed source (SCD1)",
                              cluster_by=p.cluster_by, table_properties=TABLE_PROPS)
    read = batch_reader(p.table)
    dp.create_auto_cdc_from_snapshot_flow(target=target, source=snapshot_source(
                                              read, SNAPSHOT_VERSION,
                                              table_has_rows(spark, target)),
                                          keys=p.keys, stored_as_scd_type=1)


def define_append_stream(p: BronzePlan):
    """Immutable events (stock movements): plain streaming append; the checkpoint gives exactly-once.
    skipChangeCommits: a purge/GDPR delete on the source must not stop the stream."""
    @dp.table(name=ds("bronze", p.table), comment=f"bronze {p.table}: append-only events",
              cluster_by=p.cluster_by, table_properties=TABLE_PROPS)
    @dp.expect_all_or_drop(p.expectations)
    def append():
        return (spark.readStream.option("skipChangeCommits", "true").table(source_table(p.table))
                .withColumn("_ingested_at", F.current_timestamp()))


def define_autoloader_auto_cdc(p: BronzePlan):
    """CDC files landed by DMS / Lakeflow Connect: Auto Loader picks up new files, AUTO CDC applies them.
    Expected columns: Op (I/U/D) and a commit sequence column (registry watermark_column, default cdc_ts)."""
    spec = REGISTRY.tables[p.table]
    seq = spec.watermark_column or "cdc_ts"
    view = f"{p.table}_cdc_files"

    @dp.temporary_view(name=view)
    @dp.expect_all_or_drop(p.expectations)
    def files():
        return (spark.readStream.format("cloudFiles").option("cloudFiles.format", "parquet")
                .option("cloudFiles.schemaHints", ", ".join(f"{c} {t}" for c, t in spec.columns))
                .load(f"{CDC_LANDING.rstrip('/')}/{p.table}/"))

    target = ds("bronze", p.table)
    dp.create_streaming_table(name=target, cluster_by=p.cluster_by, table_properties=TABLE_PROPS)
    dp.create_auto_cdc_flow(target=target, source=view, keys=p.keys, sequence_by=seq,
                            apply_as_deletes=F.expr("Op = 'D'"), except_column_list=["Op", "_rescued_data"],
                            stored_as_scd_type=1)


def define_dim_history(p: BronzePlan):
    """Master data -> SCD2 history behind the DW dimension, fed by the BRONZE table's own change feed.

    [OPT-60] Reading bronze (not the source) for history means: the source is read once per update; anomalies the
             bronze flow already absorbed (an overwrite that deletes and re-inserts the same rows in one commit)
             never reach the dimension; and the same code serves CDF and snapshot sources, so versions always start
             at the record's updated_at (business time), never at "when the pipeline ran".
             Requires DBR 15.2+ (change feed of an AUTO CDC target published to Unity Catalog).
    [OPT-61] History only on business attributes (track_history_column_list): an updated_at-only touch does not
             open a version (the imperative row_hash excluded updated_at for the same reason).
    """
    dim, view = p.dim, f"{p.table}_bronze_changes"

    @dp.temporary_view(name=view, comment=f"change feed of bronze {p.table}")
    def changes():
        return cdf_change_rows(spark.readStream.option("readChangeFeed", "true").table(ds("bronze", p.table)),
                               change_ts_col=dim.change_ts or "updated_at")

    hist = ds("dw", f"{dim.name}_history")
    dp.create_streaming_table(name=hist, comment=f"SCD2 history behind {dim.name} (__START_AT/__END_AT)",
                              cluster_by=dim.nk, table_properties=TABLE_PROPS)
    dp.create_auto_cdc_flow(target=hist, source=view, keys=dim.nk, sequence_by="_seq_ts",
                            apply_as_deletes=F.expr("_change_type = 'delete'"),
                            column_list=dim_history_columns(dim), stored_as_scd_type=2,
                            track_history_column_list=[c for c, _ in dim.attributes])


DEFINE = {"cdf_auto_cdc": define_cdf_auto_cdc, "snapshot_auto_cdc": define_snapshot_auto_cdc,
          "append_stream": define_append_stream, "autoloader_auto_cdc": define_autoloader_auto_cdc}

for plan in plan_bronze(REGISTRY, TIER, SOURCE_MODE):
    DEFINE[plan.pattern](plan)
    if plan.dim is not None:
        define_dim_history(plan)
