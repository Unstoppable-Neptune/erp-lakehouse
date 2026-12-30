# Lakeflow Spark Declarative Pipeline erp_sdp_silver_dw: DIMENSIONS, FACTS and MARTS.
#
# Generated from erp_lakehouse.dw_model (DIMS / FACTS / Physical): the same bus matrix and cluster keys the
# Databricks, DuckDB and Redshift DDL renderers use. A new dimension or fact is a spec entry, not code here.
#
#   dims  : MV over erp_dw.<dim>_history (AUTO CDC SCD2 table written by the bronze tier pipeline)
#   facts : MV = silver data product + point-in-time SK lookups; layout = Physical.delta_cluster
#   marts : MV = the SELECTs of dw_model.marts_sql
from pyspark import pipelines as dp

from erp_lakehouse.dw_model import DIMS, FACTS
from erp_lakehouse.sdp_defs import TABLE_PROPS, dim_frame, ds, fact_frame, mart_queries


def define_dim(dim):
    sk = f"{dim.name.removeprefix('dim_')}_sk"
    must = {"sk_not_null": f"{sk} IS NOT NULL"}
    # warn only: zero-length SCD2 versions are legal; soft-deleted SCD1 masters are worth seeing
    warn = {"valid_range": "valid_from < valid_to"} if dim.scd == 2 else {"master_not_deleted": "NOT is_deleted"}

    @dp.materialized_view(name=ds("dw", dim.name), cluster_by=dim.phys().delta_cluster, table_properties=TABLE_PROPS,
                          comment=f"{dim.name} (SCD{dim.scd}) with -1 unknown / -2 not-applicable members")
    @dp.expect_all_or_fail(must)
    @dp.expect_all(warn)
    def dimension():
        return dim_frame(dim, spark.read.table(ds("dw", f"{dim.name}_history")))


def define_fact(f):
    @dp.materialized_view(name=ds("dw", f.name), cluster_by=f.cluster_by, table_properties=TABLE_PROPS,
                          comment=f"{f.product}: grain {', '.join(f.grain)}. {f.physical.rationale}")
    @dp.expect_all_or_fail({f"{g}_not_null": f"{g} IS NOT NULL" for g in f.grain})
    def fact():
        dims = {lk.dim: spark.read.table(ds("dw", lk.dim)) for lk in f.lookups}
        return fact_frame(f, spark.read.table(ds("silver", f.source)), dims)


def define_mart(name, query):
    @dp.materialized_view(name=name, table_properties=TABLE_PROPS, comment="business mart")
    def mart():
        return spark.sql(query)


for d in DIMS:
    define_dim(d)
for f in FACTS:
    define_fact(f)
for n, sql in mart_queries().items():
    define_mart(n, sql)
