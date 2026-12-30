# Lakeflow Spark Declarative Pipeline erp_sdp_silver_dw: dataset-level DATA QUALITY checks.
#
# Row expectations sit on the datasets themselves (silver.py, dw_model.py). Checks that need an aggregate or a
# join (balanced journals, foreign keys, unknown-member rate) are private MVs: their output row carries the
# expectation, they are not published to Unity Catalog, and they refresh incrementally.
#
# Gating note: expect_or_fail here fails the CHECK flow, not the datasets it reads (those already committed).
# The job (resources/erp_sdp.jobs.yml) therefore runs marts consumers only after this pipeline update succeeds.
from pyspark import pipelines as dp

from erp_lakehouse.dw_model import FACTS
from erp_lakehouse.sdp_defs import ds, gl_unbalanced_journals, orphans, unknown_member_rate


@dp.materialized_view(name="dq_gl_unbalanced_journals", private=True, refresh_policy="incremental")
@dp.expect_or_fail("journal_balanced", "is_balanced")
def dq_gl_unbalanced_journals():
    return gl_unbalanced_journals(spark.read.table(ds("silver", "gl_journal_line_enriched")))


# Parent = the DW dimension, not the bronze master: a master deleted at source is soft-deleted in the dimension
# and its transactions stay valid; an orphan here means a key that NEVER existed (a -1 unknown in the facts).
FK_CHECKS = [  # (bronze child table, dimension, key)
    ("journal_line", "dim_account", "account_id"),
    ("sales_order_header", "dim_customer", "customer_id"),
    ("purchase_order_header", "dim_vendor", "vendor_id"),
    ("inventory_transaction", "dim_item", "item_id"),
]


def define_fk(child, parent, key):
    name = f"dq_fk_{child}_{key}"

    @dp.materialized_view(name=name, private=True, refresh_policy="incremental")
    @dp.expect_or_fail(f"{child}_{key}_has_parent", "has_parent")
    def fk():
        return orphans(spark.read.table(ds("bronze", child)), spark.read.table(ds("dw", parent)), key,
                       "has_parent")


def define_unknown_rate(f):
    @dp.materialized_view(name=f"dq_unknown_rate_{f.name}", private=True, refresh_policy="incremental")
    @dp.expect("unknown_members_below_1pct", "unknown_rows <= 0.01 * fact_rows")
    def rate():
        return unknown_member_rate(spark.read.table(ds("dw", f.name)), f)


for c, p, k in FK_CHECKS:
    define_fk(c, p, k)
for f in FACTS:
    define_unknown_rate(f)
