# Lakeflow Spark Declarative Pipeline erp_sdp_silver_dw: SILVER data products.
#
# Bronze tables are owned by the tier pipelines, so here they are external tables read in batch: every silver
# dataset is a materialized view (serverless incremental refresh: row tracking + CDF on bronze) or, for the
# daily open-item snapshots, a REPLACE WHERE flow. The business logic is the SAME pure functions the imperative
# notebooks and the tests use (erp_lakehouse.silver); only the write mechanics changed.
from pyspark import pipelines as dp

from erp_lakehouse import silver as s
from erp_lakehouse.sdp_defs import SILVER_LAYOUT, TABLE_PROPS, as_of_date, ds

AS_OF = as_of_date(spark.conf.get("erp.as_of_date", ""))


def b(table: str):
    return spark.read.table(ds("bronze", table))


@dp.materialized_view(name=ds("silver", "gl_journal_line_enriched"), cluster_by=SILVER_LAYOUT["gl_journal_line_enriched"],
                      table_properties=TABLE_PROPS, comment="posted GL lines + account, period, P&L section")
@dp.expect_or_drop("journal_line_id_not_null", "journal_line_id IS NOT NULL")
@dp.expect("account_mapped", "account_code IS NOT NULL")
@dp.expect("debit_xor_credit", "NOT (debit <> 0 AND credit <> 0)")
def gl_journal_line_enriched():
    return s.gl_journal_line_enriched(b("journal_header"), b("journal_line"), b("chart_of_accounts"), b("fiscal_period"))


@dp.materialized_view(name=ds("silver", "o2c_order_line_lifecycle"), cluster_by=SILVER_LAYOUT["o2c_order_line_lifecycle"],
                      table_properties=TABLE_PROPS, comment="order line: ordered -> shipped -> invoiced, OTIF")
@dp.expect_or_drop("sales_order_line_id_not_null", "sales_order_line_id IS NOT NULL")
@dp.expect("not_over_shipped", "shipped_qty <= quantity * 1.10")
@dp.expect("not_over_invoiced", "invoiced_qty <= shipped_qty * 1.02 OR invoiced_qty = 0")
def o2c_order_line_lifecycle():
    # [OPT-62] The imperative runner computed CDF-changed keys and MERGEd only those order lines (OPT-43).
    #          The MV gets the same effect from incremental refresh: it recomputes the groups whose inputs changed.
    return s.o2c_order_line_lifecycle(b("sales_order_header"), b("sales_order_line"), b("shipment_line"),
                                      b("ar_invoice_line"), b("ar_invoice_header"))


@dp.materialized_view(name=ds("silver", "p2p_po_line_lifecycle"), cluster_by=SILVER_LAYOUT["p2p_po_line_lifecycle"],
                      table_properties=TABLE_PROPS, comment="PO line with receipts, invoices, 3-way match")
@dp.expect_or_drop("po_line_id_not_null", "po_line_id IS NOT NULL")
@dp.expect("match_status_known", "match_status IN ('NOT_INVOICED','QTY_EXCEPTION','PRICE_EXCEPTION','MATCHED')")
def p2p_po_line_lifecycle():
    return s.p2p_po_line_lifecycle(b("purchase_order_header"), b("purchase_order_line"), b("goods_receipt_line"),
                                   b("ap_invoice_line"))


# [OPT-47 -> SDP] Daily open-item snapshots: a REPLACE WHERE flow replaces only the as_of date being computed and
# keeps every earlier date. Re-running the same day (or setting erp.as_of_date to backfill) is idempotent.
@dp.table(name=ds("silver", "ar_open_items"), replace_where=f"as_of_date = DATE'{AS_OF}'",
          cluster_by=SILVER_LAYOUT["ar_open_items"], table_properties=TABLE_PROPS,
          comment="AR open items, one snapshot per as_of_date")
@dp.expect_or_fail("open_not_above_invoice", "open_amount <= invoice_amount OR invoice_amount < 0")
def ar_open_items():
    return s.ar_open_items(b("ar_invoice_header"), b("ar_invoice_line"), b("ar_receipt_application"), AS_OF)


@dp.table(name=ds("silver", "ap_open_items"), replace_where=f"as_of_date = DATE'{AS_OF}'",
          cluster_by=SILVER_LAYOUT["ap_open_items"], table_properties=TABLE_PROPS,
          comment="AP open items, one snapshot per as_of_date")
@dp.expect_or_fail("open_not_above_invoice", "open_amount <= invoice_amount OR invoice_amount < 0")
def ap_open_items():
    return s.ap_open_items(b("ap_invoice_header"), b("ap_invoice_line"), b("ap_payment_application"), AS_OF)


@dp.materialized_view(name=ds("silver", "inventory_movement"), cluster_by=SILVER_LAYOUT["inventory_movement"],
                      table_properties=TABLE_PROPS, comment="signed, valued stock movements")
@dp.expect_or_drop("inv_txn_id_not_null", "inv_txn_id IS NOT NULL")
@dp.expect("cost_present", "unit_cost IS NOT NULL")
def inventory_movement():
    return s.inventory_movement(b("inventory_transaction"))
