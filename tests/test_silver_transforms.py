"""Business rules of the silver data products, pinned by tests (what an agent must not break)."""
from datetime import date

from pyspark.sql import functions as F

from erp_lakehouse import silver as s


def test_o2c_grain_and_no_fanout(silver, bronze):
    o2c = silver["o2c_order_line_lifecycle"]
    assert o2c.count() == bronze["sales_order_line"].where("status <> 'CANCELLED'").count()
    assert o2c.select("sales_order_line_id").distinct().count() == o2c.count()


def test_o2c_otif_rules(silver):
    o2c = silver["o2c_order_line_lifecycle"]
    # OTIF implies fully shipped and on time; any line with shipped < ordered is never OTIF
    assert o2c.where("is_otif AND (NOT is_fully_shipped OR NOT is_on_time)").count() == 0
    assert o2c.where("shipped_qty < quantity AND is_otif").count() == 0
    assert o2c.where("fill_rate > 1 OR fill_rate < 0").count() == 0
    stages = {r.lifecycle_stage for r in o2c.select("lifecycle_stage").distinct().collect()}
    assert {"OPEN", "INVOICED"} <= stages


def test_ar_open_items_reconcile_to_sources(silver, bronze):
    ar = silver["ar_open_items"]
    lines = bronze["ar_invoice_line"].agg(F.sum(F.col("line_amount") + F.col("tax_amount"))).first()[0]
    assert ar.agg(F.sum("invoice_amount")).first()[0] == lines
    paid = bronze["ar_receipt_application"].where(F.col("applied_date") <= F.lit(date(2026, 7, 1))) \
        .agg(F.sum("applied_amount")).first()[0]
    assert ar.agg(F.sum("applied_amount")).first()[0] == paid
    assert ar.where("open_amount <> invoice_amount - applied_amount").count() == 0
    assert ar.where("open_amount = 0 AND aging_bucket <> 'closed'").count() == 0


def test_aging_buckets(spark):
    h = spark.createDataFrame([(1, "I1", 1, 9, date(2026, 1, 1), d, "USD", "POSTED") for d in
                               [date(2026, 7, 1)]], "ar_invoice_id int, invoice_number string, company_id int, "
                              "customer_id int, invoice_date date, due_date date, currency string, status string")
    for due, bucket in [(date(2026, 7, 1), "current"), (date(2026, 6, 15), "1-30"), (date(2026, 5, 1), "61-90"),
                        (date(2025, 1, 1), "90+")]:
        hh = h.withColumn("due_date", F.lit(due))
        lines = spark.createDataFrame([(1, 100.0, 0.0)], "ar_invoice_id int, line_amount double, tax_amount double")
        apps = spark.createDataFrame([], "ar_invoice_id int, applied_amount double, applied_date date")
        assert s.ar_open_items(hh, lines, apps, date(2026, 7, 1)).first().aging_bucket == bucket


def test_three_way_match_finds_exceptions(silver):
    p2p = silver["p2p_po_line_lifecycle"]
    st = {r.match_status: r["count"] for r in p2p.groupBy("match_status").count().collect()}
    assert st.get("QTY_EXCEPTION", 0) > 0 and st.get("PRICE_EXCEPTION", 0) > 0 and st.get("MATCHED", 0) > 0
    assert p2p.where("match_status = 'QTY_EXCEPTION' AND invoiced_qty <= received_qty").count() == 0


def test_inventory_signs(silver):
    inv = silver["inventory_movement"]
    assert inv.where("txn_type = 'SHIP' AND signed_qty > 0").count() == 0
    assert inv.where("txn_type = 'RECEIPT' AND signed_qty < 0").count() == 0


def test_fx_rate_daily_forward_fills_weekends(bronze):
    fx = s.fx_rate_daily(bronze["exchange_rate"], date(2025, 1, 1), date(2025, 1, 31))
    eur = fx.where("currency = 'EUR'")
    assert eur.count() == 31                                     # every day, weekends included
    assert fx.where("currency = 'USD' AND rate <> 1").count() == 0
