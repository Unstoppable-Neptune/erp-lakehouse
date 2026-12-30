"""Silver: conformed, business-logic datasets, one builder per data product.

Every builder is a PURE function: bronze DataFrames in, one silver DataFrame out, no I/O. That is what makes
them unit-testable on a laptop (tests/test_silver_transforms.py) and safe for an AI agent to modify: the
test suite pins the business rules.

    builder                       grain                                 data product
    ----------------------------  ------------------------------------  ----------------------------
    gl_journal_line_enriched      one posted journal line               record_to_report (notebook 02)
    fx_rate_daily                 currency x day (gap-filled)           shared
    o2c_order_line_lifecycle      one sales order line                  order_to_cash
    ar_open_items                 one AR invoice                        order_to_cash, working_capital
    p2p_po_line_lifecycle         one purchase order line               procure_to_pay
    ap_open_items                 one AP invoice                        procure_to_pay, working_capital
    inventory_movement            one inventory transaction             inventory

The runner at the bottom refreshes only the business keys touched since the last run (CDF, OPT-43).
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from erp_lakehouse.common import RUN_ID, ensure_table, fqn, layout_for_write, log, run_sql, step

AUDIT = ["_row_hash", "_extracted_at", "_run_id", "_source", "_batch_id"]

# Business constants: change here, tests pin them
AGING_BUCKETS = [(0, "current"), (30, "1-30"), (60, "31-60"), (90, "61-90"), (10**6, "90+")]
THREE_WAY_QTY_TOLERANCE = 0.02     # 2% over-invoice tolerance on quantity
THREE_WAY_PRICE_TOLERANCE = 0.05   # 5% price variance tolerance
OUTBOUND_TXN = ("ISSUE", "SHIP", "SCRAP", "TRANSFER_OUT")


# Lineage: silver dataset -> bronze inputs (used by tools/render_docs.py and the pipeline matrix)
SILVER_INPUTS = {
    "gl_journal_line_enriched": ["journal_header", "journal_line", "chart_of_accounts", "fiscal_period"],
    "o2c_order_line_lifecycle": ["sales_order_header", "sales_order_line", "shipment_line", "ar_invoice_header",
                                 "ar_invoice_line"],
    "ar_open_items": ["ar_invoice_header", "ar_invoice_line", "ar_receipt_application"],
    "p2p_po_line_lifecycle": ["purchase_order_header", "purchase_order_line", "goods_receipt_line", "ap_invoice_line"],
    "ap_open_items": ["ap_invoice_header", "ap_invoice_line", "ap_payment_application"],
    "inventory_movement": ["inventory_transaction"],
}


def strip_audit(df: DataFrame) -> DataFrame:
    return df.drop(*[c for c in AUDIT if c in df.columns])


# ======================================================================= shared: FX

def fx_rate_daily(exchange_rate: DataFrame, start: date, end: date, rate_type: str = "CORPORATE",
                  to_currency: str = "USD") -> DataFrame:
    """One rate per (currency, day) for every day in [start, end], carried forward over weekends/holidays.

    [OPT-42] Densify-then-equi-join. An "as-of" lookup (latest rate on or before the document date) written
             as a range join explodes into a non-equi join. Forward-filling the rate table once to one row
             per currency per day (~30 currencies x 3,650 days = ~110k rows, broadcastable) turns every
             conversion downstream into a broadcast EQUI-join on (currency, date).
    """
    rates = (exchange_rate.where((F.col("rate_type") == rate_type) & (F.col("to_currency") == to_currency))
             .select(F.col("from_currency").alias("currency"), "rate_date", "rate"))
    currencies = rates.select("currency").distinct()
    days = exchange_rate.sparkSession.range(1).select(
        F.explode(F.sequence(F.lit(start), F.lit(end))).alias("rate_date"))
    grid = F.broadcast(currencies).crossJoin(days)                        # [OPT-23] tiny sides broadcast
    w = Window.partitionBy("currency").orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
    filled = (grid.join(rates, ["currency", "rate_date"], "left")
              .withColumn("rate", F.last("rate", ignorenulls=True).over(w)))
    # the reporting currency converts to itself at 1
    same = days.select(F.lit(to_currency).alias("currency"), "rate_date", F.lit(1).cast("decimal(18,8)").alias("rate"))
    return filled.where("rate IS NOT NULL").unionByName(same.join(currencies, "currency", "left_anti"))


def to_reporting(df: DataFrame, fx: DataFrame, amount_cols: list[str], currency_col: str, date_col: str) -> DataFrame:
    """Add <col>_rpt for each amount column using the broadcast daily FX table (OPT-42)."""
    j = df.join(F.broadcast(fx.withColumnRenamed("currency", currency_col).withColumnRenamed("rate_date", date_col)),
                [currency_col, date_col], "left")
    for c in amount_cols:
        j = j.withColumn(f"{c}_rpt", (F.col(c) * F.col("rate")).cast("decimal(18,2)"))
    return j.withColumnRenamed("rate", "fx_rate")


# ======================================================================= Record to Report

def pnl_section(type_col="account_type", subtype_col="account_subtype"):
    """Same mapping as notebook 02: balance-sheet accounts get NULL (excluded from P&L)."""
    return (F.when(F.col(type_col) == "REVENUE", F.lit("REVENUE"))
             .when((F.col(type_col) == "EXPENSE") & (F.col(subtype_col) == "COGS"), F.lit("COST_OF_SALES"))
             .when(F.col(type_col) == "EXPENSE", F.lit("OPERATING_EXPENSES")))


def gl_journal_line_enriched(journal_header: DataFrame, journal_line: DataFrame, coa: DataFrame,
                             fiscal_period: DataFrame) -> DataFrame:
    """Pure twin of notebook 02's build_silver (same columns as its SILVER_COLS, minus _run_id/_loaded_at).
    Notebook 02 stays the production writer with its runtime join-strategy choice (broadcast / salted / AQE);
    this function is what the tests and the DuckDB path use, and pins the same business rules."""
    hdr = (strip_audit(journal_header).where("status = 'POSTED'")
           .select("journal_id", "company_id", "journal_number", "journal_date", "period_id",
                   "source_module", "source_doc_type", "source_doc_number"))
    acc = strip_audit(coa).select("account_id", "account_code", "account_name", "account_type", "account_subtype",
                                  "parent_account_id")
    per = strip_audit(fiscal_period).select("period_id", "fiscal_year", "period_num")
    lines = strip_audit(journal_line).drop("cost_center_id", "updated_at")
    return (lines.join(hdr, "journal_id", "inner")                       # [OPT-21] header broadcast in notebook 02
            .join(F.broadcast(acc), "account_id", "left")                  # [OPT-23]
            .join(F.broadcast(per), "period_id", "left")
            .withColumn("pnl_section", pnl_section())
            .withColumn("net_amount", (F.col("debit") - F.col("credit")).cast("decimal(18,2)"))
            .withColumn("pnl_amount", F.when(F.col("account_type") == "REVENUE", F.col("credit") - F.col("debit"))
                                       .when(F.col("account_type") == "EXPENSE", F.col("debit") - F.col("credit"))
                                       .cast("decimal(18,2)")))


# ======================================================================= Order to Cash

def o2c_order_line_lifecycle(so_header: DataFrame, so_line: DataFrame, shipment_line: DataFrame,
                             ar_invoice_line: DataFrame, ar_invoice_header: DataFrame) -> DataFrame:
    """Accumulating snapshot of each order line: ordered -> shipped -> invoiced, with OTIF flags.

    [OPT-24] Aggregate the child tables to the order-line grain BEFORE joining: shipments and invoice lines
             can have many rows per order line, and joining them raw would multiply rows (fan-out) and
             shuffle the detail. After the groupBy each side has at most one row per order line.
    """
    ship = (strip_audit(shipment_line).groupBy("sales_order_line_id")
            .agg(F.sum("shipped_qty").alias("shipped_qty"), F.min("ship_date").alias("first_ship_date"),
                 F.max("ship_date").alias("last_ship_date"), F.count(F.lit(1)).alias("shipment_count")))
    inv = (strip_audit(ar_invoice_line).join(
                ar_invoice_header.select("ar_invoice_id", "invoice_date", "status")
                .where("status <> 'CANCELLED'"), "ar_invoice_id", "inner")
           .groupBy("sales_order_line_id")
           .agg(F.sum("quantity").alias("invoiced_qty"), F.sum("line_amount").alias("invoiced_amount"),
                F.min("invoice_date").alias("first_invoice_date")))
    hdr = strip_audit(so_header).select("sales_order_id", "order_number", "company_id", "customer_id",
                                        "order_date", "requested_date", "currency", "sales_channel",
                                        F.col("status").alias("order_status"))
    line = strip_audit(so_line).where("status <> 'CANCELLED'")
    df = (line.join(hdr, "sales_order_id", "inner")
          .join(ship, "sales_order_line_id", "left")
          .join(inv, "sales_order_line_id", "left")
          .fillna({"shipped_qty": 0, "invoiced_qty": 0, "invoiced_amount": 0, "shipment_count": 0}))
    due = F.coalesce("promised_date", "requested_date", "order_date")
    return (df
            .withColumn("is_fully_shipped", F.col("shipped_qty") >= F.col("quantity"))
            .withColumn("is_on_time", F.col("last_ship_date").isNotNull() & (F.col("last_ship_date") <= due))
            # OTIF = everything shipped AND the last shipment on or before the promised date
            .withColumn("is_otif", F.col("is_fully_shipped") & F.col("is_on_time"))
            .withColumn("fill_rate", F.when(F.col("quantity") > 0,
                                            F.least(F.lit(1.0), F.col("shipped_qty") / F.col("quantity"))))
            .withColumn("days_order_to_ship", F.datediff("last_ship_date", "order_date"))
            .withColumn("days_ship_to_invoice", F.datediff("first_invoice_date", "last_ship_date"))
            .withColumn("lifecycle_stage",
                        F.when(F.col("invoiced_qty") >= F.col("quantity"), "INVOICED")
                         .when(F.col("shipped_qty") >= F.col("quantity"), "SHIPPED")
                         .when(F.col("shipped_qty") > 0, "PARTIALLY_SHIPPED")
                         .otherwise("OPEN")))


def open_items(invoice_header: DataFrame, invoice_line: DataFrame, application: DataFrame,
               id_col: str, party_col: str, as_of: date, include_tax: bool) -> DataFrame:
    """Open-item ledger (AR or AP): invoice amount - applied cash = open amount, aged by due date.

    [OPT-24] Both child tables are aggregated to the invoice grain first (no fan-out between lines and
             applications, which are independent many-to-one children of the invoice).
    """
    amt = F.sum("line_amount") + (F.sum(F.coalesce("tax_amount", F.lit(0))) if include_tax else F.lit(0))
    lines = strip_audit(invoice_line).groupBy(id_col).agg(amt.cast("decimal(18,2)").alias("invoice_amount"))
    paid = (strip_audit(application).where(F.col("applied_date") <= F.lit(as_of))
            .groupBy(id_col).agg(F.sum("applied_amount").cast("decimal(18,2)").alias("applied_amount"),
                                  F.max("applied_date").alias("last_applied_date")))
    hdr = strip_audit(invoice_header).where("status <> 'CANCELLED'") \
        .select(id_col, "invoice_number", "company_id", party_col, "invoice_date", "due_date", "currency")
    df = (hdr.join(lines, id_col, "left").join(paid, id_col, "left")
          .fillna({"invoice_amount": 0, "applied_amount": 0})
          .withColumn("open_amount", (F.col("invoice_amount") - F.col("applied_amount")).cast("decimal(18,2)"))
          .withColumn("as_of_date", F.lit(as_of))
          .withColumn("days_past_due", F.greatest(F.lit(0), F.datediff(F.lit(as_of), "due_date"))))
    bucket = None
    for limit, label in AGING_BUCKETS:   # first bucket whose upper limit covers days_past_due
        cond = F.col("days_past_due") <= limit
        bucket = F.when(cond, label) if bucket is None else bucket.when(cond, label)
    return (df.withColumn("aging_bucket", F.when(F.col("open_amount") == 0, "closed").otherwise(bucket))
              .withColumn("is_open", F.col("open_amount") != 0))


def ar_open_items(h, l, a, as_of: date) -> DataFrame:
    return open_items(h, l, a, "ar_invoice_id", "customer_id", as_of, include_tax=True)


def ap_open_items(h, l, a, as_of: date) -> DataFrame:
    return open_items(h, l, a, "ap_invoice_id", "vendor_id", as_of, include_tax=False)


# ======================================================================= Procure to Pay

def p2p_po_line_lifecycle(po_header: DataFrame, po_line: DataFrame, receipt_line: DataFrame,
                          ap_invoice_line: DataFrame) -> DataFrame:
    """One row per PO line with received and invoiced quantities and the 3-way match result.

    3-way match: PO (ordered qty, PO price) vs receipt (received qty) vs supplier invoice (invoiced qty and
    price). Exceptions are what AP clerks work: invoiced more than received, or price outside tolerance.
    """
    rcv = (strip_audit(receipt_line).groupBy("po_line_id")
           .agg(F.sum("received_qty").alias("received_qty"), F.max("receipt_date").alias("last_receipt_date")))
    inv = (strip_audit(ap_invoice_line).where("po_line_id IS NOT NULL").groupBy("po_line_id")
           .agg(F.sum("quantity").alias("invoiced_qty"), F.sum("line_amount").alias("invoiced_amount")))
    hdr = strip_audit(po_header).select("po_id", "po_number", "company_id", "vendor_id", "po_date", "currency", "buyer")
    df = (strip_audit(po_line).where("status <> 'CANCELLED'").join(hdr, "po_id", "inner")
          .join(rcv, "po_line_id", "left").join(inv, "po_line_id", "left")
          .fillna({"received_qty": 0, "invoiced_qty": 0, "invoiced_amount": 0})
          .withColumn("invoiced_unit_price", F.when(F.col("invoiced_qty") > 0,
                                                    F.col("invoiced_amount") / F.col("invoiced_qty"))))
    over_invoiced = F.col("invoiced_qty") > F.col("received_qty") * (1 + THREE_WAY_QTY_TOLERANCE)
    price_var = F.abs(F.col("invoiced_unit_price") - F.col("unit_price")) > F.col("unit_price") * THREE_WAY_PRICE_TOLERANCE
    return (df.withColumn("match_status",
                          F.when(F.col("invoiced_qty") == 0, "NOT_INVOICED")
                           .when(over_invoiced, "QTY_EXCEPTION")
                           .when(price_var, "PRICE_EXCEPTION")
                           .otherwise("MATCHED"))
              .withColumn("is_received_on_time", F.col("last_receipt_date") <= F.col("need_by_date"))
              .withColumn("price_variance_amount",
                          ((F.col("invoiced_unit_price") - F.col("unit_price")) * F.col("invoiced_qty")).cast("decimal(18,2)")))


# ======================================================================= Inventory

def inventory_movement(inv_txn: DataFrame) -> DataFrame:
    """Signed, valued stock movements: outbound types are negative quantity and value."""
    sign = F.when(F.col("txn_type").isin(*OUTBOUND_TXN), F.lit(-1)).otherwise(F.lit(1))
    return (strip_audit(inv_txn)
            .withColumn("signed_qty", (F.abs(F.col("quantity")) * sign).cast("decimal(18,4)"))
            .withColumn("movement_value", (F.col("signed_qty") * F.col("unit_cost")).cast("decimal(18,2)"))
            .withColumn("txn_day", F.to_date("txn_date"))
            .withColumn("direction", F.when(sign < 0, "OUT").otherwise("IN")))


# ======================================================================= runner (Databricks)

def changed_keys(spark, table: str, key: str, since_version: int | None) -> DataFrame | None:
    """[OPT-43] CDF-driven incremental silver: the business keys whose bronze rows changed since the
    version silver last consumed. None = first run (rebuild all). Reading table_changes touches only the
    _change_data files of those commits, not the whole table."""
    if since_version is None:
        return None
    return (spark.sql(f"SELECT {key} FROM table_changes('{fqn('bronze', table)}', {since_version + 1})")
            .where(F.col(key).isNotNull()).distinct())


def merge_by_keys(spark, df: DataFrame, table: str, key: str, columns, cluster_by):
    """Replace the rows of the affected keys in one MERGE (delete keys that vanished, upsert the rest)."""
    ensure_table(spark, "silver", table, columns, cluster_by=cluster_by, comment=f"silver {table}")
    df.select(*[F.col(c).cast(t).alias(c) for c, t in columns]).createOrReplaceTempView(f"_s_{table}")
    run_sql(spark, f"""
        MERGE INTO {fqn('silver', table)} t USING _s_{table} s ON t.{key} = s.{key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """, label=f"silver merge {table}")


def build_o2c_silver(spark, since_versions: dict | None = None):
    """Example runner for one data product: rebuild only order lines touched since the last run."""
    b = {t: spark.table(fqn("bronze", t)) for t in
         ["sales_order_header", "sales_order_line", "shipment_line", "ar_invoice_line", "ar_invoice_header"]}
    sv = since_versions or {}
    keys = None
    for t, k in [("sales_order_line", "sales_order_line_id"), ("shipment_line", "sales_order_line_id"),
                 ("ar_invoice_line", "sales_order_line_id")]:
        ck = changed_keys(spark, t, k, sv.get(t))
        if ck is not None:
            keys = ck if keys is None else keys.unionByName(ck).distinct()
    with step("silver o2c_order_line_lifecycle"):
        df = o2c_order_line_lifecycle(**{k: v for k, v in zip(
            ["so_header", "so_line", "shipment_line", "ar_invoice_line", "ar_invoice_header"], b.values())})
        if keys is not None:
            # [OPT-18] left_semi keeps only affected lines; AQE broadcasts the key set when it is small
            df = df.join(keys, "sales_order_line_id", "left_semi")
        df = df.withColumn("_run_id", F.lit(RUN_ID)).withColumn("_loaded_at", F.current_timestamp())
        cols = [(f.name, f.dataType.simpleString().upper()) for f in df.schema.fields]
        merge_by_keys(spark, df, "o2c_order_line_lifecycle", "sales_order_line_id", cols,
                      cluster_by=["order_date", "customer_id"])
        log.info("[silver] o2c lifecycle refreshed (%s)", "incremental" if keys is not None else "full")


def build_all_silver(spark, as_of: date | None = None):
    """Refresh every silver data product. Load style follows each dataset's nature:
       lifecycles (accumulating)  -> MERGE by line key (o2c incremental via CDF keys, p2p full MERGE)
       open items (snapshot)      -> REPLACE WHERE as_of_date = <as_of>   [OPT-47]: idempotent per date
       inventory movements        -> insert-only MERGE by inv_txn_id      [OPT-36]
    """
    as_of = as_of or date.today()
    b = lambda t: spark.table(fqn("bronze", t))  # noqa: E731
    stamp = lambda df: df.withColumn("_run_id", F.lit(RUN_ID)).withColumn("_loaded_at", F.current_timestamp())  # noqa: E731
    cols = lambda df: [(f.name, f.dataType.simpleString().upper()) for f in df.schema.fields]  # noqa: E731

    build_o2c_silver(spark)   # pass since_versions from erp_ops.watermark (consumer='silver') for incremental

    with step("silver p2p_po_line_lifecycle"):
        df = stamp(p2p_po_line_lifecycle(b("purchase_order_header"), b("purchase_order_line"),
                                         b("goods_receipt_line"), b("ap_invoice_line")))
        merge_by_keys(spark, df, "p2p_po_line_lifecycle", "po_line_id", cols(df), cluster_by=["po_date", "vendor_id"])

    for name, fn, hdr, lines, apps in [
            ("ar_open_items", ar_open_items, "ar_invoice_header", "ar_invoice_line", "ar_receipt_application"),
            ("ap_open_items", ap_open_items, "ap_invoice_header", "ap_invoice_line", "ap_payment_application")]:
        with step(f"silver {name} as of {as_of}"):
            # [OPT-52] compound order (as_of_date, party) on write: same intent as the DW sort key
            party = "customer_id" if name.startswith("ar") else "vendor_id"
            df = layout_for_write(stamp(fn(b(hdr), b(lines), b(apps), as_of)), sort_by=["as_of_date", party])
            ensure_table(spark, "silver", name, cols(df), cluster_by=["as_of_date"], comment=f"silver {name}")
            df.createOrReplaceTempView(f"_s_{name}")
            run_sql(spark, f"INSERT INTO {fqn('silver', name)} REPLACE WHERE as_of_date = DATE '{as_of}' "
                           f"SELECT * FROM _s_{name}", label=f"replace {name}")

    with step("silver inventory_movement"):
        df = layout_for_write(stamp(inventory_movement(b("inventory_transaction"))), sort_by=["txn_day", "item_id"])
        ensure_table(spark, "silver", "inventory_movement", cols(df), cluster_by=["txn_day", "item_id"],
                     comment="signed, valued stock movements")
        df.createOrReplaceTempView("_s_inventory_movement")
        run_sql(spark, f"MERGE INTO {fqn('silver', 'inventory_movement')} t USING _s_inventory_movement s "
                       f"ON t.inv_txn_id = s.inv_txn_id WHEN NOT MATCHED THEN INSERT *", label="inventory insert-only")
