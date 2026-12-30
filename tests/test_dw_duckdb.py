"""DuckDB DW: first load, idempotent re-runs, SCD2 history, deletes, snapshot replace, crash replay."""
from datetime import datetime

import pyarrow as pa
from deltalake import DeltaTable

from dw_duckdb import DuckDW


def counts(dw):
    q = lambda t: dw.con.execute(f"SELECT count(*) FROM dw.{t}").fetchone()[0]  # noqa: E731
    return {t: q(t) for t in ["dim_customer", "dim_vendor", "dim_item", "fct_sales_order_line",
                              "fct_ar_open_item_snapshot", "fct_po_line", "fct_inventory_movement"]}


def test_first_load_and_noop_rerun(lake, tmp_path, silver):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    r1 = dw.run()
    assert all(r["mode"] == "full" for r in r1)
    c1 = counts(dw)
    assert c1["fct_sales_order_line"] == silver["o2c_order_line_lifecycle"].count()
    assert c1["dim_customer"] == 50 + 2                     # + unknown (-1) and not-applicable (-2) members
    r2 = dw.run()                                           # nothing changed upstream
    assert all(r["mode"] == "noop" for r in r2)
    assert counts(dw) == c1


def test_scd2_change_delete_and_fact_upsert(lake, tmp_path):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    cust = DeltaTable(str(lake / "bronze" / "customer"))
    # customer 7 moves segment (SCD2 new version), customer 8 is deleted in the source
    cust.update(predicate="customer_id = 7", updates={"segment": "'PUBLIC_SECTOR'",
                                                      "updated_at": "CAST('2026-03-01 00:00:00' AS TIMESTAMP)"})
    cust.delete("customer_id = 8")
    # an order line changes quantity (fact update)
    o2c = DeltaTable(str(lake / "silver" / "o2c_order_line_lifecycle"))
    o2c.update(predicate="sales_order_line_id = 1", updates={"quantity": "CAST(999 AS DECIMAL(18,4))"})
    r = {x["entity"]: x for x in dw.run()}
    assert r["dim_customer"]["mode"] == "cdf" and r["dim_customer"]["rows_staged"] == 2
    v = dw.con.execute("""SELECT segment, is_current, valid_from, valid_to FROM dw.dim_customer
                          WHERE customer_id = 7 ORDER BY valid_from""").fetchall()
    assert len(v) == 2 and v[0][1] is False and v[1] == ("PUBLIC_SECTOR", True, datetime(2026, 3, 1), datetime(9999, 12, 31))
    assert v[0][3] == datetime(2026, 3, 1)                  # old version closed where the new one starts
    d8 = dw.con.execute("SELECT is_current, is_deleted FROM dw.dim_customer WHERE customer_id = 8").fetchall()
    assert d8 == [(False, True)]
    q = dw.con.execute("SELECT quantity FROM dw.fct_sales_order_line WHERE sales_order_line_id = 1").fetchone()[0]
    assert q == 999
    # as-of lookup: orders before 2026-03-01 keep the old customer version
    rows = dw.con.execute("""SELECT f.order_date < DATE '2026-03-01' AS before, c.segment
        FROM dw.fct_sales_order_line f JOIN dw.dim_customer c ON c.customer_sk = f.customer_sk
        WHERE c.customer_id = 7""").fetchall()
    assert all((seg != "PUBLIC_SECTOR") == before for before, seg in rows)


def test_crash_replay_is_idempotent(lake, tmp_path):
    """Simulate a crash after the data commit but before the next run: rewind the watermark and replay.
    The same CDF window is applied twice; the DW must not change."""
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    DeltaTable(str(lake / "bronze" / "item")).update(
        predicate="item_id = 3", updates={"standard_cost": "CAST(1.2345 AS DECIMAL(18,4))",
                                          "updated_at": "CAST('2026-02-01 00:00:00' AS TIMESTAMP)"})
    dw.run()
    snap = dw.con.execute("SELECT * FROM dw.dim_item ORDER BY item_sk").fetchall()
    prev = dw.con.execute("SELECT to_version FROM etl.load_log WHERE entity='dim_item' AND mode='cdf'").fetchone()
    assert prev is not None
    dw.con.execute("UPDATE etl.watermark SET last_version = last_version - 1 WHERE entity = 'dim_item'")
    again = {x["entity"]: x for x in dw.run()}["dim_item"]
    assert again["mode"] == "cdf" and again["rows_staged"] == 1             # same change re-applied ...
    after = dw.con.execute("SELECT * FROM dw.dim_item ORDER BY item_sk").fetchall()
    strip = lambda rows: [r[:-2] for r in rows]  # noqa: E731  ignore _batch_id/_loaded_at
    assert strip(after) == strip(snap)                                       # ... and nothing changed


def test_snapshot_replace_and_insert_only(lake, tmp_path):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    n = dw.con.execute("SELECT count(*) FROM dw.fct_ar_open_item_snapshot").fetchone()[0]
    # re-state the same as_of_date (silver rewrite) -> replaced, not duplicated
    ar = DeltaTable(str(lake / "silver" / "ar_open_items"))
    tbl = ar.to_pyarrow_table(engine="datafusion")
    from deltalake import write_deltalake
    write_deltalake(str(lake / "silver" / "ar_open_items"), tbl, mode="overwrite")
    dw.run()
    assert dw.con.execute("SELECT count(*) FROM dw.fct_ar_open_item_snapshot").fetchone()[0] == n
    # append-only movements: a replayed insert does not duplicate
    inv = DeltaTable(str(lake / "silver" / "inventory_movement")).to_pyarrow_table(engine="datafusion")
    write_deltalake(str(lake / "silver" / "inventory_movement"), inv.slice(0, 5), mode="append")
    dw.run()
    assert dw.con.execute("SELECT count(*), count(DISTINCT inv_txn_id) FROM dw.fct_inventory_movement").fetchone() \
        == (inv.num_rows, inv.num_rows)


def test_layout_optimize_and_partitioned_export(lake, tmp_path):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    before = counts(dw)
    assert "fct_sales_order_line" in dw.optimize_layout()
    assert counts(dw) == before
    dates = [r[0] for r in dw.con.execute("SELECT order_date FROM dw.fct_sales_order_line").fetchall()]
    assert dates == sorted(dates)                              # physical order = zonemap-friendly order
    paths = dw.export_parquet(str(tmp_path / "export"))
    n = dw.con.execute(f"SELECT count(*) FROM read_parquet('{paths[0]}/*/*.parquet', hive_partitioning = true)").fetchone()[0]
    assert n == dw.con.execute("SELECT count(*) FROM dw.fct_gl_journal_line").fetchone()[0]


def test_gl_not_applicable_vs_unknown(lake, tmp_path):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    na, unk = dw.con.execute("""SELECT count(*) FILTER (WHERE vendor_sk = -2), count(*) FILTER (WHERE vendor_sk = -1)
                                FROM dw.fct_gl_journal_line""").fetchone()
    assert na > 0 and unk == 0          # AR journals have no vendor: "not applicable", not a DQ failure


def test_marts_compute(lake, tmp_path):
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    wc = dw.con.execute("SELECT dso_days, dpo_days, dio_days, cash_conversion_cycle_days FROM mart.working_capital_kpis").fetchone()
    assert all(x is not None for x in wc)
    assert abs(wc[3] - (wc[0] + wc[2] - wc[1])) < 1e-6
    assert dw.con.execute("SELECT count(*) FROM mart.three_way_match_exceptions").fetchone()[0] > 0
    assert dw.con.execute("SELECT count(*) FROM mart.ar_aging_by_customer").fetchone()[0] > 0
    assert dw.con.execute("SELECT count(*) FROM mart.pnl_by_account_month").fetchone()[0] > 0
    _ = pa
