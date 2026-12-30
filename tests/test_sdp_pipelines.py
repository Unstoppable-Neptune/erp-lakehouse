"""Lakeflow Spark Declarative Pipelines: the pipeline files under pipelines/transformations/ executed locally
(tests/sdp_harness.py) and compared with the imperative DuckDB DW built from the same synthetic ERP."""
from __future__ import annotations

import os
import re
import time
from datetime import datetime
from decimal import Decimal

import pytest
from conftest import AS_OF, ROOT
from pyspark.sql import functions as F
from sdp_harness import PIPELINES, ExpectationFailed, Pipeline, SourceSim, files

from erp_lakehouse.dw_model import DIMS, FACTS, hash_expr
from erp_lakehouse.sdp_defs import mart_queries, plan_bronze

# Spark returns timestamps in the Python process's local zone; pin it so literal datetimes compare as written
os.environ["TZ"] = "UTC"
time.tzset()

REG_PATH = str(ROOT / "conf" / "source_registry.yaml")
NEW_TS = datetime(2026, 3, 1)


@pytest.fixture()
def env(spark, erp, bronze, registry):
    src = SourceSim(spark)
    for name, tbl in erp.items():
        src.load(name, bronze[name], tbl.to_pylist(), registry.tables[name].pk)
    catalog: dict = {}
    conf = {"erp.registry_path": REG_PATH, "erp.tier": "all", "erp.as_of_date": AS_OF.isoformat()}

    def make(mode="uc_cdf"):
        b = Pipeline(spark, catalog, files("bronze"), {**conf, "erp.source_mode": mode}, src)
        d = Pipeline(spark, catalog, files("dw"), conf, src)
        return b, d

    def run(b, d):
        b.update()
        d.update()
        return catalog            # every published table of both pipelines (bronze, dw history, silver, dw, marts)

    return {"src": src, "catalog": catalog, "make": make, "run": run}


def rows(df, order):
    return [tuple(r) for r in df.orderBy(*order).collect()]


# ---------------------------------------------------------------------------------------------- static checks

def test_registry_maps_to_declarative_patterns(registry):
    cdf = {p.table: p for p in plan_bronze(registry, None, "uc_cdf")}
    assert len(cdf) == len(registry.tables)
    assert cdf["journal_line"].pattern == "cdf_auto_cdc"
    assert cdf["customer"].pattern == "cdf_auto_cdc" and cdf["customer"].dim.name == "dim_customer"
    assert cdf["inventory_transaction"].pattern == "append_stream"
    assert {p.pattern for p in plan_bronze(registry, None, "jdbc")} == {"snapshot_auto_cdc"}
    high = plan_bronze(registry, "high", "uc_cdf")
    assert {p.table for p in high} == {t for t, s in registry.tables.items() if s.tier.value == "high"}
    # every DW dimension's master table is planned somewhere, so every *_history table has an owner
    assert {d.source for d in DIMS} <= set(cdf)


FORBIDDEN = {r"\bLIVE\.": "LIVE. references", r"apply_changes": "legacy apply_changes",
             r"\.collect\(": ".collect() in a dataset", r"\.count\(\)": ".count() in a dataset",
             r"saveAsTable|\.toTable\(|\.write\b": "explicit writes", r"import \*": "star import",
             r"^import dlt|from dlt": "legacy dlt module"}


@pytest.mark.parametrize("path", sorted(PIPELINES.rglob("*.py")), ids=lambda p: p.name)
def test_pipeline_files_follow_sdp_rules(path):
    code = path.read_text()
    assert "from pyspark import pipelines as dp" in code
    for pat, why in FORBIDDEN.items():
        assert not re.search(pat, code, re.M), f"{path.name}: {why}"


def test_marts_are_the_same_sql_as_the_imperative_dw():
    q = mart_queries()
    assert set(q) == {"erp_mart.ar_aging_by_customer", "erp_mart.otif_by_customer_month",
                      "erp_mart.three_way_match_exceptions", "erp_mart.inventory_onhand",
                      "erp_mart.pnl_by_account_month", "erp_mart.working_capital_kpis"}
    assert not any("erp-demo" in s for s in q.values())


# ---------------------------------------------------------------------------------------------- execution

def test_graph_declares_every_layer(env):
    b, d = env["make"]()
    out = env["run"](b, d)
    names = set(out) | set(env["catalog"])
    for t in ["erp_bronze.journal_line", "erp_bronze.inventory_transaction", "erp_dw.dim_customer_history",
              "erp_silver.o2c_order_line_lifecycle", "erp_dw.fct_gl_journal_line", "erp_mart.working_capital_kpis"]:
        assert t in names, t
    # layout comes from the same specs as the imperative DDL
    fct = d.graph.datasets["erp_dw.fct_sales_order_line"]["kw"]
    assert fct["cluster_by"] == ["order_date", "customer_sk"]
    assert fct["table_properties"]["delta.enableRowTracking"] == "true"
    assert d.graph.datasets["erp_silver.ar_open_items"]["kw"]["replace_where"] == f"as_of_date = DATE'{AS_OF}'"


def test_first_update_matches_imperative_dw(env, lake, tmp_path):
    from dw_duckdb import DuckDW
    b, d = env["make"]()
    out = env["run"](b, d)
    dw = DuckDW(str(tmp_path / "erp_dw.duckdb"), str(lake))
    dw.run()
    for dim in DIMS:
        n = dw.con.execute(f"SELECT count(*) FROM dw.{dim.name}").fetchone()[0]
        assert out[f"erp_dw.{dim.name}"].count() == n, dim.name
    # surrogate keys: the exact expression of the imperative Databricks MERGE (dw_model.hash_expr) on
    # (natural key, valid_from). DuckDB uses its own hash function, so compare against the Databricks rendering.
    expr = hash_expr(["customer_id", "vf"], "databricks", "x").replace("x.", "")
    dc = out["erp_dw.dim_customer"].where("customer_sk NOT IN (-1, -2)").withColumn("vf", F.col("valid_from"))
    assert dc.where(F.col("customer_sk") != F.expr(expr)).count() == 0
    for f in FACTS:
        m = f.measures[0][0]
        sdp = out[f"erp_dw.{f.name}"].agg(F.count(F.lit(1)), F.sum(m)).first()
        imp = dw.con.execute(f"SELECT count(*), sum({m}) FROM dw.{f.name}").fetchone()
        assert sdp[0] == imp[0], f.name
        assert Decimal(str(sdp[1] or 0)) == Decimal(str(imp[1] or 0)), f"{f.name}.{m}"
        for lk in f.lookups:                       # unknown / not-applicable member counts agree too
            sk = f"{lk.role or lk.dim.removeprefix('dim_')}_sk"
            got = {r[0]: r[1] for r in out[f"erp_dw.{f.name}"].where(f"{sk} IN (-1, -2)").groupBy(sk).count().collect()}
            exp = dict(dw.con.execute(f"SELECT {sk}, count(*) FROM dw.{f.name} WHERE {sk} < 0 GROUP BY 1").fetchall())
            assert got == exp, f"{f.name}.{sk}"
    wc = out["erp_mart.working_capital_kpis"].first()
    wc_imp = dw.con.execute("SELECT dso_days, dpo_days, dio_days FROM mart.working_capital_kpis").fetchone()
    assert [round(float(x), 6) for x in (wc.dso_days, wc.dpo_days, wc.dio_days)] == [round(float(x), 6) for x in wc_imp]


def test_rerun_without_source_changes_is_a_noop(env):
    b, d = env["make"]()
    first = dict(env["run"](b, d))
    snap = {k: sorted(map(tuple, v.collect()), key=repr) for k, v in first.items()}
    second = env["run"](b, d)
    for k, v in snap.items():
        assert sorted(map(tuple, second[k].collect()), key=repr) == v, k


def test_scd2_change_delete_and_fact_update_flow_through(env):
    src = env["src"]
    b, d = env["make"]()
    env["run"](b, d)
    src.update("customer", lambda r: r["customer_id"] == 7, segment="PUBLIC_SECTOR", updated_at=NEW_TS)
    src.delete("customer", lambda r: r["customer_id"] == 8)
    src.update("sales_order_line", lambda r: r["sales_order_line_id"] == 1, quantity=Decimal("999.0000"))
    out = env["run"](b, d)
    dim = out["erp_dw.dim_customer"]
    v = rows(dim.where("customer_id = 7").select("segment", "is_current", "valid_from", "valid_to"), ["valid_from"])
    assert len(v) == 2 and v[0][1] is False and v[1] == ("PUBLIC_SECTOR", True, NEW_TS, datetime(9999, 12, 31))
    assert v[0][3] == NEW_TS                                   # old version closed where the new one starts
    assert rows(dim.where("customer_id = 8").select("is_current", "is_deleted"), ["is_current"]) == [(False, True)]
    assert out["erp_bronze.customer"].where("customer_id = 8").count() == 0     # bronze mirrors the source
    fct = out["erp_dw.fct_sales_order_line"]
    assert fct.where("sales_order_line_id = 1").first().quantity == 999
    # point in time: orders before the change keep the old version, orders after it get the new one
    j = (fct.join(dim, "customer_sk").where("customer_id = 7")
         .select((F.col("order_date") < F.lit(NEW_TS.date())).alias("before"), "segment").collect())
    assert j and all((r.segment != "PUBLIC_SECTOR") == r.before for r in j)
    # deleted master: orders dated before the delete still resolve to its (soft-deleted) version; orders dated
    # after it have no valid version -> -1 unknown, the same rule as the imperative MERGE (valid_to = delete time)
    unk = fct.where("customer_sk = -1").select("sales_order_line_id")
    o2c = out["erp_silver.o2c_order_line_lifecycle"]
    assert {r[0] for r in o2c.join(unk, "sales_order_line_id").select("customer_id").distinct().collect()} <= {8}


def test_overwrite_in_one_commit_keeps_rows_and_opens_no_versions(env):
    src = env["src"]
    b, d = env["make"]()
    before = env["run"](b, d)
    n_bronze, n_dim = before["erp_bronze.customer"].count(), before["erp_dw.dim_customer"].count()
    src.overwrite("customer")                                  # delete + insert of every row, same version
    out = env["run"](b, d)
    assert out["erp_bronze.customer"].count() == n_bronze      # insert outranks delete inside the commit
    assert out["erp_dw.dim_customer"].count() == n_dim
    assert out["erp_dw.dim_customer"].where("is_deleted").count() == 0


def test_snapshot_mode_detects_deletes_and_refuses_an_empty_source(env):
    src = env["src"]
    b, d = env["make"]("uc_snapshot")
    env["run"](b, d)
    src.delete("vendor", lambda r: r["vendor_id"] == 3)
    src.update("vendor", lambda r: r["vendor_id"] == 4, vendor_category="LOGISTICS", updated_at=NEW_TS)
    time.sleep(1.1)                                            # next update = next snapshot version (epoch s)
    out = env["run"](b, d)
    assert out["erp_bronze.vendor"].where("vendor_id = 3").count() == 0
    v4 = rows(out["erp_dw.dim_vendor"].where("vendor_id = 4").select("vendor_category", "valid_from"), ["valid_from"])
    assert v4[-1] == ("LOGISTICS", NEW_TS)                     # business time, even from a snapshot source
    assert rows(out["erp_dw.dim_vendor"].where("vendor_id = 3").select("is_deleted"), ["is_deleted"]) == [(True,)]
    src.truncate("payment_terms")
    time.sleep(1.1)
    with pytest.raises(RuntimeError, match="empty"):
        b.update()


def test_replace_where_keeps_history_and_replaces_one_date(env, spark):
    b, d = env["make"]()
    env["run"](b, d)
    d.conf["erp.as_of_date"] = "2026-07-02"
    env["run"](b, d)
    d.conf["erp.as_of_date"] = AS_OF.isoformat()               # re-run the first date: replaced, not duplicated
    out = env["run"](b, d)
    ar = out["erp_silver.ar_open_items"]
    per_date = {r[0].isoformat(): r[1] for r in ar.groupBy("as_of_date").count().collect()}
    assert set(per_date) == {AS_OF.isoformat(), "2026-07-02"}
    assert per_date[AS_OF.isoformat()] == per_date["2026-07-02"]
    assert out["erp_dw.fct_ar_open_item_snapshot"].count() == ar.count()


def test_expectations_drop_bad_keys_and_fail_on_unbalanced_journals(env):
    src = env["src"]
    b, d = env["make"]()
    env["run"](b, d)
    src.update("sales_order_line", lambda r: r["sales_order_line_id"] == 2, sales_order_line_id=None)
    b.update()
    assert b.catalog["erp_bronze.sales_order_line"].where("sales_order_line_id IS NULL").count() == 0
    src.update("journal_line", lambda r: r["journal_line_id"] == 1, debit=Decimal("123456.78"), credit=Decimal("0"))
    b.update()
    with pytest.raises(ExpectationFailed, match="journal_balanced"):
        d.update()
