"""Source -> target data QC, generated from the registry and the DW model (no hand-written list to forget).

Check families (each parametrized per table / fact):
  QC-1 completeness   silver/source row count == DW fact row count (per grain, deletes applied)
  QC-2 uniqueness     fact grain and dimension (nk, is_current) are unique
  QC-3 accuracy       sum of every measure in DW == sum in the source dataset (to the cent)
  QC-4 referential    facts pointing at the unknown member (-1) stay under a threshold, per dimension
  QC-5 SCD2 integrity one current row per key, no overlapping validity windows
  QC-6 business       GL debits == credits per posted journal; AR open = invoiced - applied

Backends:
  local (default)          lake fixture (Delta via delta-rs) + DuckDB DW built from it
  databricks (-m databricks) the real UC tables through databricks-sql-connector, configured by env:
                           DATABRICKS_HOST, DATABRICKS_HTTP_PATH, DATABRICKS_TOKEN
"""
from __future__ import annotations

import os

import pytest

from erp_lakehouse.dw_model import DIMS, FACTS

UNKNOWN_MEMBER_MAX_PCT = 1.0


@pytest.fixture(scope="module")
def local_dw(tmp_path_factory, erp, silver):
    from conftest import write_delta
    from dw_duckdb import DuckDW
    root = tmp_path_factory.mktemp("qc_lake")
    for name, tbl in erp.items():
        write_delta(root / "bronze" / name, tbl)
    for name, df in silver.items():
        write_delta(root / "silver" / name, df.toArrow())
    dw = DuckDW(str(root / "erp_dw.duckdb"), str(root))
    dw.run()
    # expose sources to the same SQL engine so every check is one query
    for name, df in silver.items():
        dw.con.register(f"src_{name}", df.toArrow())
    for name, tbl in erp.items():
        dw.con.register(f"src_{name}", tbl)
    return dw.con


def q1(con, sql):
    return con.execute(sql).fetchone()


@pytest.mark.parametrize("fact", FACTS, ids=lambda f: f.name)
def test_qc1_completeness(local_dw, fact):
    src = q1(local_dw, f"SELECT count(*) FROM src_{fact.source}")[0]
    tgt = q1(local_dw, f"SELECT count(*) FROM dw.{fact.name}")[0]
    assert tgt == src, f"{fact.name}: {tgt} rows in DW vs {src} in {fact.source}"


@pytest.mark.parametrize("fact", FACTS, ids=lambda f: f.name)
def test_qc2_fact_grain_unique(local_dw, fact):
    g = ", ".join(fact.grain)
    dup = q1(local_dw, f"SELECT count(*) FROM (SELECT {g} FROM dw.{fact.name} GROUP BY {g} HAVING count(*) > 1)")[0]
    assert dup == 0


@pytest.mark.parametrize("fact", FACTS, ids=lambda f: f.name)
def test_qc3_measures_reconcile(local_dw, fact):
    for m, typ in fact.measures:
        if not typ.startswith("DECIMAL"):
            continue
        s, t = q1(local_dw, f"SELECT (SELECT sum({m}) FROM src_{fact.source}), (SELECT sum({m}) FROM dw.{fact.name})")
        assert (s or 0) == (t or 0), f"{fact.name}.{m}: source {s} vs DW {t}"


@pytest.mark.parametrize("fact", FACTS, ids=lambda f: f.name)
def test_qc4_unknown_members(local_dw, fact):
    total = q1(local_dw, f"SELECT count(*) FROM dw.{fact.name}")[0] or 1
    for lk in fact.lookups:
        col = f"{lk.role or lk.dim.removeprefix('dim_')}_sk"
        unk = q1(local_dw, f"SELECT count(*) FROM dw.{fact.name} WHERE {col} = -1")[0]
        assert unk / total * 100 <= UNKNOWN_MEMBER_MAX_PCT, f"{fact.name}.{col}: {unk} unknown-member rows"


@pytest.mark.parametrize("dim", [d for d in DIMS if d.scd == 2], ids=lambda d: d.name)
def test_qc5_scd2_integrity(local_dw, dim):
    k = ", ".join(dim.nk)
    two_current = q1(local_dw, f"""SELECT count(*) FROM (SELECT {k} FROM dw.{dim.name} WHERE is_current
                                  GROUP BY {k} HAVING count(*) > 1)""")[0]
    on = " AND ".join(f"a.{c} = b.{c}" for c in dim.nk)
    sk = f"{dim.name.removeprefix('dim_')}_sk"
    overlap = q1(local_dw, f"""SELECT count(*) FROM dw.{dim.name} a JOIN dw.{dim.name} b ON {on} AND a.{sk} < b.{sk}
                              WHERE a.valid_from < b.valid_to AND b.valid_from < a.valid_to""")[0]
    assert two_current == 0 and overlap == 0


def test_qc6_gl_balanced(local_dw):
    bad = q1(local_dw, """SELECT count(*) FROM (SELECT l.journal_id FROM src_journal_line l
              JOIN src_journal_header h USING (journal_id) WHERE h.status = 'POSTED'
              GROUP BY l.journal_id HAVING sum(debit) <> sum(credit))""")[0]
    assert bad == 0


def test_qc6_ar_open_equals_invoiced_minus_applied(local_dw):
    diff = q1(local_dw, """SELECT sum(open_amount) - (sum(invoice_amount) - sum(applied_amount))
                           FROM dw.fct_ar_open_item_snapshot""")[0]
    assert diff == 0


# ------------------------------------------------------------------ same checks against Databricks
@pytest.mark.databricks
@pytest.mark.skipif(not os.getenv("DATABRICKS_HOST"), reason="set DATABRICKS_HOST/HTTP_PATH/TOKEN")
@pytest.mark.parametrize("fact", FACTS, ids=lambda f: f.name)
def test_databricks_completeness(fact):
    from databricks import sql
    with sql.connect(server_hostname=os.environ["DATABRICKS_HOST"], http_path=os.environ["DATABRICKS_HTTP_PATH"],
                     access_token=os.environ["DATABRICKS_TOKEN"]) as c, c.cursor() as cur:
        cur.execute(f"SELECT (SELECT count(*) FROM `erp-demo`.erp_silver.{fact.source}), "
                    f"(SELECT count(*) FROM `erp-demo`.erp_dw.{fact.name})")
        s, t = cur.fetchone()
        assert s == t
