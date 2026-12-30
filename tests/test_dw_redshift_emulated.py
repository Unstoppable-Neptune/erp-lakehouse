"""Redshift rendering, executed. Redshift is not available in CI, so the Redshift-dialect load statements
(change-only temp tables, UPDATE...FROM, DELETE...USING, SCD2 close-then-insert, fact re-key) run on DuckDB with
two shims: FNV_HASH and GETDATE as macros, and DISTSTYLE/SORTKEY clauses stripped from the DDL (they change
layout, not results). The warehouse must end up identical to the DuckDB-dialect one, row for row (surrogate key
values differ only because the hash functions differ)."""
import re

from deltalake import DeltaTable

from dw_duckdb import DuckDW
from erp_lakehouse.dw_model import DIMS, FACTS, DimSpec, ddl, dim_date_sql, dim_load_sql, fact_load_sql, \
    unknown_member_sql


class RedshiftOnDuck(DuckDW):
    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.con.execute("CREATE OR REPLACE MACRO fnv_hash(v, seed := 0) AS CAST(hash(v, seed) >> 1 AS BIGINT)")
        self.con.execute("CREATE OR REPLACE MACRO getdate() AS CAST(current_timestamp AS TIMESTAMP)")

    def ddl_statements(self):
        strip = lambda s: re.sub(r"\)\s*DISTSTYLE .*$", ")", s, flags=re.S)  # noqa: E731
        return ([strip(s) for s in ddl("redshift")] + [s for d in DIMS for s in unknown_member_sql(d, "redshift")]
                + [dim_date_sql("duckdb")])

    def entity_statements(self, spec, bid):
        return dim_load_sql(spec, "redshift", bid) if isinstance(spec, DimSpec) else fact_load_sql(spec, "redshift", bid)


def snapshot(dw):
    """Business content of the DW without surrogate-key values."""
    out = {}
    for d in DIMS:
        cols = d.nk + [c for c, _ in d.attributes] + (["valid_from", "valid_to", "is_current"] if d.scd == 2 else []) + ["is_deleted"]
        out[d.name] = sorted(map(str, dw.con.execute(f"SELECT {', '.join(cols)} FROM dw.{d.name}").fetchall()))
    for f in FACTS:
        cols = f.grain + [c for c, _ in f.measures + f.attributes]
        out[f.name] = sorted(map(str, dw.con.execute(f"SELECT {', '.join(cols)} FROM dw.{f.name}").fetchall()))
    return out


def as_of_segments(dw):
    return sorted(dw.con.execute("""SELECT f.sales_order_line_id, c.segment FROM dw.fct_sales_order_line f
                                    JOIN dw.dim_customer c ON c.customer_sk = f.customer_sk""").fetchall())


def test_redshift_rendering_matches_duckdb(lake, tmp_path):
    native, rs = DuckDW(str(tmp_path / "a.duckdb"), str(lake)), RedshiftOnDuck(str(tmp_path / "b.duckdb"), str(lake))
    native.run()
    rs.run()
    assert snapshot(rs) == snapshot(native)
    # change master data and a fact, then reload both
    DeltaTable(str(lake / "bronze" / "customer")).update(
        predicate="customer_id = 7", updates={"segment": "'PUBLIC_SECTOR'",
                                              "updated_at": "CAST('2026-03-01 00:00:00' AS TIMESTAMP)"})
    DeltaTable(str(lake / "bronze" / "customer")).delete("customer_id = 8")
    DeltaTable(str(lake / "silver" / "o2c_order_line_lifecycle")).update(
        predicate="sales_order_line_id = 1", updates={"quantity": "CAST(999 AS DECIMAL(18,4))"})
    native.run()
    rs.run()
    assert snapshot(rs) == snapshot(native)
    assert as_of_segments(rs) == as_of_segments(native)          # SCD2 re-key identical
    # crash replay on the Redshift path: rewind every watermark one version and reload
    snap = snapshot(rs)
    rs.con.execute("UPDATE etl.watermark SET last_version = last_version - 1 WHERE last_version > 0")
    rs.run()
    assert snapshot(rs) == snap
