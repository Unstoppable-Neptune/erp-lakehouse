"""DuckDB data warehouse over the S3 Delta lake: idempotent, version-watermarked, transactional.

    lake (S3 Delta: bronze masters, silver datasets)
        |  delta-rs: Change Data Feed since etl.watermark.last_version   (full snapshot on first load)
        v
    stg.<entity>   latest change per key, _op = upsert | delete
        |  MERGE (dims: SCD1 / SCD2, facts: merge / insert_only / snapshot_replace)   -- rendered by dw_model.py
        v
    dw.<entity>  -->  mart.<views>

Every entity loads in ONE DuckDB transaction: staging + MERGE + watermark update commit together or not at
all. That is stronger than the Databricks variant (which commits the watermark after the MERGE and relies on
hash-guarded MERGEs to make a replay harmless): here a crash can never leave data and watermark out of step.

Where DuckDB fits: a single-node DW for departmental marts, dev/test, CI, or a cheap serving copy of gold
(< ~1 TB working set). The .duckdb file lives on local NVMe/EBS; for an S3-native multi-user DuckDB DW use
DuckLake (catalog in Postgres, data as Parquet on S3) or MotherDuck -- the SQL here is unchanged.

Usage:  python duckdb_dw/dw_duckdb.py --db erp_dw.duckdb --lake s3://your-lakehouse-bucket/erp_delta_lake
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import time
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from erp_lakehouse.dw_model import (DIMS, FACTS, DimSpec, FactSpec, ddl, dim_date_sql,  # noqa: E402
                                    dim_load_sql, fact_load_sql, marts_sql, unknown_member_sql)

D = "duckdb"     # the dialect a subclass may change (tests run the Redshift rendering on DuckDB)
_ENGINE_ARG = "engine" in DeltaTable.to_pyarrow_table.__code__.co_varnames


class DuckDW:
    def __init__(self, db_path: str, lake_root: str, storage_options: dict | None = None,
                 threads: int | None = None, memory_limit: str | None = None):
        if Path(db_path).stem in ("stg", "dw", "mart", "etl"):
            raise ValueError("name the .duckdb file differently from its schemas (stg/dw/mart/etl): "
                             "DuckDB uses the file stem as the catalog name, which makes `dw.x` ambiguous")
        self.lake = lake_root.rstrip("/")
        self.storage_options = storage_options or {}
        self.con = duckdb.connect(db_path)
        # [OPT-49] DuckDB resources: one process uses every core by default; cap memory so large MERGEs
        #          spill to disk (temp_directory) instead of failing, and keep insertion order off for
        #          faster parallel inserts (row order inside a table carries no meaning in a DW).
        if threads:
            self.con.execute(f"SET threads = {int(threads)}")
        if memory_limit:
            self.con.execute(f"SET memory_limit = '{memory_limit}'")
        self.con.execute("SET preserve_insertion_order = false")
        self.has_delta_ext = self._try_delta_extension()

    # ------------------------------------------------------------------ setup

    def _try_delta_extension(self) -> bool:
        """Native delta_scan (Delta Kernel) when the extension can be installed; else delta-rs + Arrow."""
        try:
            self.con.execute("INSTALL delta; LOAD delta;")
            if self.lake.startswith("s3://"):
                self.con.execute("INSTALL httpfs; LOAD httpfs; CREATE OR REPLACE SECRET s3 (TYPE s3, PROVIDER credential_chain)")
            return True
        except Exception:
            return False

    def setup(self):
        for s in ("stg", "dw", "mart", "etl"):
            self.con.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS etl.watermark (
              entity VARCHAR PRIMARY KEY, source_path VARCHAR, last_version BIGINT,
              batch_id VARCHAR, rows_staged BIGINT, loaded_at TIMESTAMP)""")
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS etl.load_log (
              entity VARCHAR, batch_id VARCHAR, from_version BIGINT, to_version BIGINT, mode VARCHAR,
              rows_staged BIGINT, status VARCHAR, seconds DOUBLE, message VARCHAR, logged_at TIMESTAMP)""")
        for stmt in self.ddl_statements():
            self.con.execute(stmt)

    def ddl_statements(self) -> list[str]:
        return ddl(D) + [s for dim in DIMS for s in unknown_member_sql(dim, D)] + [dim_date_sql(D)]

    def entity_statements(self, spec, bid: str) -> list[str]:
        # dimension change + re-keying of the facts it affects: one atomic unit
        return dim_load_sql(spec, D, bid) if isinstance(spec, DimSpec) else fact_load_sql(spec, D, bid)

    # ------------------------------------------------------------------ extract

    def _path(self, layer: str, table: str) -> str:
        return f"{self.lake}/{layer}/{table}"

    def read_changes(self, path: str, since: int | None) -> tuple[pa.Table | None, int, str]:
        """Rows to apply since `since` (exclusive) and the version they bring the entity to.

        [OPT-50] Version watermark + Change Data Feed: the watermark is the Delta COMMIT VERSION, not a
                 timestamp. Versions are gap-free and totally ordered, so there is no clock skew, no
                 lookback, and replaying [since+1, v] yields exactly the same rows every time (idempotent).
                 Only the _change_data files of those commits are read, not the table.
        """
        dt = DeltaTable(path, storage_options=self.storage_options)
        v = dt.version()
        if since is not None and since >= v:
            return None, v, "noop"
        if since is None:
            if self.has_delta_ext:
                # [OPT-51] delta_scan pushes projection and filters into the Parquet reads (Delta Kernel)
                tbl = self.con.execute(f"SELECT * FROM delta_scan('{path}')").arrow()
            else:
                tbl = dt.to_pyarrow_table(engine="datafusion") if _ENGINE_ARG else dt.to_pyarrow_table()
            tbl = tbl.append_column("_op", pa.array(["upsert"] * tbl.num_rows, pa.string()))
            return tbl, v, "full"
        reader = dt.load_cdf(starting_version=since + 1, ending_version=v)
        cdf = pa.table(reader.read_all() if hasattr(reader, "read_all") else reader)
        return cdf, v, "cdf"

    def stage(self, name: str, tbl: pa.Table, keys: list[str], mode: str) -> int:
        """stg.<name> = one row per key: its latest change. update_preimage rows are dropped; a key whose
        latest change is a delete is staged with _op = 'delete'. Within ONE commit a key can have both a
        delete and an insert (an overwrite or a REPLACE WHERE rewrites it): the row still exists, so the
        insert wins."""
        self.con.register("_src", tbl)
        if mode == "cdf":
            k = ", ".join(keys)
            self.con.execute(f"""
                CREATE OR REPLACE TABLE stg.{name} AS
                SELECT * EXCLUDE (_change_type, _commit_version, _commit_timestamp, _rn),
                       CAST(_commit_timestamp AS TIMESTAMP) AS _change_ts,   -- deterministic time of the change
                       CASE WHEN _change_type = 'delete' THEN 'delete' ELSE 'upsert' END AS _op
                FROM (SELECT *, row_number() OVER (PARTITION BY {k}
                        ORDER BY _commit_version DESC, CASE _change_type WHEN 'delete' THEN 1 ELSE 0 END) AS _rn
                      FROM _src WHERE _change_type <> 'update_preimage')
                WHERE _rn = 1""")
        else:
            self.con.execute(f"CREATE OR REPLACE TABLE stg.{name} AS SELECT *, CAST(NULL AS TIMESTAMP) AS _change_ts FROM _src")
        self.con.unregister("_src")
        return self.con.execute(f"SELECT count(*) FROM stg.{name}").fetchone()[0]

    # ------------------------------------------------------------------ load one entity

    def load_entity(self, spec: DimSpec | FactSpec, layer: str, keys: list[str]) -> dict:
        name, path = spec.name, self._path(layer, spec.source)
        t0 = time.time()
        row = self.con.execute("SELECT last_version FROM etl.watermark WHERE entity = ?", [name]).fetchone()
        since = row[0] if row else None
        tbl, to_v, mode = self.read_changes(path, since)
        bid = hashlib.sha1(f"{name}|{since}|{to_v}".encode()).hexdigest()[:16]
        if tbl is None:
            return {"entity": name, "mode": "noop", "rows_staged": 0, "from": since, "to": to_v}
        self.con.execute("BEGIN TRANSACTION")
        try:
            n = self.stage(name, tbl, keys, mode)
            for s in self.entity_statements(spec, bid):
                self.con.execute(s)
            self.con.execute("""
                INSERT INTO etl.watermark VALUES (?, ?, ?, ?, ?, now())
                ON CONFLICT (entity) DO UPDATE SET last_version = excluded.last_version, batch_id = excluded.batch_id,
                  rows_staged = excluded.rows_staged, loaded_at = excluded.loaded_at""",
                             [name, path, to_v, bid, n])
            self.con.execute("INSERT INTO etl.load_log VALUES (?, ?, ?, ?, ?, ?, 'SUCCESS', ?, NULL, now())",
                             [name, bid, since, to_v, mode, n, time.time() - t0])
            self.con.execute("COMMIT")      # data + watermark become visible together
        except Exception as e:
            self.con.execute("ROLLBACK")    # nothing changed: the next run retries the same window
            self.con.execute("INSERT INTO etl.load_log VALUES (?, ?, ?, ?, ?, NULL, 'FAILED', ?, ?, now())",
                             [name, bid, since, to_v, mode, time.time() - t0, str(e)[:2000]])
            raise
        return {"entity": name, "mode": mode, "rows_staged": n, "from": since, "to": to_v, "batch_id": bid}

    # ------------------------------------------------------------------ physical layout (DuckDB's "sort keys")

    def optimize_layout(self, min_rows: int = 0) -> list[str]:
        """[OPT-52] DuckDB has no sort or distribution keys. Its equivalent of a Redshift sort key is the ORDER
        in which rows sit in 122,880-row groups: every column gets a min/max zonemap per row group, and filters
        skip row groups whose range can't match. Inserts already arrive ordered (fact_load_sql); MERGE-updated
        tables drift, so this rewrites a table in its Physical.duckdb_order -- the analogue of Redshift VACUUM
        SORT / Delta OPTIMIZE. Distribution keys have no meaning on one node. ART indexes / PRIMARY KEYs are
        deliberately absent on DW tables: they slow bulk loads and consume memory; zonemaps need neither."""
        done = []
        for spec in list(DIMS) + list(FACTS):
            p = spec.phys() if isinstance(spec, DimSpec) else spec.physical
            n = self.con.execute(f"SELECT count(*) FROM dw.{spec.name}").fetchone()[0]
            if not p.duckdb_order or n < min_rows:
                continue
            self.con.execute("BEGIN TRANSACTION")
            self.con.execute(f"CREATE OR REPLACE TABLE dw.{spec.name} AS SELECT * FROM dw.{spec.name} "
                             f"ORDER BY {', '.join(p.duckdb_order)}")
            self.con.execute("COMMIT")
            done.append(spec.name)
        return done

    def export_parquet(self, target_root: str, partition: dict[str, str] | None = None) -> list[str]:
        """[OPT-56] Serve the DW back to the lake (Athena, Redshift Spectrum/COPY, Spark, other DuckDBs) as Hive-
        partitioned, sorted Parquet: partition pruning on the date + row-group min/max pruning on the sort keys,
        the file-format equivalent of PARTITION BY + compound SORTKEY."""
        partition = partition or {"fct_gl_journal_line": "year(journal_date)", "fct_sales_order_line": "year(order_date)",
                                  "fct_inventory_movement": "year(txn_day)", "fct_po_line": "year(po_date)"}
        if "://" not in target_root:
            Path(target_root).mkdir(parents=True, exist_ok=True)
        out = []
        for f in FACTS:
            part = partition.get(f.name)
            sel = f"SELECT *{f', {part} AS part_year' if part else ''} FROM dw.{f.name} ORDER BY {', '.join(f.physical.duckdb_order)}"
            opts = "FORMAT parquet, OVERWRITE_OR_IGNORE" + (", PARTITION_BY (part_year)" if part else "")
            path = f"{target_root.rstrip('/')}/{f.name}" + ("" if part else ".parquet")
            self.con.execute(f"COPY ({sel}) TO '{path}' ({opts})")
            out.append(path)
        return out

    def run(self) -> list[dict]:
        """Dimensions before facts (facts resolve surrogate keys against the dims just loaded)."""
        self.setup()
        out = [self.load_entity(d, "bronze", d.nk) for d in DIMS]
        out += [self.load_entity(f, "silver", f.grain) for f in FACTS]
        for v in marts_sql(D):
            self.con.execute(v)
        return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="erp_dw.duckdb")
    ap.add_argument("--lake", required=True)
    ap.add_argument("--memory-limit", default=None)
    a = ap.parse_args()
    for r in DuckDW(a.db, a.lake, memory_limit=a.memory_limit).run():
        print(r)


if __name__ == "__main__":
    main()
