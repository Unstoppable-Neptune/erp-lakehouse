"""Replicate Unity Catalog schemas (DDL + data) from a source Databricks workspace to a Databricks Free Edition
workspace, through your laptop. Works where Delta Sharing does not: Free Edition only needs to accept uploads to a
Volume, and both sides are reached with ordinary workspace APIs (no outbound internet needed from Free Edition).

    source SQL warehouse --SELECT * (Arrow chunks, presigned links)--> local Parquet
        --> Files API upload --> /Volumes/<tgt_catalog>/<schema>/_replication/<table>/
        --> target SQL warehouse: CREATE TABLE (rewritten DDL) + COPY INTO (idempotent: re-runs skip loaded files)

Setup (once): two CLI profiles in ~/.databrickscfg, e.g. [corp] and [free], each with host + token, and the
SQL warehouse id of each side (Free Edition has exactly one, 2X-Small).

    python tools/replicate_to_free_edition.py --src-profile corp --src-warehouse <id> \
        --dst-profile free --dst-warehouse <id> --src-catalog erp-demo --dst-catalog workspace \
        --schemas erp_bronze erp_silver erp_dw --row-limit 200000           # sample, stays inside free quotas
    ... --schema-only                                                      # DDL only, no data
    ... --synthetic conf/source_registry.yaml                              # registry tables get synthetic rows

What changes on the way: EXTERNAL tables become MANAGED (Free Edition has no external locations / custom storage),
the catalog name is rewritten, views are created after tables, and everything else in the DDL is kept.
"""
from __future__ import annotations

import argparse
import io
import re
import sys
import time
import urllib.request
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

STAGE_VOLUME = "_replication"


# ------------------------------------------------------------------ pure helpers (unit-tested)

def q(*parts: str) -> str:
    return ".".join(f"`{p}`" for p in parts)


def rewrite_ddl(ddl: str, src_catalog: str, dst_catalog: str) -> str:
    """SHOW CREATE TABLE output -> DDL that runs on Free Edition.
    * catalog renamed (quoted or bare), * LOCATION dropped (external -> managed), * idempotent CREATE."""
    out = ddl.strip().rstrip(";")
    for pat in (f"`{src_catalog}`.", f"{src_catalog}."):
        out = out.replace(pat, f"`{dst_catalog}`.")
    out = re.sub(r"\n?\s*LOCATION\s+'[^']*'", "", out, flags=re.I)
    out = re.sub(r"^CREATE\s+(EXTERNAL\s+)?TABLE\s+(?!IF NOT EXISTS)", "CREATE TABLE IF NOT EXISTS ", out, flags=re.I)
    out = re.sub(r"^CREATE\s+VIEW\s+", "CREATE OR REPLACE VIEW ", out, flags=re.I)
    return out


def arrow_stream_to_parquet(stream_bytes: bytes, path: Path) -> int:
    """One ARROW_STREAM result chunk -> one Parquet file. Returns rows written."""
    table = ipc.open_stream(io.BytesIO(stream_bytes)).read_all()
    pq.write_table(table, path, compression="zstd")
    return table.num_rows


# ------------------------------------------------------------------ SQL over the Statement Execution API

def run_sql(w, warehouse: str, stmt: str, **kw):
    from databricks.sdk.service.sql import StatementState
    r = w.statement_execution.execute_statement(statement=stmt, warehouse_id=warehouse, wait_timeout="50s", **kw)
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{r.status.state}: {r.status.error.message if r.status.error else ''}\n{stmt[:300]}")
    return r


def rows(w, warehouse, stmt):
    r = run_sql(w, warehouse, stmt)
    return (r.result.data_array or []) if r.result else []


def list_objects(w, wh, catalog, schema):
    return rows(w, wh, f"SELECT table_name, table_type FROM {q(catalog)}.information_schema.tables "
                       f"WHERE table_schema = '{schema}' ORDER BY table_type, table_name")


def export_table(w, wh, fqn: str, out_dir: Path, row_limit: int | None) -> int:
    """SELECT * in Arrow chunks via presigned links (no size limit from INLINE results), one Parquet per chunk."""
    from databricks.sdk.service.sql import Disposition, Format
    out_dir.mkdir(parents=True, exist_ok=True)
    stmt = f"SELECT * FROM {fqn}" + (f" LIMIT {row_limit}" if row_limit else "")
    r = run_sql(w, wh, stmt, disposition=Disposition.EXTERNAL_LINKS, format=Format.ARROW_STREAM)
    total, chunk = 0, r.result
    i = 0
    while chunk is not None:
        for link in chunk.external_links or []:
            with urllib.request.urlopen(link.external_link) as resp:     # presigned: no auth header
                total += arrow_stream_to_parquet(resp.read(), out_dir / f"part-{i:05d}.parquet")
            i += 1
        nxt = chunk.next_chunk_index
        chunk = w.statement_execution.get_statement_result_chunk_n(r.statement_id, nxt) if nxt is not None else None
    return total


def upload_dir(w, local: Path, volume_dir: str):
    for f in sorted(local.glob("*.parquet")):
        with open(f, "rb") as fh:
            w.files.upload(f"{volume_dir}/{f.name}", fh, overwrite=True)


# ------------------------------------------------------------------ main

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src-profile", required=True)
    ap.add_argument("--src-warehouse", required=True)
    ap.add_argument("--dst-profile", required=True)
    ap.add_argument("--dst-warehouse", required=True)
    ap.add_argument("--src-catalog", required=True)
    ap.add_argument("--dst-catalog", default="workspace", help="Free Edition's default catalog is `workspace`")
    ap.add_argument("--schemas", nargs="+", required=True)
    ap.add_argument("--row-limit", type=int, default=None, help="copy a sample per table")
    ap.add_argument("--schema-only", action="store_true")
    ap.add_argument("--synthetic", help="registry YAML: tables it defines get synthetic rows instead of real data")
    ap.add_argument("--work-dir", default=".replication")
    a = ap.parse_args()

    from databricks.sdk import WorkspaceClient
    src, dst = WorkspaceClient(profile=a.src_profile), WorkspaceClient(profile=a.dst_profile)
    synthetic = {}
    if a.synthetic:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
        from erp_lakehouse.contracts import load_registry
        from synthetic_erp import generate
        synthetic = generate(load_registry(a.synthetic))

    try:
        run_sql(dst, a.dst_warehouse, f"CREATE CATALOG IF NOT EXISTS {q(a.dst_catalog)}")
    except RuntimeError as e:
        print(f"! cannot create catalog {a.dst_catalog} ({str(e)[:120]}); use --dst-catalog workspace")
        raise

    for schema in a.schemas:
        run_sql(dst, a.dst_warehouse, f"CREATE SCHEMA IF NOT EXISTS {q(a.dst_catalog, schema)}")
        run_sql(dst, a.dst_warehouse, f"CREATE VOLUME IF NOT EXISTS {q(a.dst_catalog, schema, STAGE_VOLUME)}")
        objs = list_objects(src, a.src_warehouse, a.src_catalog, schema)
        tables = [n for n, t in objs if t != "VIEW" and not n.startswith("_")]   # skip staging tables (_stg_*)
        views = [n for n, t in objs if t == "VIEW"]
        print(f"== {schema}: {len(tables)} tables, {len(views)} views")
        for name in tables + views:                     # tables first: views depend on them
            ddl = rows(src, a.src_warehouse, f"SHOW CREATE TABLE {q(a.src_catalog, schema, name)}")[0][0]
            run_sql(dst, a.dst_warehouse, rewrite_ddl(ddl, a.src_catalog, a.dst_catalog))
            if a.schema_only or name in views:
                print(f"   ddl   {name}")
                continue
            local = Path(a.work_dir) / schema / name
            if name in synthetic:
                local.mkdir(parents=True, exist_ok=True)
                pq.write_table(synthetic[name], local / "part-00000.parquet")
                n, how = synthetic[name].num_rows, "synthetic"
            else:
                n, how = export_table(src, a.src_warehouse, q(a.src_catalog, schema, name), local, a.row_limit), "copied"
            vol_dir = f"/Volumes/{a.dst_catalog}/{schema}/{STAGE_VOLUME}/{name}"
            upload_dir(dst, local, vol_dir)
            # COPY INTO: maps columns by name and records loaded files -> re-running never duplicates rows
            run_sql(dst, a.dst_warehouse, f"COPY INTO {q(a.dst_catalog, schema, name)} FROM '{vol_dir}' "
                                          f"FILEFORMAT = PARQUET COPY_OPTIONS ('mergeSchema' = 'false')")
            print(f"   {how:9s} {name}: {n:,} rows")
    print("done. Drop the staging volumes when satisfied: DROP VOLUME <catalog>.<schema>._replication")


if __name__ == "__main__":
    _ = pa
    main()
