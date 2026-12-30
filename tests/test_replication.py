"""Offline tests for tools/replicate_to_free_edition.py (no workspace needed)."""
import io
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from replicate_to_free_edition import arrow_stream_to_parquet, rewrite_ddl  # noqa: E402

DDL = """CREATE TABLE `erp-demo`.erp_bronze.customer (
  customer_id INT,
  customer_name STRING)
USING delta
CLUSTER BY (customer_id)
LOCATION 's3://your-lakehouse-bucket/erp_delta_lake/bronze/customer'
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true')"""


def test_rewrite_external_to_managed_and_rename_catalog():
    out = rewrite_ddl(DDL, "erp-demo", "workspace")
    assert out.startswith("CREATE TABLE IF NOT EXISTS `workspace`.erp_bronze.customer")
    assert "LOCATION" not in out and "s3://" not in out
    assert "CLUSTER BY (customer_id)" in out and "enableChangeDataFeed" in out


def test_rewrite_view_and_external_keyword():
    v = rewrite_ddl("CREATE VIEW `erp-demo`.erp_mart.v AS SELECT * FROM `erp-demo`.erp_dw.f", "erp-demo", "workspace")
    assert v == "CREATE OR REPLACE VIEW `workspace`.erp_mart.v AS SELECT * FROM `workspace`.erp_dw.f"
    e = rewrite_ddl("CREATE EXTERNAL TABLE `erp-demo`.s.t (a INT) LOCATION 's3://x'", "erp-demo", "workspace")
    assert e == "CREATE TABLE IF NOT EXISTS `workspace`.s.t (a INT)"


def test_arrow_chunk_to_parquet(tmp_path):
    t = pa.table({"id": [1, 2, 3], "amt": pa.array([1.5, None, 2.0])})
    buf = io.BytesIO()
    with ipc.new_stream(buf, t.schema) as wr:
        wr.write_table(t)
    n = arrow_stream_to_parquet(buf.getvalue(), tmp_path / "p.parquet")
    assert n == 3 and pq.read_table(tmp_path / "p.parquet").equals(t)
