"""Shared fixtures: registry, synthetic ERP data, a local Spark session, and a Delta lake on disk
(bronze = synthetic source copy, silver = the real silver builders run on local Spark).

Runs anywhere (laptop, CI, a Claude Code sandbox): plain PySpark for transforms, delta-rs for Delta files,
DuckDB for the DW. On Databricks the same tests run against real tables via `pytest -m databricks`
(see test_source_target_qc.py)."""
from __future__ import annotations

import os
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "duckdb_dw"))

AS_OF = date(2026, 7, 1)
SILVER_TABLES = ["gl_journal_line_enriched", "o2c_order_line_lifecycle", "ar_open_items", "ap_open_items", "p2p_po_line_lifecycle",
                 "inventory_movement"]


@pytest.fixture(scope="session")
def registry():
    from erp_lakehouse.contracts import load_registry
    return load_registry(ROOT / "conf" / "source_registry.yaml")


@pytest.fixture(scope="session")
def erp(registry):
    from synthetic_erp import generate
    return generate(registry)


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("erp-tests")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def bronze(spark, erp):
    """Bronze-like Spark DataFrames (source columns; audit columns are added by ingest.prepare)."""
    return {name: spark.createDataFrame(tbl) for name, tbl in erp.items()}


def build_silver(b, as_of=AS_OF) -> dict:
    from erp_lakehouse import silver as s
    return {
        "gl_journal_line_enriched": s.gl_journal_line_enriched(
            b["journal_header"], b["journal_line"], b["chart_of_accounts"], b["fiscal_period"]),
        "o2c_order_line_lifecycle": s.o2c_order_line_lifecycle(
            b["sales_order_header"], b["sales_order_line"], b["shipment_line"], b["ar_invoice_line"],
            b["ar_invoice_header"]),
        "ar_open_items": s.ar_open_items(b["ar_invoice_header"], b["ar_invoice_line"], b["ar_receipt_application"], as_of),
        "ap_open_items": s.ap_open_items(b["ap_invoice_header"], b["ap_invoice_line"], b["ap_payment_application"], as_of),
        "p2p_po_line_lifecycle": s.p2p_po_line_lifecycle(
            b["purchase_order_header"], b["purchase_order_line"], b["goods_receipt_line"], b["ap_invoice_line"]),
        "inventory_movement": s.inventory_movement(b["inventory_transaction"]),
    }


@pytest.fixture(scope="session")
def silver(bronze):
    return build_silver(bronze)


def write_delta(path, tbl, mode="overwrite"):
    from deltalake import write_deltalake
    write_deltalake(str(path), tbl, mode=mode, configuration={"delta.enableChangeDataFeed": "true"},
                    schema_mode="overwrite" if mode == "overwrite" else None)


@pytest.fixture()
def lake(tmp_path, erp, silver):
    """A fresh lake per test: bronze masters + silver datasets as CDF-enabled Delta tables."""
    for name, tbl in erp.items():
        write_delta(tmp_path / "bronze" / name, tbl)
    for name, df in silver.items():
        write_delta(tmp_path / "silver" / name, df.toArrow())
    return tmp_path
