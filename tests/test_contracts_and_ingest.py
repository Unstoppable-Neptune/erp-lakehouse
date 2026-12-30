"""Registry contracts and the pure parts of bronze ingestion (window predicates, MERGE builder, prepare)."""
import pytest
from pydantic import ValidationError

from erp_lakehouse.contracts import RunRequest, Tier, load_registry
from erp_lakehouse.ingest import batch_id, incremental_predicate, merge_sql


def test_registry_valid_and_complete(registry):
    assert len(registry.tables) >= 30
    # every tier has tables and every data product is fed by at least one table
    for tier in Tier:
        assert registry.by_tier(tier), tier
    fed = {p for t in registry.tables.values() for p in t.data_products}
    assert fed == set(registry.data_products)


def test_registry_rejects_bad_entries(tmp_path):
    bad = """
defaults: {}
tiers: {low: {schedule: x, max_parallel_tables: 1, jdbc_partitions: 1, compute: c}}
data_products: {p: {description: d, owner: o}}
tables:
  t: {tier: low, load_mode: incremental_watermark, pk: [id], columns: "id INT, v STRING", data_products: [p]}
"""
    f = tmp_path / "r.yaml"
    f.write_text(bad)
    with pytest.raises(ValidationError, match="needs watermark_column"):
        load_registry(f)


def test_run_request_forbids_unknown_fields():
    with pytest.raises(ValidationError):
        RunRequest(tier="high", tablez=["x"])


def test_incremental_predicate_lookback(registry):
    jl = registry.tables["journal_line"]
    assert incremental_predicate(jl, None, 120) is None                       # first run = full read
    p = incremental_predicate(jl, "2026-12-04 10:00:00", 120)
    assert p == "updated_at >= TIMESTAMP '2026-12-04 08:00:00'"               # 2h lookback
    it = registry.tables["inventory_transaction"]                              # append-only: strictly >
    assert incremental_predicate(it, "1500", 120) == "inv_txn_id > 1500"
    assert incremental_predicate(registry.tables["customer"], "x", 120) is None  # snapshot: always full


def test_merge_sql_by_mode(registry):
    full = merge_sql(registry.tables["customer"], "b.customer", "s", delete_missing=True)
    assert "NOT MATCHED BY SOURCE THEN DELETE" in full and "_row_hash <> s._row_hash" in full
    inc = merge_sql(registry.tables["journal_line"], "b.jl", "s", delete_missing=False, key_range=(10, 20))
    assert "BETWEEN 10 AND 20" in inc and "BY SOURCE" not in inc
    app = merge_sql(registry.tables["inventory_transaction"], "b.it", "s", delete_missing=False)
    assert "WHEN MATCHED" not in app and "WHEN NOT MATCHED THEN INSERT" in app


def test_batch_id_deterministic():
    assert batch_id("t", "a", "p") == batch_id("t", "a", "p") != batch_id("t", "b", "p")


def test_prepare_hash_ignores_updated_at_and_dedupes(spark, registry, bronze):
    from pyspark.sql import functions as F

    from erp_lakehouse.ingest import prepare
    spec = registry.tables["customer"]
    df = bronze["customer"]
    touched = df.where("customer_id = 1").withColumn("updated_at", F.current_timestamp())   # ERP "touch"
    p = prepare(df.unionByName(touched), spec, "test", "b1")
    assert p.count() == df.count()                                     # deduped by pk
    h = {r.customer_id: r._row_hash for r in prepare(df, spec, "t", "b").collect()}
    h2 = {r.customer_id: r._row_hash for r in prepare(touched, spec, "t", "b").collect()}
    assert h[1] == h2[1]                                               # touch alone = no change
