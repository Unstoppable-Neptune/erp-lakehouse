"""Generate documentation that must never drift from code:
  docs/pipeline_lineage.md   pipeline -> source tables -> target, from the registry, silver lineage and DW model
  docs/er_<product>.mmd      Mermaid ER (star schema) per data product, from dw_model
  docs/physical_design.md    per-table keys on Delta / Redshift / DuckDB, with the rationale

    python tools/render_docs.py
"""
from __future__ import annotations

import ast
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from erp_lakehouse.contracts import load_registry  # noqa: E402
from erp_lakehouse.dw_model import DIM_BY_NAME, DIMS, FACTS, dim_columns, fact_columns, sk_name  # noqa: E402

# silver lineage read without importing pyspark
_src = (ROOT / "src/erp_lakehouse/silver.py").read_text()
_node = next(n for n in ast.parse(_src).body
             if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "SILVER_INPUTS")
SILVER_INPUTS = ast.literal_eval(_node.value)

PRODUCTS = {"record_to_report": "Record to Report", "order_to_cash": "Order to Cash",
            "procure_to_pay": "Procure to Pay", "inventory": "Inventory"}


def mtype(t: str) -> str:
    return "decimal" if t.startswith("DECIMAL") else t.lower()


def er(product: str) -> str:
    facts = [f for f in FACTS if f.product == product]
    dims = []
    for f in facts:
        for lk in f.lookups:
            if lk.dim not in dims:
                dims.append(lk.dim)
    lines = ["erDiagram"]
    for dn in dims:
        d = DIM_BY_NAME[dn]
        cols = dim_columns(d)
        keep = [cols[0]] + [(c, t) for c, t in cols[1:] if c in d.nk] + d.attributes[:3]
        if d.scd == 2:
            keep += [("valid_from", "TIMESTAMP"), ("valid_to", "TIMESTAMP"), ("is_current", "BOOLEAN")]
        lines.append(f"  {dn} {{")
        for c, t in keep:
            tag = " PK" if c == cols[0][0] else (' "natural key"' if c in d.nk else "")
            lines.append(f"    {mtype(t)} {c}{tag}")
        lines.append("  }")
    lines += ["  dim_date {", "    int date_sk PK", "    date date", "    int year", "    int month", "  }"]
    for f in facts:
        lines.append(f"  {f.name} {{")
        sks = {sk_name(lk) for lk in f.lookups}
        dates = [c for c, t in f.attributes if t == "DATE"][:2]
        for c, t in fact_columns(f):  # noqa: B007
            if c in f.grain:
                lines.append(f"    {mtype(t)} {c} PK")
            elif c in sks:
                lines.append(f"    bigint {c} FK")
            elif c in [m for m, _ in f.measures][:4] or c in dates:
                lines.append(f"    {mtype(t)} {c}")
        lines.append("  }")
        for lk in f.lookups:
            lines.append(f'  {lk.dim} ||--o{{ {f.name} : "{sk_name(lk)}"')
        role_date = f.snapshot_col or (dates[0] if dates else None)
        if role_date:
            lines.append(f'  dim_date ||--o{{ {f.name} : "{role_date} = date"')
    return "\n".join(lines) + "\n"


def lineage(reg) -> str:
    rows = ["| Pipeline | Job · notebook | Schedule | Source tables | Target | Load pattern |",
            "|---|---|---|---|---|---|"]
    for tier in ("high", "moderate", "low"):
        by_mode = defaultdict(list)
        for n, t in reg.by_tier(tier).items():
            by_mode[t.load_mode.value].append(n)
        for mode, names in by_mode.items():
            rows.append(f"| Bronze · {tier} | `erp_bronze_{tier}` · 03 | {reg.tiers[tier].schedule} | "
                        f"{', '.join(names)} | `erp_bronze.<same name>` | {mode} |")
    rows.append("| GL full load (existing) | `erp_bronze_low` task 1 · 02 | daily | journal_header, journal_line, "
                "chart_of_accounts, fiscal_period | bronze + `gl_journal_line_enriched` + P&L gold | full snapshot, "
                "hash MERGE (retire once 03 covers GL) |")
    for s, ins in SILVER_INPUTS.items():
        how = {"gl_journal_line_enriched": "overwrite by notebook 02 (pure twin in silver.py)",
               "o2c_order_line_lifecycle": "MERGE of order lines touched since last run (CDF keys)",
               "ar_open_items": "INSERT ... REPLACE WHERE as_of_date", "ap_open_items": "INSERT ... REPLACE WHERE as_of_date",
               "p2p_po_line_lifecycle": "MERGE by po_line_id", "inventory_movement": "insert-only MERGE"}[s]
        rows.append(f"| Silver · {s} | `erp_silver_dw` · 04 | hourly | {', '.join(ins)} | `erp_silver.{s}` | {how} |")
    for d in DIMS:
        rows.append(f"| DW dim · {d.name} | `erp_silver_dw` · 05 | hourly | bronze.{d.source} | `erp_dw.{d.name}` | "
                    + ("SCD2 close-and-insert + fact re-key |" if d.scd == 2 else "SCD1 upsert |"))
    for f in FACTS:
        rows.append(f"| DW fact · {f.name} | `erp_silver_dw` · 05 | hourly | silver.{f.source} + dims | "
                    f"`erp_dw.{f.name}` | {f.load} |")
    rows.append("| Marts | `erp_silver_dw` · 05 | hourly | DW facts + dims | `erp_mart.*` | materialized views |")
    rows.append("| Redshift DW (option) | COPY + sql/redshift | hourly | `_dw_stage` Parquet | Redshift `dw.*` | "
                "change-only temp table, DELETE+INSERT / SCD2 UPDATE+INSERT |")
    rows.append("| DuckDB DW | `duckdb_dw/dw_duckdb.py` | on demand / hourly | bronze masters + silver (Delta on S3) | "
                "`.duckdb` / DuckLake | one transaction per entity |")
    return "\n".join(rows) + "\n"


def physical() -> str:
    rows = ["| Table | Delta CLUSTER BY | Redshift DISTSTYLE (DISTKEY) | Redshift SORTKEY | DuckDB load order | Why |",
            "|---|---|---|---|---|---|"]
    for spec in list(FACTS) + list(DIMS):
        p = spec.physical if hasattr(spec, "load") else spec.phys()
        dist = p.rs_diststyle + (f" ({p.rs_distkey})" if p.rs_distkey else "")
        rows.append(f"| {spec.name} | {', '.join(p.delta_cluster)} | {dist} | {p.rs_sortstyle.lower()} "
                    f"({', '.join(p.rs_sortkey)}) | {', '.join(p.duckdb_order)} | {p.rationale} |")
    return "\n".join(rows) + "\n"


if __name__ == "__main__":
    out = ROOT / "docs"
    out.mkdir(exist_ok=True)
    reg = load_registry(ROOT / "conf/source_registry.yaml")
    (out / "pipeline_lineage.md").write_text("# Pipelines and source tables (generated)\n\n" + lineage(reg))
    (out / "physical_design.md").write_text("# Physical design per table (generated)\n\n" + physical())
    for p in PRODUCTS:
        (out / f"er_{p}.mmd").write_text(er(p))
    print("docs written:", sorted(x.name for x in out.iterdir()))
