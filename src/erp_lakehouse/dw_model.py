"""Dimensional model, defined ONCE, rendered to three SQL dialects: Databricks SQL, DuckDB and Amazon Redshift.

Why model-as-code: the bus matrix (which fact uses which conformed dimension) AND the physical design (how each
table is laid out on each engine) are data. Rendering every warehouse from them keeps Databricks, Redshift and
DuckDB identical in tables, keys and SCD rules, and lets an agent add a dimension by adding one entry here.

Logical load pattern (all engines, idempotent, watermark = source Delta commit version):

    source Delta table --CDF since last version--> stg.<entity> (latest change per key, _op upsert/delete)
        --> load into dw.<entity> (hash-guarded) --> watermark := version read

Physical design, one decision per table, mapped per engine (see `Physical`):

    concept                     Delta (Databricks)             Redshift                         DuckDB
    --------------------------  -----------------------------  -------------------------------  ------------------------------
    co-locate join partners     n/a (no persistent bucketing;  DISTSTYLE KEY on the shared key  n/a (single node)
                                broadcast/AQE at query time)   + DISTSTYLE ALL small dims
    skip data on filters        liquid CLUSTER BY (Hilbert =   COMPOUND SORTKEY (date first)    ORDER BY on load -> zonemaps
                                multi-column, "interleaved")   INTERLEAVED only for non-        per 122,880-row group;
                                or PARTITIONED BY + ZORDER     monotonic multi-filter tables    periodic re-sort after MERGEs
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

Dialect = Literal["databricks", "duckdb", "redshift"]
HIGH_DATE = "9999-12-31 00:00:00"
LOW_DATE = "1900-01-01 00:00:00"
UNKNOWN_SK, NA_SK = -1, -2


class Physical(BaseModel):
    """Per-table layout. One intent ("rows are read by date, then joined by customer"), three engines."""
    delta_cluster: list[str] = Field(default_factory=list)          # liquid clustering keys (<= 4)
    rs_diststyle: Literal["KEY", "ALL", "EVEN", "AUTO"] = "AUTO"
    rs_distkey: str | None = None
    rs_sortkey: list[str] = Field(default_factory=list)
    rs_sortstyle: Literal["COMPOUND", "INTERLEAVED"] = "COMPOUND"
    duckdb_order: list[str] = Field(default_factory=list)            # load / re-sort order (zonemaps)
    rationale: str = ""


class DimSpec(BaseModel):
    name: str
    source: str                         # bronze table (master data)
    nk: list[str]
    attributes: list[tuple[str, str]]
    scd: Literal[1, 2]
    change_ts: str | None = "updated_at"
    physical: Physical | None = None

    def phys(self) -> Physical:
        """Default for small dimensions: replicate everywhere (Redshift ALL), sorted by natural key."""
        sk = f"{self.name.removeprefix('dim_')}_sk"
        order = self.nk + (["valid_from"] if self.scd == 2 else [])
        return self.physical or Physical(delta_cluster=[sk], rs_diststyle="ALL", rs_sortkey=order, duckdb_order=order,
                                         rationale="small dimension: copy on every node, sorted by business key")


class DimLookup(BaseModel):
    dim: str
    on: dict[str, str]                  # dim nk column -> fact source column
    as_of: str | None = None            # fact date column for SCD2 point-in-time lookup
    role: str | None = None


class FactSpec(BaseModel):
    name: str
    source: str                         # silver table
    grain: list[str]
    lookups: list[DimLookup] = Field(default_factory=list)
    measures: list[tuple[str, str]]
    attributes: list[tuple[str, str]] = Field(default_factory=list)
    load: Literal["merge", "insert_only", "snapshot_replace"] = "merge"
    snapshot_col: str | None = None
    physical: Physical
    product: str = ""

    @property
    def cluster_by(self) -> list[str]:
        return self.physical.delta_cluster


# ======================================================================= the model (bus matrix + physical design)

DIMS: list[DimSpec] = [
    DimSpec(name="dim_company", source="company", nk=["company_id"], scd=1, change_ts=None,
            attributes=[("company_code", "STRING"), ("company_name", "STRING"), ("functional_currency", "STRING"),
                        ("country", "STRING")]),
    DimSpec(name="dim_fiscal_period", source="fiscal_period", nk=["period_id"], scd=1, change_ts=None,
            attributes=[("fiscal_year", "INT"), ("period_num", "INT"), ("start_date", "DATE"), ("end_date", "DATE"),
                        ("status", "STRING")]),
    DimSpec(name="dim_account", source="chart_of_accounts", nk=["account_id"], scd=1, change_ts=None,
            attributes=[("account_code", "STRING"), ("account_name", "STRING"), ("account_type", "STRING"),
                        ("account_subtype", "STRING"), ("normal_balance", "STRING"), ("parent_account_id", "INT")]),
    DimSpec(name="dim_cost_center", source="cost_center", nk=["cost_center_id"], scd=2,
            attributes=[("cost_center_code", "STRING"), ("cost_center_name", "STRING"),
                        ("parent_cost_center_id", "INT"), ("manager", "STRING")]),
    DimSpec(name="dim_customer", source="customer", nk=["customer_id"], scd=2,
            attributes=[("customer_number", "STRING"), ("customer_name", "STRING"), ("customer_group", "STRING"),
                        ("segment", "STRING"), ("country", "STRING"), ("region", "STRING"),
                        ("credit_limit", "DECIMAL(18,2)"), ("sales_rep", "STRING")],
            physical=Physical(
                delta_cluster=["customer_sk"], rs_diststyle="KEY", rs_distkey="customer_sk",
                rs_sortkey=["segment", "region", "customer_group"], rs_sortstyle="INTERLEAVED",
                duckdb_order=["segment", "region", "customer_id", "valid_from"],
                rationale="largest dimension joined by the O2C facts: same DISTKEY as those facts (co-located join). "
                          "BI slicers filter segment / region / group with equal weight and none is monotonic: the "
                          "one place an INTERLEAVED sort key fits")),
    DimSpec(name="dim_vendor", source="vendor", nk=["vendor_id"], scd=2,
            attributes=[("vendor_number", "STRING"), ("vendor_name", "STRING"), ("vendor_category", "STRING"),
                        ("country", "STRING"), ("is_1099", "BOOLEAN")]),
    DimSpec(name="dim_item", source="item", nk=["item_id"], scd=2,
            attributes=[("item_number", "STRING"), ("item_name", "STRING"), ("item_category_id", "INT"),
                        ("uom", "STRING"), ("item_type", "STRING"), ("standard_cost", "DECIMAL(18,4)"),
                        ("list_price", "DECIMAL(18,4)")],
            physical=Physical(
                delta_cluster=["item_sk"], rs_diststyle="KEY", rs_distkey="item_sk",
                rs_sortkey=["item_category_id", "item_id", "valid_from"],
                duckdb_order=["item_category_id", "item_id", "valid_from"],
                rationale="largest dimension of the inventory fact: co-located on item_sk with fct_inventory_movement")),
    DimSpec(name="dim_warehouse", source="warehouse", nk=["warehouse_id"], scd=1, change_ts=None,
            attributes=[("warehouse_code", "STRING"), ("warehouse_name", "STRING"), ("region", "STRING")]),
]

FACTS: list[FactSpec] = [
    FactSpec(name="fct_gl_journal_line", source="gl_journal_line_enriched", grain=["journal_line_id"],
             product="record_to_report",
             lookups=[DimLookup(dim="dim_account", on={"account_id": "account_id"}),
                      DimLookup(dim="dim_fiscal_period", on={"period_id": "period_id"}),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"}),
                      DimLookup(dim="dim_customer", on={"customer_id": "customer_id"}, as_of="journal_date"),
                      DimLookup(dim="dim_vendor", on={"vendor_id": "vendor_id"}, as_of="journal_date"),
                      DimLookup(dim="dim_item", on={"item_id": "item_id"}, as_of="journal_date"),
                      DimLookup(dim="dim_warehouse", on={"warehouse_id": "warehouse_id"})],
             measures=[("debit", "DECIMAL(18,2)"), ("credit", "DECIMAL(18,2)"), ("net_amount", "DECIMAL(18,2)"),
                       ("pnl_amount", "DECIMAL(18,2)")],
             attributes=[("journal_id", "BIGINT"), ("journal_number", "STRING"), ("journal_date", "DATE"),
                         ("source_module", "STRING"), ("source_doc_type", "STRING"), ("source_doc_number", "STRING"),
                         ("pnl_section", "STRING")],
             physical=Physical(
                 delta_cluster=["journal_date", "account_sk"], rs_diststyle="KEY", rs_distkey="journal_id",
                 rs_sortkey=["journal_date", "account_sk"], duckdb_order=["journal_date", "account_sk"],
                 rationale="GL is read by period then account; distributing on account would skew (a few accounts "
                           "hold most lines), journal_id is high-cardinality and keeps a journal's lines together "
                           "for balance checks")),
    FactSpec(name="fct_sales_order_line", source="o2c_order_line_lifecycle", grain=["sales_order_line_id"],
             product="order_to_cash",
             lookups=[DimLookup(dim="dim_customer", on={"customer_id": "customer_id"}, as_of="order_date"),
                      DimLookup(dim="dim_item", on={"item_id": "item_id"}, as_of="order_date"),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"}),
                      DimLookup(dim="dim_warehouse", on={"warehouse_id": "warehouse_id"})],
             measures=[("quantity", "DECIMAL(18,4)"), ("line_amount", "DECIMAL(18,2)"),
                       ("shipped_qty", "DECIMAL(18,4)"), ("invoiced_qty", "DECIMAL(18,4)"),
                       ("invoiced_amount", "DECIMAL(18,2)"), ("days_order_to_ship", "INT"),
                       ("days_ship_to_invoice", "INT")],
             attributes=[("sales_order_id", "BIGINT"), ("order_number", "STRING"), ("order_date", "DATE"),
                         ("promised_date", "DATE"), ("last_ship_date", "DATE"), ("first_invoice_date", "DATE"),
                         ("currency", "STRING"), ("lifecycle_stage", "STRING"), ("is_otif", "BOOLEAN"),
                         ("is_on_time", "BOOLEAN"), ("is_fully_shipped", "BOOLEAN")],
             physical=Physical(
                 delta_cluster=["order_date", "customer_sk"], rs_diststyle="KEY", rs_distkey="customer_sk",
                 rs_sortkey=["order_date", "customer_sk"], duckdb_order=["order_date", "customer_sk"],
                 rationale="most queries filter a date range then group/join by customer: date leads the compound "
                           "sort, customer_sk is the DISTKEY shared with dim_customer")),
    FactSpec(name="fct_ar_open_item_snapshot", source="ar_open_items", grain=["ar_invoice_id", "as_of_date"],
             product="order_to_cash",
             lookups=[DimLookup(dim="dim_customer", on={"customer_id": "customer_id"}, as_of="as_of_date"),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"})],
             measures=[("invoice_amount", "DECIMAL(18,2)"), ("applied_amount", "DECIMAL(18,2)"),
                       ("open_amount", "DECIMAL(18,2)"), ("days_past_due", "INT")],
             attributes=[("invoice_number", "STRING"), ("invoice_date", "DATE"), ("due_date", "DATE"),
                         ("currency", "STRING"), ("aging_bucket", "STRING"), ("is_open", "BOOLEAN")],
             load="snapshot_replace", snapshot_col="as_of_date",
             physical=Physical(
                 delta_cluster=["as_of_date", "customer_sk"], rs_diststyle="KEY", rs_distkey="customer_sk",
                 rs_sortkey=["as_of_date", "customer_sk"], duckdb_order=["as_of_date", "customer_sk"],
                 rationale="every query picks one as_of_date: it leads the sort; co-located with dim_customer")),
    FactSpec(name="fct_po_line", source="p2p_po_line_lifecycle", grain=["po_line_id"], product="procure_to_pay",
             lookups=[DimLookup(dim="dim_vendor", on={"vendor_id": "vendor_id"}, as_of="po_date"),
                      DimLookup(dim="dim_item", on={"item_id": "item_id"}, as_of="po_date"),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"}),
                      DimLookup(dim="dim_warehouse", on={"warehouse_id": "warehouse_id"})],
             measures=[("ordered_qty", "DECIMAL(18,4)"), ("unit_price", "DECIMAL(18,4)"),
                       ("line_amount", "DECIMAL(18,2)"), ("received_qty", "DECIMAL(18,4)"),
                       ("invoiced_qty", "DECIMAL(18,4)"), ("invoiced_amount", "DECIMAL(18,2)"),
                       ("price_variance_amount", "DECIMAL(18,2)")],
             attributes=[("po_id", "BIGINT"), ("po_number", "STRING"), ("po_date", "DATE"), ("need_by_date", "DATE"),
                         ("last_receipt_date", "DATE"), ("currency", "STRING"), ("match_status", "STRING"),
                         ("is_received_on_time", "BOOLEAN")],
             physical=Physical(
                 delta_cluster=["po_date", "vendor_sk"], rs_diststyle="KEY", rs_distkey="po_id",
                 rs_sortkey=["po_date", "vendor_sk"], duckdb_order=["po_date", "vendor_sk"],
                 rationale="vendor and item dims are small (ALL), so no dim needs co-location; po_id spreads evenly "
                           "and keeps a PO's lines on one slice for PO-level rollups")),
    FactSpec(name="fct_ap_open_item_snapshot", source="ap_open_items", grain=["ap_invoice_id", "as_of_date"],
             product="procure_to_pay",
             lookups=[DimLookup(dim="dim_vendor", on={"vendor_id": "vendor_id"}, as_of="as_of_date"),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"})],
             measures=[("invoice_amount", "DECIMAL(18,2)"), ("applied_amount", "DECIMAL(18,2)"),
                       ("open_amount", "DECIMAL(18,2)"), ("days_past_due", "INT")],
             attributes=[("invoice_number", "STRING"), ("invoice_date", "DATE"), ("due_date", "DATE"),
                         ("currency", "STRING"), ("aging_bucket", "STRING"), ("is_open", "BOOLEAN")],
             load="snapshot_replace", snapshot_col="as_of_date",
             physical=Physical(
                 delta_cluster=["as_of_date", "vendor_sk"], rs_diststyle="AUTO",
                 rs_sortkey=["as_of_date", "vendor_sk"], duckdb_order=["as_of_date", "vendor_sk"],
                 rationale="small and only joined to ALL dims: let Redshift choose distribution (AUTO)")),
    FactSpec(name="fct_inventory_movement", source="inventory_movement", grain=["inv_txn_id"], product="inventory",
             lookups=[DimLookup(dim="dim_item", on={"item_id": "item_id"}, as_of="txn_day"),
                      DimLookup(dim="dim_warehouse", on={"warehouse_id": "warehouse_id"}),
                      DimLookup(dim="dim_company", on={"company_id": "company_id"})],
             measures=[("signed_qty", "DECIMAL(18,4)"), ("unit_cost", "DECIMAL(18,4)"),
                       ("movement_value", "DECIMAL(18,2)")],
             attributes=[("txn_day", "DATE"), ("txn_type", "STRING"), ("direction", "STRING"),
                         ("source_doc_type", "STRING"), ("source_doc_id", "BIGINT")],
             load="insert_only",
             physical=Physical(
                 delta_cluster=["txn_day", "item_sk"], rs_diststyle="KEY", rs_distkey="item_sk",
                 rs_sortkey=["txn_day", "item_sk"], duckdb_order=["txn_day", "item_sk"],
                 rationale="append-only by day; on-hand rollups group by item: co-located with dim_item")),
]

DIM_BY_NAME = {d.name: d for d in DIMS}


# ======================================================================= dialect helpers

def T(typ: str, d: Dialect) -> str:
    if d == "duckdb":
        return {"STRING": "VARCHAR"}.get(typ, typ)
    if d == "redshift":
        return {"STRING": "VARCHAR(512)"}.get(typ, typ)
    return typ


def now(d: Dialect) -> str:
    return "GETDATE()" if d == "redshift" else "CURRENT_TIMESTAMP"


def hash_expr(cols: list[str], d: Dialect, alias: str = "s") -> str:
    """Deterministic 64-bit hash of columns (NULL-safe): row-change fingerprint and surrogate keys.
    [OPT-44] Hash surrogate keys instead of IDENTITY/sequence lookups: the key of a dimension row is a pure
    function of (natural key, valid_from), so facts compute it without a lookup round trip, reloads reproduce the
    same keys (idempotent), and parallel writers never contend on a sequence."""
    vt = {"databricks": "STRING", "duckdb": "VARCHAR", "redshift": "VARCHAR(512)"}[d]
    parts = [f"COALESCE(CAST({alias}.{c} AS {vt}), '~')" for c in cols]
    if d == "databricks":
        return f"xxhash64({', '.join(parts)})"
    if d == "redshift":
        expr = f"FNV_HASH({parts[0]})"           # Redshift: chain FNV_HASH(value, previous_hash)
        for p in parts[1:]:
            expr = f"FNV_HASH({p}, {expr})"
        return expr
    return f"CAST(hash({', '.join(parts)}) >> 1 AS BIGINT)"   # DuckDB hash is UBIGINT: shift into BIGINT range


def table_suffix(d: Dialect, p: Physical) -> str:
    """Engine-specific physical clauses for CREATE TABLE.
    [OPT-53] Redshift DISTSTYLE KEY on the key a fact shares with its largest frequently-joined dimension
             (co-located join, no redistribution), DISTSTYLE ALL for small dimensions, AUTO when nothing dominates.
    [OPT-54] Redshift COMPOUND sort key with the date first (range-restricted scans skip 1 MB blocks by zone map);
             INTERLEAVED only where several non-monotonic columns are filtered with equal weight."""
    if d == "databricks":
        cb = f"CLUSTER BY ({', '.join(p.delta_cluster)})" if p.delta_cluster else ""
        return (f"USING DELTA {cb} TBLPROPERTIES ('delta.enableChangeDataFeed'='true', "
                f"'delta.enableDeletionVectors'='true', 'delta.enableRowTracking'='true')")
    if d == "redshift":
        dist = f"DISTSTYLE {p.rs_diststyle}" + (f" DISTKEY({p.rs_distkey})" if p.rs_diststyle == "KEY" else "")
        sort = f" {p.rs_sortstyle} SORTKEY({', '.join(p.rs_sortkey)})" if p.rs_sortkey else " SORTKEY AUTO"
        return dist + sort
    return ""


def q(schema: str, table: str, d: Dialect, catalog: str = "`erp-demo`") -> str:
    return f"{catalog}.{schema}.{table}" if d == "databricks" else f"{schema}.{table}"


def sk_name(lk: DimLookup) -> str:
    return f"{lk.role or lk.dim.removeprefix('dim_')}_sk"


# ======================================================================= DDL

def dim_columns(dim: DimSpec) -> list[tuple[str, str]]:
    sk = [(f"{dim.name.removeprefix('dim_')}_sk", "BIGINT")]
    nk = [(c, "INT") for c in dim.nk]
    meta = [("row_hash", "BIGINT"), ("is_deleted", "BOOLEAN"), ("_batch_id", "STRING"), ("_loaded_at", "TIMESTAMP")]
    if dim.scd == 2:
        meta = [("valid_from", "TIMESTAMP"), ("valid_to", "TIMESTAMP"), ("is_current", "BOOLEAN")] + meta
    return sk + nk + dim.attributes + meta


def fact_columns(f: FactSpec) -> list[tuple[str, str]]:
    sks = [(sk_name(lk), "BIGINT") for lk in f.lookups]
    grain = [(g, "DATE" if g == f.snapshot_col else "BIGINT") for g in f.grain]
    return grain + sks + f.measures + f.attributes + [("row_hash", "BIGINT"), ("_batch_id", "STRING"),
                                                      ("_loaded_at", "TIMESTAMP")]


def ddl(d: Dialect, dw: str = "dw") -> list[str]:
    out = []
    for dim in DIMS:
        cols = ",\n  ".join(f"{c} {T(t, d)}" for c, t in dim_columns(dim))
        out.append(f"CREATE TABLE IF NOT EXISTS {q(dw, dim.name, d)} (\n  {cols}\n) {table_suffix(d, dim.phys())}")
    for f in FACTS:
        cols = ",\n  ".join(f"{c} {T(t, d)}" for c, t in fact_columns(f))
        out.append(f"CREATE TABLE IF NOT EXISTS {q(dw, f.name, d)} (\n  {cols}\n) {table_suffix(d, f.physical)}")
    return out


def unknown_member_sql(dim: DimSpec, d: Dialect, dw: str = "dw") -> list[str]:
    """Two special members per dimension (Kimball):
       -1 'Unknown'        : the fact HAS a key but no dimension row matches (late or bad master data) -> a DQ issue
       -2 'Not applicable' : the fact has NO key (a GL line with no customer)                          -> expected
    Facts always join; QC counts only -1."""
    out = []
    for sk_val, label in ((UNKNOWN_SK, "Unknown"), (NA_SK, "Not applicable")):
        cols = dim_columns(dim)
        vals = []
        for c, t in cols:
            if c.endswith("_sk") or c in dim.nk:
                vals.append(str(sk_val))
            elif c == "valid_from":
                vals.append(f"CAST('{LOW_DATE}' AS TIMESTAMP)")
            elif c == "valid_to":
                vals.append(f"CAST('{HIGH_DATE}' AS TIMESTAMP)")
            elif c == "is_current":
                vals.append("TRUE")
            elif c == "is_deleted":
                vals.append("FALSE")
            elif c == "row_hash":
                vals.append("0")
            elif c == "_loaded_at":
                vals.append(now(d))
            elif t == "STRING":
                vals.append(f"'{label}'")
            else:
                vals.append(f"CAST(NULL AS {T(t, d)})")
        tgt = q(dw, dim.name, d)
        out.append(f"INSERT INTO {tgt} ({', '.join(c for c, _ in cols)}) SELECT {', '.join(vals)} "
                   f"WHERE NOT EXISTS (SELECT 1 FROM {tgt} WHERE {cols[0][0]} = {sk_val})")
    return out


# ======================================================================= dimension load: MERGE dialects

def dim_merge_sql(dim: DimSpec, d: Dialect, batch_id: str, stg: str = "stg", dw: str = "dw") -> str:
    """MERGE staged master-data changes into a dimension (Databricks, DuckDB). Redshift: see redshift_dim_load_sql."""
    tgt, src = q(dw, dim.name, d), q(stg, dim.name, d)
    sk_col = dim_columns(dim)[0][0]
    attrs = [c for c, _ in dim.attributes]
    h = hash_expr(attrs, d, "s")
    on = " AND ".join(f"t.{k} = u.merge_key_{i}" for i, k in enumerate(dim.nk))

    if dim.scd == 1:
        sk = hash_expr(dim.nk, d, "u")
        cols = [sk_col] + dim.nk + attrs + ["row_hash", "is_deleted", "_batch_id", "_loaded_at"]
        vals = [sk] + [f"u.{c}" for c in dim.nk + attrs] + ["u.row_hash", "FALSE", f"'{batch_id}'", "CURRENT_TIMESTAMP"]
        upd = ", ".join([f"{c} = u.{c}" for c in attrs] + ["row_hash = u.row_hash", "is_deleted = FALSE",
                                                           f"_batch_id = '{batch_id}'", "_loaded_at = CURRENT_TIMESTAMP"])
        keys = ", ".join(f"s.{k} AS merge_key_{i}" for i, k in enumerate(dim.nk))
        return (f"MERGE INTO {tgt} t USING (SELECT {keys}, s.*, {h} AS row_hash FROM {src} s) u ON {on}\n"
                f"WHEN MATCHED AND u._op = 'delete' AND NOT t.is_deleted THEN UPDATE SET is_deleted = TRUE, "
                f"_batch_id = '{batch_id}', _loaded_at = CURRENT_TIMESTAMP\n"
                f"WHEN MATCHED AND u._op <> 'delete' AND (t.row_hash <> u.row_hash OR t.is_deleted) THEN UPDATE SET {upd}\n"
                f"WHEN NOT MATCHED AND u._op <> 'delete' THEN INSERT ({', '.join(cols)}) VALUES ({', '.join(vals)})")

    # SCD2 in ONE statement.
    # [OPT-45] The "union with a NULL merge key" pattern: each changed key appears twice in the source --
    #   (a) with its real key: MATCHES the current version and closes it (valid_to, is_current = false)
    #   (b) with a NULL key: can never match, so it INSERTS the new version.
    # One MERGE = one atomic commit = one pass over the dimension. Replaying the same staging is a no-op.
    eff = f"CAST(s.{dim.change_ts} AS TIMESTAMP)" if dim.change_ts else "CURRENT_TIMESTAMP"
    cur_join = " AND ".join(f"c.{k} = s.{k}" for k in dim.nk)
    keys_real = ", ".join(f"s.{k} AS merge_key_{i}" for i, k in enumerate(dim.nk))
    keys_null = ", ".join(f"CAST(NULL AS INT) AS merge_key_{i}" for i, _ in enumerate(dim.nk))
    src_cols = ", ".join(f"s.{c}" for c in dim.nk + attrs) + ", s._op, s._change_ts"
    union = (
        f"SELECT {keys_real}, {src_cols}, {h} AS row_hash, {eff} AS eff_ts, FALSE AS is_new_version FROM {src} s\n"
        f"  UNION ALL\n"
        f"  SELECT {keys_null}, {src_cols}, {h} AS row_hash, {eff} AS eff_ts, TRUE AS is_new_version FROM {src} s\n"
        f"  JOIN {tgt} c ON {cur_join} AND c.is_current\n"
        f"  WHERE s._op <> 'delete' AND c.row_hash <> {h}")
    valid_from = f"CASE WHEN u.is_new_version THEN u.eff_ts ELSE TIMESTAMP '{LOW_DATE}' END"
    sk = hash_expr(dim.nk + ["vf"], d, "x").replace("x.vf", valid_from).replace("x.", "u.")
    cols = [sk_col] + dim.nk + attrs + ["valid_from", "valid_to", "is_current", "row_hash", "is_deleted",
                                       "_batch_id", "_loaded_at"]
    vals = ([sk] + [f"u.{c}" for c in dim.nk + attrs] +
            [valid_from, f"TIMESTAMP '{HIGH_DATE}'", "TRUE", "u.row_hash", "FALSE", f"'{batch_id}'", "CURRENT_TIMESTAMP"])
    return (f"MERGE INTO {tgt} t USING (\n  {union}\n) u ON {on} AND t.is_current\n"
            # a delete closes the version at the source commit time (_change_ts): identical on every replay/engine
            f"WHEN MATCHED AND u._op = 'delete' THEN UPDATE SET is_current = FALSE, is_deleted = TRUE, "
            f"valid_to = COALESCE(u._change_ts, CURRENT_TIMESTAMP), _batch_id = '{batch_id}', "
            f"_loaded_at = CURRENT_TIMESTAMP\n"
            f"WHEN MATCHED AND t.row_hash <> u.row_hash THEN UPDATE SET is_current = FALSE, valid_to = u.eff_ts, "
            f"_batch_id = '{batch_id}', _loaded_at = CURRENT_TIMESTAMP\n"
            f"WHEN NOT MATCHED AND u._op <> 'delete' THEN INSERT ({', '.join(cols)}) VALUES ({', '.join(vals)})")


# ======================================================================= fact load

def fact_source_select(f: FactSpec, d: Dialect, stg: str = "stg", dw: str = "dw") -> str:
    """Staged fact rows with dimension surrogate keys resolved.

    [OPT-46] Point-in-time (as-of) lookups against SCD2 dims join on the natural key and
             `as_of >= valid_from AND as_of < valid_to`. Dimensions are small, so the engines hash/broadcast the dim
             side (no shuffle of the fact); the range predicate runs only inside the natural-key match.
    No key on the fact -> -2 (not applicable); key without a dimension row -> -1 (unknown, a DQ signal).
    """
    joins, sks = [], []
    for i, lk in enumerate(f.lookups):
        dim = DIM_BY_NAME[lk.dim]
        a = f"d{i}"
        cond = " AND ".join(f"{a}.{dk} = s.{sc}" for dk, sc in lk.on.items())
        if dim.scd == 2 and lk.as_of:
            ts = f"CAST(s.{lk.as_of} AS TIMESTAMP)"
            cond += f" AND {ts} >= {a}.valid_from AND {ts} < {a}.valid_to"
        else:
            cond += f" AND {a}.{dim_columns(dim)[0][0]} NOT IN ({UNKNOWN_SK}, {NA_SK})"
        joins.append(f"LEFT JOIN {q(dw, lk.dim, d)} {a} ON {cond}")
        is_null = " OR ".join(f"s.{sc} IS NULL" for sc in lk.on.values())
        sks.append(f"CASE WHEN {is_null} THEN {NA_SK} ELSE COALESCE({a}.{dim_columns(dim)[0][0]}, {UNKNOWN_SK}) END "
                   f"AS {sk_name(lk)}")
    cols = [c for c, _ in f.measures + f.attributes]
    names = [sk_name(lk) for lk in f.lookups]
    h = hash_expr(cols + names, d, "x")     # sk columns are in the hash: a dimension re-key updates the fact
    inner = (f"SELECT {', '.join('s.' + g for g in f.grain)}, {', '.join(sks)}, "
             f"{', '.join('s.' + c for c in cols)}, s._op\n  FROM {q(stg, f.name, d)} s\n  " + "\n  ".join(joins))
    return f"SELECT x.*, {h} AS row_hash FROM (\n  {inner}\n) x"


def fact_load_sql(f: FactSpec, d: Dialect, batch_id: str, stg: str = "stg", dw: str = "dw") -> list[str]:
    if d == "redshift":
        return redshift_fact_load_sql(f, batch_id, stg, dw)
    tgt = q(dw, f.name, d)
    cols = [c for c, _ in fact_columns(f)]
    data_cols = [c for c in cols if c not in ("_batch_id", "_loaded_at")]
    ins_cols = ", ".join(cols)
    ins_vals = ", ".join([f"u.{c}" for c in data_cols] + [f"'{batch_id}'", "CURRENT_TIMESTAMP"])
    src = fact_source_select(f, d, stg, dw)
    on = " AND ".join(f"t.{g} = u.{g}" for g in f.grain)
    # [OPT-52] Insert in the table's physical order: DuckDB zonemaps (and Delta file stats) prune best when rows
    #          arrive sorted by the filter columns. MERGE cannot sort, so MERGE-loaded tables are re-sorted
    #          periodically (DuckDW.optimize_layout / OPTIMIZE on Delta).
    order = f" ORDER BY {', '.join('u.' + c for c in f.physical.duckdb_order)}" if f.physical.duckdb_order else ""

    if f.load == "snapshot_replace":
        # [OPT-47] Replace whole snapshot dates instead of row-level MERGE: idempotent per date, no join to history.
        dates = f"SELECT DISTINCT {f.snapshot_col} FROM {q(stg, f.name, d)}"
        sel = (f"SELECT {', '.join('u.' + c for c in data_cols)}, '{batch_id}', CURRENT_TIMESTAMP FROM ({src}) u "
               f"WHERE u._op <> 'delete'{order}")
        return [f"DELETE FROM {tgt} WHERE {f.snapshot_col} IN ({dates})", f"INSERT INTO {tgt} ({ins_cols}) {sel}"]
    if f.load == "insert_only":
        if d == "duckdb":   # ordered append (MERGE cannot order); NOT EXISTS keeps replays idempotent
            sel = (f"SELECT {', '.join('u.' + c for c in data_cols)}, '{batch_id}', CURRENT_TIMESTAMP FROM ({src}) u "
                   f"WHERE u._op <> 'delete' AND NOT EXISTS (SELECT 1 FROM {tgt} t WHERE {on}){order}")
            return [f"INSERT INTO {tgt} ({ins_cols}) {sel}"]
        return [f"MERGE INTO {tgt} t USING ({src}) u ON {on}\n"
                f"WHEN NOT MATCHED AND u._op <> 'delete' THEN INSERT ({ins_cols}) VALUES ({ins_vals})"]
    upd = ", ".join([f"{c} = u.{c}" for c in data_cols if c not in f.grain] +
                    [f"_batch_id = '{batch_id}'", "_loaded_at = CURRENT_TIMESTAMP"])
    return [f"MERGE INTO {tgt} t USING ({src}) u ON {on}\n"
            f"WHEN MATCHED AND u._op = 'delete' THEN DELETE\n"
            f"WHEN MATCHED AND t.row_hash <> u.row_hash THEN UPDATE SET {upd}\n"
            f"WHEN NOT MATCHED AND u._op <> 'delete' THEN INSERT ({ins_cols}) VALUES ({ins_vals})"]


def fact_rekey_sql(dim: DimSpec, d: Dialect, stg: str = "stg", dw: str = "dw") -> list[str]:
    """Re-point existing fact rows to the dimension version valid on their date, for the natural keys changed in
    this batch. Needed when an SCD2 change is effective in the PAST relative to facts already loaded."""
    if dim.scd != 2:
        return []
    sk = dim_columns(dim)[0][0]
    keyset = ", ".join(dim.nk)
    okeys = ", ".join(f"o.{k}" for k in dim.nk)
    out = []
    for f in FACTS:
        for lk in f.lookups:
            if lk.dim != dim.name or not lk.as_of:
                continue
            fsk = sk_name(lk)
            nk_eq = " AND ".join(f"n.{k} = o.{k}" for k in dim.nk)
            versions = (f"SELECT o.{sk} AS old_sk, n.{sk} AS new_sk, n.valid_from, n.valid_to\n"
                        f"  FROM {q(dw, dim.name, d)} o JOIN {q(dw, dim.name, d)} n ON {nk_eq} AND n.{sk} <> o.{sk}\n"
                        f"  WHERE ({okeys}) IN (SELECT {keyset} FROM {q(stg, dim.name, d)})\n"
                        f"    AND n.is_deleted = FALSE AND o.{sk} NOT IN ({UNKNOWN_SK}, {NA_SK})")
            if d == "redshift":   # Redshift MERGE allows no extra predicates: UPDATE ... FROM
                out.append(f"UPDATE {q(dw, f.name, d)} SET {fsk} = u.new_sk FROM (\n  {versions}\n) u\n"
                           f"WHERE {f.name}.{fsk} = u.old_sk AND CAST({f.name}.{lk.as_of} AS TIMESTAMP) >= u.valid_from "
                           f"AND CAST({f.name}.{lk.as_of} AS TIMESTAMP) < u.valid_to")
            else:
                out.append(f"MERGE INTO {q(dw, f.name, d)} t USING (\n  {versions}\n) u ON t.{fsk} = u.old_sk "
                           f"AND CAST(t.{lk.as_of} AS TIMESTAMP) >= u.valid_from AND CAST(t.{lk.as_of} AS TIMESTAMP) "
                           f"< u.valid_to\nWHEN MATCHED THEN UPDATE SET {fsk} = u.new_sk")
    return out


# ======================================================================= Redshift loads (no multi-clause MERGE)

def redshift_dim_load_sql(dim: DimSpec, batch_id: str, stg: str = "stg", dw: str = "dw") -> list[str]:
    """Redshift's MERGE allows ONE matched action and no extra predicates, so the hash guard can't live in it.
    [OPT-55] Change-only staging: stage only rows whose hash differs (or deletes) in a temp table, then
             UPDATE/DELETE/INSERT touch exactly those rows. Fewer deleted rows = less VACUUM, and the
             transaction is idempotent (a replay stages zero changed rows)."""
    d: Dialect = "redshift"
    tgt, src, name = q(dw, dim.name, d), q(stg, dim.name, d), dim.name
    sk_col = dim_columns(dim)[0][0]
    attrs = [c for c, _ in dim.attributes]
    h = hash_expr(attrs, d, "s")
    nk_eq = lambda a, b: " AND ".join(f"{a}.{k} = {b}.{k}" for k in dim.nk)  # noqa: E731
    chg = f"_chg_{name}"
    if dim.scd == 1:
        sk = hash_expr(dim.nk, d, "c")
        cols = [sk_col] + dim.nk + attrs + ["row_hash", "is_deleted", "_batch_id", "_loaded_at"]
        return [
            f"CREATE TEMP TABLE {chg} AS SELECT s.*, {h} AS row_hash FROM {src} s LEFT JOIN {tgt} t ON {nk_eq('t', 's')} "
            f"WHERE t.{dim.nk[0]} IS NULL OR (s._op = 'delete' AND NOT t.is_deleted) "
            f"OR (s._op <> 'delete' AND (t.row_hash <> {h} OR t.is_deleted))",
            f"UPDATE {tgt} SET is_deleted = TRUE, _batch_id = '{batch_id}', _loaded_at = GETDATE() FROM {chg} c "
            f"WHERE {nk_eq(name, 'c')} AND c._op = 'delete'",
            f"DELETE FROM {tgt} USING {chg} c WHERE {nk_eq(name, 'c')} AND c._op <> 'delete'",
            f"INSERT INTO {tgt} ({', '.join(cols)}) SELECT {sk}, {', '.join('c.' + x for x in dim.nk + attrs)}, "
            f"c.row_hash, FALSE, '{batch_id}', GETDATE() FROM {chg} c WHERE c._op <> 'delete'",
            f"DROP TABLE {chg}"]
    eff = f"CAST(s.{dim.change_ts} AS TIMESTAMP)" if dim.change_ts else "GETDATE()"
    cols = [sk_col] + dim.nk + attrs + ["valid_from", "valid_to", "is_current", "row_hash", "is_deleted",
                                       "_batch_id", "_loaded_at"]
    sk = hash_expr(dim.nk + ["valid_from"], d, "v")
    return [
        f"CREATE TEMP TABLE {chg} AS SELECT s.*, {h} AS row_hash, {eff} AS eff_ts FROM {src} s",
        # 1. close the current version of changed or deleted keys
        f"UPDATE {tgt} SET is_current = FALSE, is_deleted = (c._op = 'delete'), "
        f"valid_to = CASE WHEN c._op = 'delete' THEN COALESCE(c._change_ts, GETDATE()) ELSE c.eff_ts END, "
        f"_batch_id = '{batch_id}', _loaded_at = GETDATE() FROM {chg} c "
        f"WHERE {nk_eq(name, 'c')} AND {name}.is_current AND (c._op = 'delete' OR {name}.row_hash <> c.row_hash)",
        # 2. insert a version for every staged key that now has no current row (new key or just closed)
        f"INSERT INTO {tgt} ({', '.join(cols)}) SELECT {sk}, {', '.join('v.' + x for x in dim.nk + attrs)}, "
        f"v.valid_from, CAST('{HIGH_DATE}' AS TIMESTAMP), TRUE, v.row_hash, FALSE, '{batch_id}', GETDATE() FROM (\n"
        f"  SELECT c.*, CASE WHEN EXISTS (SELECT 1 FROM {tgt} p WHERE {nk_eq('p', 'c')}) THEN c.eff_ts "
        f"ELSE CAST('{LOW_DATE}' AS TIMESTAMP) END AS valid_from FROM {chg} c\n"
        f"  WHERE c._op <> 'delete' AND NOT EXISTS (SELECT 1 FROM {tgt} cur WHERE {nk_eq('cur', 'c')} AND cur.is_current)\n"
        f") v",
        f"DROP TABLE {chg}"]


def redshift_fact_load_sql(f: FactSpec, batch_id: str, stg: str = "stg", dw: str = "dw") -> list[str]:
    d: Dialect = "redshift"
    tgt = q(dw, f.name, d)
    cols = [c for c, _ in fact_columns(f)]
    data_cols = [c for c in cols if c not in ("_batch_id", "_loaded_at")]
    src = fact_source_select(f, d, stg, dw)
    sel_cols = ", ".join("c." + c for c in data_cols)
    on = lambda a, b: " AND ".join(f"{a}.{g} = {b}.{g}" for g in f.grain)  # noqa: E731
    chg = f"_chg_{f.name}"
    if f.load == "snapshot_replace":
        return [f"DELETE FROM {tgt} WHERE {f.snapshot_col} IN (SELECT DISTINCT {f.snapshot_col} FROM {q(stg, f.name, d)})",
                f"INSERT INTO {tgt} ({', '.join(cols)}) SELECT {sel_cols}, '{batch_id}', GETDATE() FROM ({src}) c "
                f"WHERE c._op <> 'delete'"]
    if f.load == "insert_only":
        return [f"INSERT INTO {tgt} ({', '.join(cols)}) SELECT {sel_cols}, '{batch_id}', GETDATE() FROM ({src}) c "
                f"WHERE c._op <> 'delete' AND NOT EXISTS (SELECT 1 FROM {tgt} t WHERE {on('t', 'c')})"]
    return [  # merge: change-only staging (OPT-55), then delete + insert of exactly the changed rows
        f"CREATE TEMP TABLE {chg} AS SELECT u.* FROM ({src}) u LEFT JOIN {tgt} t ON {on('t', 'u')} "
        f"WHERE (u._op = 'delete' AND t.{f.grain[0]} IS NOT NULL) OR (u._op <> 'delete' AND "
        f"(t.{f.grain[0]} IS NULL OR t.row_hash <> u.row_hash))",
        f"DELETE FROM {tgt} USING {chg} c WHERE {on(f.name, 'c')}",
        f"INSERT INTO {tgt} ({', '.join(cols)}) SELECT {sel_cols}, '{batch_id}', GETDATE() FROM {chg} c WHERE c._op <> 'delete'",
        f"DROP TABLE {chg}"]


def dim_load_sql(dim: DimSpec, d: Dialect, batch_id: str) -> list[str]:
    """Dimension change + re-keying of the facts it affects: one unit of work on every engine."""
    main = redshift_dim_load_sql(dim, batch_id) if d == "redshift" else [dim_merge_sql(dim, d, batch_id)]
    return main + fact_rekey_sql(dim, d)


def redshift_copy_sql(entity: str, s3_prefix: str, iam_role: str) -> list[str]:
    """Redshift is fed from the lake: the DW loader writes each entity's staged changes to S3 as Parquet
    (the same rows DuckDB/Databricks stage), then COPY loads them in parallel across slices."""
    return [f"TRUNCATE stg.{entity}",
            f"COPY stg.{entity} FROM '{s3_prefix.rstrip('/')}/{entity}/' IAM_ROLE '{iam_role}' FORMAT AS PARQUET"]


# ======================================================================= dim_date and marts

def dim_date_sql(d: Dialect, dw: str = "dw", start: str = "2015-01-01", end: str = "2035-12-31") -> str:
    tgt = q(dw, "dim_date", d)
    if d == "redshift":
        return (f"CREATE TABLE IF NOT EXISTS {tgt} (date_sk INT, date DATE, year INT, quarter INT, month INT, day INT, "
                f"day_of_week INT, is_month_end BOOLEAN) DISTSTYLE ALL SORTKEY(date);\n"
                f"-- populate with COPY from the dim_date Parquet exported by the Databricks/DuckDB DW "
                f"(Redshift has no table-generating series function on compute nodes)")
    if d == "duckdb":
        gen = f"SELECT CAST(range AS DATE) AS dt FROM range(DATE '{start}', DATE '{end}' + INTERVAL 1 DAY, INTERVAL 1 DAY)"
        dow, fmt = "isodow(dt)", "strftime(dt, '%Y%m%d')"
    else:
        gen = f"SELECT explode(sequence(DATE '{start}', DATE '{end}', INTERVAL 1 DAY)) AS dt"
        dow, fmt = "dayofweek(dt)", "date_format(dt, 'yyyyMMdd')"
    return (f"CREATE OR REPLACE TABLE {tgt} AS SELECT CAST({fmt} AS INT) AS date_sk, dt AS date, "
            f"year(dt) AS year, quarter(dt) AS quarter, month(dt) AS month, day(dt) AS day, {dow} AS day_of_week, "
            f"last_day(dt) = dt AS is_month_end FROM ({gen}) g")


def marts_sql(d: Dialect, dw: str = "dw", mart: str = "mart") -> list[str]:
    """Business-facing marts per data product. Databricks: MATERIALIZED VIEWs ([OPT-48] incremental refresh via
    row tracking + CDF). Redshift and DuckDB: views (Redshift MVs with AUTO REFRESH are an option per mart)."""
    cr = {"databricks": "CREATE OR REPLACE MATERIALIZED VIEW", "duckdb": "CREATE OR REPLACE VIEW",
          "redshift": "CREATE OR REPLACE VIEW"}[d]
    ival = (lambda n: f"INTERVAL '{n} days'") if d == "redshift" else (lambda n: f"INTERVAL {n} DAY")
    D = lambda t: q(dw, t, d)  # noqa: E731
    M = lambda t: q(mart, t, d)  # noqa: E731
    return [
        f"""{cr} {M('ar_aging_by_customer')} AS
SELECT f.as_of_date, c.customer_number, c.customer_name, c.segment, f.aging_bucket,
       SUM(f.open_amount) AS open_amount, COUNT(*) AS open_invoices
FROM {D('fct_ar_open_item_snapshot')} f JOIN {D('dim_customer')} c ON c.customer_sk = f.customer_sk
WHERE f.is_open AND f.as_of_date = (SELECT MAX(as_of_date) FROM {D('fct_ar_open_item_snapshot')})
GROUP BY f.as_of_date, c.customer_number, c.customer_name, c.segment, f.aging_bucket""",
        f"""{cr} {M('otif_by_customer_month')} AS
SELECT date_trunc('month', f.order_date) AS order_month, c.customer_name, c.segment,
       COUNT(*) AS order_lines, AVG(CASE WHEN f.is_otif THEN 1.0 ELSE 0.0 END) AS otif_rate,
       SUM(f.shipped_qty) / NULLIF(SUM(f.quantity), 0) AS fill_rate, AVG(f.days_order_to_ship) AS avg_days_to_ship
FROM {D('fct_sales_order_line')} f JOIN {D('dim_customer')} c ON c.customer_sk = f.customer_sk
GROUP BY date_trunc('month', f.order_date), c.customer_name, c.segment""",
        f"""{cr} {M('three_way_match_exceptions')} AS
SELECT f.po_number, f.po_line_id, v.vendor_name, i.item_number, f.match_status, f.ordered_qty,
       f.received_qty, f.invoiced_qty, f.unit_price, f.price_variance_amount
FROM {D('fct_po_line')} f JOIN {D('dim_vendor')} v ON v.vendor_sk = f.vendor_sk
JOIN {D('dim_item')} i ON i.item_sk = f.item_sk
WHERE f.match_status IN ('QTY_EXCEPTION', 'PRICE_EXCEPTION')""",
        f"""{cr} {M('inventory_onhand')} AS
SELECT i.item_number, i.item_name, w.warehouse_code, SUM(f.signed_qty) AS onhand_qty,
       SUM(f.movement_value) AS onhand_value
FROM {D('fct_inventory_movement')} f JOIN {D('dim_item')} i ON i.item_sk = f.item_sk
JOIN {D('dim_warehouse')} w ON w.warehouse_sk = f.warehouse_sk
GROUP BY i.item_number, i.item_name, w.warehouse_code""",
        f"""{cr} {M('pnl_by_account_month')} AS
SELECT p.fiscal_year, p.period_num, a.account_code, a.account_name, f.pnl_section,
       SUM(f.pnl_amount) AS pnl_amount, SUM(f.debit) AS debit, SUM(f.credit) AS credit
FROM {D('fct_gl_journal_line')} f JOIN {D('dim_account')} a ON a.account_sk = f.account_sk
JOIN {D('dim_fiscal_period')} p ON p.fiscal_period_sk = f.fiscal_period_sk
WHERE f.pnl_section IS NOT NULL
GROUP BY p.fiscal_year, p.period_num, a.account_code, a.account_name, f.pnl_section""",
        f"""{cr} {M('working_capital_kpis')} AS
WITH ar AS (SELECT SUM(open_amount) AS ar_open FROM {D('fct_ar_open_item_snapshot')}
            WHERE as_of_date = (SELECT MAX(as_of_date) FROM {D('fct_ar_open_item_snapshot')})),
     ap AS (SELECT SUM(open_amount) AS ap_open FROM {D('fct_ap_open_item_snapshot')}
            WHERE as_of_date = (SELECT MAX(as_of_date) FROM {D('fct_ap_open_item_snapshot')})),
     rev AS (SELECT SUM(invoiced_amount) AS revenue_90d FROM {D('fct_sales_order_line')}
             WHERE first_invoice_date > (SELECT MAX(first_invoice_date) FROM {D('fct_sales_order_line')}) - {ival(90)}),
     cogs AS (SELECT -SUM(movement_value) AS cogs_90d FROM {D('fct_inventory_movement')}
              WHERE txn_type = 'SHIP' AND txn_day > (SELECT MAX(txn_day) FROM {D('fct_inventory_movement')}) - {ival(90)}),
     inv AS (SELECT SUM(movement_value) AS inventory_value FROM {D('fct_inventory_movement')})
SELECT ar_open, ap_open, inventory_value, revenue_90d, cogs_90d,
       ar_open / NULLIF(revenue_90d, 0) * 90 AS dso_days,
       ap_open / NULLIF(cogs_90d, 0) * 90 AS dpo_days,
       inventory_value / NULLIF(cogs_90d, 0) * 90 AS dio_days,
       ar_open / NULLIF(revenue_90d, 0) * 90 + inventory_value / NULLIF(cogs_90d, 0) * 90
         - ap_open / NULLIF(cogs_90d, 0) * 90 AS cash_conversion_cycle_days
FROM ar, ap, rev, cogs, inv""",
    ]
