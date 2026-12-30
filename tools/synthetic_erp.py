"""Deterministic synthetic ERP data that matches conf/source_registry.yaml column-for-column.

Used by the pytest suite (silver business rules, DW idempotency, source-to-target QC) and handy for a
Databricks dev workspace: `python tools/synthetic_erp.py --out /Volumes/.../seed` writes Delta tables.

Built-in business scenarios (each one is asserted by a test):
  * late shipments and partial shipments          -> OTIF / fill-rate logic
  * invoices partly paid, fully paid, unpaid      -> AR/AP open items and aging buckets
  * supplier invoices over-billing qty or price    -> 3-way match exceptions
  * every journal balanced (debits = credits)      -> GL integrity gate
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from erp_lakehouse.contracts import SourceRegistry, load_registry  # noqa: E402

BASE = date(2025, 1, 1)
TS0 = datetime(2025, 1, 1, 8, 0, 0)


def pa_type(t: str):
    if t.startswith("DECIMAL"):
        p, s = t[8:-1].split(",")
        return pa.decimal128(int(p), int(s))
    return {"STRING": pa.string(), "INT": pa.int32(), "BIGINT": pa.int64(), "BOOLEAN": pa.bool_(),
            "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("us"), "DOUBLE": pa.float64()}[t]


def to_arrow(rows: list[dict], spec) -> pa.Table:
    cols = {}
    for c, t in spec.columns:
        vals = [r.get(c) for r in rows]
        if t.startswith("DECIMAL"):
            s = int(t[8:-1].split(",")[1])
            vals = [None if v is None else Decimal(str(round(float(v), s))) for v in vals]
        cols[c] = pa.array(vals, type=pa_type(t))
    return pa.table(cols)


def generate(reg: SourceRegistry, seed: int = 42) -> dict[str, pa.Table]:
    rng = np.random.default_rng(seed)
    R: dict[str, list[dict]] = {}
    ts = lambda d: TS0 + timedelta(days=int(d))  # noqa: E731

    R["company"] = [{"company_id": 1, "company_code": "US01", "company_name": "Aurora US", "functional_currency": "USD",
                     "country": "US", "is_active": True, "updated_at": TS0},
                    {"company_id": 2, "company_code": "DE01", "company_name": "Aurora DE", "functional_currency": "EUR",
                     "country": "DE", "is_active": True, "updated_at": TS0}]
    R["currency"] = [{"currency_code": c, "currency_name": c, "decimals": 2} for c in ("USD", "EUR", "GBP")]
    R["exchange_rate"] = [{"from_currency": c, "to_currency": "USD", "rate_date": BASE + timedelta(days=d),
                           "rate_type": "CORPORATE", "rate": base + 0.01 * np.sin(d / 20), "updated_at": ts(d)}
                          for c, base in (("EUR", 1.08), ("GBP", 1.27)) for d in range(0, 700) if (d % 7) < 5]
    R["payment_terms"] = [{"payment_terms_id": i, "terms_code": f"NET{n}", "net_days": n, "discount_days": 10,
                           "discount_pct": 0.02 if n == 30 else 0} for i, n in ((1, 30), (2, 45), (3, 60))]
    R["cost_center"] = [{"cost_center_id": i, "company_id": 1 + i % 2, "cost_center_code": f"CC{i:03d}",
                         "cost_center_name": f"Cost center {i}", "parent_cost_center_id": None, "manager": f"mgr{i}",
                         "is_active": True, "updated_at": TS0} for i in range(1, 7)]
    accts = [(1100, "AR", "ASSET", None), (1200, "Inventory", "ASSET", None), (2100, "AP", "LIABILITY", None),
             (4000, "Product revenue", "REVENUE", None), (4100, "Service revenue", "REVENUE", None),
             (5000, "COGS", "EXPENSE", "COGS"), (6000, "Salaries", "EXPENSE", "OPEX"), (6100, "Rent", "EXPENSE", "OPEX"),
             (1000, "Cash", "ASSET", None)]
    R["chart_of_accounts"] = [{"account_id": a, "company_id": 1, "account_code": str(a), "account_name": n,
                               "account_type": t, "account_subtype": st,
                               "normal_balance": "DEBIT" if t in ("ASSET", "EXPENSE") else "CREDIT",
                               "parent_account_id": None, "is_posting": True, "is_control": a in (1100, 2100),
                               "subledger_type": {1100: "AR", 2100: "AP"}.get(a), "is_active": True}
                              for a, n, t, st in accts]
    R["fiscal_period"] = [{"period_id": 202500 + m if m <= 12 else 202600 + m - 12, "company_id": 1,
                           "fiscal_year": 2025 if m <= 12 else 2026, "period_num": (m - 1) % 12 + 1,
                           "start_date": date(2025 + (m - 1) // 12, (m - 1) % 12 + 1, 1),
                           "end_date": (date(2025 + m // 12, m % 12 + 1, 1) - timedelta(days=1)),
                           "status": "OPEN"} for m in range(1, 25)]
    R["item_category"] = [{"item_category_id": i, "category_code": f"CAT{i}", "category_name": f"Category {i}",
                           "parent_category_id": None} for i in range(1, 6)]
    R["item"] = [{"item_id": i, "item_number": f"ITM{i:04d}", "item_name": f"Item {i}", "item_category_id": 1 + i % 5,
                  "uom": "EA", "item_type": "FINISHED", "standard_cost": round(float(rng.uniform(5, 80)), 2),
                  "list_price": 0, "is_active": True, "updated_at": TS0} for i in range(1, 41)]
    for it in R["item"]:
        it["list_price"] = round(it["standard_cost"] * 1.6, 2)
    R["warehouse"] = [{"warehouse_id": i, "company_id": 1, "warehouse_code": f"WH{i}", "warehouse_name": f"WH {i}",
                       "region": ["EAST", "WEST", "EU"][i - 1], "is_active": True} for i in range(1, 4)]
    R["customer"] = [{"customer_id": i, "customer_number": f"C{i:05d}", "customer_name": f"Customer {i}",
                      "customer_group": "KEY" if i <= 10 else "STD", "segment": ["ENTERPRISE", "SMB", "PUBLIC"][i % 3],
                      "country": "US", "region": ["EAST", "WEST"][i % 2], "credit_limit": 50000 + 1000 * i,
                      "payment_terms_id": 1 + i % 3, "sales_rep": f"rep{i % 5}", "is_active": True,
                      "updated_at": TS0} for i in range(1, 51)]
    R["vendor"] = [{"vendor_id": i, "vendor_number": f"V{i:04d}", "vendor_name": f"Vendor {i}",
                    "vendor_category": ["RAW", "SERVICES", "LOGISTICS"][i % 3], "country": "US",
                    "payment_terms_id": 1 + i % 3, "is_1099": i % 4 == 0, "is_active": True, "updated_at": TS0}
                   for i in range(1, 21)]

    # ---------------- Order to Cash
    soh, sol, shl, arh, arl, rec, app, itx = [], [], [], [], [], [], [], []
    jh, jl = [], []
    line_id = ship_id = inv_line_id = itx_id = jl_id = 0
    for o in range(1, 301):
        od = BASE + timedelta(days=int(rng.integers(0, 540)))
        cust = int(rng.integers(1, 51))
        soh.append({"sales_order_id": o, "order_number": f"SO{o:06d}", "company_id": 1, "customer_id": cust,
                    "order_date": od, "requested_date": od + timedelta(days=7), "currency": "USD", "status": "OPEN",
                    "sales_channel": ["WEB", "DIRECT", "PARTNER"][o % 3], "updated_at": ts((od - BASE).days)})
        inv_id = o
        inv_total = Decimal(0)
        for ln in range(1, int(rng.integers(2, 5))):
            line_id += 1
            item = int(rng.integers(1, 41))
            qty = int(rng.integers(1, 20))
            price = R["item"][item - 1]["list_price"]
            amt = round(qty * price, 2)
            promised = od + timedelta(days=7)
            sol.append({"sales_order_line_id": line_id, "sales_order_id": o, "line_num": ln, "item_id": item,
                        "warehouse_id": 1 + line_id % 3, "quantity": qty, "unit_price": price, "discount_amount": 0,
                        "line_amount": amt, "promised_date": promised, "status": "OPEN",
                        "updated_at": ts((od - BASE).days)})
            r = rng.random()
            if r < 0.85:                                     # shipped (some late, some partial)
                ship_id += 1
                late = r > 0.70
                partial = r < 0.08
                sd = promised + timedelta(days=int(rng.integers(1, 10))) if late else od + timedelta(days=int(rng.integers(1, 7)))
                sq = max(1, qty // 2) if partial else qty
                shl.append({"shipment_line_id": ship_id, "shipment_id": ship_id, "sales_order_line_id": line_id,
                            "item_id": item, "warehouse_id": 1 + line_id % 3, "shipped_qty": sq, "ship_date": sd,
                            "carrier": "UPS", "updated_at": ts((sd - BASE).days)})
                itx_id += 1
                itx.append({"inv_txn_id": itx_id, "company_id": 1, "item_id": item, "warehouse_id": 1 + line_id % 3,
                            "txn_type": "SHIP", "txn_date": datetime.combine(sd, datetime.min.time()), "quantity": sq,
                            "unit_cost": R["item"][item - 1]["standard_cost"], "source_doc_type": "SHIPMENT",
                            "source_doc_id": ship_id, "journal_id": None})
                inv_line_id += 1
                la = round(sq * price, 2)
                arl.append({"ar_invoice_line_id": inv_line_id, "ar_invoice_id": inv_id, "line_num": ln,
                            "sales_order_line_id": line_id, "item_id": item, "quantity": sq, "unit_price": price,
                            "line_amount": la, "tax_amount": round(la * 0.08, 2), "revenue_account_id": 4000,
                            "updated_at": ts((sd - BASE).days + 1)})
                inv_total += Decimal(str(la)) + Decimal(str(round(la * 0.08, 2)))
        if inv_total > 0:
            idate = od + timedelta(days=10)
            arh.append({"ar_invoice_id": inv_id, "invoice_number": f"INV{inv_id:06d}", "company_id": 1,
                        "customer_id": cust, "invoice_date": idate, "due_date": idate + timedelta(days=30),
                        "currency": "USD", "invoice_type": "STANDARD", "status": "POSTED", "journal_id": inv_id,
                        "updated_at": ts((idate - BASE).days)})
            pay = rng.random()
            if pay < 0.6:                                   # paid in full or in part
                paid = inv_total if pay < 0.45 else (inv_total / 2).quantize(Decimal("0.01"))
                rec.append({"ar_receipt_id": inv_id, "receipt_number": f"RC{inv_id:06d}", "company_id": 1,
                            "customer_id": cust, "receipt_date": idate + timedelta(days=25), "amount": float(paid),
                            "currency": "USD", "method": "ACH", "status": "CLEARED",
                            "updated_at": ts((idate - BASE).days + 25)})
                app.append({"ar_application_id": inv_id, "ar_receipt_id": inv_id, "ar_invoice_id": inv_id,
                            "applied_amount": float(paid), "applied_date": idate + timedelta(days=25),
                            "updated_at": ts((idate - BASE).days + 25)})
            # balanced GL journal for the invoice: DR AR = CR revenue + CR tax(-> revenue 4100 for simplicity)
            jh.append({"journal_id": inv_id, "journal_number": f"JE{inv_id:07d}", "company_id": 1,
                       "journal_date": idate, "period_id": int(f"{idate.year}{idate.month:02d}") - (0 if idate.year == 2025 else 0),
                       "source_module": "AR", "source_doc_type": "INVOICE", "source_doc_number": f"INV{inv_id:06d}",
                       "description": "AR invoice", "status": "POSTED", "currency": "USD",
                       "posted_at": ts((idate - BASE).days), "created_by": "sys", "updated_at": ts((idate - BASE).days)})
            for acct, dr, cr in ((1100, inv_total, 0), (4000, 0, inv_total)):
                jl_id += 1
                jl.append({"journal_line_id": jl_id, "journal_id": inv_id, "line_num": 1 if dr else 2, "account_id": acct,
                           "cost_center_id": 1, "debit": float(dr), "credit": float(cr), "line_description": None,
                           "customer_id": cust, "vendor_id": None, "item_id": None, "warehouse_id": None,
                           "updated_at": ts((idate - BASE).days)})
    for h in jh:   # period_id = yyyymm -> registry ids are 2025MM / 2026MM
        d = h["journal_date"]
        h["period_id"] = (2025 if d.year == 2025 else 2026) * 100 + d.month
    R.update({"sales_order_header": soh, "sales_order_line": sol, "shipment_line": shl, "ar_invoice_header": arh,
              "ar_invoice_line": arl, "ar_receipt": rec, "ar_receipt_application": app,
              "journal_header": jh, "journal_line": jl})

    # ---------------- Procure to Pay
    poh, pol, grl, aph, apl, pay, papp = [], [], [], [], [], [], []
    pl = 0
    for p in range(1, 151):
        pd_ = BASE + timedelta(days=int(rng.integers(0, 540)))
        ven = int(rng.integers(1, 21))
        poh.append({"po_id": p, "po_number": f"PO{p:06d}", "company_id": 1, "vendor_id": ven, "po_date": pd_,
                    "currency": "USD", "status": "OPEN", "buyer": f"buyer{p % 4}", "updated_at": ts((pd_ - BASE).days)})
        ap_total = Decimal(0)
        for ln in range(1, int(rng.integers(2, 4))):
            pl += 1
            item = int(rng.integers(1, 41))
            qty = int(rng.integers(5, 50))
            price = R["item"][item - 1]["standard_cost"]
            pol.append({"po_line_id": pl, "po_id": p, "line_num": ln, "item_id": item, "warehouse_id": 1 + pl % 3,
                        "ordered_qty": qty, "unit_price": price, "line_amount": round(qty * price, 2),
                        "need_by_date": pd_ + timedelta(days=14), "status": "OPEN", "updated_at": ts((pd_ - BASE).days)})
            rd = pd_ + timedelta(days=int(rng.integers(5, 20)))
            grl.append({"receipt_line_id": pl, "receipt_id": p, "po_line_id": pl, "item_id": item,
                        "warehouse_id": 1 + pl % 3, "received_qty": qty, "receipt_date": rd, "updated_at": ts((rd - BASE).days)})
            itx_id += 1
            itx.append({"inv_txn_id": itx_id, "company_id": 1, "item_id": item, "warehouse_id": 1 + pl % 3,
                        "txn_type": "RECEIPT", "txn_date": datetime.combine(rd, datetime.min.time()), "quantity": qty,
                        "unit_cost": price, "source_doc_type": "RECEIPT", "source_doc_id": pl, "journal_id": None})
            x = rng.random()
            iq = qty + 5 if x < 0.07 else qty                          # qty exception
            ip = round(price * 1.12, 4) if 0.07 <= x < 0.14 else price  # price exception
            la = round(iq * ip, 2)
            apl.append({"ap_invoice_line_id": pl, "ap_invoice_id": p, "line_num": ln, "po_line_id": pl, "item_id": item,
                        "quantity": iq, "unit_price": ip, "line_amount": la, "expense_account_id": 1200,
                        "cost_center_id": 1, "updated_at": ts((rd - BASE).days + 3)})
            ap_total += Decimal(str(la))
        idate = pd_ + timedelta(days=22)
        aph.append({"ap_invoice_id": p, "invoice_number": f"VINV{p:06d}", "company_id": 1, "vendor_id": ven,
                    "invoice_date": idate, "due_date": idate + timedelta(days=45), "currency": "USD", "status": "POSTED",
                    "journal_id": None, "updated_at": ts((idate - BASE).days)})
        if rng.random() < 0.55:
            pay.append({"ap_payment_id": p, "payment_number": f"PAY{p:06d}", "company_id": 1, "vendor_id": ven,
                        "payment_date": idate + timedelta(days=40), "amount": float(ap_total), "currency": "USD",
                        "method": "ACH", "status": "CLEARED", "updated_at": ts((idate - BASE).days + 40)})
            papp.append({"ap_application_id": p, "ap_payment_id": p, "ap_invoice_id": p, "applied_amount": float(ap_total),
                         "applied_date": idate + timedelta(days=40), "updated_at": ts((idate - BASE).days + 40)})
    R.update({"purchase_order_header": poh, "purchase_order_line": pol, "goods_receipt_line": grl,
              "ap_invoice_header": aph, "ap_invoice_line": apl, "ap_payment": pay, "ap_payment_application": papp,
              "inventory_transaction": itx})
    R["inventory_onhand_snapshot"] = []
    R["budget_line"] = [{"budget_line_id": i, "budget_version": "B2026", "company_id": 1, "period_id": 202600 + m,
                         "account_id": 4000, "cost_center_id": 1, "amount": 100000 + 1000 * m, "updated_at": TS0}
                        for i, m in enumerate(range(1, 13), 1)]

    missing = set(reg.tables) - set(R)
    assert not missing, f"generator misses {missing}"
    return {name: to_arrow(R[name], reg.tables[name]) for name in reg.tables}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--registry", default="conf/source_registry.yaml")
    ap.add_argument("--out", required=True, help="folder (local or s3://) for Delta tables")
    a = ap.parse_args()
    from deltalake import write_deltalake
    for name, tbl in generate(load_registry(a.registry)).items():
        write_deltalake(f"{a.out.rstrip('/')}/{name}", tbl, mode="overwrite",
                        configuration={"delta.enableChangeDataFeed": "true"})
        print(f"{name:28s} {tbl.num_rows:>7,} rows")
