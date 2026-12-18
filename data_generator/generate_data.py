"""
Synthetic data generator for the Contoso Pharma supply-chain project.

Every company, product, distributor and number produced here is invented.
The output imitates three source systems that land files in the Lakehouse:

  1. ERP sales-order extracts   -> CSV, one file per month (SFTP drop)
  2. WMS inventory snapshots     -> JSON Lines, weekly snapshots, one file per month (REST API)
  3. Cold-chain shipment feed    -> JSON, one file per month (IoT logger REST API)
  + master data (products, distributors, depots) as CSV

Realistic data-quality problems are injected on purpose (duplicates, mixed
date formats, padded / lower-case codes, missing keys, unknown products) so
the silver layer has real cleansing work to do.

Usage:  python data_generator/generate_data.py --out Files/landing --seed 42
"""
import argparse
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

START = date(2025, 4, 1)   # Indian FY 2025-26
END = date(2026, 3, 31)

# ----------------------------------------------------------------------------
# Master data
# ----------------------------------------------------------------------------
PRODUCTS = [
    # generic, strength, form, therapeutic area, MRP (INR / pack), pack size, cold chain, shelf life (months)
    ("Atorvastatin", "10 mg", "Tablet", "Cardiology", 112, 10, False, 24),
    ("Atorvastatin", "20 mg", "Tablet", "Cardiology", 189, 10, False, 24),
    ("Amlodipine", "5 mg", "Tablet", "Cardiology", 58, 10, False, 36),
    ("Telmisartan", "40 mg", "Tablet", "Cardiology", 96, 10, False, 24),
    ("Clopidogrel", "75 mg", "Tablet", "Cardiology", 132, 10, False, 24),
    ("Metoprolol", "50 mg", "Tablet", "Cardiology", 74, 10, False, 36),
    ("Metformin", "500 mg", "Tablet", "Diabetology", 38, 15, False, 36),
    ("Metformin SR", "1000 mg", "Tablet", "Diabetology", 89, 15, False, 24),
    ("Glimepiride", "2 mg", "Tablet", "Diabetology", 92, 10, False, 24),
    ("Sitagliptin", "100 mg", "Tablet", "Diabetology", 315, 10, False, 24),
    ("Insulin Glargine", "100 IU/ml", "Injection", "Diabetology", 698, 1, True, 18),
    ("Insulin Human Mix 30/70", "40 IU/ml", "Injection", "Diabetology", 172, 1, True, 18),
    ("Amoxicillin", "500 mg", "Capsule", "Anti-infectives", 84, 10, False, 24),
    ("Amoxicillin + Clavulanate", "625 mg", "Tablet", "Anti-infectives", 205, 10, False, 24),
    ("Azithromycin", "500 mg", "Tablet", "Anti-infectives", 119, 3, False, 36),
    ("Cefixime", "200 mg", "Tablet", "Anti-infectives", 109, 10, False, 24),
    ("Ceftriaxone", "1 g", "Injection", "Anti-infectives", 64, 1, False, 24),
    ("Doxycycline", "100 mg", "Capsule", "Anti-infectives", 51, 10, False, 36),
    ("Paracetamol", "500 mg", "Tablet", "Analgesics", 22, 15, False, 48),
    ("Paracetamol", "650 mg", "Tablet", "Analgesics", 31, 15, False, 48),
    ("Diclofenac", "50 mg", "Tablet", "Analgesics", 28, 10, False, 36),
    ("Aceclofenac + Paracetamol", "100/325 mg", "Tablet", "Analgesics", 64, 10, False, 24),
    ("Ibuprofen", "400 mg", "Tablet", "Analgesics", 19, 15, False, 36),
    ("Montelukast + Levocetirizine", "10/5 mg", "Tablet", "Respiratory", 156, 10, False, 24),
    ("Salbutamol", "100 mcg", "Inhaler", "Respiratory", 148, 1, False, 24),
    ("Budesonide + Formoterol", "200/6 mcg", "Inhaler", "Respiratory", 402, 1, False, 24),
    ("Levocetirizine", "5 mg", "Tablet", "Respiratory", 46, 10, False, 36),
    ("Ambroxol Syrup", "30 mg/5 ml", "Syrup", "Respiratory", 98, 1, False, 24),
    ("Pantoprazole", "40 mg", "Tablet", "Gastro", 128, 15, False, 24),
    ("Rabeprazole + Domperidone", "20/30 mg", "Capsule", "Gastro", 146, 15, False, 24),
    ("Ondansetron", "4 mg", "Tablet", "Gastro", 68, 10, False, 36),
    ("Oral Rehydration Salts", "21.8 g", "Sachet", "Gastro", 21, 1, False, 36),
    ("Hepatitis B Vaccine", "20 mcg/ml", "Injection", "Vaccines", 285, 1, True, 24),
    ("Tetanus Toxoid Vaccine", "0.5 ml", "Injection", "Vaccines", 32, 1, True, 24),
    ("Influenza Vaccine (Quadrivalent)", "0.5 ml", "Injection", "Vaccines", 1650, 1, True, 12),
    ("Rabies Vaccine", "2.5 IU", "Injection", "Vaccines", 395, 1, True, 36),
]

BRAND_PREFIX = ["Cardi", "Vaso", "Glu", "Medi", "Cura", "Respi", "Gastra", "Immu", "Pyra", "Zeno", "Nova", "Theri"]

# Monthly seasonality multipliers by therapeutic area (Apr..Mar)
SEASONALITY = {
    "Cardiology":      [1.00, 1.00, 1.00, 1.00, 1.00, 1.00, 1.02, 1.03, 1.05, 1.05, 1.02, 1.04],
    "Diabetology":     [1.00, 1.00, 1.01, 1.01, 1.02, 1.02, 1.03, 1.03, 1.04, 1.04, 1.05, 1.06],
    "Anti-infectives": [0.90, 0.95, 1.15, 1.35, 1.40, 1.25, 1.05, 0.95, 0.90, 0.90, 0.85, 0.85],
    "Analgesics":      [1.00, 0.98, 1.05, 1.15, 1.18, 1.10, 1.02, 1.00, 1.05, 1.05, 1.00, 0.98],
    "Respiratory":     [0.80, 0.75, 0.85, 0.95, 0.95, 1.00, 1.15, 1.35, 1.45, 1.40, 1.20, 0.95],
    "Gastro":          [1.10, 1.25, 1.30, 1.20, 1.10, 1.00, 0.95, 0.90, 0.90, 0.90, 0.95, 1.05],
    "Vaccines":        [0.85, 0.85, 0.90, 0.95, 1.00, 1.25, 1.40, 1.20, 0.95, 0.90, 0.90, 0.85],
}

DEPOTS = [
    ("DEP-MUM", "Bhiwandi Depot", "Mumbai", "Maharashtra", "West"),
    ("DEP-DEL", "Kundli Depot", "Sonipat", "Haryana", "North"),
    ("DEP-KOL", "Dankuni Depot", "Kolkata", "West Bengal", "East"),
    ("DEP-CHE", "Sriperumbudur Depot", "Chennai", "Tamil Nadu", "South"),
    ("DEP-HYD", "Shamshabad Depot", "Hyderabad", "Telangana", "South"),
    ("DEP-AHM", "Changodar Depot", "Ahmedabad", "Gujarat", "West"),
]

CITIES = {  # city, state -> serving depot
    "DEP-MUM": [("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"), ("Nagpur", "Maharashtra"), ("Nashik", "Maharashtra"), ("Panaji", "Goa")],
    "DEP-DEL": [("New Delhi", "Delhi"), ("Gurugram", "Haryana"), ("Lucknow", "Uttar Pradesh"), ("Jaipur", "Rajasthan"), ("Chandigarh", "Chandigarh"), ("Dehradun", "Uttarakhand")],
    "DEP-KOL": [("Kolkata", "West Bengal"), ("Patna", "Bihar"), ("Bhubaneswar", "Odisha"), ("Guwahati", "Assam"), ("Ranchi", "Jharkhand")],
    "DEP-CHE": [("Chennai", "Tamil Nadu"), ("Coimbatore", "Tamil Nadu"), ("Madurai", "Tamil Nadu"), ("Kochi", "Kerala"), ("Bengaluru", "Karnataka")],
    "DEP-HYD": [("Hyderabad", "Telangana"), ("Vijayawada", "Andhra Pradesh"), ("Visakhapatnam", "Andhra Pradesh"), ("Warangal", "Telangana")],
    "DEP-AHM": [("Ahmedabad", "Gujarat"), ("Surat", "Gujarat"), ("Vadodara", "Gujarat"), ("Indore", "Madhya Pradesh"), ("Bhopal", "Madhya Pradesh")],
}

DIST_NAME_A = ["Shree", "Sai", "Om", "New", "Jai", "Sri", "Maa", "Ganesh", "Lakshmi", "Krishna", "Balaji", "Arihant", "Mahavir", "Sunrise", "Prime", "Apex"]
DIST_NAME_B = ["Medical Agencies", "Pharma Distributors", "Medicos", "Healthcare", "Drug House", "Pharma", "Medi Links", "Life Sciences Traders"]


def build_masters(rng: random.Random):
    products = []
    for i, (generic, strength, form, ta, mrp, pack, cold, shelf) in enumerate(PRODUCTS, start=1):
        brand = f"{rng.choice(BRAND_PREFIX)}{generic.split()[0][:3].lower()} {strength.split()[0]}"
        products.append(dict(
            product_code=f"CP{1000 + i}",
            brand_name=brand,
            generic_name=generic,
            strength=strength,
            dosage_form=form,
            therapeutic_area=ta,
            pack_size=pack,
            mrp_inr=mrp,
            ptr_inr=round(mrp * 0.80 / 1.12, 2),      # price to retailer (ex-GST)
            pts_inr=round(mrp * 0.80 / 1.12 * 0.9, 2),  # price to stockist (what the distributor pays)
            unit_cost_inr=round(mrp * 0.80 / 1.12 * 0.9 * rng.uniform(0.38, 0.55), 2),
            cold_chain_flag="Y" if cold else "N",
            shelf_life_months=shelf,
        ))

    depots = [dict(depot_code=c, depot_name=n, city=ci, state=s, region=r) for c, n, ci, s, r in DEPOTS]

    distributors, used = [], set()
    n = 1
    for depot, cities in CITIES.items():
        for city, state in cities:
            for _ in range(rng.randint(2, 4)):
                while True:
                    name = f"{rng.choice(DIST_NAME_A)} {rng.choice(DIST_NAME_B)}"
                    if (name, city) not in used:
                        used.add((name, city))
                        break
                distributors.append(dict(
                    distributor_id=f"D{n:04d}",
                    distributor_name=f"{name}, {city}",
                    city=city, state=state,
                    serving_depot=depot,
                    tier=rng.choices(["A", "B", "C"], weights=[2, 4, 4])[0],
                    credit_days=rng.choice([15, 21, 30, 45]),
                    onboarded_on=(date(2018, 1, 1) + timedelta(days=rng.randint(0, 2500))).isoformat(),
                ))
                n += 1
    return products, depots, distributors


def daterange(a, b):
    d = a
    while d <= b:
        yield d
        d += timedelta(days=1)


def month_index(d: date) -> int:
    return (d.month - 4) % 12


def generate(out: Path, seed: int):
    rng = random.Random(seed)
    np_rng = np.random.default_rng(seed)
    out.mkdir(parents=True, exist_ok=True)
    for sub in ["master", "erp_sales_orders", "wms_inventory", "coldchain_shipments"]:
        (out / sub).mkdir(exist_ok=True)

    products, depots, distributors = build_masters(rng)
    pd.DataFrame(products).to_csv(out / "master" / "products.csv", index=False)
    pd.DataFrame(depots).to_csv(out / "master" / "depots.csv", index=False)
    pd.DataFrame(distributors).to_csv(out / "master" / "distributors.csv", index=False)

    prod_by_code = {p["product_code"]: p for p in products}
    tier_orders_per_week = {"A": 4.0, "B": 2.2, "C": 1.2}
    tier_qty = {"A": 3.0, "B": 1.6, "C": 1.0}
    # each distributor stocks a subset of the portfolio
    dist_portfolio = {
        d["distributor_id"]: rng.sample(list(prod_by_code), k=rng.randint(14, len(products)))
        for d in distributors
    }
    # per-depot service quality (drives OTIF and fill-rate differences)
    depot_quality = {"DEP-MUM": 0.95, "DEP-DEL": 0.91, "DEP-KOL": 0.84, "DEP-CHE": 0.94, "DEP-HYD": 0.92, "DEP-AHM": 0.96}

    # --------------------------------------------------------------- orders
    order_rows, ship_rows = [], []
    order_no = 500000
    for d in daterange(START, END):
        if d.weekday() == 6:      # no orders on Sundays
            continue
        mi = month_index(d)
        for dist in distributors:
            p_order = tier_orders_per_week[dist["tier"]] / 6
            if rng.random() > p_order:
                continue
            order_no += 1
            order_id = f"SO{order_no}"
            depot = dist["serving_depot"]
            quality = depot_quality[depot]
            n_lines = rng.randint(2, 7)
            lines = rng.sample(dist_portfolio[dist["distributor_id"]], k=min(n_lines, len(dist_portfolio[dist["distributor_id"]])))
            promised = d + timedelta(days=rng.choice([2, 2, 3, 3, 4]))
            dispatched = d + timedelta(days=rng.choice([0, 1, 1, 1, 2]))
            delay = 0 if rng.random() < quality else rng.choice([1, 1, 2, 3, 4])
            delivered = promised - timedelta(days=rng.choice([0, 0, 0, 1])) + timedelta(days=delay)
            has_cold = False
            for ln, code in enumerate(lines, start=1):
                p = prod_by_code[code]
                base = {"Tablet": 60, "Capsule": 45, "Injection": 25, "Inhaler": 20, "Syrup": 30, "Sachet": 80}[p["dosage_form"]]
                qty = max(1, int(np_rng.gamma(2.0, base / 2.0) * tier_qty[dist["tier"]] * SEASONALITY[p["therapeutic_area"]][mi]))
                # Oct-Nov Kolkata depot stock-out on respiratory = lower fill
                fill = 1.0 if rng.random() < 1 - (1 - quality) * 0.35 else rng.uniform(0.4, 0.95)
                if depot == "DEP-KOL" and p["therapeutic_area"] == "Respiratory" and d.month in (11, 12):
                    fill = min(fill, rng.uniform(0.3, 0.8))
                invoiced = int(round(qty * fill))
                disc = rng.choice([0, 0, 0, 2, 2.5, 5, 7.5])
                status = "INVOICED" if invoiced == qty else ("PARTIAL" if invoiced > 0 else "BACKORDER")
                order_rows.append(dict(
                    order_id=order_id, order_line=ln, order_date=d.isoformat(),
                    distributor_id=dist["distributor_id"], depot_code=depot,
                    product_code=code, ordered_qty=qty, invoiced_qty=invoiced,
                    unit_price_inr=p["pts_inr"], discount_pct=disc,
                    line_status=status, promised_delivery_date=promised.isoformat(),
                ))
                has_cold = has_cold or p["cold_chain_flag"] == "Y"
            # one shipment per order
            dispatch_ts = datetime.combine(dispatched, datetime.min.time()) + timedelta(hours=rng.randint(9, 19), minutes=rng.randint(0, 59))
            delivered_ts = datetime.combine(delivered, datetime.min.time()) + timedelta(hours=rng.randint(9, 20), minutes=rng.randint(0, 59))
            if delivered_ts <= dispatch_ts:
                delivered_ts = dispatch_ts + timedelta(hours=rng.randint(6, 30))
            rec = dict(
                shipmentId=f"SH{order_no}", orderId=order_id, originDepot=depot,
                destinationDistributor=dist["distributor_id"],
                carrier=rng.choice(["Carrier-A", "Carrier-B", "Carrier-C"]),
                dispatchTs=dispatch_ts.isoformat(), deliveredTs=delivered_ts.isoformat(),
                promisedDate=promised.isoformat(), coldChain=has_cold,
            )
            if has_cold:
                # 2-8 C requirement; summer months and East region see more excursions
                excursion_p = 0.03 + (0.04 if d.month in (4, 5, 6) else 0) + (0.03 if depot == "DEP-KOL" else 0)
                excursion = rng.random() < excursion_p
                readings = [round(rng.uniform(3.0, 7.0), 1) for _ in range(rng.randint(8, 16))]
                if excursion:
                    k = rng.randint(1, 3)
                    for j in rng.sample(range(len(readings)), k):
                        readings[j] = round(rng.uniform(8.6, 12.5), 1) if rng.random() < 0.85 else round(rng.uniform(0.2, 1.8), 1)
                rec["telemetry"] = {"loggerId": f"LG-{rng.randint(1000, 9999)}", "intervalMinutes": 30, "tempC": readings}
            ship_rows.append(rec)

    orders = pd.DataFrame(order_rows)

    # ------------------------------------------------ inject data-quality issues
    n = len(orders)
    idx = orders.sample(frac=0.004, random_state=seed).index           # exact duplicates (re-sent extract)
    orders = pd.concat([orders, orders.loc[idx]], ignore_index=True)
    idx = orders.sample(frac=0.02, random_state=seed + 1).index        # dd-mm-yyyy dates from a legacy plant
    orders.loc[idx, "order_date"] = pd.to_datetime(orders.loc[idx, "order_date"]).dt.strftime("%d-%m-%Y")
    idx = orders.sample(frac=0.015, random_state=seed + 2).index       # lower-case / padded codes
    orders.loc[idx, "product_code"] = "  " + orders.loc[idx, "product_code"].str.lower() + " "
    idx = orders.sample(frac=0.002, random_state=seed + 3).index       # missing distributor key
    orders.loc[idx, "distributor_id"] = None
    idx = orders.sample(frac=0.001, random_state=seed + 4).index       # discontinued / unknown SKU
    orders.loc[idx, "product_code"] = "CP0999"
    # returns: credit notes come through as negative quantities
    ret = orders.sample(frac=0.006, random_state=seed + 5).copy()
    ret["order_id"] = "CN" + ret["order_id"].str[2:]
    ret["ordered_qty"] = -(ret["invoiced_qty"].clip(lower=1) * 0.2).round().astype(int).clip(lower=1)
    ret["invoiced_qty"] = ret["ordered_qty"]
    ret["line_status"] = "RETURNED"
    orders = pd.concat([orders, ret], ignore_index=True).sample(frac=1, random_state=seed).reset_index(drop=True)

    def month_key(s):
        iso = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
        legacy = pd.to_datetime(s, format="%d-%m-%Y", errors="coerce")
        return iso.fillna(legacy).dt.strftime("%Y%m")

    orders["_m"] = month_key(orders["order_date"])
    for m, g in orders.groupby("_m"):
        g.drop(columns="_m").to_csv(out / "erp_sales_orders" / f"erp_sales_orders_{m}.csv", index=False)

    ships = pd.DataFrame(ship_rows)
    ships["_m"] = pd.to_datetime(ships["dispatchTs"]).dt.strftime("%Y%m")
    for m, g in ships.groupby("_m"):
        recs = g.drop(columns="_m").to_dict(orient="records")
        recs = [{k: v for k, v in r.items() if not (isinstance(v, float) and np.isnan(v))} for r in recs]
        payload = {"source": "coldchain-logger-api", "extractedAt": f"{m[:4]}-{m[4:]}-28T23:00:00Z", "count": len(recs), "shipments": recs}
        (out / "coldchain_shipments" / f"shipments_{m}.json").write_text(json.dumps(payload, separators=(",", ":")))

    # --------------------------------------------------- weekly inventory snapshots
    # stock simulated from monthly demand per depot/product with batches of varying age
    demand = (orders[orders["line_status"] != "RETURNED"]
              .assign(product_code=lambda x: x["product_code"].str.strip().str.upper())
              .groupby(["depot_code", "product_code"])["ordered_qty"].sum() / 52).to_dict()
    batch_seq = 1
    batches = {}  # (depot, product) -> list of dicts
    for dep in depots:
        for p in products:
            weekly = demand.get((dep["depot_code"], p["product_code"]), 0)
            if weekly == 0:
                continue
            lst = []
            for _ in range(rng.randint(2, 4)):
                mfg = START - timedelta(days=rng.randint(30, 30 * (p["shelf_life_months"] - 3)))
                lst.append(dict(batch=f"B{p['product_code'][2:]}{batch_seq:05d}", mfg=mfg,
                                exp=mfg + timedelta(days=30 * p["shelf_life_months"]),
                                qty=int(weekly * rng.uniform(1.0, 3.5))))
                batch_seq += 1
            if rng.random() < 0.15:   # over-stocked slow mover: old batch expiring during the year
                exp = START + timedelta(days=rng.randint(45, 430))
                lst.append(dict(batch=f"B{p['product_code'][2:]}{batch_seq:05d}",
                                mfg=exp - timedelta(days=30 * p["shelf_life_months"]),
                                exp=exp, qty=int(weekly * rng.uniform(15, 40))))
                batch_seq += 1
            batches[(dep["depot_code"], p["product_code"])] = (weekly, lst)

    inv_lines = {}
    snap = START
    while snap <= END:
        snap_m = snap.strftime("%Y%m")
        for (depot, code), (weekly, lst) in batches.items():
            p = prod_by_code[code]
            # consume FEFO
            need = int(weekly * rng.uniform(0.8, 1.2))
            for b in sorted((b for b in lst if b["exp"] > snap), key=lambda x: x["exp"]):
                take = min(b["qty"], need)
                b["qty"] -= take
                need -= take
            # expired stock gets quarantined (kept in snapshot with status)
            # replenish when below ~4 weeks cover
            if sum(b["qty"] for b in lst if b["exp"] > snap) < weekly * 4:
                mfg = snap - timedelta(days=rng.randint(10, 60))
                lst.append(dict(batch=f"B{code[2:]}{batch_seq:05d}", mfg=mfg,
                                exp=mfg + timedelta(days=30 * p["shelf_life_months"]),
                                qty=int(weekly * rng.uniform(4, 7))))
                batch_seq += 1
            # occasional short-dated receipt (e.g. a transfer from another depot)
            if rng.random() < 0.012:
                exp = snap + timedelta(days=rng.randint(70, 160))
                lst.append(dict(batch=f"B{code[2:]}{batch_seq:05d}",
                                mfg=exp - timedelta(days=30 * p["shelf_life_months"]),
                                exp=exp, qty=int(weekly * rng.uniform(10, 22))))
                batch_seq += 1
            # empty batches drop out; expired stock is destroyed 4 weeks after expiry
            lst[:] = [b for b in lst if b["qty"] > 0 and b["exp"] > snap - timedelta(days=28)]
            for b in lst:
                inv_lines.setdefault(snap_m, []).append(dict(
                    snapshotDate=snap.isoformat(), depot=depot, sku=code, batchNo=b["batch"],
                    mfgDate=b["mfg"].isoformat(), expiryDate=b["exp"].isoformat(),
                    qtyOnHand=b["qty"], stockStatus="QUARANTINE" if b["exp"] <= snap else "AVAILABLE",
                ))
        snap += timedelta(days=7)

    for m, rows in inv_lines.items():
        with open(out / "wms_inventory" / f"wms_inventory_{m}.jsonl", "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")

    print(f"products={len(products)} depots={len(depots)} distributors={len(distributors)}")
    print(f"order lines (incl. injected issues)={len(orders)} shipments={len(ships)} inventory rows={sum(len(v) for v in inv_lines.values())}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="Files/landing")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    generate(Path(a.out), a.seed)
