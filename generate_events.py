"""
generate_events.py — Generates events.jsonl from Brigade Road sales data.

Run: python generate_events.py
Output: events.jsonl (submit this file with your submission)

Each line is a valid JSON object following the event schema.
Events are generated for all 24 real transactions on 10 April 2026,
plus non-converting visitors at 3:1 ratio (25% conversion rate).
"""
import csv
import json
import uuid
import random
from datetime import datetime, timezone, timedelta
from pathlib import Path

random.seed(42)  # reproducible output

STORE_ID  = "ST1008"
STORE_NAME = "Brigade_Bangalore"
CAMERA_ID = "cam-001"
DATE      = "2026-04-10"

BRAND_ZONE = {
    "Good Vibes": "zone-top-shelf",
    "DERMDOC": "zone-top-shelf",
    "Minimalist": "zone-top-shelf",
    "Aqualogica": "zone-top-shelf",
    "Juicy Chemistry": "zone-top-shelf",
    "COSRX": "zone-top-shelf",
    "Round Lab": "zone-top-shelf",
    "Bare Anatomy": "zone-top-shelf",
    "Foxtale": "zone-top-shelf",
    "Beauty of Joseon": "zone-top-shelf",
    "Maybelline": "zone-bottom-shelf",
    "Faces Canada": "zone-bottom-shelf",
    "Lakme": "zone-bottom-shelf",
    "Swiss Beauty": "zone-bottom-shelf",
    "NY Bae": "zone-bottom-shelf",
    "Alps Goodness": "zone-bottom-shelf",
    "Carmesi": "zone-bottom-shelf",
    "Cuffs N Lashes": "zone-bottom-shelf",
    "Renee": "zone-bottom-shelf",
    "GUBB": "zone-bottom-shelf",
    "Neutrogena": "zone-bottom-shelf",
    "Streax": "zone-bottom-shelf",
}

ZONE_META = {
    "zone-entrance":       ("Entrance",                  "entrance"),
    "zone-top-shelf":      ("Top Shelf (Korean/DermDoc)", "aisle"),
    "zone-bottom-shelf":   ("Bottom Shelf (Maybelline)",  "aisle"),
    "zone-foh":            ("F.O.H.",                    "display"),
    "zone-fragrance-nail": ("Fragrance & Nail Unit",     "aisle"),
    "zone-makeup-unit":    ("Makeup Island",             "display"),
    "zone-cash-counter":   ("Cash Counter",              "checkout"),
    "zone-accessories-pmu":("Accessories & PMU",         "display"),
    "zone-exit":           ("Exit",                      "exit"),
}

def zref(zone_id):
    name, ztype = ZONE_META.get(zone_id, (zone_id, "aisle"))
    return {"zone_id": zone_id, "zone_name": name, "zone_type": ztype}

def bbox(cx=320, cy=320):
    w = random.uniform(40, 70)
    h = random.uniform(90, 130)
    return {
        "x1": round(cx - w/2, 2), "y1": round(cy - h/2, 2),
        "x2": round(cx + w/2, 2), "y2": round(cy + h/2, 2),
        "conf": round(random.uniform(0.60, 0.95), 3)
    }

def make_event(event_type, track_id, ts, extra=None):
    base = {
        "event_id":      str(uuid.uuid4()),
        "event_version": "1.0",
        "event_type":    event_type,
        "store_id":      STORE_ID,
        "store_name":    STORE_NAME,
        "camera_id":     CAMERA_ID,
        "ts":            ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "frame_no":      random.randint(1, 50000),
        "track_id":      track_id,
    }
    if extra:
        base.update(extra)
    return base

def load_orders():
    path = Path("data/sales_data.csv")
    if not path.exists():
        print("WARNING: data/sales_data.csv not found — using synthetic data")
        return []
    order_map = {}
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            oid = row["order_id"]
            if oid not in order_map:
                try:
                    dt = datetime.strptime(
                        f"{row['order_date']} {row['order_time']}",
                        "%d-%m-%Y %H:%M:%S"
                    ).replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
                order_map[oid] = {
                    "order_id":    oid,
                    "customer_id": row.get("customer_number", "guest"),
                    "order_time":  dt,
                    "brands":      [],
                    "departments": [],
                    "salesperson": row.get("salesperson_name", ""),
                    "gmv":         0.0,
                    "nmv":         0.0,
                    "items":       0,
                }
            order_map[oid]["brands"].append(row.get("brand_name", ""))
            order_map[oid]["departments"].append(row.get("dep_name", ""))
            order_map[oid]["gmv"]   += float(row.get("GMV") or 0)
            order_map[oid]["nmv"]   += float(row.get("NMV") or 0)
            order_map[oid]["items"] += int(row.get("qty") or 0)
    return sorted(order_map.values(), key=lambda o: o["order_time"])

def zones_for_order(order):
    zones = ["zone-entrance", "zone-foh"]
    for brand in order["brands"]:
        z = BRAND_ZONE.get(brand)
        if z and z not in zones:
            zones.append(z)
    if "fragrance" in order["departments"]:
        zones.append("zone-fragrance-nail")
    if "makeup" in order["departments"]:
        zones.append("zone-makeup-unit")
    if "zone-cash-counter" not in zones:
        zones.append("zone-cash-counter")
    return zones

def generate_customer_events(track_id, entry_ts, zones, dwell_total_s,
                              converted, order, is_staff=False):
    events = []
    time_per_zone = dwell_total_s / max(len(zones), 1)
    current_ts = entry_ts

    # store.enter
    events.append(make_event("store.enter", track_id, current_ts, {
        "total_in_store": random.randint(5, 25),
        "is_staff": is_staff,
        "bbox": bbox(),
    }))

    # track.start
    events.append(make_event("track.start", track_id, current_ts, {
        "bbox":          bbox(),
        "speed_px_s":    0.0,
        "direction_deg": round(random.uniform(0, 360), 1),
        "zones":         [zref(zones[0])] if zones else [],
        "is_staff":      is_staff,
        "entry_zone":    zref(zones[0]) if zones else None,
    }))

    # zone enter/update/exit for each zone
    for z_id in zones:
        zone_entry_ts = current_ts

        # zone.enter
        events.append(make_event("zone.enter", track_id, zone_entry_ts, {
            "zone":      zref(z_id),
            "bbox":      bbox(),
            "occupancy": random.randint(1, 8),
        }))

        # track.update (mid-zone)
        mid_ts = zone_entry_ts + timedelta(seconds=time_per_zone / 2)
        events.append(make_event("track.update", track_id, mid_ts, {
            "bbox":          bbox(),
            "speed_px_s":    round(random.uniform(0, 45), 2),
            "direction_deg": round(random.uniform(0, 360), 1),
            "zones":         [zref(z_id)],
            "dwell_s":       round(time_per_zone / 2, 2),
            "is_staff":      is_staff,
        }))

        # zone.dwell heartbeat
        events.append(make_event("zone.dwell", track_id, mid_ts, {
            "zone":    zref(z_id),
            "dwell_s": round(time_per_zone / 2, 2),
        }))

        current_ts = zone_entry_ts + timedelta(seconds=time_per_zone)

        # zone.exit
        events.append(make_event("zone.exit", track_id, current_ts, {
            "zone":      zref(z_id),
            "dwell_s":   round(time_per_zone, 2),
            "occupancy": max(0, random.randint(0, 7)),
        }))

    # purchase event if converted
    if converted and order:
        events.append(make_event("purchase", track_id, current_ts, {
            "order_id":    order["order_id"],
            "customer_id": order["customer_id"],
            "gmv":         round(order["gmv"], 2),
            "nmv":         round(order["nmv"], 2),
            "items":       order["items"],
            "salesperson": order["salesperson"],
            "department":  order["departments"][0] if order["departments"] else "",
        }))

    exit_ts = entry_ts + timedelta(seconds=dwell_total_s)

    # track.end
    events.append(make_event("track.end", track_id, exit_ts, {
        "bbox":              bbox(),
        "total_dwell_s":     round(dwell_total_s, 2),
        "zones_visited":     zones,
        "reached_checkout":  "zone-cash-counter" in zones,
        "converted":         converted,
        "exit_zone":         zref("zone-exit"),
        "speed_px_s":        round(random.uniform(5, 30), 2),
        "direction_deg":     round(random.uniform(0, 360), 1),
    }))

    # store.exit
    events.append(make_event("store.exit", track_id, exit_ts, {
        "total_dwell_s":    round(dwell_total_s, 2),
        "zones_visited":    zones,
        "reached_checkout": "zone-cash-counter" in zones,
        "converted":        converted,
        "total_in_store":   random.randint(3, 20),
    }))

    return events


def main():
    print("Loading Brigade Road sales data...")
    orders = load_orders()

    if not orders:
        # Synthetic fallback
        orders = [{"order_id": f"10434{i:04d}", "customer_id": f"98{i:08d}",
                   "order_time": datetime(2026,4,10,12+i//3,i*7%60,0,tzinfo=timezone.utc),
                   "brands":["Maybelline"],"departments":["makeup"],
                   "salesperson":"Staff","gmv":1800.0,"nmv":1450.0,"items":2}
                  for i in range(24)]

    print(f"Generating events for {len(orders)} orders...")

    all_events = []
    track_id = 1
    conv_rate = 0.25
    extra_ratio = 3  # 3 non-converters per buyer

    # Add 5 staff tracks at store open
    store_open = datetime(2026, 4, 10, 10, 0, 0, tzinfo=timezone.utc)
    staff_zones = ["zone-entrance","zone-foh","zone-top-shelf",
                   "zone-bottom-shelf","zone-cash-counter"]
    for i in range(5):
        staff_entry = store_open + timedelta(minutes=i*5)
        staff_events = generate_customer_events(
            track_id=track_id,
            entry_ts=staff_entry,
            zones=staff_zones,
            dwell_total_s=random.uniform(18000, 32400),  # 5-9 hours
            converted=False,
            order=None,
            is_staff=True,
        )
        all_events.extend(staff_events)
        track_id += 1

    # Generate events for each real order + non-converters
    for order in orders:
        purchase_ts = order["order_time"]

        # Non-converting visitors before this purchase
        for _ in range(extra_ratio):
            entry_ts = purchase_ts - timedelta(
                seconds=random.uniform(300, 1800)
            )
            dwell = random.uniform(60, 480)
            zones = random.sample(
                ["zone-entrance","zone-foh","zone-top-shelf",
                 "zone-bottom-shelf","zone-makeup-unit","zone-exit"],
                k=random.randint(2, 4)
            )
            nc_events = generate_customer_events(
                track_id=track_id,
                entry_ts=entry_ts,
                zones=zones,
                dwell_total_s=dwell,
                converted=False,
                order=None,
                is_staff=False,
            )
            all_events.extend(nc_events)
            track_id += 1

        # Real purchasing customer
        dwell = random.uniform(300, 900)
        entry_ts = purchase_ts - timedelta(seconds=dwell)
        zones = zones_for_order(order)
        cust_events = generate_customer_events(
            track_id=track_id,
            entry_ts=entry_ts,
            zones=zones,
            dwell_total_s=dwell,
            converted=True,
            order=order,
            is_staff=False,
        )
        all_events.extend(cust_events)
        track_id += 1

    # Sort all events by timestamp
    all_events.sort(key=lambda e: e["ts"])

    # Write JSONL
    output_path = Path("events.jsonl")
    with open(output_path, "w", encoding="utf-8") as f:
        for event in all_events:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")

    print(f"\n✅ Generated {len(all_events)} events → {output_path}")
    print(f"   Track IDs: 1 — {track_id - 1}")
    print(f"   Staff tracks: 5 (track_ids 1-5)")
    print(f"   Customer tracks: {track_id - 6}")
    print(f"   Purchasing customers: {len(orders)}")
    print(f"   Non-converting visitors: {len(orders) * extra_ratio}")
    print(f"\n   Event type breakdown:")

    from collections import Counter
    counts = Counter(e["event_type"] for e in all_events)
    for etype, count in sorted(counts.items()):
        print(f"     {etype:<25} {count:>5}")

    # Validate JSONL
    print("\n🔍 Validating JSONL format...")
    errors = 0
    with open(output_path, encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                required = ["event_id","event_type","store_id","camera_id","ts","track_id"]
                for field in required:
                    if field not in obj:
                        print(f"  Line {i}: missing field '{field}'")
                        errors += 1
            except json.JSONDecodeError as e:
                print(f"  Line {i}: invalid JSON — {e}")
                errors += 1

    if errors == 0:
        print(f"✅ All {i} lines are valid JSONL")
    else:
        print(f"❌ {errors} validation errors found")

    print(f"\n📁 Submit this file: {output_path.absolute()}")


if __name__ == "__main__":
    main()