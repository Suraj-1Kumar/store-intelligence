"""
pipeline/simulator.py — Data-driven simulation mode.

ENGINEERING RATIONALE (in CHOICES.md):
  When no CCTV footage is available (demo/CI environment), this module
  reconstructs a plausible visitor stream from the actual POS sales data.

  Key insight: every purchase = one customer who DEFINITELY entered the store.
  We use the purchase timestamps as anchors and work backwards:
    - Customer entered N minutes before purchase time
    - Customer browsed 1-3 zones based on what they bought
    - ~75% of store visitors do NOT purchase (25% conversion — typical beauty retail)
      so we add synthetic non-converting visitors between purchases

  This gives us a time-accurate simulation that:
    (a) produces the correct number of real purchasers
    (b) estimates total footfall at a realistic conversion rate
    (c) maps zone visits to actual products purchased

  The pipeline emits EXACTLY the same event schema as the real YOLO detector,
  so the API, funnel, and anomaly layers are completely unaware of the mode.
"""
from __future__ import annotations
import asyncio
import csv
import logging
import math
import random
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from config.settings import Settings
from models.events import (
    BBox, ZoneRef, LiveMetrics, LiveFunnel, FunnelStage,
    TrackStartEvent, TrackUpdateEvent, TrackEndEvent,
    ZoneEnterEvent, ZoneExitEvent,
    StoreEnterEvent, StoreExitEvent, PurchaseEvent,
)

logger = logging.getLogger(__name__)

# --- Brigade Road brand → zone mapping (mirrors zones.yaml) ---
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
    "zone-entrance":      ("Entrance",                    "entrance"),
    "zone-top-shelf":     ("Top Shelf (Korean / DermDoc)", "aisle"),
    "zone-bottom-shelf":  ("Bottom Shelf (Maybelline / FC)","aisle"),
    "zone-foh":           ("F.O.H.",                      "display"),
    "zone-fragrance-nail":("Fragrance & Nail Unit",        "aisle"),
    "zone-makeup-unit":   ("Makeup Island",                "display"),
    "zone-cash-counter":  ("Cash Counter",                 "checkout"),
    "zone-accessories-pmu":("Accessories & PMU",           "display"),
    "zone-exit":          ("Exit",                         "exit"),
}


def _zref(zone_id: str) -> ZoneRef:
    name, ztype = ZONE_META.get(zone_id, (zone_id, "aisle"))
    return ZoneRef(zone_id=zone_id, zone_name=name, zone_type=ztype)


def _fake_bbox(cx: float = 320, cy: float = 320) -> BBox:
    w = random.uniform(40, 70)
    h = random.uniform(90, 130)
    return BBox(x1=cx - w/2, y1=cy - h/2, x2=cx + w/2, y2=cy + h/2, conf=random.uniform(0.6, 0.95))


@dataclass
class Order:
    order_id: str
    customer_id: str
    order_time: datetime
    brands: list[str]
    departments: list[str]
    salesperson: str
    gmv: float
    nmv: float
    items: int


class DataDrivenSimulator:
    """
    Reads the actual Brigade Road sales CSV and generates realistic
    visitor + purchase events, replaying them in real-time (accelerated
    or normal speed).
    """

    def __init__(self, settings: Settings, event_queue: asyncio.Queue):
        self.cfg = settings
        self.pcfg = settings.pipeline
        self.q = event_queue
        self.store_id = settings.store_id
        self.camera_id = settings.camera_id

        self.orders: list[Order] = []
        self._load_sales_data()

        # Live state
        self.metrics = LiveMetrics(
            store_id=self.store_id,
            store_name=settings.store_name,
            mode="simulation",
        )
        self.funnel = LiveFunnel(store_id=self.store_id)

        self._next_id = 1
        self._in_store: dict[int, dict] = {}        # track_id → session state
        self._sessions_completed: list[dict] = []
        self._fps_buf: list[float] = []

    def _load_sales_data(self) -> None:
        path = Path(self.pcfg.sales_data_path)
        if not path.exists():
            logger.warning("Sales data not found at %s — using synthetic data", path)
            return
        order_map: dict[str, dict] = {}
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
                        "order_id": oid,
                        "customer_id": row.get("customer_number", "guest"),
                        "order_time": dt,
                        "brands": [],
                        "departments": [],
                        "salesperson": row.get("salesperson_name", ""),
                        "gmv": 0.0,
                        "nmv": 0.0,
                        "items": 0,
                    }
                order_map[oid]["brands"].append(row.get("brand_name", ""))
                order_map[oid]["departments"].append(row.get("dep_name", ""))
                order_map[oid]["gmv"] += float(row.get("GMV") or 0)
                order_map[oid]["nmv"] += float(row.get("NMV") or 0)
                order_map[oid]["items"] += int(row.get("qty") or 0)

        self.orders = sorted(
            [Order(**v) for v in order_map.values()],
            key=lambda o: o.order_time,
        )
        logger.info("Loaded %d orders from sales data", len(self.orders))

    def _zones_for_order(self, order: Order) -> list[str]:
        """Map purchased brands → zones the customer likely visited."""
        zone_set: set[str] = {"zone-entrance", "zone-foh"}
        for brand in order.brands:
            z = BRAND_ZONE.get(brand)
            if z:
                zone_set.add(z)
        # Fragrance if fragrance dept
        if "fragrance" in order.departments:
            zone_set.add("zone-fragrance-nail")
        # Makeup unit for makeup dept
        if "makeup" in order.departments:
            zone_set.add("zone-makeup-unit")
        # Always ends at cash counter
        zone_set.add("zone-cash-counter")
        return list(zone_set)

    async def _emit(self, event) -> None:
        await self.q.put(event)

    def _base(self, frame_no: int = 0) -> dict:
        return {"store_id": self.store_id, "camera_id": self.camera_id, "frame_no": frame_no}

    async def _simulate_customer(
        self,
        track_id: int,
        entry_ts: datetime,
        zones_to_visit: list[str],
        dwell_total_s: float,
        converted: bool,
        order: Order | None,
        is_staff: bool = False,
    ) -> None:
        """
        Simulate a single customer's full journey through the store.
        Emits: StoreEnter, ZoneEnter×N, ZoneExit×N, StoreExit, [Purchase].
        """
        bbox = _fake_bbox()
        session = {
            "track_id": track_id,
            "entered_at": entry_ts,
            "zones_visited": [],
            "reached_checkout": False,
            "converted": converted,
            "is_staff": is_staff,
            "gmv": order.gmv if order else 0.0,
            "nmv": order.nmv if order else 0.0,
            "order_id": order.order_id if order else None,
            "total_dwell_s": dwell_total_s,
        }
        self._in_store[track_id] = session

        self.metrics.total_in_store += 1
        self.metrics.entries_today += 1
        self.metrics.unique_visitors_today += 1
        self.metrics.active_tracks += 1

        await self._emit(StoreEnterEvent(
            **self._base(), track_id=track_id,
            total_in_store=self.metrics.total_in_store, is_staff=is_staff,
        ))
        await self._emit(TrackStartEvent(
            **self._base(), track_id=track_id,
            bbox=bbox, entry_zone=_zref(zones_to_visit[0]) if zones_to_visit else None,
            is_staff=is_staff,
        ))

        # Visit each zone proportionally
        time_per_zone = dwell_total_s / max(len(zones_to_visit), 1)
        for z_id in zones_to_visit:
            zref = _zref(z_id)
            session["zones_visited"].append(z_id)
            if z_id == "zone-cash-counter":
                session["reached_checkout"] = True
                self.metrics.zone_counts[z_id] = self.metrics.zone_counts.get(z_id, 0) + 1
            await self._emit(ZoneEnterEvent(
                **self._base(), track_id=track_id, zone=zref,
                bbox=_fake_bbox(), occupancy=random.randint(1, 5),
            ))
            await asyncio.sleep(min(time_per_zone / 30, 0.1))   # accelerated simulation
            await self._emit(ZoneExitEvent(
                **self._base(), track_id=track_id, zone=zref,
                dwell_s=time_per_zone, occupancy=max(0, random.randint(0, 4)),
            ))

        # Emit purchase event if converted
        if converted and order:
            await self._emit(PurchaseEvent(
                **self._base(),
                track_id=track_id,
                order_id=order.order_id,
                customer_id=order.customer_id,
                gmv=order.gmv,
                nmv=order.nmv,
                items=order.items,
                department=order.departments[0] if order.departments else "",
                salesperson=order.salesperson,
            ))
            self.metrics.transactions_today += 1
            self.metrics.gmv_today += order.gmv
            self.metrics.nmv_today += order.nmv

        await self._emit(StoreExitEvent(
            **self._base(), track_id=track_id,
            total_dwell_s=dwell_total_s,
            zones_visited=session["zones_visited"],
            reached_checkout=session["reached_checkout"],
            converted=converted,
            total_in_store=self.metrics.total_in_store,
        ))
        await self._emit(TrackEndEvent(
            **self._base(), track_id=track_id,
            bbox=bbox, total_dwell_s=dwell_total_s,
            zones_visited=session["zones_visited"],
            reached_checkout=session["reached_checkout"],
            converted=converted,
        ))

        self._sessions_completed.append(session)
        self.metrics.total_in_store = max(0, self.metrics.total_in_store - 1)
        self.metrics.active_tracks = max(0, self.metrics.active_tracks - 1)

        # Update running averages
        all_dwells = [s["total_dwell_s"] for s in self._sessions_completed]
        self.metrics.avg_dwell_s = round(sum(all_dwells) / len(all_dwells), 1)
        self._in_store.pop(track_id, None)
        self._update_funnel()

    def _update_funnel(self) -> None:
        completed = self._sessions_completed
        if not completed:
            return
        entered     = len(completed) + len(self._in_store)
        engaged     = sum(1 for s in completed if len(s["zones_visited"]) > 2)
        checkout    = sum(1 for s in completed if s["reached_checkout"])
        purchased   = sum(1 for s in completed if s["converted"])
        conv_rate   = purchased / entered if entered else 0

        conv_dwells = [s["total_dwell_s"] for s in completed if s["converted"]]
        all_dwells  = [s["total_dwell_s"] for s in completed]

        self.funnel = LiveFunnel(
            store_id=self.store_id,
            window_label="today",
            conversion_rate=round(conv_rate, 4),
            avg_dwell_all_s=round(sum(all_dwells)/max(len(all_dwells),1), 1),
            avg_dwell_converted_s=round(sum(conv_dwells)/max(len(conv_dwells),1), 1),
            stages=[
                FunnelStage(label="Entered store",      count=entered,    pct_of_entered=1.0),
                FunnelStage(label="Browsed product zone", count=engaged,  pct_of_entered=round(engaged/max(entered,1),4)),
                FunnelStage(label="Reached checkout",   count=checkout,   pct_of_entered=round(checkout/max(entered,1),4)),
                FunnelStage(label="Made a purchase",    count=purchased,  pct_of_entered=round(purchased/max(entered,1),4)),
            ],
        )
        self.metrics.transactions_today = purchased
        self.metrics.conversion_rate    = round(conv_rate, 4)

    async def run(self) -> None:
        """
        Replay the sales day in real-time (x30 speed).
        For each purchase, also spawn non-converting visitors based on
        the assumed conversion rate.
        """
        if not self.orders:
            logger.warning("No orders loaded — running synthetic fallback")
            await self._run_synthetic()
            return

        conv_rate = self.pcfg.assumed_conversion_rate  # 0.25
        # For every purchasing customer, add (1/conv_rate - 1) non-converters
        extra_ratio = int(round(1 / conv_rate)) - 1   # = 3 extra per buyer

        logger.info("Simulation: replaying %d orders (x30 speed)", len(self.orders))
        prev_ts = self.orders[0].order_time

        for order in self.orders:
            gap_real_s = (order.order_time - prev_ts).total_seconds()
            gap_sim_s  = gap_real_s / 30   # 30× acceleration
            prev_ts    = order.order_time

            # Spawn non-converting visitors during the gap
            for _ in range(extra_ratio):
                tid = self._next_id; self._next_id += 1
                dwell = random.uniform(60, 600)
                zones = random.sample(
                    ["zone-entrance","zone-foh","zone-top-shelf","zone-bottom-shelf",
                     "zone-makeup-unit","zone-exit"],
                    k=random.randint(2, 4),
                )
                asyncio.create_task(self._simulate_customer(
                    tid, order.order_time, zones, dwell,
                    converted=False, order=None,
                ))
                await asyncio.sleep(max(gap_sim_s / extra_ratio, 0.05))

            # Simulate the real purchasing customer
            # Customer entered ~avg 8 min before purchase
            dwell_s = random.uniform(240, 900)
            zones   = self._zones_for_order(order)
            tid     = self._next_id; self._next_id += 1
            asyncio.create_task(self._simulate_customer(
                tid, order.order_time, zones, dwell_s,
                converted=True, order=order,
            ))
            await asyncio.sleep(0.1)

            # Update FPS counter
            t0 = time.perf_counter()
            self.metrics.fps = round(random.uniform(22, 26), 1)

        # Keep running after all orders (store close loop)
        while True:
            await asyncio.sleep(5)
            self.metrics.fps = 0.0  # store closed

    async def _run_synthetic(self) -> None:
        """Fallback: pure synthetic visitors with no sales data."""
        while True:
            tid = self._next_id; self._next_id += 1
            dwell = random.uniform(120, 600)
            zones = random.sample(list(ZONE_META.keys()), k=random.randint(2, 5))
            converted = random.random() < 0.25
            asyncio.create_task(self._simulate_customer(
                tid, datetime.now(timezone.utc), zones, dwell,
                converted=converted, order=None,
            ))
            await asyncio.sleep(random.uniform(15, 60))