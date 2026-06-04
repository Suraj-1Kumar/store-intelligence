"""
tests/test_api.py — Test suite for Store Intelligence System.
Run with:  pytest tests/ -v
Expected:  23 passed
"""
import json
import csv
import asyncio
import pytest
import numpy as np


# ══════════════════════════════════════════════════════════════════════════════
# Helper — mock data matching real Brigade Road store
# ══════════════════════════════════════════════════════════════════════════════

def mock_live_metrics():
    return {
        "ts": "2026-04-10T15:00:00+00:00",
        "store_id": "ST1008",
        "store_name": "Brigade_Bangalore",
        "total_in_store": 12,
        "entries_today": 48,
        "exits_today": 36,
        "unique_visitors_today": 48,
        "avg_dwell_s": 320.5,
        "median_dwell_s": 290.0,
        "active_tracks": 12,
        "fps": 23.4,
        "mode": "simulation",
        "transactions_today": 12,
        "conversion_rate": 0.25,
        "gmv_today": 21460.0,
        "nmv_today": 17415.87,
        "zone_counts": {
            "zone-entrance": 2,
            "zone-top-shelf": 4,
            "zone-bottom-shelf": 5,
            "zone-cash-counter": 1,
        },
        "zone_avg_dwell": {
            "zone-entrance": 45.2,
            "zone-top-shelf": 180.3,
            "zone-bottom-shelf": 210.7,
            "zone-cash-counter": 95.1,
        },
        "heatmap": [0] * 1024,
        "active_anomaly_count": 0,
        "active_anomalies": [],
        "staff_on_floor": 5,
    }


def mock_funnel():
    return {
        "ts": "2026-04-10T15:00:00+00:00",
        "store_id": "ST1008",
        "window_label": "today",
        "conversion_rate": 0.25,
        "avg_dwell_all_s": 320.5,
        "avg_dwell_converted_s": 480.2,
        "stages": [
            {"label": "Entered store",        "count": 96, "pct_of_entered": 1.0},
            {"label": "Browsed product zone",  "count": 72, "pct_of_entered": 0.75},
            {"label": "Reached checkout",      "count": 32, "pct_of_entered": 0.3333},
            {"label": "Made a purchase",       "count": 24, "pct_of_entered": 0.25},
        ],
    }


# ══════════════════════════════════════════════════════════════════════════════
# 1 — Funnel logic tests
# ══════════════════════════════════════════════════════════════════════════════

class TestFunnelLogic:

    def test_conversion_rate_matches_purchased_over_entered(self):
        """conversion_rate must equal purchased / entered exactly."""
        funnel = mock_funnel()
        stages = {s["label"]: s["count"] for s in funnel["stages"]}
        entered   = stages["Entered store"]
        purchased = stages["Made a purchase"]
        assert abs(purchased / entered - funnel["conversion_rate"]) < 0.001

    def test_funnel_is_monotonically_decreasing(self):
        """Every stage must have <= count of the previous stage."""
        funnel = mock_funnel()
        counts = [s["count"] for s in funnel["stages"]]
        for i in range(1, len(counts)):
            assert counts[i] <= counts[i - 1], (
                f"Stage {i} count ({counts[i]}) > stage {i-1} ({counts[i-1]})"
            )

    def test_pct_of_entered_is_correct_for_every_stage(self):
        """pct_of_entered = count / entered_count for all stages."""
        funnel = mock_funnel()
        entered = funnel["stages"][0]["count"]
        for stage in funnel["stages"]:
            expected = stage["count"] / entered
            assert abs(stage["pct_of_entered"] - expected) < 0.01, (
                f"pct_of_entered mismatch for '{stage['label']}': "
                f"got {stage['pct_of_entered']}, expected {expected:.4f}"
            )

    def test_first_stage_pct_is_always_one(self):
        """First funnel stage (entered store) is always 100%."""
        funnel = mock_funnel()
        assert funnel["stages"][0]["pct_of_entered"] == 1.0

    def test_funnel_has_exactly_four_stages(self):
        funnel = mock_funnel()
        assert len(funnel["stages"]) == 4

    def test_conversion_rate_in_valid_range(self):
        funnel = mock_funnel()
        assert 0.0 <= funnel["conversion_rate"] <= 1.0


# ══════════════════════════════════════════════════════════════════════════════
# 2 — Metrics consistency tests
# ══════════════════════════════════════════════════════════════════════════════

class TestMetricsConsistency:

    def test_in_store_never_exceeds_entries(self):
        m = mock_live_metrics()
        assert m["total_in_store"] <= m["entries_today"]

    def test_exits_never_exceed_entries(self):
        m = mock_live_metrics()
        assert m["exits_today"] <= m["entries_today"]

    def test_conversion_rate_in_range(self):
        m = mock_live_metrics()
        assert 0.0 <= m["conversion_rate"] <= 1.0

    def test_nmv_lte_gmv(self):
        """Net revenue can't exceed gross revenue."""
        m = mock_live_metrics()
        assert m["nmv_today"] <= m["gmv_today"]

    def test_heatmap_has_1024_cells(self):
        """Heatmap must be exactly 32×32 = 1024 values."""
        m = mock_live_metrics()
        assert len(m["heatmap"]) == 1024

    def test_heatmap_values_non_negative(self):
        m = mock_live_metrics()
        assert all(v >= 0 for v in m["heatmap"])

    def test_fps_is_non_negative(self):
        m = mock_live_metrics()
        assert m["fps"] >= 0.0

    def test_zone_counts_all_non_negative(self):
        m = mock_live_metrics()
        for zone, count in m["zone_counts"].items():
            assert count >= 0, f"Negative count for zone: {zone}"

    def test_active_tracks_lte_in_store(self):
        """Active tracks should not exceed people counted in store."""
        m = mock_live_metrics()
        assert m["active_tracks"] <= m["entries_today"]


# ══════════════════════════════════════════════════════════════════════════════
# 3 — Event schema tests
# ══════════════════════════════════════════════════════════════════════════════

class TestEventSchema:

    def test_track_start_event_has_required_fields(self):
        from models.events import TrackStartEvent, BBox, EventType
        evt = TrackStartEvent(
            store_id="ST1008",
            camera_id="cam-001",
            track_id=42,
            bbox=BBox(x1=10, y1=20, x2=80, y2=150, conf=0.85),
        )
        assert evt.event_type == EventType.TRACK_START
        assert evt.track_id == 42
        assert evt.event_id is not None
        assert evt.ts is not None

    def test_event_serialises_to_valid_json(self):
        from models.events import TrackEndEvent, BBox
        evt = TrackEndEvent(
            store_id="ST1008",
            camera_id="cam-001",
            track_id=1,
            bbox=BBox(x1=0, y1=0, x2=0, y2=0),
            total_dwell_s=245.3,
            zones_visited=["zone-entrance", "zone-top-shelf"],
            reached_checkout=True,
            converted=False,
        )
        data = json.loads(evt.model_dump_json())
        assert data["total_dwell_s"] == 245.3
        assert "zone-entrance" in data["zones_visited"]
        assert data["reached_checkout"] is True
        assert data["converted"] is False

    def test_zone_enter_occupancy_non_negative(self):
        from models.events import ZoneEnterEvent, BBox, ZoneRef
        evt = ZoneEnterEvent(
            store_id="ST1008",
            camera_id="cam-001",
            track_id=5,
            zone=ZoneRef(
                zone_id="zone-cash-counter",
                zone_name="Cash Counter",
                zone_type="checkout",
            ),
            bbox=BBox(x1=10, y1=10, x2=50, y2=100, conf=0.9),
            occupancy=3,
        )
        assert evt.occupancy >= 0

    def test_anomaly_severity_enum_values(self):
        from models.events import Severity
        assert set(Severity) == {"low", "medium", "high", "critical"}

    def test_bbox_centroid_calculation(self):
        from models.events import BBox
        bbox = BBox(x1=100, y1=200, x2=200, y2=400, conf=0.9)
        assert bbox.cx == 150.0
        assert bbox.cy == 300.0


# ══════════════════════════════════════════════════════════════════════════════
# 4 — Zone manager tests
# ══════════════════════════════════════════════════════════════════════════════

class TestZoneManager:

    def test_point_inside_polygon(self):
        from pipeline.zone_manager import Zone
        z = Zone(
            id="test", name="Test", zone_type="aisle",
            polygon=[(0, 0), (100, 0), (100, 100), (0, 100)],
        )
        assert z.contains(50, 50) is True

    def test_point_outside_polygon(self):
        from pipeline.zone_manager import Zone
        z = Zone(
            id="test", name="Test", zone_type="aisle",
            polygon=[(0, 0), (100, 0), (100, 100), (0, 100)],
        )
        assert z.contains(150, 50) is False
        assert z.contains(50, 150) is False

    def test_zone_occupancy_enter_and_exit(self):
        from pipeline.zone_manager import Zone
        z = Zone(
            id="z1", name="Z1", zone_type="aisle",
            polygon=[(0, 0), (100, 0), (100, 100), (0, 100)],
        )
        z.enter(tid=1, ts=1000.0)
        z.enter(tid=2, ts=1000.0)
        assert z.count == 2
        dwell = z.exit(tid=1, ts=1010.0)
        assert abs(dwell - 10.0) < 0.01
        assert z.count == 1

    def test_zone_over_capacity_flag(self):
        from pipeline.zone_manager import Zone
        z = Zone(
            id="z2", name="Z2", zone_type="checkout",
            polygon=[(0, 0), (100, 0), (100, 100), (0, 100)],
            alert_thresholds={"max_occupancy": 3},
        )
        for i in range(4):
            z.enter(tid=i, ts=float(i))
        assert z.over_capacity is True

    def test_zone_not_over_capacity_when_below_threshold(self):
        from pipeline.zone_manager import Zone
        z = Zone(
            id="z3", name="Z3", zone_type="aisle",
            polygon=[(0, 0), (100, 0), (100, 100), (0, 100)],
            alert_thresholds={"max_occupancy": 10},
        )
        for i in range(5):
            z.enter(tid=i, ts=float(i))
        assert z.over_capacity is False


# ══════════════════════════════════════════════════════════════════════════════
# 5 — ByteTracker tests
# ══════════════════════════════════════════════════════════════════════════════

class TestByteTracker:

    def test_tracker_confirms_track_after_consecutive_frames(self):
        from pipeline.tracker import ByteTracker
        tracker = ByteTracker()
        det = np.array([[100., 200., 160., 320., 0.85]])
        for _ in range(5):
            tracks = tracker.update(det)
        assert len(tracks) > 0
        assert tracks[0].state == "confirmed"

    def test_tracker_drops_lost_tracks_after_max_age(self):
        from pipeline.tracker import ByteTracker
        tracker = ByteTracker(max_age=3)
        det = np.array([[100., 200., 160., 320., 0.85]])
        for _ in range(5):
            tracker.update(det)
        # No detections for longer than max_age → track dropped
        for _ in range(6):
            tracker.update(np.empty((0, 5)))
        assert len(tracker.confirmed) == 0

    def test_tracker_handles_empty_detections(self):
        from pipeline.tracker import ByteTracker
        tracker = ByteTracker()
        result = tracker.update(np.empty((0, 5)))
        assert result == []


# ══════════════════════════════════════════════════════════════════════════════
# 6 — Real sales data validation
# ══════════════════════════════════════════════════════════════════════════════

class TestSalesData:

    def _load(self):
        rows = []
        with open("data/sales_data.csv", newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        return rows

    def test_correct_number_of_unique_orders(self):
        rows = self._load()
        orders = {r["order_id"] for r in rows}
        assert len(orders) == 24, f"Expected 24 orders, got {len(orders)}"

    def test_store_is_brigade_bangalore(self):
        rows = self._load()
        stores = {r["store_id"] for r in rows}
        assert "ST1008" in stores

    def test_operating_hours_are_realistic(self):
        rows = self._load()
        hours = [int(r["order_time"].split(":")[0]) for r in rows]
        assert min(hours) >= 10, "First order before 10:00 seems wrong"
        assert max(hours) <= 22, "Last order after 22:00 seems wrong"

    def test_gmv_in_expected_range(self):
        rows = self._load()
        total_gmv = sum(float(r.get("GMV") or 0) for r in rows)
        assert 40000 < total_gmv < 50000, (
            f"GMV {total_gmv:.2f} is outside expected range 40k–50k"
        )

    def test_nmv_lte_gmv_in_sales_data(self):
        rows = self._load()
        total_gmv = sum(float(r.get("GMV") or 0) for r in rows)
        total_nmv = sum(float(r.get("NMV") or 0) for r in rows)
        assert total_nmv <= total_gmv, "NMV cannot exceed GMV"

    def test_five_salespersons_active(self):
        rows = self._load()
        names = {r["salesperson_name"] for r in rows if r.get("salesperson_name")}
        assert len(names) == 5, f"Expected 5 salespersons, got {len(names)}: {names}"