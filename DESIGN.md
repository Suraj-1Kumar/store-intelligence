# DESIGN.md — Store Intelligence System

## Store Context

**Store:** Brigade Road, Bangalore (ST1008)  
**Data:** 10 April 2026 — 24 transactions, ₹44,920 GMV, 5 salespersons  
**Operating hours:** 12:15 – 21:39  
**Layout zones:** Entrance · Top Shelf (Korean/DermDoc) · Bottom Shelf (Maybelline/Faces Canada) · F.O.H · Fragrance & Nail · Makeup Island · Cash Counter · Accessories & PMU · Exit

---

## System Architecture

```
                         ┌─────────────────────────────────────┐
                         │           VIDEO SOURCE              │
                         │  RTSP / MP4 / Webcam / Simulation   │
                         └──────────────┬──────────────────────┘
                                        │ frames
                         ┌──────────────▼──────────────────────┐
                         │        DETECTION PIPELINE           │
                         │                                     │
                         │  YOLOv8s (GPU) → ByteTrack (CPU)   │
                         │  ZoneManager   → HeatmapAccumulator │
                         │  StaffHeuristic → AnomalyDetector   │
                         └──────────────┬──────────────────────┘
                                        │ events (asyncio.Queue)
                         ┌──────────────▼──────────────────────┐
                         │         STREAMING LAYER             │
                         │                                     │
                         │  Redis Streams (replaces Kafka)     │
                         │  store:stream:events                │
                         │  store:stream:anomalies             │
                         │  store:live:metrics  (Redis key)    │
                         │  store:live:funnel   (Redis key)    │
                         └──────────────┬──────────────────────┘
                                        │
               ┌────────────────────────┼────────────────────────┐
               │                        │                        │
┌──────────────▼────┐     ┌─────────────▼──────────┐  ┌────────▼────────────┐
│   SQLite + WAL    │     │   FastAPI (REST + WS)  │  │   React Dashboard  │
│                   │     │                        │  │                     │
│ track_events      │     │ GET /metrics           │  │ Live occupancy      │
│ zone_events       │     │ GET /funnel            │  │ Heatmap             │
│ anomaly_events    │     │ GET /anomalies         │  │ Funnel chart        │
│ sessions          │     │ GET /heatmap           │  │ Anomaly feed        │
│ hourly_stats      │     │ WS  /ws/live           │  │ Zone bars           │
└───────────────────┘     └────────────────────────┘  └─────────────────────┘
```

---

## Component Design

### 1. Detection Pipeline

**Two modes, same event schema:**

**Live mode** (CCTV/video available):
- OpenCV reads frames at 25 FPS; `frame_skip=2` processes every 2nd frame
- YOLOv8s (small) runs inference on resized 640×640 frames on GPU
- ByteTrack performs two-stage IoU matching across frames
- ZoneManager tests each track centroid against polygon zones (ray-casting)
- Events emitted: `track.start`, `track.update`, `track.end`, `zone.enter`, `zone.exit`

**Simulation mode** (no CCTV — demo/CI):
- Reads actual Brigade Road sales CSV (24 orders, 10 April 2026)
- Each purchase order = one confirmed purchasing customer
- Reconstructs realistic visitor journey: enter → browse zones → checkout → purchase
- Adds non-converting visitors at 3:1 ratio (25% conversion rate assumption)
- Emits identical event schema as live mode — downstream is unaware of mode

### 2. Zone Configuration

Zones derived from the Brigade Road floor plan image:

| Zone ID | Name | Type | Key Brands |
|---------|------|------|-----------|
| zone-entrance | Entrance | entrance | — |
| zone-top-shelf | Top Shelf | aisle | Good Vibes, DermDoc, COSRX, Minimalist, Foxtale |
| zone-bottom-shelf | Bottom Shelf | aisle | Maybelline, Faces Canada, NY Bae, Alps Goodness |
| zone-foh | F.O.H. | display | Open browsing area |
| zone-fragrance-nail | Fragrance & Nail | aisle | Fragrance dept |
| zone-makeup-unit | Makeup Island | display | Center island |
| zone-cash-counter | Cash Counter | checkout | Checkout zone |
| zone-accessories-pmu | Accessories & PMU | display | Right side |
| zone-exit | Exit | exit | — |

### 3. ByteTrack — Two-Stage Matching

```
Frame N detections (N, 5) [x1,y1,x2,y2,score]
         │
         ├─ high-conf (≥0.60) ──→ Hungarian match vs confirmed tracks (IoU ≥0.80)
         │                           ↳ unmatched → new track candidates
         │
         └─ low-conf (0.10–0.60) ──→ match vs lost/unmatched tracks (IoU ≥0.50)
                                        ↳ recovers partially occluded tracks
```

**Why ByteTrack over DeepSORT:**
- DeepSORT requires a ReID model (~200 MB VRAM extra) — tight on 4 GB GTX
- ByteTrack achieves comparable accuracy purely through IoU; no appearance features needed
- Runs on CPU alongside GPU inference — no VRAM competition

### 4. Staff Identification Heuristic

Tracks that exceed `STAFF_MIN_CONSECUTIVE_FRAMES = 200` (~8 s) are flagged as
potential staff. These are excluded from:
- Customer funnel count
- Dwell time averages
- Conversion rate denominator

Brigade Road has 5 known salespersons. In production, badge scanners or facial
recognition would provide ground truth.

### 5. Conversion Funnel

```
Entered store    (CCTV: track.start events)
       ↓ 75%
Browsed zone     (zone.enter events where zone_type = aisle/display, dwell > 30s)
       ↓ 44%
Reached checkout (zone.enter events where zone_type = checkout)
       ↓ 75%
Made purchase    (POS data cross-reference via sales CSV)
```

**Session deduplication (re-entry handling):**
- Re-entries within 5 minutes of exit on the same track_id are merged into one session
- Guest customers (`customer_number = 1000000000`) are each counted as unique sessions
- Staff tracks are counted in `staff_on_floor`, not in the customer funnel

### 6. Event Schema

All events inherit from `BaseEvent`:
```json
{
  "event_id": "uuid4",
  "event_version": "1.0",
  "event_type": "track.start | zone.enter | ...",
  "store_id": "ST1008",
  "camera_id": "cam-001",
  "ts": "2026-04-10T15:00:00Z",
  "frame_no": 1234
}
```

Specific events add domain fields. All events serialise to JSON and flow through
Redis Streams. The `to_redis_dict()` method produces the XADD payload.

### 7. Redis Streams (replacing Kafka)

| Kafka concept | Redis Streams equivalent |
|---------------|--------------------------|
| Topic | Stream key (e.g. `store:stream:events`) |
| Partition | Not needed (single camera) |
| Consumer group | `XREADGROUP` with `api-consumers` group |
| Offset | Stream ID (auto-assigned `*`) |
| MAXLEN | `MAXLEN ~ 10000` on XADD |
| Retention | TTL on Redis key |

Tradeoff: Redis Streams loses Kafka's multi-broker durability guarantee.
Acceptable for a single-store single-camera system; re-evaluate at >10 cameras.

### 8. SQLite with WAL

```sql
PRAGMA journal_mode = WAL;      -- concurrent reads during writes
PRAGMA synchronous  = NORMAL;   -- fsync only at checkpoint, not every write
PRAGMA cache_size   = -64000;   -- 64 MB page cache
```

Write throughput: ~200 rows/s (our pipeline emits ~30–50 events/s).
Migration path: change `DATABASE_URL` to `postgresql+asyncpg://...`; all
SQLAlchemy ORM code is DB-agnostic.

### 9. Anomaly Detection

Three rule-based checks + one statistical:

| Type | Trigger | Severity |
|------|---------|----------|
| Crowd | Zone count > 15 for > 20 s | HIGH/CRITICAL |
| Loiter | Person in entrance/exit > 3 min | MEDIUM/HIGH |
| Queue | Checkout zone count ≥ 5 | MEDIUM/HIGH |
| Statistical | Count > EWMA mean + 3σ | LOW |

Cooldown: 60 s per (zone, anomaly_type) pair to prevent alert storms.

---

## Data Flow Summary

```
Sales CSV (ground truth)
    │
    ├── Unique orders = 24 (confirmed conversions)
    ├── Peak hour = 19:00 (5 orders)
    ├── Assumed conversion rate = 25%
    └── Estimated total visitors = 24 / 0.25 = ~96

CCTV (track events) → Zone dwell → Checkout detection
    │
    └── Cross-reference with POS timestamp
            ↓
        Session.converted = True  →  Funnel stage 4
```

---

## API Response Consistency Guarantees

- `total_in_store ≤ entries_today` (people can't be in store without entering)
- `exits_today ≤ entries_today`
- `0 ≤ conversion_rate ≤ 1`
- Funnel stages are strictly monotonically decreasing
- `nmv_today ≤ gmv_today` (NMV = GMV minus discounts/returns)
- Heatmap length = 32 × 32 = 1024
- All timestamps are UTC ISO-8601

---

## Infrastructure Summary

| Component | Choice | RAM usage |
|-----------|--------|-----------|
| Message broker | Redis Streams | ~50 MB |
| Database | SQLite + WAL | ~20 MB |
| Detection | YOLOv8s | ~1.5 GB VRAM |
| Tracking | ByteTrack | ~5 MB |
| API | FastAPI + uvicorn | ~150 MB |
| Total | — | ~4 GB (fits 8 GB laptop) |