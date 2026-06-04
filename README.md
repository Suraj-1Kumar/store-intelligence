# 🛍️ Purplle Store Intelligence System
### Real-time CCTV Analytics — Brigade Road, Bangalore (ST1008)

Built for **Purplle Tech Challenge 2026 — Round 2**

---

## 📌 What This System Does

An end-to-end AI pipeline that turns raw CCTV footage into business intelligence:

- Detects and tracks every person using **YOLOv8s + ByteTrack**
- Maps customer journeys across **9 real store zones** from the Brigade Road floor plan
- Computes **conversion funnel**: Entered → Browsed → Checkout → Purchased
- Detects **anomalies**: crowd buildup, loitering, queue overflow
- Serves **live metrics** via REST API + WebSocket
- Validated against real POS data: **24 transactions, 10 April 2026**

---

## ⚡ Quick Start (3 commands)

```bash
# Terminal 1 — Start Redis
docker compose up redis

# Terminal 2 — Start pipeline
python main.py

# Terminal 3 — Start API
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

Open browser: **http://localhost:8000**

---

## 🔗 Key Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/v1/health` | System health check |
| `GET /api/v1/metrics` | Live store metrics |
| `GET /api/v1/funnel` | Conversion funnel with drop-off |
| `GET /api/v1/anomalies` | Detected anomalies |
| `GET /api/v1/heatmap` | 32×32 movement heatmap |
| `GET /api/v1/analytics/hourly` | Hourly foot traffic |
| `GET /api/v1/analytics/salesperson` | Staff performance |
| `WS /api/v1/ws/live` | Real-time WebSocket feed |
| `GET /docs` | Interactive API documentation |

---

## 🏗️ Architecture

---

## 📊 Real Store Data — Brigade Road, 10 April 2026

| Metric | Value |
|--------|-------|
| Total transactions | 24 |
| Estimated visitors | 96 |
| Conversion rate | 25% |
| GMV | ₹44,920 |
| NMV | ₹34,831 |
| Peak hour | 19:00 (5 orders) |
| Top salesperson | Zufishan Khazra (₹16,583 NMV) |
| Operating hours | 12:15 — 21:39 |

---

## 🗺️ Store Zones (Brigade Road Floor Plan)

| Zone | Type | Key Brands |
|------|------|-----------|
| Entrance | entrance | — |
| Top Shelf | aisle | Good Vibes, DermDoc, COSRX, Minimalist |
| Bottom Shelf | aisle | Maybelline, Faces Canada, NY Bae |
| F.O.H. | display | Open browsing area |
| Fragrance & Nail | aisle | Fragrance department |
| Makeup Island | display | Center island |
| Cash Counter | checkout | Checkout zone |
| Accessories & PMU | display | Right side |
| Exit | exit | — |

---

## 🧠 Key Engineering Decisions

| Decision | Choice | Reason |
|----------|--------|--------|
| Message broker | Redis Streams | Kafka needs 3GB RAM — too heavy for 8GB laptop |
| Detection model | YOLOv8s | 1.5GB VRAM — safe on 4GB GTX (m needs 3.2GB) |
| Tracking | ByteTrack | No ReID model needed — saves VRAM |
| Database | SQLite + WAL | Zero config, handles 50 events/s easily |
| Simulation mode | Data-driven | Replays real sales CSV — works without CCTV |

See **CHOICES.md** and **DESIGN.md** for full reasoning.

---

## ✅ Run Tests

```bash
pytest tests/ -v
# Expected: 23 passed
```

---

## 📁 Project Structure

store-intelligence/
├── api/              # FastAPI application
├── anomaly/          # Anomaly detection
├── config/           # Settings + zone definitions
├── data/             # Sales CSV (not in repo)
├── models/           # Event schema + DB models
├── pipeline/         # YOLOv8s + ByteTrack + Simulator
├── streaming/        # Redis Streams service
├── tests/            # 23 test cases
├── dashboard.html    # Live dashboard
├── main.py           # Entry point
├── docker-compose.yml
├── Dockerfile
├── DESIGN.md         # System architecture
└── CHOICES.md        # Engineering decisions


---

## 💻 Hardware Requirements

| Component | Minimum | Used in this project |
|-----------|---------|---------------------|
| RAM | 6 GB | 8 GB |
| GPU VRAM | 2 GB | 4 GB GeForce GTX |
| Storage | 5 GB | 512 GB SSD |
| OS | Windows 10 | Windows 11 |

---

## 👤 Submission

**Purplle Tech Challenge 2026 — Round 2**  
Store: Brigade Road, Bangalore (ST1008)  
Date: June 2026