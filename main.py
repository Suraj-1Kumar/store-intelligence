"""
main.py — Entry point for the Store Intelligence pipeline.

Starts four concurrent asyncio tasks:
  1. Pipeline   — DataDrivenSimulator (simulation) or YOLOv8s (live)
  2. Streaming  — drains event queue → Redis Streams + SQLite
  3. Metrics    — pushes LiveMetrics + Funnel to Redis every second
  4. Anomaly    — periodic anomaly checks on zone occupancy

Run:
  python main.py                          # simulation mode (uses sales CSV)
  python main.py --source data/video.mp4  # real CCTV mode
  python main.py --source 0               # webcam
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import time

import structlog
from sqlalchemy import select

from config.settings import get_settings
from models.db import (
    get_engine,
    TrackEventDB,
    ZoneEventDB,
    AnomalyEventDB,
    SessionDB,
)
from streaming.redis_streams import RedisStreamsService

structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.dev.ConsoleRenderer(),
    ],
    logger_factory=structlog.stdlib.LoggerFactory(),
)
logger = structlog.get_logger()


# ── Streaming worker ──────────────────────────────────────────────────────────

async def streaming_worker(
    queue: asyncio.Queue,
    streaming: RedisStreamsService,
    session_factory,
    store_id: str,
    camera_id: str,
):
    """
    Drains the event queue:
      - Publishes every event to Redis Streams
      - Writes track/zone/anomaly events to SQLite in batches of 50
      - Writes session (store.exit) rows individually with duplicate protection
    """
    batch = []   # holds TrackEventDB / ZoneEventDB / AnomalyEventDB rows

    async def flush(db):
        """Write accumulated batch to SQLite and clear it."""
        if not batch:
            return
        try:
            db.add_all(batch.copy())
            await db.commit()
        except Exception as e:
            await db.rollback()
            logger.warning("batch flush error — rolling back", error=str(e))
        finally:
            batch.clear()

    async def insert_session(event):
        """
        Insert a session row only if that track_id does not already exist.
        This prevents UNIQUE errors when the simulation loops and replays
        the same track IDs.
        """
        try:
            async with session_factory() as db:
                # Check if session for this track already exists
                existing = await db.scalar(
                    select(SessionDB).where(SessionDB.track_id == event.track_id)
                )
                if existing is not None:
                    return  # already saved — skip silently

                row = SessionDB(
                    track_id=event.track_id,
                    store_id=store_id,
                    entered_at=event.ts,
                    exited_at=event.ts,
                    total_dwell_s=getattr(event, "total_dwell_s", 0.0),
                    zones_visited=getattr(event, "zones_visited", []),
                    reached_checkout=getattr(event, "reached_checkout", False),
                    converted=getattr(event, "converted", False),
                    is_staff=False,
                )
                db.add(row)
                await db.commit()
        except Exception as e:
            logger.warning("session insert skipped", track_id=event.track_id, error=str(e))

    while True:
        try:
            # Wait up to 0.5 s for next event; flush batch on timeout
            try:
                event = await asyncio.wait_for(queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                if batch:
                    async with session_factory() as db:
                        await flush(db)
                continue

            etype = (
                event.event_type.value
                if hasattr(event.event_type, "value")
                else str(event.event_type)
            )

            # ── Publish to Redis Stream ───────────────────────────────────
            if "anomaly" in etype:
                await streaming.publish(streaming.cfg.stream_anomalies, event)
            else:
                await streaming.publish(streaming.cfg.stream_events, event)

            # ── Build SQLite row ──────────────────────────────────────────
            row = None

            if etype.startswith("track."):
                row = TrackEventDB(
                    ts=event.ts,
                    event_type=etype,
                    store_id=store_id,
                    camera_id=camera_id,
                    track_id=getattr(event, "track_id", 0),
                    frame_no=event.frame_no,
                    cx=event.bbox.cx if hasattr(event, "bbox") and event.bbox else None,
                    cy=event.bbox.cy if hasattr(event, "bbox") and event.bbox else None,
                    speed_px_s=getattr(event, "speed_px_s", 0.0),
                    is_staff=getattr(event, "is_staff", False),
                    zone_ids=[z.zone_id for z in getattr(event, "zones", [])],
                    total_dwell_s=getattr(event, "total_dwell_s", None),
                    zones_visited=getattr(event, "zones_visited", None),
                    reached_checkout=getattr(event, "reached_checkout", False),
                    converted=getattr(event, "converted", False),
                )

            elif etype.startswith("zone."):
                row = ZoneEventDB(
                    ts=event.ts,
                    event_type=etype,
                    store_id=store_id,
                    camera_id=camera_id,
                    track_id=event.track_id,
                    zone_id=event.zone.zone_id,
                    zone_name=event.zone.zone_name,
                    zone_type=event.zone.zone_type,
                    dwell_s=getattr(event, "dwell_s", None),
                    occupancy=getattr(event, "occupancy", 0),
                )

            elif etype.startswith("anomaly."):
                row = AnomalyEventDB(
                    ts=event.ts,
                    event_type=etype,
                    store_id=store_id,
                    camera_id=camera_id,
                    severity=(
                        event.severity.value
                        if hasattr(event.severity, "value")
                        else str(event.severity)
                    ),
                    zone_id=event.zone.zone_id if event.zone else None,
                    zone_name=event.zone.zone_name if event.zone else None,
                    track_ids=event.track_ids,
                    description=event.description,
                    metric_value=event.metric_value,
                    threshold=event.threshold,
                    action=event.action,
                )

            elif etype == "store.exit":
                # Session inserts handled separately — NOT added to batch
                # to avoid UNIQUE constraint crashes on simulation replay
                await insert_session(event)
                queue.task_done()
                continue

            # Add non-session rows to batch
            if row is not None:
                batch.append(row)

            # Flush every 50 rows
            if len(batch) >= 50:
                async with session_factory() as db:
                    await flush(db)

            queue.task_done()

        except asyncio.CancelledError:
            # Flush remaining batch before exiting
            if batch:
                async with session_factory() as db:
                    await flush(db)
            return
        except Exception as e:
            logger.error("streaming_worker error", exc_info=e)


# ── Metrics pusher ────────────────────────────────────────────────────────────

async def metrics_pusher(pipeline, streaming: RedisStreamsService, cfg):
    """Writes LiveMetrics + Funnel snapshot to Redis every second."""
    interval = cfg.api.metrics_push_interval
    scfg = cfg.streaming

    while True:
        try:
            metrics = pipeline.metrics
            funnel = pipeline.funnel
            metrics.conversion_rate = funnel.conversion_rate
            await streaming.set_live_metrics(metrics)
            await streaming.set_funnel(funnel)
            if hasattr(pipeline, "zones"):
                ts = time.time()
                await streaming.set_json(
                    scfg.key_zone_counts,
                    pipeline.zones.snapshot(ts),
                )
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.warning("metrics_pusher error", error=str(e))

        await asyncio.sleep(interval)


# ── Anomaly watcher ───────────────────────────────────────────────────────────

async def anomaly_watcher(pipeline, streaming: RedisStreamsService, cfg):
    """Checks zone occupancy for anomalies every 10 seconds."""
    from anomaly.detector import AnomalyDetector
    from models.events import ZoneRef

    detector = AnomalyDetector(cfg.anomaly, cfg.store_id, cfg.camera_id)

    if not hasattr(pipeline, "zones"):
        logger.info("anomaly_watcher: no zone manager found — skipping")
        return

    while True:
        try:
            ts = time.time()
            for z_id, zone in pipeline.zones.zones.items():
                zref = ZoneRef(
                    zone_id=z_id,
                    zone_name=zone.name,
                    zone_type=zone.zone_type,
                )
                anomaly = (
                    detector.check_crowd(zref, zone.count, ts)
                    or detector.check_queue(zref, zone.count)
                    or detector.check_statistical(zref, zone.count)
                )
                if anomaly:
                    await streaming.publish(
                        cfg.streaming.stream_anomalies, anomaly
                    )
                    logger.warning(
                        "ANOMALY detected",
                        type=str(anomaly.event_type),
                        zone=z_id,
                        severity=str(anomaly.severity),
                    )
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.warning("anomaly_watcher error", error=str(e))

        await asyncio.sleep(10)


# ── Main ──────────────────────────────────────────────────────────────────────

async def main(source: str | None = None):
    cfg = get_settings()

    if source:
        cfg.pipeline.video_source = source
        cfg.pipeline.simulation_mode = False

    mode = "simulation" if cfg.pipeline.simulation_mode else "live"
    logger.info("Store Intelligence System starting", store=cfg.store_id, mode=mode)

    # Initialise database (creates tables if they don't exist)
    _, session_factory = await get_engine(
        cfg.database.database_url,
        cfg.database.sqlite_wal,
    )

    # Connect to Redis
    streaming = RedisStreamsService(cfg.streaming)
    await streaming.connect()

    # In-process event queue: pipeline → streaming_worker
    queue: asyncio.Queue = asyncio.Queue(maxsize=5000)

    # Choose pipeline mode
    if cfg.pipeline.simulation_mode:
        from pipeline.simulator import DataDrivenSimulator
        pipeline = DataDrivenSimulator(cfg, queue)
        logger.info("Mode: DATA-DRIVEN SIMULATION — replaying Brigade Road sales CSV")
    else:
        from pipeline.detector import DetectionPipeline
        pipeline = DetectionPipeline(cfg, queue)
        logger.info("Mode: LIVE DETECTION — YOLOv8s + ByteTrack")

    tasks = [
        asyncio.create_task(pipeline.run(),                                         name="pipeline"),
        asyncio.create_task(
            streaming_worker(queue, streaming, session_factory, cfg.store_id, cfg.camera_id),
            name="streaming",
        ),
        asyncio.create_task(metrics_pusher(pipeline, streaming, cfg),               name="metrics"),
        asyncio.create_task(anomaly_watcher(pipeline, streaming, cfg),              name="anomaly"),
    ]

    def _stop(*_):
        logger.info("Shutdown signal received — stopping all tasks")
        for t in tasks:
            t.cancel()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await streaming.close()
        logger.info("All workers stopped cleanly.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Store Intelligence Pipeline")
    parser.add_argument(
        "--source",
        default=None,
        help=(
            "Video source: RTSP URL, local file path, or camera index (0). "
            "Omit to run in simulation mode using the sales CSV."
        ),
    )
    args = parser.parse_args()
    asyncio.run(main(args.source))