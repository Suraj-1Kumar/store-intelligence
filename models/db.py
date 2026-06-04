"""models/db.py — SQLAlchemy ORM for SQLite with WAL mode."""
from __future__ import annotations
import uuid
from sqlalchemy import (Boolean, Column, Float, Index, Integer,
                        String, Text, DateTime, JSON, BigInteger)
from sqlalchemy.dialects.sqlite import TEXT
from sqlalchemy.ext.asyncio import AsyncAttrs, create_async_engine, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase


class Base(AsyncAttrs, DeclarativeBase):
    pass


class TrackEventDB(Base):
    __tablename__ = "track_events"
    id            = Column(TEXT, primary_key=True, default=lambda: str(uuid.uuid4()))
    ts            = Column(DateTime(timezone=True), nullable=False, index=True)
    event_type    = Column(String(50), nullable=False)
    store_id      = Column(String(50), nullable=False)
    camera_id     = Column(String(50), nullable=False)
    track_id      = Column(BigInteger, nullable=False)
    frame_no      = Column(BigInteger, default=0)
    cx            = Column(Float)
    cy            = Column(Float)
    speed_px_s    = Column(Float, default=0.0)
    zone_ids      = Column(JSON, default=list)
    is_staff      = Column(Boolean, default=False)
    total_dwell_s = Column(Float, nullable=True)
    zones_visited = Column(JSON, nullable=True)
    reached_checkout = Column(Boolean, default=False)
    converted     = Column(Boolean, default=False)
    __table_args__ = (
        Index("ix_track_store_ts", "store_id", "ts"),
        Index("ix_track_id",       "track_id", "ts"),
    )


class ZoneEventDB(Base):
    __tablename__ = "zone_events"
    id          = Column(TEXT, primary_key=True, default=lambda: str(uuid.uuid4()))
    ts          = Column(DateTime(timezone=True), nullable=False, index=True)
    event_type  = Column(String(50), nullable=False)
    store_id    = Column(String(50), nullable=False)
    camera_id   = Column(String(50), nullable=False)
    track_id    = Column(BigInteger, nullable=False)
    zone_id     = Column(String(100), nullable=False)
    zone_name   = Column(String(200))
    zone_type   = Column(String(50))
    dwell_s     = Column(Float, nullable=True)
    occupancy   = Column(Integer, default=0)
    __table_args__ = (
        Index("ix_zone_id_ts",    "zone_id", "ts"),
        Index("ix_zone_store_ts", "store_id", "ts"),
    )


class AnomalyEventDB(Base):
    __tablename__ = "anomaly_events"
    id           = Column(TEXT, primary_key=True, default=lambda: str(uuid.uuid4()))
    ts           = Column(DateTime(timezone=True), nullable=False, index=True)
    event_type   = Column(String(80), nullable=False)
    severity     = Column(String(20), nullable=False)
    store_id     = Column(String(50), nullable=False)
    camera_id    = Column(String(50), nullable=False)
    zone_id      = Column(String(100), nullable=True)
    zone_name    = Column(String(200), nullable=True)
    track_ids    = Column(JSON, default=list)
    description  = Column(Text)
    metric_value = Column(Float, nullable=True)
    threshold    = Column(Float, nullable=True)
    action       = Column(Text, default="")
    acknowledged = Column(Boolean, default=False)
    __table_args__ = (
        Index("ix_anomaly_store_ts", "store_id", "ts"),
        Index("ix_anomaly_sev",      "severity", "ts"),
    )


class SessionDB(Base):
    """One row per customer session (track start to exit)."""
    __tablename__ = "sessions"
    id               = Column(TEXT, primary_key=True, default=lambda: str(uuid.uuid4()))
    track_id         = Column(BigInteger, nullable=False)
    store_id         = Column(String(50), nullable=False)
    entered_at       = Column(DateTime(timezone=True), nullable=False, index=True)
    exited_at        = Column(DateTime(timezone=True), nullable=True)
    total_dwell_s    = Column(Float, nullable=True)
    zones_visited    = Column(JSON, default=list)
    reached_checkout = Column(Boolean, default=False)
    converted        = Column(Boolean, default=False)
    order_id         = Column(String(100), nullable=True)
    is_staff         = Column(Boolean, default=False)
    gmv              = Column(Float, default=0.0)
    nmv              = Column(Float, default=0.0)
    __table_args__ = (
        Index("ix_session_store", "store_id", "entered_at"),
    )


class HourlyStatsDB(Base):
    __tablename__ = "hourly_stats"
    id            = Column(TEXT, primary_key=True, default=lambda: str(uuid.uuid4()))
    hour_bucket   = Column(DateTime(timezone=True), nullable=False, index=True)
    store_id      = Column(String(50), nullable=False)
    zone_id       = Column(String(100), nullable=False)
    total_entries = Column(Integer, default=0)
    avg_dwell_s   = Column(Float, default=0.0)
    max_occupancy = Column(Integer, default=0)
    anomaly_count = Column(Integer, default=0)


_engine = None
_session_factory = None


async def get_engine(database_url: str, sqlite_wal: bool = True):
    global _engine, _session_factory
    if _engine is not None:
        return _engine, _session_factory
    connect_args = {"check_same_thread": False} if "sqlite" in database_url else {}
    _engine = create_async_engine(database_url, echo=False, connect_args=connect_args)
    if sqlite_wal and "sqlite" in database_url:
        from sqlalchemy import text
        async with _engine.begin() as conn:
            await conn.execute(text("PRAGMA journal_mode=WAL"))
            await conn.execute(text("PRAGMA synchronous=NORMAL"))
            await conn.execute(text("PRAGMA cache_size=-64000"))
    async with _engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    _session_factory = async_sessionmaker(_engine, expire_on_commit=False)
    return _engine, _session_factory