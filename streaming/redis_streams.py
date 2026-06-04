"""streaming/redis_streams.py"""
from __future__ import annotations
import asyncio, json, logging
from typing import AsyncIterator
import redis.asyncio as aioredis
from pydantic import BaseModel
from config.settings import StreamingSettings

logger = logging.getLogger(__name__)


class RedisStreamsService:
    def __init__(self, cfg: StreamingSettings):
        self.cfg = cfg; self._pool = None; self._r = None

    async def connect(self):
        self._pool = aioredis.ConnectionPool.from_url(
            self.cfg.redis_url, max_connections=self.cfg.redis_max_connections, decode_responses=True)
        self._r = aioredis.Redis(connection_pool=self._pool)
        for stream in [self.cfg.stream_events, self.cfg.stream_anomalies, self.cfg.stream_analytics]:
            try:
                await self._r.xgroup_create(stream, self.cfg.consumer_group, id="0", mkstream=True)
            except aioredis.ResponseError as e:
                if "BUSYGROUP" not in str(e): raise
        logger.info("Redis connected to %s", self.cfg.redis_url)

    async def close(self):
        if self._pool: await self._pool.disconnect()

    async def publish(self, stream: str, event: BaseModel):
        await self._r.xadd(stream, {"payload": event.model_dump_json()},
                           maxlen=self.cfg.stream_maxlen, approximate=True)

    async def set_live_metrics(self, metrics: BaseModel):
        await self._r.set(self.cfg.key_live_metrics, metrics.model_dump_json(), ex=30)

    async def set_funnel(self, funnel: BaseModel):
        await self._r.set(self.cfg.key_funnel, funnel.model_dump_json(), ex=60)

    async def get_live_metrics(self) -> str | None:
        return await self._r.get(self.cfg.key_live_metrics)

    async def get_funnel(self) -> str | None:
        return await self._r.get(self.cfg.key_funnel)

    async def set_json(self, key: str, data: dict, ttl: int = 30):
        await self._r.set(key, json.dumps(data), ex=ttl)

    async def get_json(self, key: str) -> dict | None:
        raw = await self._r.get(key)
        return json.loads(raw) if raw else None

    async def read_range(self, stream: str, count: int = 100) -> list[dict]:
        msgs = await self._r.xrange(stream, "-", "+", count=count)
        out = []
        for msg_id, fields in msgs:
            try: out.append({"_id": msg_id, **json.loads(fields.get("payload","{}"))})
            except: pass
        return out

    async def stream_length(self, stream: str) -> int:
        return await self._r.xlen(stream)

    async def ping(self) -> bool:
        try: return await self._r.ping()
        except: return False