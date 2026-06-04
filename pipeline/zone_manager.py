"""pipeline/zone_manager.py"""
from __future__ import annotations
import math
from dataclasses import dataclass, field
from pathlib import Path
import yaml


@dataclass
class Zone:
    id: str; name: str; zone_type: str
    polygon: list[tuple[float, float]]
    color: tuple[int, int, int] = (0, 255, 0)
    alert_thresholds: dict = field(default_factory=dict)
    _occupants: dict[int, float] = field(default_factory=dict)
    _total_today: int = 0

    def contains(self, x: float, y: float) -> bool:
        n, inside, j = len(self.polygon), False, len(self.polygon) - 1
        for i in range(n):
            xi, yi = self.polygon[i]; xj, yj = self.polygon[j]
            if ((yi > y) != (yj > y)) and (x < (xj-xi)*(y-yi)/(yj-yi)+xi):
                inside = not inside
            j = i
        return inside

    @property
    def count(self) -> int: return len(self._occupants)
    def has(self, tid: int) -> bool: return tid in self._occupants
    def enter(self, tid: int, ts: float):
        if tid not in self._occupants:
            self._occupants[tid] = ts; self._total_today += 1
    def exit(self, tid: int, ts: float) -> float:
        return (ts - self._occupants.pop(tid)) if tid in self._occupants else 0.0
    def dwell(self, tid: int, ts: float) -> float:
        return (ts - self._occupants[tid]) if tid in self._occupants else 0.0
    def avg_dwell(self, ts: float) -> float:
        return sum(ts-v for v in self._occupants.values())/len(self._occupants) if self._occupants else 0.0
    @property
    def over_capacity(self) -> bool:
        return self.count > self.alert_thresholds.get("max_occupancy", math.inf)


class ZoneManager:
    def __init__(self, config_path: str | Path):
        self.zones: dict[str, Zone] = {}
        cfg = yaml.safe_load(Path(config_path).read_text())
        self.brand_zone_map: dict[str, str] = cfg.get("brand_zone_map", {})
        for z in cfg.get("zones", []):
            self.zones[z["id"]] = Zone(
                id=z["id"], name=z["name"], zone_type=z["type"],
                polygon=[tuple(p) for p in z["polygon"]],
                color=tuple(z.get("color", [0,255,0])),
                alert_thresholds=z.get("alert_thresholds", {}),
            )

    def zones_for(self, x: float, y: float) -> list[Zone]:
        return [z for z in self.zones.values() if z.contains(x, y)]

    def update(self, tid: int, cx: float, cy: float, ts: float):
        current = {z.id for z in self.zones_for(cx, cy)}
        prev    = {z_id for z_id, z in self.zones.items() if z.has(tid)}
        entered = [self.zones[i] for i in (current - prev)]
        exited  = [self.zones[i] for i in (prev - current)]
        for z in entered: z.enter(tid, ts)
        for z in exited:  z.exit(tid, ts)
        return entered, exited, [self.zones[i] for i in current]

    def remove(self, tid: int, ts: float) -> dict[str, float]:
        return {z_id: z.exit(tid, ts) for z_id, z in self.zones.items() if z.has(tid)}

    def snapshot(self, ts: float) -> dict:
        return {z_id: {
            "zone_id": z_id, "zone_name": z.name, "zone_type": z.zone_type,
            "count": z.count, "avg_dwell_s": round(z.avg_dwell(ts), 1),
            "total_today": z._total_today, "over_capacity": z.over_capacity,
        } for z_id, z in self.zones.items()}