"""Geo Index: in-memory geohash index of available vehicles (one city shard).

Layout mirrors the Redis keys of the production design:
  cell:<p>:<geohash>  -> set of vehicle ids for precision p in {5, 6, 7}
  vehicle:<id>        -> hash with lat, lon, cell, battery, status, ts, seq

Search (boundary problem solved):
1. choose the finest precision whose cell is not smaller than the search
   radius (radius <= 90 m -> p7, <= 600 m -> p6, <= 3 km -> p5 at ~50 deg N);
2. read the 3x3 block: the rider's cell + 8 neighbours, so a vehicle just
   across a cell border is never missed;
3. exact haversine filter by radius, sort by distance, take k.
"""
from dataclasses import dataclass
from typing import Dict, List, Optional, Set

from geo.geohash import block_3x3, cell_size_m, encode, haversine_m

PRECISIONS = (5, 6, 7)
STALE_AFTER_S = 120


@dataclass
class Vehicle:
    vehicle_id: str
    lat: float
    lon: float
    kind: str               # scooter | bike | ebike
    battery: int
    status: str             # AVAILABLE | RESERVED | IN_RIDE | MAINTENANCE
    ts: float
    seq: int
    cell: str = ""          # precision-7 geohash


def precision_for(lat: float, lon: float, radius_m: float) -> int:
    for p in sorted(PRECISIONS, reverse=True):              # finest first
        size = cell_size_m(encode(lat, lon, p))
        if min(size["height_m"], size["width_m"]) >= radius_m:
            return p
    return min(PRECISIONS)


class GeoIndex:
    def __init__(self):
        self.cells: Dict[int, Dict[str, Set[str]]] = {p: {} for p in PRECISIONS}
        self.vehicles: Dict[str, Vehicle] = {}
        self.cell_moves = 0

    # ------------------------------------------------------------- writes
    def upsert(self, v: Vehicle) -> bool:
        """Apply a position event. Returns False if it is not newer than what we have."""
        old = self.vehicles.get(v.vehicle_id)
        if old and v.seq <= old.seq:
            return False                                    # out-of-order or duplicate
        v.cell = encode(v.lat, v.lon, max(PRECISIONS))
        if old:
            if old.cell != v.cell:
                self.cell_moves += 1
            self._remove(old)
        self.vehicles[v.vehicle_id] = v
        if v.status == "AVAILABLE":
            for p in PRECISIONS:
                self.cells[p].setdefault(v.cell[:p], set()).add(v.vehicle_id)
        return True

    def _remove(self, v: Vehicle) -> None:
        for p in PRECISIONS:
            bucket = self.cells[p].get(v.cell[:p])
            if bucket is not None:
                bucket.discard(v.vehicle_id)
                if not bucket:
                    del self.cells[p][v.cell[:p]]

    # -------------------------------------------------------------- reads
    def nearby(self, lat: float, lon: float, radius_m: float = 500, k: int = 10, now: Optional[float] = None,
               kind: Optional[str] = None, min_battery: int = 0, use_neighbours: bool = True) -> List[dict]:
        p = precision_for(lat, lon, radius_m)
        gh = encode(lat, lon, p)
        out = []
        for cell in (block_3x3(gh) if use_neighbours else [gh]):
            for vid in self.cells[p].get(cell, ()):
                v = self.vehicles[vid]
                if now is not None and now - v.ts > STALE_AFTER_S:
                    continue                                 # vehicle went silent: do not send a rider there
                if (kind and v.kind != kind) or v.battery < min_battery:
                    continue
                d = haversine_m(lat, lon, v.lat, v.lon)
                if d <= radius_m:
                    out.append({"vehicle_id": vid, "distance_m": round(d, 1), "battery": v.battery,
                                "kind": v.kind})
        out.sort(key=lambda r: (r["distance_m"], r["vehicle_id"]))
        return out[:k]

    def brute_force(self, lat: float, lon: float, radius_m: float = 500, k: int = 10) -> List[dict]:
        out = [{"vehicle_id": v.vehicle_id, "distance_m": round(haversine_m(lat, lon, v.lat, v.lon), 1)}
               for v in self.vehicles.values() if v.status == "AVAILABLE"]
        out = [r for r in out if r["distance_m"] <= radius_m]
        return sorted(out, key=lambda r: (r["distance_m"], r["vehicle_id"]))[:k]
