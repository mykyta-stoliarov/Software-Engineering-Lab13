"""Path of a position from the vehicle to the Geo Index (task 4b).

Vehicle IoT module --MQTT QoS1--> Position Ingest Gateway --> Kafka topic
`vehicle.positions` (key = vehicle_id, so all events of one vehicle land in
one partition in order) --> Position Consumer Pool (consumer group
`geo-indexer`) --> Geo Index.

Kafka is modelled with in-memory partitions; the logic (validation,
partitioning by key, per-vehicle ordering, coalescing a batch to the latest
event per vehicle, dropping stale/out-of-order events) is the real one.
"""
import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from geo.geohash import haversine_m
from geo.index import GeoIndex, Vehicle

PARTITIONS = 64
MAX_SPEED_KMH = 45          # e-scooters are capped at 25 km/h, e-bikes 45 km/h


class Rejected(Exception):
    pass


def partition_for(vehicle_id: str, partitions: int = PARTITIONS) -> int:
    return int(hashlib.md5(vehicle_id.encode()).hexdigest(), 16) % partitions


@dataclass
class IngestGateway:
    """Validates the MQTT payload and produces it to Kafka."""
    partitions: Dict[int, List[dict]] = field(default_factory=lambda: defaultdict(list))
    last_seen: Dict[str, dict] = field(default_factory=dict)
    rejected: Dict[str, int] = field(default_factory=lambda: defaultdict(int))

    def on_mqtt_message(self, topic: str, payload: bytes, client_cert_cn: str) -> Optional[int]:
        try:
            msg = json.loads(payload)
            vid = topic.split("/")[1]                          # vehicles/<id>/position
            if vid != client_cert_cn or msg.get("vehicle_id") != vid:
                raise Rejected("identity")                     # device may only publish its own position
            if not (-90 <= msg["lat"] <= 90 and -180 <= msg["lon"] <= 180):
                raise Rejected("coordinates")
            prev = self.last_seen.get(vid)
            if prev and msg["ts"] > prev["ts"]:
                speed = haversine_m(prev["lat"], prev["lon"], msg["lat"], msg["lon"]) / (msg["ts"] - prev["ts"]) * 3.6
                if speed > MAX_SPEED_KMH * 1.5:
                    raise Rejected("gps_jump")                 # spoofing or a bad fix
        except Rejected as e:
            self.rejected[str(e)] += 1
            return None
        self.last_seen[vid] = msg
        p = partition_for(vid)
        self.partitions[p].append(msg)                         # producer: acks=all, key=vehicle_id
        return p


@dataclass
class PositionConsumer:
    """One member of the `geo-indexer` consumer group (owns some partitions)."""
    index: GeoIndex
    offsets: Dict[int, int] = field(default_factory=lambda: defaultdict(int))
    applied: int = 0
    coalesced: int = 0
    out_of_order: int = 0

    def poll(self, gateway: IngestGateway, owned: List[int], max_batch: int = 10_000) -> None:
        batch: Dict[str, dict] = {}
        for p in owned:
            log = gateway.partitions[p]
            chunk = log[self.offsets[p]:self.offsets[p] + max_batch]
            self.offsets[p] += len(chunk)
            for msg in chunk:                                   # keep only the newest event per vehicle
                cur = batch.get(msg["vehicle_id"])
                if cur is None or msg["seq"] > cur["seq"]:
                    if cur is not None:
                        self.coalesced += 1
                    batch[msg["vehicle_id"]] = msg
                else:
                    self.coalesced += 1
        for msg in batch.values():
            ok = self.index.upsert(Vehicle(msg["vehicle_id"], msg["lat"], msg["lon"], msg["kind"],
                                           msg["battery"], msg["status"], msg["ts"], msg["seq"]))
            if ok:
                self.applied += 1
            else:
                self.out_of_order += 1
        # offsets are committed only after the index write (at-least-once; upsert is idempotent by seq)
