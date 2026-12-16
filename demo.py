"""Demo for variant 4B: a city of 50,000 vehicles.

Run:  python demo.py
1. positions go through Ingest Gateway -> Kafka partitions -> Position Consumer Pool -> Geo Index;
2. the boundary problem: same-cell search vs 3x3 block;
3. 1,000 random searches compared with brute force, search latency.
"""
import json
import random
import time

from geo.geohash import bounds, encode
from geo.index import GeoIndex
from pipeline.ingest import PARTITIONS, IngestGateway, PositionConsumer

LAT0, LON0 = 50.35, 30.35          # south-west corner of a ~28 x 30 km city box
DLAT, DLON = 0.25, 0.42
N = 50_000
CONSUMERS = 8


def payload(vid, lat, lon, ts, seq, rng):
    return json.dumps({"vehicle_id": vid, "lat": lat, "lon": lon, "ts": ts, "seq": seq,
                       "kind": rng.choice(["scooter", "scooter", "bike", "ebike"]),
                       "battery": rng.randint(5, 100),
                       "status": "AVAILABLE" if rng.random() < 0.8 else "IN_RIDE"}).encode()


def main():
    rng = random.Random(7)
    index, gw = GeoIndex(), IngestGateway()
    consumers = [PositionConsumer(index) for _ in range(CONSUMERS)]
    owned = [list(range(i, PARTITIONS, CONSUMERS)) for i in range(CONSUMERS)]
    pos = {f"v{i:05d}": (LAT0 + rng.random() * DLAT, LON0 + rng.random() * DLON) for i in range(N)}

    print("== 1. ingest pipeline")
    started, produced = time.perf_counter(), 0
    for tick in range(3):                                   # 3 reports per vehicle, 4 s apart
        for seq_vid, (vid, (lat, lon)) in enumerate(pos.items()):
            lat += rng.uniform(-0.0002, 0.0002)             # up to ~20 m in 4 s
            lon += rng.uniform(-0.0003, 0.0003)
            pos[vid] = (lat, lon)
            if gw.on_mqtt_message(f"vehicles/{vid}/position", payload(vid, lat, lon, 4.0 * tick, tick, rng), vid) is not None:
                produced += 1
    # a spoofed message, a GPS jump and a replayed old event
    gw.on_mqtt_message("vehicles/v00001/position", payload("v00001", 50.4, 30.5, 9.0, 9, rng), "v99999")
    gw.on_mqtt_message("vehicles/v00002/position", payload("v00002", 48.0, 35.0, 12.0, 3, rng), "v00002")
    lat2, lon2 = pos["v00003"]
    gw.on_mqtt_message("vehicles/v00003/position", payload("v00003", lat2, lon2, 0.5, 0, rng), "v00003")
    for c, parts in zip(consumers, owned):
        c.poll(gw, parts)
    elapsed = time.perf_counter() - started
    applied = sum(c.applied for c in consumers)
    print(f"produced {produced:,} events to {PARTITIONS} partitions, rejected {dict(gw.rejected)}")
    print(f"{CONSUMERS} consumers: applied {applied:,} latest positions, coalesced {sum(c.coalesced for c in consumers):,} "
          f"older events in batches, dropped {sum(c.out_of_order for c in consumers)} out-of-order")
    print(f"vehicles in index: {len(index.vehicles):,}, available: "
          f"{sum(v.status == 'AVAILABLE' for v in index.vehicles.values()):,}, "
          f"throughput {produced / elapsed:,.0f} events/s in one Python process")

    print("\n== 2. boundary problem")
    b = GeoIndex()
    gh = encode(50.4501, 30.5234, 6)
    lat_min, lat_max, lon_min, lon_max = bounds(gh)
    rider = (lat_min + 0.0004, (lon_min + lon_max) / 2)     # ~45 m north of the southern border
    from geo.index import Vehicle
    b.upsert(Vehicle("near_across_border", lat_min - 0.0003, rider[1], "scooter", 80, "AVAILABLE", 0, 1))
    b.upsert(Vehicle("far_same_cell", lat_min + 0.0030, rider[1], "scooter", 80, "AVAILABLE", 0, 1))
    one = b.nearby(*rider, radius_m=500, k=1, use_neighbours=False)
    nine = b.nearby(*rider, radius_m=500, k=1)
    print(f"rider in cell {gh}; same cell only -> {one[0]['vehicle_id']} at {one[0]['distance_m']} m")
    print(f"3x3 block      -> {nine[0]['vehicle_id']} at {nine[0]['distance_m']} m "
          f"(cell {encode(lat_min - 0.0003, rider[1], 6)})")

    print("\n== 3. 1,000 random searches vs brute force")
    q = [(LAT0 + 0.02 + rng.random() * (DLAT - 0.04), LON0 + 0.02 + rng.random() * (DLON - 0.04)) for _ in range(1000)]
    t0 = time.perf_counter()
    results = [index.nearby(lat, lon, radius_m=500, k=10) for lat, lon in q]
    per_query = (time.perf_counter() - t0) / len(q) * 1000
    same = sum(r == [dict(x, battery=r[i]["battery"], kind=r[i]["kind"]) for i, x in enumerate(index.brute_force(lat, lon))]
               for r, (lat, lon) in zip(results, q))
    misses_single = sum(index.nearby(lat, lon, radius_m=500, k=10, use_neighbours=False) != res
                        for res, (lat, lon) in zip(results, q))
    print(f"3x3 block equals brute force: {same}/1000, avg {per_query:.2f} ms per search")
    print(f"same-cell-only search differs from the correct answer in {misses_single}/1000 searches")


if __name__ == "__main__":
    main()
