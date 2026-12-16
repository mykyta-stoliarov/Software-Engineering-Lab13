import json
import random

import pytest

from estimation.estimates import rows
from geo.geohash import bounds, encode, haversine_m, neighbours
from geo.index import GeoIndex, Vehicle, precision_for
from pipeline.ingest import IngestGateway, PositionConsumer, partition_for


def v(vid, lat, lon, seq=1, status="AVAILABLE", ts=0.0, battery=80, kind="scooter"):
    return Vehicle(vid, lat, lon, kind, battery, status, ts, seq)


def test_geohash_reference_value():
    assert encode(57.64911, 10.40744, 11) == "u4pruydqqvj"      # Wikipedia example


def test_neighbours_are_adjacent_cells():
    gh = encode(50.45, 30.52, 6)
    ns = neighbours(gh)
    assert len(set(ns)) == 8 and gh not in ns
    lat_min, lat_max, _, _ = bounds(gh)
    assert encode(lat_min - 1e-6, 30.52, 6) in ns                 # the cell just south


def test_precision_by_radius_at_kyiv():
    assert precision_for(50.45, 30.52, 80) == 7
    assert precision_for(50.45, 30.52, 500) == 6
    assert precision_for(50.45, 30.52, 2000) == 5


def test_search_equals_brute_force():
    rng = random.Random(1)
    idx = GeoIndex()
    for i in range(3000):
        idx.upsert(v(f"v{i}", 50.40 + rng.random() * 0.1, 30.45 + rng.random() * 0.15))
    for _ in range(200):
        lat, lon = 50.41 + rng.random() * 0.08, 30.46 + rng.random() * 0.13
        for radius in (80, 500, 1500):
            got = [(r["vehicle_id"], r["distance_m"]) for r in idx.nearby(lat, lon, radius_m=radius, k=5)]
            exp = [(r["vehicle_id"], r["distance_m"]) for r in idx.brute_force(lat, lon, radius_m=radius, k=5)]
            assert got == exp


def test_boundary_vehicle_across_border_is_found():
    idx = GeoIndex()
    gh = encode(50.4501, 30.5234, 6)
    lat_min, _, lon_min, lon_max = bounds(gh)
    rider = (lat_min + 0.0004, (lon_min + lon_max) / 2)
    idx.upsert(v("across", lat_min - 0.0003, rider[1]))
    idx.upsert(v("same_cell_far", lat_min + 0.003, rider[1]))
    assert idx.nearby(*rider, k=1, use_neighbours=False)[0]["vehicle_id"] == "same_cell_far"
    assert idx.nearby(*rider, k=1)[0]["vehicle_id"] == "across"


def test_out_of_order_and_status_changes():
    idx = GeoIndex()
    assert idx.upsert(v("a", 50.45, 30.52, seq=5))
    assert not idx.upsert(v("a", 50.46, 30.53, seq=4))            # older event ignored
    assert idx.vehicles["a"].lat == 50.45
    idx.upsert(v("a", 50.45, 30.52, seq=6, status="IN_RIDE"))
    assert idx.nearby(50.45, 30.52, 100) == []                     # rented vehicles are not shown
    idx.upsert(v("a", 50.4505, 30.5205, seq=7))
    assert idx.nearby(50.45, 30.52, 100)[0]["vehicle_id"] == "a"


def test_stale_vehicles_are_hidden():
    idx = GeoIndex()
    idx.upsert(v("old", 50.45, 30.52, ts=0))
    assert idx.nearby(50.45, 30.52, 100, now=60)
    assert idx.nearby(50.45, 30.52, 100, now=500) == []


def _msg(vid, lat, lon, ts, seq):
    return json.dumps({"vehicle_id": vid, "lat": lat, "lon": lon, "ts": ts, "seq": seq, "kind": "scooter",
                       "battery": 50, "status": "AVAILABLE"}).encode()


def test_gateway_validation_and_ordering():
    gw = IngestGateway()
    assert gw.on_mqtt_message("vehicles/s1/position", _msg("s1", 50.45, 30.52, 0, 1), "s1") is not None
    assert gw.on_mqtt_message("vehicles/s1/position", _msg("s1", 50.45, 30.52, 4, 2), "intruder") is None
    assert gw.on_mqtt_message("vehicles/s1/position", _msg("s1", 50.55, 30.52, 8, 3), "s1") is None  # 11 km in 8 s
    gw.on_mqtt_message("vehicles/s1/position", _msg("s1", 50.4502, 30.5202, 12, 4), "s1")
    assert gw.rejected == {"identity": 1, "gps_jump": 1}
    assert partition_for("s1") == partition_for("s1")
    idx = GeoIndex()
    c = PositionConsumer(idx)
    c.poll(gw, [partition_for("s1")])
    assert idx.vehicles["s1"].seq == 4 and c.coalesced == 1


def test_estimates():
    r = {name: value for name, _, value, _ in rows()}
    assert r["position events/s"] == 125_000
    assert r["search QPS, average"] == pytest.approx(23.1, abs=0.1)
    assert r["Kafka storage (24 h, RF 3)"] == pytest.approx(3.24, abs=0.01)
    assert r["city index total"] < 20


def test_haversine_one_degree_latitude():
    assert haversine_m(50, 30, 51, 30) == pytest.approx(111_195, rel=1e-3)
