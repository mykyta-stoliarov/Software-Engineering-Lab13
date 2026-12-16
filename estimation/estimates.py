"""Back-of-the-envelope estimation, variant 4B (scooter/bike sharing).

Run:  python -m estimation.estimates
"""
USERS = 50_000_000
DAU = 5_000_000
VEHICLES = 500_000
UPDATE_EVERY_S = 4
SEARCHES_PER_DAY = 2_000_000
SECONDS_PER_DAY = 86_400
PEAK_FACTOR = 5                   # commute peaks 8-9 and 17-19, warm evenings
MAP_REFRESHES_PER_SEARCH = 6      # map open ~30 s, auto-refresh every 5 s

EVENT_BYTES = 100                 # id, lat, lon, ts, seq, battery, status, speed, MQTT/Kafka envelope
KAFKA_RETENTION_H = 24
KAFKA_RF = 3

RIDING_SHARE_PEAK = 0.20          # optimisation: only vehicles in a ride report every 4 s
PARKED_EVERY_S = 60

CITY_VEHICLES = 50_000            # one large city = 10 % of the fleet
CITY_AREA_KM2 = 840               # about the area of Kyiv
CELL6_KM2 = 0.611 * 0.778         # geohash precision 6 at 50 deg N (search cells for r = 500 m)
CELL7_KM2 = 0.153 * 0.097         # geohash precision 7 at 50 deg N
INDEX_ENTRY_BYTES = 52            # id 16 + lat/lon 16 + cell 8 + ts 8 + battery/status/kind 4
OVERHEAD = 3                      # hash map + set membership + allocator
CELL_BUCKET_BYTES = 100


def rows():
    r = []
    add = lambda name, formula, value, unit: r.append((name, formula, value, unit)) or value
    ev = add("position events/s", f"{VEHICLES:,} / {UPDATE_EVERY_S} s", VEHICLES / UPDATE_EVERY_S, "ev/s")
    add("events/day", f"{ev:,.0f} x {SECONDS_PER_DAY:,}", ev * SECONDS_PER_DAY, "ev")
    ingest = add("ingest bandwidth", f"{ev:,.0f} x {EVENT_BYTES} B x 8", ev * EVENT_BYTES * 8 / 1e6, "Mbit/s")
    add("raw positions/day", f"{ev:,.0f} x {EVENT_BYTES} B x {SECONDS_PER_DAY:,}",
        ev * EVENT_BYTES * SECONDS_PER_DAY / 1e12, "TB")
    add("Kafka storage (24 h, RF 3)", f"{ev * EVENT_BYTES * SECONDS_PER_DAY / 1e12:.2f} TB x {KAFKA_RF}",
        ev * EVENT_BYTES * SECONDS_PER_DAY * KAFKA_RF / 1e12, "TB")
    opt = add("optimised events/s (peak)",
              f"{VEHICLES * RIDING_SHARE_PEAK:,.0f}/{UPDATE_EVERY_S} + {VEHICLES * (1 - RIDING_SHARE_PEAK):,.0f}/{PARKED_EVERY_S}",
              VEHICLES * RIDING_SHARE_PEAK / UPDATE_EVERY_S + VEHICLES * (1 - RIDING_SHARE_PEAK) / PARKED_EVERY_S,
              "ev/s")
    add("reduction", f"{ev:,.0f} / {opt:,.0f}", ev / opt, "x")
    s = add("search QPS, average", f"{SEARCHES_PER_DAY:,} / {SECONDS_PER_DAY:,}", SEARCHES_PER_DAY / SECONDS_PER_DAY,
            "QPS")
    sp = add("search QPS, peak", f"{s:.1f} x {PEAK_FACTOR}", s * PEAK_FACTOR, "QPS")
    add("map refresh QPS, peak", f"{sp:.0f} x {MAP_REFRESHES_PER_SEARCH}", sp * MAP_REFRESHES_PER_SEARCH, "QPS")
    add("writes / reads (peak)", f"{ev:,.0f} / {sp * (1 + MAP_REFRESHES_PER_SEARCH):,.0f}",
        ev / (sp * (1 + MAP_REFRESHES_PER_SEARCH)), "x")
    city_ev = add("city position events/s", f"{CITY_VEHICLES:,} / {UPDATE_EVERY_S}", CITY_VEHICLES / UPDATE_EVERY_S, "ev/s")
    entries = add("city index entries", f"{CITY_VEHICLES:,} x {INDEX_ENTRY_BYTES} B x {OVERHEAD}",
                  CITY_VEHICLES * INDEX_ENTRY_BYTES * OVERHEAD / 1e6, "MB")
    cells = add("city cells (precision 7)", f"{CITY_AREA_KM2} km2 / {CELL7_KM2:.4f} km2", CITY_AREA_KM2 / CELL7_KM2,
                "cells")
    cells6 = add("city cells (precision 6)", f"{CITY_AREA_KM2} km2 / {CELL6_KM2:.3f} km2", CITY_AREA_KM2 / CELL6_KM2,
                 "cells")
    buckets = add("cell buckets (p5..p7)", f"({cells:,.0f} + {cells6:,.0f} + ~50) x {CELL_BUCKET_BYTES} B",
                  (cells + cells6 + 50) * CELL_BUCKET_BYTES / 1e6, "MB")
    total = add("city index total", f"{entries:.1f} + {buckets:.1f}", entries + buckets, "MB")
    add("city index x3 replicas", f"{total:.1f} x 3", total * 3, "MB")
    add("whole fleet index", f"{VEHICLES:,} x {INDEX_ENTRY_BYTES} B x {OVERHEAD}",
        VEHICLES * INDEX_ENTRY_BYTES * OVERHEAD / 1e6, "MB")
    del ingest, city_ev
    return r


if __name__ == "__main__":
    for name, formula, value, unit in rows():
        print(f"{name:28} = {formula:40} = {value:>16,.1f} {unit}")
