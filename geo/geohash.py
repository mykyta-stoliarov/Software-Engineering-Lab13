"""Geohash encoding, cell bounds, neighbours and haversine distance."""
import math
from typing import Dict, List, Tuple

BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"
DECODE = {c: i for i, c in enumerate(BASE32)}
EARTH_RADIUS_M = 6_371_000


def encode(lat: float, lon: float, precision: int = 7) -> str:
    lat_rng, lon_rng = [-90.0, 90.0], [-180.0, 180.0]
    bits, bit, ch, even, out = 0, 0, 0, True, []
    while len(out) < precision:
        rng, val = (lon_rng, lon) if even else (lat_rng, lat)
        mid = (rng[0] + rng[1]) / 2
        if val >= mid:
            ch = (ch << 1) | 1
            rng[0] = mid
        else:
            ch <<= 1
            rng[1] = mid
        even = not even
        bit += 1
        if bit == 5:
            out.append(BASE32[ch])
            bit, ch = 0, 0
    return "".join(out)


def bounds(gh: str) -> Tuple[float, float, float, float]:
    """(lat_min, lat_max, lon_min, lon_max) of a cell."""
    lat_rng, lon_rng = [-90.0, 90.0], [-180.0, 180.0]
    even = True
    for c in gh:
        v = DECODE[c]
        for shift in range(4, -1, -1):
            rng = lon_rng if even else lat_rng
            mid = (rng[0] + rng[1]) / 2
            if (v >> shift) & 1:
                rng[0] = mid
            else:
                rng[1] = mid
            even = not even
    return lat_rng[0], lat_rng[1], lon_rng[0], lon_rng[1]


def center(gh: str) -> Tuple[float, float]:
    a, b, c, d = bounds(gh)
    return (a + b) / 2, (c + d) / 2


def neighbours(gh: str) -> List[str]:
    """The 8 cells around `gh` (same precision), computed from the cell size."""
    lat_min, lat_max, lon_min, lon_max = bounds(gh)
    dlat, dlon = lat_max - lat_min, lon_max - lon_min
    clat, clon = center(gh)
    out = []
    for i in (-1, 0, 1):
        for j in (-1, 0, 1):
            if i == 0 and j == 0:
                continue
            lat = max(-89.999999, min(89.999999, clat + i * dlat))
            lon = (clon + j * dlon + 180) % 360 - 180
            out.append(encode(lat, lon, len(gh)))
    return out


def block_3x3(gh: str) -> List[str]:
    return [gh] + neighbours(gh)


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def cell_size_m(gh: str) -> Dict[str, float]:
    lat_min, lat_max, lon_min, lon_max = bounds(gh)
    clat = (lat_min + lat_max) / 2
    return {"height_m": haversine_m(lat_min, lon_min, lat_max, lon_min),
            "width_m": haversine_m(clat, lon_min, clat, lon_max)}
