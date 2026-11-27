import math

EARTH_RADIUS_M = 6_371_000


def haversine_m(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def densify(points, step_m=200):
    """Adds points along a line so there is one roughly every step_m metres.

    points is a list of (lat, lon).
    """
    if len(points) < 2:
        return list(points)

    result = [points[0]]
    for (lat1, lon1), (lat2, lon2) in zip(points, points[1:]):
        length = haversine_m(lat1, lon1, lat2, lon2)
        steps = max(1, int(length // step_m))
        for i in range(1, steps + 1):
            t = i / steps
            result.append((lat1 + (lat2 - lat1) * t, lon1 + (lon2 - lon1) * t))
    return result


def inside_baltic(lat, lon):
    from cablewatch.config import BALTIC_BOXES

    return any(inside_bbox(lat, lon, box) for box in BALTIC_BOXES)


def inside_bbox(lat, lon, bbox):
    lat_min, lon_min, lat_max, lon_max = bbox
    return lat_min <= lat <= lat_max and lon_min <= lon <= lon_max
