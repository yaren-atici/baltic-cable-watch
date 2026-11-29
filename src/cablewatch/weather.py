"""Hourly wind for a coarse grid over the Baltic from Open-Meteo (free, no key, CC BY 4.0).

Strong wind explains a lot of slow ships and anchoring, so events get the wind at that place and hour.
"""

import logging
import time

import pandas as pd
import requests

from cablewatch import config
from cablewatch.geo import inside_baltic

log = logging.getLogger(__name__)

URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"  # same answer, for past days
COLUMNS = ["grid_lat", "grid_lon", "hour", "wind_ms", "gust_ms"]


def grid_points():
    # 1 degree latitude x 2 degrees longitude, only points inside the Baltic boxes
    points = []
    for i in range(13):
        for j in range(11):
            lat, lon = 54.0 + i, 10.5 + 2 * j
            if inside_baltic(lat, lon):
                points.append((lat, lon))
    return points


def parse_response(data, points):
    # one result per location, in the same order as we asked
    if isinstance(data, dict):
        data = [data]
    rows = []
    for (lat, lon), result in zip(points, data):
        hourly = result["hourly"]
        for hour, wind, gust in zip(hourly["time"], hourly["wind_speed_10m"], hourly["wind_gusts_10m"]):
            rows.append({"grid_lat": lat, "grid_lon": lon, "hour": pd.Timestamp(hour),
                         "wind_ms": wind, "gust_ms": gust})
    return pd.DataFrame(rows, columns=COLUMNS)


def fetch_wind(url=URL, **extra):
    points = grid_points()
    params = {
        "latitude": ",".join(str(p[0]) for p in points),
        "longitude": ",".join(str(p[1]) for p in points),
        "hourly": "wind_speed_10m,wind_gusts_10m",
        "wind_speed_unit": "ms",
        "timezone": "GMT",
        **(extra or {"past_days": 3, "forecast_days": 1}),
    }
    response = requests.get(url, params=params, timeout=60)
    response.raise_for_status()
    return parse_response(response.json(), points)


def wind_for_days(start, end):
    # used by the backfill, dates like "2025-02-12"
    return fetch_wind(ARCHIVE_URL, start_date=start, end_date=end)


def update_weather(max_age_min=60):
    path = config.WEATHER_DIR / "wind.parquet"
    if path.exists() and time.time() - path.stat().st_mtime < max_age_min * 60:
        return path
    try:
        wind = fetch_wind()
    except requests.RequestException as e:
        # weather is extra information, the pipeline keeps going without it
        log.warning("could not get weather: %s", e)
        if not path.exists():
            save_wind(pd.DataFrame(columns=COLUMNS))
        return path
    save_wind(wind)
    log.info("weather saved for %d grid points", len(grid_points()))
    return path


def save_wind(df):
    config.WEATHER_DIR.mkdir(parents=True, exist_ok=True)
    df = df.astype({"grid_lat": "float64", "grid_lon": "float64", "wind_ms": "float64", "gust_ms": "float64"})
    df["hour"] = pd.to_datetime(df["hour"])
    df.to_parquet(config.WEATHER_DIR / "wind.parquet", index=False)
