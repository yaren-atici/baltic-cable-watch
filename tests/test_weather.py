from cablewatch.geo import inside_baltic
from cablewatch.weather import grid_points, parse_response


def test_grid_is_inside_the_baltic():
    points = grid_points()
    assert 50 < len(points) < 150
    assert all(inside_baltic(lat, lon) for lat, lon in points)


def test_parse_keeps_our_grid_coordinates():
    points = [(55.0, 18.5), (56.0, 18.5)]
    data = [
        {"latitude": 54.98, "longitude": 18.47,
         "hourly": {"time": ["2026-11-27T10:00", "2026-11-27T11:00"], "wind_speed_10m": [5.0, 6.0],
                    "wind_gusts_10m": [8.0, 9.0]}},
        {"latitude": 56.01, "longitude": 18.52,
         "hourly": {"time": ["2026-11-27T10:00"], "wind_speed_10m": [16.0], "wind_gusts_10m": [22.0]}},
    ]
    df = parse_response(data, points)
    assert len(df) == 3
    assert set(df["grid_lat"]) == {55.0, 56.0}
    assert df[df["grid_lat"] == 56.0]["wind_ms"].iloc[0] == 16.0
