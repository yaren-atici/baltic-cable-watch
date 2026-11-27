from cablewatch.infra import lines_from_geojson, points_from_lines, ports_from_geojson

GEOJSON = {
    "features": [
        {"properties": {"name": "Cable X"},
         "geometry": {"type": "LineString", "coordinates": [[18.0, 54.5], [18.5, 55.0]]}},
        {"properties": {},
         "geometry": {"type": "MultiLineString",
                      "coordinates": [[[19.0, 55.0], [19.2, 55.1]], [[0.0, 40.0], [1.0, 41.0]]]}},
    ]
}


def test_lines_are_read_and_clipped():
    lines = lines_from_geojson(GEOJSON, "emodnet:test", "telecom cable")
    assert len(lines) == 2  # the part near Spain is outside the Baltic
    assert lines[0]["name"] == "Cable X"
    assert lines[1]["name"] == "telecom cable 2"
    assert lines[0]["path"][0] == [18.0, 54.5]


def test_water_pipes_are_skipped_and_unnamed_get_a_label():
    data = {"features": [
        {"properties": {"medium": "Water", "country": "Finland"},
         "geometry": {"type": "LineString", "coordinates": [[24.0, 60.0], [24.1, 60.1]]}},
        {"properties": {"medium": "Gas", "country": "Finland", "name": None},
         "geometry": {"type": "LineString", "coordinates": [[24.0, 59.5], [24.5, 59.8]]}},
    ]}
    lines = lines_from_geojson(data, "emodnet:pipelines", "pipeline")
    assert [line["name"] for line in lines] == ["gas pipeline, Finland 2"]


def test_points_have_order():
    lines = lines_from_geojson(GEOJSON, "emodnet:test", "telecom cable")
    points = points_from_lines(lines)
    first = points[points["infra_id"] == lines[0]["infra_id"]]
    assert list(first["seq"]) == list(range(len(first)))
    assert len(first) > 100


def test_ports_outside_baltic_are_dropped():
    data = {"features": [
        {"properties": {"portname": "Gdansk"}, "geometry": {"type": "Point", "coordinates": [18.66, 54.40]}},
        {"properties": {"portname": "Lisbon"}, "geometry": {"type": "Point", "coordinates": [-9.1, 38.7]}},
    ]}
    ports = ports_from_geojson(data)
    assert list(ports["name"]) == ["Gdansk"]
