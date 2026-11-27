from cablewatch.geo import densify, haversine_m, inside_bbox


def test_haversine_one_degree_latitude():
    assert abs(haversine_m(54.0, 18.0, 55.0, 18.0) - 111_195) < 100


def test_haversine_same_point():
    assert haversine_m(54.0, 18.0, 54.0, 18.0) == 0


def test_densify_keeps_ends_and_spacing():
    line = [(54.0, 18.0), (54.0, 18.1)]  # about 6.5 km
    points = densify(line, step_m=200)
    assert points[0] == line[0]
    assert points[-1] == line[-1]
    gaps = [haversine_m(*a, *b) for a, b in zip(points, points[1:])]
    assert max(gaps) <= 210


def test_inside_bbox():
    bbox = (53.5, 9.5, 66.0, 30.5)
    assert inside_bbox(54.4, 18.7, bbox)
    assert not inside_bbox(91, 181, bbox)
