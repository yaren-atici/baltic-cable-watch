"""Downloads subsea cables, pipelines and ports in the Baltic from EMODnet Human Activities (CC BY 4.0)."""

import json
import logging

import pandas as pd
import requests

from cablewatch import config
from cablewatch.geo import densify, inside_bbox

log = logging.getLogger(__name__)

WFS_URL = "https://ows.emodnet-humanactivities.eu/wfs"

# layer name -> kind
LINE_LAYERS = {
    "emodnet:pipelines": "pipeline",
    "emodnet:pcablesbshcontis": "power cable",
    "emodnet:bshcontiscables": "telecom cable",
}
PORT_LAYER = "emodnet:portlocations"

NAME_FIELDS = ["name", "name_", "Name", "NAME", "portname", "port_name"]

# small coastal water and sewage pipes are not interesting and cause false alerts near the shore
SKIP_MEDIUMS = {"Water", "Sewage", "Geothermal Heating"}


def download_layer(layer):
    lat_min, lon_min, lat_max, lon_max = config.BBOX
    params = {
        "service": "WFS",
        "version": "1.0.0",  # 1.0.0 keeps lon/lat order
        "request": "GetFeature",
        "typeName": layer,
        "outputFormat": "application/json",
        "bbox": f"{lon_min},{lat_min},{lon_max},{lat_max}",
    }
    response = requests.get(WFS_URL, params=params, timeout=120)
    response.raise_for_status()
    return response.json()


def feature_name(props, fallback):
    for field in NAME_FIELDS:
        if props.get(field):
            return str(props[field]).strip()
    return fallback


def unnamed_label(props, kind, number):
    # e.g. "gas pipeline, Finland 12"
    medium = props.get("medium")
    country = props.get("country")
    label = f"{medium.lower()} {kind}" if medium else kind
    if country:
        label += f", {country}"
    return f"{label} {number}"


def line_parts(geometry):
    # returns a list of lines, each line is a list of (lat, lon)
    if geometry is None:
        return []
    if geometry["type"] == "LineString":
        lines = [geometry["coordinates"]]
    elif geometry["type"] == "MultiLineString":
        lines = geometry["coordinates"]
    else:
        return []
    return [[(c[1], c[0]) for c in line] for line in lines]


def lines_from_geojson(data, layer, kind):
    lines = []
    for i, feature in enumerate(data.get("features", [])):
        props = feature.get("properties") or {}
        if props.get("medium") in SKIP_MEDIUMS:
            continue
        name = feature_name(props, unnamed_label(props, kind, i + 1))
        for j, part in enumerate(line_parts(feature.get("geometry"))):
            part = [p for p in part if inside_bbox(p[0], p[1], config.BBOX)]
            if len(part) < 2:
                continue
            lines.append({
                "infra_id": f"{layer.split(':')[1]}_{i}_{j}",
                "name": name,
                "kind": kind,
                "source": "EMODnet",
                "path": [[lon, lat] for lat, lon in part],
            })
    return lines


def points_from_lines(lines, step_m=200):
    rows = []
    for line in lines:
        coords = [(lat, lon) for lon, lat in line["path"]]
        for seq, (lat, lon) in enumerate(densify(coords, step_m)):
            rows.append({"infra_id": line["infra_id"], "name": line["name"], "kind": line["kind"],
                         "seq": seq, "lat": lat, "lon": lon})
    return pd.DataFrame(rows)


def ports_from_geojson(data):
    rows = []
    for i, feature in enumerate(data.get("features", [])):
        geometry = feature.get("geometry") or {}
        if geometry.get("type") != "Point":
            continue
        lon, lat = geometry["coordinates"][:2]
        if inside_bbox(lat, lon, config.BBOX):
            name = feature_name(feature.get("properties") or {}, f"port {i + 1}")
            rows.append({"port_id": f"port_{i}", "name": name, "lat": lat, "lon": lon})
    return pd.DataFrame(rows, columns=["port_id", "name", "lat", "lon"])


def save_infra(lines, ports):
    config.INFRA_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(lines).to_parquet(config.INFRA_DIR / "infra_lines.parquet", index=False)
    points_from_lines(lines).to_parquet(config.INFRA_DIR / "infra_points.parquet", index=False)
    ports.to_parquet(config.INFRA_DIR / "ports.parquet", index=False)


def load_infra():
    lines = []
    for layer, kind in LINE_LAYERS.items():
        try:
            data = download_layer(layer)
        except requests.RequestException as e:
            log.warning("could not download %s: %s", layer, e)
            continue
        raw_path = config.INFRA_DIR / "raw" / f"{layer.split(':')[1]}.geojson"
        raw_path.parent.mkdir(parents=True, exist_ok=True)
        raw_path.write_text(json.dumps(data))
        found = lines_from_geojson(data, layer, kind)
        log.info("%s: %d lines in the Baltic", layer, len(found))
        lines.extend(found)

    if not lines:
        raise RuntimeError("no infrastructure downloaded, check the internet connection")

    ports = ports_from_geojson(download_layer(PORT_LAYER))
    log.info("%d ports in the Baltic", len(ports))
    save_infra(lines, ports)
    return len(lines), len(ports)
