import hashlib
from pathlib import Path

import pandas as pd
import pydeck as pdk
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {"Live": ROOT / "data" / "gold", "Demo (sample data)": ROOT / "data_demo" / "gold"}

INFRA_COLORS = {"pipeline": [232, 146, 58], "power cable": [201, 162, 39], "telecom cable": [76, 123, 224]}
SEVERITY_COLORS = {"high": [224, 87, 74], "medium": [232, 146, 58]}
EVENT_LABELS = {"ais_gap": "AIS gap", "loitering": "Loitering", "anchor_drag": "Anchor drag"}

st.set_page_config(page_title="Baltic Cable Watch", layout="wide")


def vessel_label(df, show_names):
    # names are hidden by default, the short code stays the same for the same vessel
    code = df["mmsi"].astype(str).apply(lambda m: hashlib.md5(m.encode()).hexdigest()[:5])
    label = (df["ship_type_group"].fillna("unknown").str.capitalize() + ", "
             + df["flag_country"].fillna("unknown") + " #" + code)
    if show_names:
        label = df["name"].fillna("unknown") + " (" + df["mmsi"].astype(str) + ")"
    return label


@st.cache_data(ttl=60)
def load(folder, name):
    path = Path(folder) / f"{name}.parquet"
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def infra_layer(lines):
    lines = lines.copy()
    lines["path"] = lines["path"].apply(lambda p: [list(x) for x in p])
    lines["color"] = lines["kind"].map(INFRA_COLORS)
    lines["tip"] = lines["name"] + "\n" + lines["kind"]
    return pdk.Layer("PathLayer", lines, get_path="path", get_color="color", width_min_pixels=2, pickable=True)


def vessel_layer(vessels):
    vessels = vessels.copy()
    # vessels that stopped reporting in purple, the rest grey
    vessels["color"] = vessels["is_dark"].map({True: [154, 107, 214, 230], False: [150, 165, 185, 170]})
    vessels["tip"] = (
        vessels["vessel"] + "\n"
        + vessels["sog"].round(1).astype(str) + " kn, seen " + vessels["minutes_since_seen"].astype(str) + " min ago"
    )
    return pdk.Layer("ScatterplotLayer", vessels, get_position=["lon", "lat"], get_fill_color="color",
                     get_radius=600, radius_min_pixels=2, radius_max_pixels=6, pickable=True)


def event_layer(events):
    events = events.copy()
    events["color"] = events["severity"].map(SEVERITY_COLORS)
    events["tip"] = (
        events["event_type"].map(EVENT_LABELS) + " (" + events["severity"] + ")\n"
        + events["vessel"] + "\n"
        + events["duration_min"].round().astype(int).astype(str) + " min, "
        + events["min_dist_m"].fillna(-1).astype(int).astype(str) + " m from " + events["infra_name"].fillna("-")
        + "\nwind " + events["wind_ms"].round().astype("Int64").astype(str) + " m/s"
    )
    return pdk.Layer("ScatterplotLayer", events, get_position=["lon", "lat"], get_fill_color="color",
                     get_line_color=[255, 255, 255], line_width_min_pixels=1, stroked=True,
                     get_radius=2500, radius_min_pixels=6, radius_max_pixels=16, pickable=True)


def track_layer(tracks):
    paths = tracks.sort_values("ts").groupby("mmsi")[["lon", "lat"]].apply(lambda d: d.values.tolist())
    paths = paths.reset_index(name="path")
    paths["tip"] = "track"
    return pdk.Layer("PathLayer", paths, get_path="path", get_color=[224, 87, 74, 160], width_min_pixels=1.5,
                     pickable=True)


source = st.sidebar.radio("Data", [k for k, v in SOURCES.items() if v.exists()] or ["Live"])
folder = SOURCES[source]
st.sidebar.markdown("**Map layers**")
show_tracks = st.sidebar.checkbox("Tracks of vessels with events", value=True)
show_vessels = st.sidebar.checkbox("All vessels", value=True)
show_names = st.sidebar.checkbox("Show vessel names", value=False)
severity = st.sidebar.multiselect("Severity", ["high", "medium"], default=["high", "medium"])
st.sidebar.caption("Cables and pipelines: EMODnet Human Activities (CC BY 4.0). Vessels: AIS via aisstream.io. "
                   "Wind: Open-Meteo (CC BY 4.0).")


@st.fragment(run_every="60s")
def page():
    events = load(folder, "fct_events")
    vessels = load(folder, "mart_vessel_latest")
    infra = load(folder, "mart_infra_exposure")
    lines = load(folder, "infra_lines")
    traffic = load(folder, "mart_traffic_hourly")
    tracks = load(folder, "event_tracks")

    st.title("Baltic Cable Watch")
    if vessels.empty:
        st.info("No data yet. Start the pipeline or run `cablewatch demo`.")
        return

    data_time = vessels["last_seen"].max()
    st.caption(f"Live ship traffic around subsea cables and pipelines. Data up to {data_time:%Y-%m-%d %H:%M} UTC.")

    events = events[events["severity"].isin(severity)].copy()
    events["name"] = events["vessel_name"]
    events["vessel"] = vessel_label(events, show_names)
    vessels["vessel"] = vessel_label(vessels, show_names)
    last_24h = events[events["started_at"] >= data_time - pd.Timedelta(hours=24)]

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Vessels tracked", f"{len(vessels):,}")
    k2.metric("Within 1 km of infrastructure", int((vessels["dist_to_infra_m"] < 1000).sum()))
    k3.metric("Not reporting now", int(vessels["is_dark"].sum()))
    k4.metric("Events, last 24h", len(last_24h))
    k5.metric("High severity", int((last_24h["severity"] == "high").sum()))

    layers = [infra_layer(lines)]
    if show_vessels:
        layers.append(vessel_layer(vessels))
    if show_tracks and not tracks.empty:
        layers.append(track_layer(tracks[tracks["mmsi"].isin(events["mmsi"])]))
    if not events.empty:
        layers.append(event_layer(events))

    if source == "Live":
        # whole Baltic
        view = pdk.ViewState(latitude=57.6, longitude=19.8, zoom=4.8)
    else:
        view = pdk.ViewState(latitude=vessels["lat"].mean(), longitude=vessels["lon"].mean(), zoom=7)
    st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view, map_style=pdk.map_styles.CARTO_DARK,
                             tooltip={"text": "{tip}"}), height=560)

    tab_events, tab_dark, tab_infra, tab_traffic = st.tabs(["Events", "Not reporting", "Infrastructure", "Traffic"])

    with tab_events:
        table = events.sort_values("started_at", ascending=False)[[
            "started_at", "event_type", "severity", "vessel", "duration_min", "infra_name", "min_dist_m",
            "speed_kn", "wind_ms", "is_ongoing"]]
        table["event_type"] = table["event_type"].map(EVENT_LABELS)
        st.dataframe(table, hide_index=True, use_container_width=True)
        st.caption("An event is a situation worth a closer look, not proof that anything happened. "
                   "Gaps in receiver coverage also create events.")

    with tab_dark:
        dark = vessels[vessels["is_dark"]].sort_values("minutes_since_seen", ascending=False)
        st.dataframe(dark[["vessel", "last_seen", "minutes_since_seen", "sog", "dist_to_infra_m"]],
                     hide_index=True, use_container_width=True)

    with tab_infra:
        st.dataframe(infra.sort_values(["high_events", "vessels_24h"], ascending=False), hide_index=True,
                     use_container_width=True)

    with tab_traffic:
        if not traffic.empty:
            st.line_chart(traffic.set_index("hour")[["vessels", "vessels_near_infra"]])


page()
