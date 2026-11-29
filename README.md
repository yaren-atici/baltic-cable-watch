# Baltic Cable Watch

[![CI](https://github.com/yaren-atici/baltic-cable-watch/actions/workflows/ci.yml/badge.svg)](https://github.com/yaren-atici/baltic-cable-watch/actions/workflows/ci.yml)

Since 2023 several subsea cables and pipelines in the Baltic Sea have been damaged, and in many of these cases a ship
was seen moving slowly or dragging its anchor right above the cable, often with its AIS transponder switched off.
I live in Gdynia, so I wanted to find out if public AIS data is enough to notice this kind of behaviour while it is
happening.

This project streams live ship positions for the whole Baltic (about 500 to 800 messages per minute), stores them in
bronze, silver and gold layers and monitors the traffic around cables and pipelines. It shows where ships are, which
ones are close to infrastructure, and a few situations that are worth a closer look.

![Dashboard demo](docs/images/demo.gif)

## Architecture

```mermaid
flowchart LR
    A[aisstream.io<br/>WebSocket] --> B[producer]
    B --> C[(Redpanda<br/>topic ais-raw)]
    C --> D[Spark Structured<br/>Streaming]
    D --> E[(bronze<br/>Delta)]
    E --> F[Spark<br/>dedup + MERGE]
    F --> G[(silver Delta<br/>positions, vessels)]
    G --> H{quality gate}
    H --> I[dbt + DuckDB<br/>gold]
    J[EMODnet<br/>cables, pipelines, ports] --> I
    W[Open-Meteo<br/>wind] --> I
    I --> K[Streamlit dashboard]
    A2[Airflow<br/>every 5 min] -.runs.-> F
    A2 -.runs.-> H
    A2 -.runs.-> I
    B -.-> M[Prometheus + Grafana]
    D -.-> M
    A2 -.-> M
```

## Screenshots

Live map of the whole Baltic, with cables and pipelines from EMODnet, all vessels and the events of the last 24 hours:

![Live map](docs/images/dashboard.jpg)

Event table (sample data, the vessels are generated, names are hidden by default and shown as type, flag and a short hash):

![Events](docs/images/events.jpg)

Grafana dashboard for the pipeline itself:

![Grafana](docs/images/grafana.jpg)

## How I built it

### Ingestion: WebSocket to Kafka

aisstream.io sends AIS messages over a WebSocket. A small Python producer subscribes with three bounding boxes (one box
also covered the Norwegian coast) and sends every message to a Redpanda topic, keyed by MMSI so all messages of one
ship stay in order in the same partition. The service has no SLA, so the producer reconnects with exponential backoff
and jitter. I used Redpanda because it speaks the Kafka API but runs as one small container.

### Bronze: Spark reads Kafka

Spark Structured Streaming reads the topic directly and appends the raw JSON to a bronze Delta table every 30 seconds,
partitioned by day. Only a few fields (message type, MMSI, time) are parsed here, everything else stays raw so silver
can always be rebuilt. The Kafka offsets live in the Spark checkpoint, so after a restart the stream continues where it
stopped. Parsing uses `try_` functions, because with ANSI mode on one bad message would otherwise stop the whole stream.

### Silver: deduplication and MERGE

A second Spark job, started by Airflow every 5 minutes, runs with `availableNow`, so it reads only the bronze versions it
has not seen yet:

- positions: typed, values that mean "not available" in AIS removed (speed 102.3, heading 511), only positions inside
  the Baltic, deduplicated with `dropDuplicatesWithinWatermark` (2 hour watermark)
- vessels: name, type, size and destination, one row per vessel, kept up to date with a Delta `MERGE` that only
  replaces a row when the new static message is newer

Streaming writes many small files, so once an hour the tables are compacted with `OPTIMIZE` and old files are removed
with `VACUUM` (7 days).

When I moved from plain Parquet files to Delta, Kafka still had the last 24 hours, so part of the data arrived twice.
I compared every hour: the number of unique positions in bronze and the number of rows in silver were exactly the same.

### Quality gate

Before anything goes to gold, DuckDB runs checks on silver: duplicates, coordinates, MMSI range, speed, position jumps
faster than 60 kn and freshness. If a critical check fails the run stops, so the dashboard never shows broken data.

### Gold: dbt + DuckDB

dbt reads the silver Delta tables through the dbt-duckdb delta plugin, so it only sees the files of the current table
version. The models:

- distance from every position to the nearest cable or pipeline: the lines are split into points and both sides are
  put into a grid (about 2 x 2 km), so only neighbouring cells are compared. This works without a spatial extension
- port detection with the same grid
- previous message per vessel with window functions, then gaps-and-islands to turn rows into events with a start and
  an end
- an AIS gap only counts if enough other vessels in the same area kept sending, otherwise it is probably missing
  receiver coverage
- every event gets the wind at that place and hour

The distance join is the slowest part, so `int_position_distances` is an incremental model. Each run only adds the
new positions and does the last 2 hours again, because silver still accepts late messages for 2 hours (the
watermark). It uses `delete+insert` on `(mmsi, ts)`, so a position that comes twice is not stored twice, and a
post-hook removes rows older than the lookback window. I checked it by building the same data once in two parts
(incremental) and once in one go: every table came out the same. When the cable data changes, a
`dbt build --full-refresh` builds it from scratch.

The lineage graph from `dbt docs generate`:

![dbt lineage](docs/images/lineage.jpg)

### Orchestration: Airflow

The streaming part (producer and Spark stream) runs all the time. The batch part runs in Airflow 3 as a DAG every
5 minutes, with one task per step: silver, quality checks, weather, dbt build, export and Delta maintenance. Weather does
not depend on silver, so it runs in parallel with the first two tasks. Every task has 2 retries, and a failed quality
check stops the run before dbt. A second DAG downloads the cables and pipelines once a week.

Each task only runs a command like `cablewatch step silver`, so the same steps also work without Airflow. The Airflow
image starts from the same base as the other services and Airflow gets its own virtualenv, so its packages do not
clash with Spark and dbt.

![Airflow](docs/images/airflow.jpg)

### Dashboard and monitoring

Streamlit + pydeck show a live map, the events with their track, vessels that stopped reporting and traffic per cable. Vessel names are
hidden by default and shown as type, flag and a short hash.

The producer and the stream expose Prometheus metrics (messages per minute, Kafka lag, websocket reconnects, rows
written to bronze). The Airflow tasks stop after a few seconds, so they push their metrics to a Pushgateway instead
(step duration, last success and failure, quality checks, events per severity). Grafana has one dashboard for all of
them.

Everything runs in Docker Compose. The Docker image downloads the Delta and Kafka jars while building, so containers
start without internet access to Maven.

## Events

| Event | When it is created |
|---|---|
| AIS gap | vessel was moving (2+ kn) and then sent nothing for 60+ minutes, while at least 5 other vessels in the same area kept sending |
| Loitering | slower than 3 kn within 1 km of a cable or pipeline for 60+ minutes, outside ports |
| Anchor drag | status "at anchor" but moving 0.7 to 4 kn within 2 km of a cable or pipeline for 15+ minutes |

Severity is only a hint for where to look first. It is "high" for anchor drag, loitering closer than 300 m and AIS gaps that start or end within 5 km of
infrastructure. In a storm (15+ m/s) many ships slow down and wait, so loitering is only "medium" then. All thresholds
are dbt variables in `dbt/dbt_project.yml`.

## Tuning on live data

The first version created 801 events in 12 hours, almost all of them false:

- AIS gaps: most were missing receiver coverage at sea or downtime on my side. Now a gap only counts if at least 5 other
  vessels in the same area (about 55 x 60 km) kept sending during the gap, and only after 60 minutes
- the area was one rectangle, which also covered the Norwegian coast. Now it is three boxes, and vessels leaving through
  Skagerrak, the Kiel Canal or St Petersburg are not counted as "not reporting"
- loitering: tugs, pilots and other work boats waiting near ports, and short water and sewage pipes along the coast.
  Work boats, moored vessels and non-energy pipes are now left out and the port radius is 5 km

After these changes the same 12 hours give 36 events, 4 of them high severity.

## Data model

| Model | Grain | Contents |
|---|---|---|
| `int_position_distances` | position | distance to nearest infrastructure and in port flag, incremental |
| `int_positions_enriched` | position | the same plus previous message and gap |
| `fct_events` | event | type, severity, start, end, duration, nearest cable or pipeline, distance, wind |
| `mart_vessel_latest` | vessel | last position, minutes since last message, not reporting flag, event count |
| `mart_infra_exposure` | cable or pipeline | vessels and slow vessels within 1 km in the last 24h, events |
| `mart_traffic_hourly` | hour | positions, vessels, vessels near infrastructure |
| `dim_vessel`, `dim_infrastructure` | | name, type, size, flag (from MMSI), length of each line |

## Testing

- 34 pytest tests: message parsing (Python and Spark), distances, infrastructure download, weather, quality checks
  and a full run on sample data (Spark + Delta + checks + dbt) that has to find exactly the scripted events
- 36 dbt tests: unique, not null, relationships, accepted values, plus SQL tests (no events inside ports, positive
  durations, positions inside the Baltic, no position twice in the incremental model)
- The sample data is generated in the same format as aisstream, so the whole pipeline also runs without an API key
- CI runs lint, tests, the demo and the Docker build on every push

## Limitations

- AIS is reported by the ships themselves, positions can be wrong and transponders can be switched off
- aisstream.io depends on receivers on land, so far from the coast some "gaps" are only missing coverage
- EMODnet has all Baltic pipelines, but the cable layers only cover German waters for now
- Everything runs on one machine, the Spark jobs use local mode
- An event is a situation worth a closer look, not proof that anything happened

## Tech stack

Python, WebSockets, Redpanda (Kafka API), PySpark Structured Streaming, Delta Lake, DuckDB, dbt, Streamlit, pydeck,
Apache Airflow, Prometheus, Pushgateway, Grafana, Docker Compose, pytest, ruff, GitHub Actions

## Project structure

```
src/cablewatch/     producer, spark stream and silver jobs, quality checks, cables and weather download, metrics
dbt/                staging, intermediate and mart models, SQL tests, MMSI flag seed
dashboard/          Streamlit app
monitoring/         Prometheus config and Grafana dashboard
orchestration/      Airflow image and DAGs
tests/              pytest suite
```

## Roadmap

- Test the rules on historical AIS data from a past cable incident, to see if they would have created an event
- Use a schema registry with Avro for the Kafka messages, so a change in the message format is caught early
- Flink job for anchor drag, so the event comes within seconds and not after the next 5 minute run
- GPS jamming data from aircraft (ADS-B), to see if gaps happen more often in jammed areas

## What I learned

- Most of the work was not the pipeline but the false events. Looking at real events one by one changed the rules
  more than any new technology
- Late and duplicate data is normal in streaming, so every step has to be safe to run twice
- A ship that stops sending is not always hiding something, often it is only the receiver coverage

## Data sources

- Vessel positions: [aisstream.io](https://aisstream.io)
- Cables, pipelines and ports: [EMODnet Human Activities](https://emodnet.ec.europa.eu/en/human-activities), CC BY 4.0
- Wind: [Open-Meteo](https://open-meteo.com), CC BY 4.0
