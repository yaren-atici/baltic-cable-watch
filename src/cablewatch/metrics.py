"""Prometheus metrics.

The producer and the stream run all the time, so Prometheus reads their metrics on port 8000.
The batch steps run in Airflow and stop after a few seconds, so they push their metrics to a Pushgateway.
"""

import os

from prometheus_client import CollectorRegistry, Counter, Gauge, push_to_gateway, start_http_server

MESSAGES = Counter("ais_messages", "AIS messages received from aisstream")
RECONNECTS = Counter("ais_reconnects", "Times the websocket connection was lost")
LAST_MESSAGE = Gauge("ais_last_message_timestamp", "Unix time of the last AIS message")

BRONZE_ROWS = Counter("bronze_rows", "Messages written to bronze files")
CONSUMER_LAG = Gauge("kafka_consumer_lag", "Messages in Kafka not yet written to bronze")


def serve(port=8000):
    start_http_server(port)


def push_step(step, ok, seconds, checks=None, events=None):
    gateway = os.environ.get("CW_PUSHGATEWAY")
    if not gateway:
        return

    # a new registry per push, so a step only replaces its own metrics
    registry = CollectorRegistry()
    if ok:
        Gauge("pipeline_step_last_success_timestamp", "Last successful run of the step",
              registry=registry).set_to_current_time()
        Gauge("pipeline_step_seconds", "Duration of the last run of the step", registry=registry).set(seconds)
    else:
        Gauge("pipeline_step_last_failure_timestamp", "Last failed run of the step",
              registry=registry).set_to_current_time()

    if checks:
        passed = Gauge("quality_check_passed", "1 if the check passed in the last run", ["check"], registry=registry)
        for name, ok_check, _, _ in checks:
            passed.labels(check=name).set(int(ok_check))
    if events:
        gold = Gauge("gold_events", "Events in the gold layer", ["severity"], registry=registry)
        for severity, count in events.items():
            gold.labels(severity=severity).set(count)

    result = "ok" if ok else "failed"
    try:
        push_to_gateway(gateway, job="cablewatch", grouping_key={"step": step, "result": result}, registry=registry)
    except OSError:
        # monitoring should never stop the pipeline
        pass
