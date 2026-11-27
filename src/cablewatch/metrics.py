"""Prometheus metrics, every service shows them on port 8000 and Prometheus collects them."""

from prometheus_client import Counter, Gauge, start_http_server

MESSAGES = Counter("ais_messages", "AIS messages received from aisstream")
RECONNECTS = Counter("ais_reconnects", "Times the websocket connection was lost")
LAST_MESSAGE = Gauge("ais_last_message_timestamp", "Unix time of the last AIS message")

BRONZE_ROWS = Counter("bronze_rows", "Messages written to bronze files")
CONSUMER_LAG = Gauge("kafka_consumer_lag", "Messages in Kafka not yet written to bronze")

RUN_SECONDS = Gauge("pipeline_run_seconds", "Duration of the last pipeline run")
LAST_SUCCESS = Gauge("pipeline_last_success_timestamp", "Unix time of the last successful run")
FAILURES = Counter("pipeline_failures", "Failed pipeline runs")
CHECK_PASSED = Gauge("quality_check_passed", "1 if the check passed in the last run", ["check"])
EVENTS = Gauge("gold_events", "Events in the gold layer", ["severity"])


def serve(port=8000):
    start_http_server(port)
