"""Reads the aisstream websocket and sends every message to a Kafka topic."""

import asyncio
import json
import logging
import random
import time

import websockets
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from cablewatch import config, metrics
from cablewatch.ais import subscription_message

log = logging.getLogger(__name__)


def create_topic():
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    # keep raw messages for 24h, spark saves them to bronze anyway
    topic = NewTopic(config.KAFKA_TOPIC, num_partitions=3, replication_factor=1,
                     config={"retention.ms": str(24 * 3600 * 1000)})
    for future in admin.create_topics([topic]).values():
        try:
            future.result()
            log.info("created topic %s", config.KAFKA_TOPIC)
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def make_producer():
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "linger.ms": 100,
        "compression.type": "lz4",
    })


def backoff_seconds(attempt):
    # exponential backoff with jitter, max 60s (aisstream asks for this)
    return min(60, 2 ** attempt) + random.uniform(0, 1)


def mmsi_key(raw):
    try:
        return str(json.loads(raw)["MetaData"]["MMSI"])
    except (ValueError, KeyError, TypeError):
        return None


async def stream_to_kafka(api_key, producer):
    attempt = 0
    count = 0
    last_log = time.time()

    while True:
        try:
            async with websockets.connect(config.AISSTREAM_URL, open_timeout=30, ping_interval=20, max_size=None) as ws:
                # subscription has to be sent within 3 seconds
                await ws.send(json.dumps(subscription_message(api_key)))
                log.info("connected to aisstream")
                attempt = 0

                async for raw in ws:
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8")
                    if raw.startswith('{"error"'):
                        raise RuntimeError(raw)

                    producer.produce(config.KAFKA_TOPIC, key=mmsi_key(raw), value=raw)
                    producer.poll(0)
                    count += 1
                    metrics.MESSAGES.inc()
                    metrics.LAST_MESSAGE.set_to_current_time()

                    if time.time() - last_log >= 60:
                        log.info("%d messages in the last minute", count)
                        count = 0
                        last_log = time.time()

        except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            wait = backoff_seconds(attempt)
            log.warning("connection lost (%s), retrying in %.0fs", e, wait)
            metrics.RECONNECTS.inc()
            attempt += 1
            producer.flush(5)
            await asyncio.sleep(wait)


def run_producer():
    if not config.AISSTREAM_API_KEY:
        raise SystemExit("AISSTREAM_API_KEY is missing, put it in the .env file")
    create_topic()
    metrics.serve()
    producer = make_producer()
    try:
        asyncio.run(stream_to_kafka(config.AISSTREAM_API_KEY, producer))
    finally:
        producer.flush(10)
