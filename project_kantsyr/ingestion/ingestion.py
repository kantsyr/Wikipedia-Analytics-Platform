import json
import os
import time
import logging
import requests
import sseclient
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)
log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "wiki-events-raw")
SSE_URL = os.getenv("WIKI_SSE_URL", "https://stream.wikimedia.org/v2/stream/page-create")

HEADERS = {
    "User-Agent": "WikipediaAnalyticsBot/1.0 (educational project; student@example.com)",
    "Accept": "text/event-stream",
}


def make_producer():
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "linger.ms": 100,
        "compression.type": "snappy",
        "enable.idempotence": True,
    })


def delivery_report(err, msg):
    if err is not None:
        log.error(f"Delivery failed for key={msg.key()}: {err}")


def stream_events(producer):
    log.info(f"Connecting to {SSE_URL}")
    response = requests.get(SSE_URL, stream=True, timeout=30, headers=HEADERS)
    response.raise_for_status()
    client = sseclient.SSEClient(response)

    count = 0
    for event in client.events():
        if not event.data:
            continue

        try:
            data = json.loads(event.data)
        except json.JSONDecodeError:
            log.warning("Skipping malformed event")
            continue

        domain = data.get("meta", {}).get("domain", "unknown")

        producer.produce(
            KAFKA_TOPIC,
            key=domain.encode("utf-8"),
            value=event.data.encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)

        count += 1
        if count % 100 == 0:
            log.info(f"Sent {count} events, latest domain: {domain}")


def run():
    producer = make_producer()

    while True:
        try:
            stream_events(producer)
        except KeyboardInterrupt:
            log.info("Shutting down...")
            break
        except Exception as e:
            log.error(f"Stream error: {e}, reconnecting in 5s...")
            time.sleep(5)

    producer.flush(timeout=10)
    log.info("Producer flushed, exiting")


if __name__ == "__main__":
    run()

