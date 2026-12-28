"""Phase 2: copy the live stream into Kafka, payload untouched."""
import logging
import os
import signal
import time

from confluent_kafka import Producer

from wiki import inspect, stream_events

TOPIC = os.environ.get("TOPIC", "wiki.recentchange")
log = logging.getLogger("producer")


def on_delivery(error, message):
    if error:
        log.error("Delivery failed: %s", error)


def stop(*_):
    raise KeyboardInterrupt


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, stop)  # docker stop: flush before exiting
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "enable.idempotence": True,  # no duplicates from the producer's own retries
        "compression.type": "zstd",
        "linger.ms": 100,
    })
    sent, last_report = 0, time.monotonic()
    try:
        for raw in stream_events():
            key, is_canary = inspect(raw)
            if is_canary:
                continue
            while True:
                try:
                    producer.produce(TOPIC, key=key, value=raw.encode("utf-8"),
                                     on_delivery=on_delivery)
                    break
                except BufferError:  # local queue full: wait for Kafka to catch up
                    producer.poll(1)
            producer.poll(0)
            sent += 1
            if time.monotonic() - last_report >= 10:
                log.info("Queued %d events", sent)
                last_report = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        left = producer.flush(15)
        log.info("Stopped. Queued %d, undelivered %d", sent, left)


if __name__ == "__main__":
    main()
