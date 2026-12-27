"""Poll MBTA vehicle positions and publish changes to Kafka.

  python -m pulse.producer

Each message is one vehicle position as JSON, keyed by vehicle_id, so every
update for a given train lands on the same partition, in order.
"""
from __future__ import annotations

import json
import logging
import signal
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from . import config
from .mbta import MbtaClient, RateLimited, changed_since, parse_vehicles

log = logging.getLogger("producer")


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic]
    try:
        fut.result()
        log.info("created topic %s (%d partitions)", topic, partitions)
    except Exception as e:  # another process may have created it first
        if "TOPIC_ALREADY_EXISTS" not in str(e):
            raise


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    ensure_topic(config.KAFKA_BOOTSTRAP, config.TOPIC_VEHICLES, config.TOPIC_PARTITIONS)

    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True,   # no duplicates from producer retries
        "acks": "all",
        "linger.ms": 50,
        "compression.type": "zstd",
    })
    client = MbtaClient(api_key=config.MBTA_API_KEY)
    last_seen: dict[str, str] = {}
    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    failures = 0
    while running:
        started = time.monotonic()
        try:
            payload = client.fetch_vehicles()
            if payload is not None:
                fresh = changed_since(parse_vehicles(payload), last_seen)
                for rec in fresh:
                    producer.produce(config.TOPIC_VEHICLES, key=rec.vehicle_id,
                                     value=json.dumps(rec.to_dict()).encode())
                producer.poll(0)
                log.info("published %d changed vehicles (%d tracked)", len(fresh), len(last_seen))
            else:
                log.info("not modified")
            failures = 0
        except RateLimited as e:
            log.warning("%s", e)
            time.sleep(e.retry_after)
            continue
        except Exception as e:  # network blips: back off, keep going
            failures += 1
            wait = min(60, 2 ** failures)
            log.warning("poll failed (%s), retrying in %ss", e, wait)
            time.sleep(wait)
            continue
        time.sleep(max(0.0, config.POLL_SECONDS - (time.monotonic() - started)))

    log.info("flushing...")
    producer.flush(10)
    log.info("stopped; api stats %s", client.stats)


if __name__ == "__main__":
    main()
