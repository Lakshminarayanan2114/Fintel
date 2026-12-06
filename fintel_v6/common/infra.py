"""Wait for recoverable local services before starting producers and Spark."""
import logging
import os
import threading
import time

from kafka.admin import KafkaAdminClient, NewTopic

from .db import migrate
from .nse import refresh
from .settings import BROKER, NEWS_TOPIC, PARTITIONS, STOCK_TOPIC, log_setup

LOG = logging.getLogger(__name__)


def kafka_ready():
    topics = (STOCK_TOPIC, NEWS_TOPIC)
    admin = KafkaAdminClient(bootstrap_servers=BROKER,
                             api_version_auto_timeout_ms=3000,
                             request_timeout_ms=8000)
    try:
        existing = set(admin.list_topics())
        missing = [NewTopic(topic, PARTITIONS, 1) for topic in topics if topic not in existing]
        if missing:
            admin.create_topics(missing, timeout_ms=5000)
        metadata = {topic['topic']: topic for topic in admin.describe_topics(list(topics))}
        counts = {}
        for name in topics:
            topic = metadata.get(name, {})
            partitions = topic.get('partitions', [])
            ready = sum(p['leader'] >= 0 and not p['error_code'] and bool(p['isr']) for p in partitions)
            counts[name] = f'{ready}/{len(partitions)}'
            if topic.get('error_code') or not partitions or ready != len(partitions):
                LOG.info('Kafka partition readiness %s', counts)
                raise RuntimeError('Kafka partitions still recovering')
        LOG.info('Kafka partition readiness %s', counts)
    finally:
        admin.close()


def wait_ready(stop):
    started = time.monotonic()
    allowance = float(os.getenv('V6_INFRA_TIMEOUT_SECONDS', '600'))
    if allowance <= 0:
        raise ValueError('V6_INFRA_TIMEOUT_SECONDS must be positive')
    for service, check in (('PostgreSQL', migrate), ('Kafka', kafka_ready), ('NSE registry', refresh)):
        while not stop.is_set():
            elapsed = time.monotonic() - started
            if elapsed >= allowance:
                raise RuntimeError(f'{service} was not ready within {allowance:g}s of startup')
            try:
                check()
            except Exception as exc:
                LOG.warning('%s readiness pending after %.1fs: %s', service, elapsed, type(exc).__name__)
                stop.wait(min(2, max(0, allowance - (time.monotonic() - started))))
            else:
                LOG.info('%s ready %.1fs after readiness checks began', service, time.monotonic() - started)
                break
        if stop.is_set():
            return False
    return True


def main():
    log_setup()
    wait_ready(threading.Event())


if __name__ == '__main__':
    main()
