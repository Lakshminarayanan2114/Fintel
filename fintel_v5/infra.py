import logging
import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from .db import migrate
from .settings import BROKER, STOCK_TOPIC, NEWS_TOPIC, log_setup
LOG=logging.getLogger(__name__)

def ensure_topics(topics):
    admin=KafkaAdminClient(bootstrap_servers=BROKER,request_timeout_ms=15000)
    try:
        existing=set(admin.list_topics())
        for name in topics:
            if name in existing: continue
            try:
                admin.create_topics([NewTopic(name,num_partitions=3,replication_factor=1)])
            except TopicAlreadyExistsError: pass
    finally:
        admin.close()

def main():
    log_setup()
    for attempt in range(40):
        try:
            migrate()
            ensure_topics([STOCK_TOPIC,NEWS_TOPIC])
            LOG.info('Database migrations and Kafka topics ready')
            return
        except Exception as exc:
            LOG.warning('Infrastructure not ready (%d/40): %s',attempt+1,type(exc).__name__)
            time.sleep(3)
    raise RuntimeError('Infrastructure startup failed; inspect docker compose logs')

if __name__=='__main__': main()
