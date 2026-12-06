import time,logging
from kafka.admin import KafkaAdminClient,NewTopic
from .settings import BROKER,PARTITIONS,STOCK_TOPIC,NEWS_TOPIC,log_setup
from .db import migrate
from .nse import refresh
def main():
    log_setup()
    for i in range(120):
        try:
            migrate()
            admin=KafkaAdminClient(bootstrap_servers=BROKER)
            try:
                existing=set(admin.list_topics())
                new=[NewTopic(x,PARTITIONS,1) for x in (STOCK_TOPIC,NEWS_TOPIC) if x not in existing]
                if new: admin.create_topics(new)
            finally: admin.close()
            refresh()
            return
        except Exception as exc:
            logging.warning('Infrastructure not ready %s/120: %s',i+1,type(exc).__name__)
            time.sleep(2)
    raise RuntimeError('Kafka/Postgres/registry startup failed')
if __name__=='__main__': main()
