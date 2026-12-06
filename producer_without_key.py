from confluent_kafka import Producer
from faker import Faker
import json
import time

fake = Faker()

from src.logger import get_logger
logger = get_logger(__name__)

producer_configuration = {
    'bootstrap.servers': 'localhost:9092',
    "client.id": "producer-without-key",
    'acks': 'all',
    'compression.type': 'none',
    'retry.backoff.ms': 1000,
    'retry.backoff.max.ms': 5000,
    'message.timeout.ms': 10000,
    #'retries': 5,
    'linger.ms': 100,
    'batch.num.messages': 1000
        }

producer = Producer(producer_configuration)

logger.info("Starting producer with config: %s", producer_configuration)

topic = "messages_without_key"


def delivery_report(err, msg):
    if err:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.info(
            f"WITHOUT KEY | Topic: {msg.topic()} | "
            f"Key: {msg.key()} | "
            f"Partition: {msg.partition()}"
        )


try:
    i = 0
    while i <= 10:
        message = {
            "name": fake.name(),
            "email": fake.email(),
            "company": fake.company(),
            "city": fake.city(),
            "created_at": fake.iso8601()
        }

        producer.produce(
            topic=topic,
            value=json.dumps(message),
            callback=delivery_report
        )

        producer.poll(0)
        i += 1
        time.sleep(1)

except KeyboardInterrupt:
    logger.info("Stopping producer without key...")

finally:
    producer.flush()