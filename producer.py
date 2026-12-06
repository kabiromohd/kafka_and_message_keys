import json
import logging
import time

from confluent_kafka import Producer
from faker import Faker

from src.logger import get_logger
logger = get_logger(__name__)


producer_configuration = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'demo_producer',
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


def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    
    logger.info("Delivery report called")
    if err is not None:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.info(f'At {time.strftime("%H:%M:%S", time.localtime())}, \
              your message was delivered to topic => {msg.topic()}, \
              partition => [{msg.partition()}], offset = {msg.offset()}')


sample_data = Faker()


i = 0
while i <= 100:
    event = {'index': i,
             'name': sample_data.name(),
             'phone_number': sample_data.phone_number(),
             'occupation': sample_data.job(),
             'country': sample_data.country(),
             'continent': sample_data.location_on_land()
             }
    i += 1
    time.sleep(1)

    logger.info(f"{event} successfully produced")

    serialize = json.dumps(event)
    logger.info("event serialised")
    producer.produce("demo_topic", serialize, callback=delivery_report)
    producer.produce("demo_topic2", serialize, callback=delivery_report)
    producer.poll(0)

logger.info("Flushing remaining messages...")
producer.flush()
logger.info("Producer shutdown complete")
