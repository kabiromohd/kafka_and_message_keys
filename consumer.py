import json
import os

import psycopg2
from confluent_kafka import Consumer, KafkaException
#from psycopg2.extras import JsonPGPASSWORD

from dotenv import load_dotenv

load_dotenv()

from src.logger import get_logger
logger = get_logger(__name__)

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "postgres_sink_group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

pg_config = {
    'host': os.getenv('POSTGRES_HOST_LOCAL'),
    'database': os.getenv('POSTGRES_DB'),
    'user': os.getenv('POSTGRES_USER'),
    'password': os.getenv('POSTGRES_PASSWORD'),
    'port': os.getenv('POSTGRES_PORT')
}

db = psycopg2.connect(**pg_config)

try:
    with db:
        with db.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS kafka_events (
                    id BIGSERIAL PRIMARY KEY,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    kafka_offset BIGINT NOT NULL,
                    event_index INTEGER,
                    name TEXT,
                    phone_number TEXT,
                    occupation TEXT,
                    country TEXT,
                    continent TEXT,
                    consumed_at TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE (topic, partition_id, kafka_offset)
                )
            """)

    consumer.subscribe(["demo_topic"])
    logger.info("Consumer started.")

    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        try:
            event = json.loads(msg.value().decode("utf-8"))

            with db:
                with db.cursor() as cur:
                    cur.execute("""
                        INSERT INTO kafka_events (
                            topic, partition_id, kafka_offset,
                            event_index, name, phone_number,
                            occupation, country, continent
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (topic, partition_id, kafka_offset)
                        DO NOTHING
                    """, (
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        event.get("index"),
                        event.get("name"),
                        event.get("phone_number"),
                        event.get("occupation"),
                        event.get("country"),
                        event.get("continent"),
                    ))

            # Commit only after the database transaction succeeds.
            consumer.commit(message=msg, asynchronous=False)

            logger.info(
                "Stored event: topic=%s partition=%s offset=%s",
                msg.topic(), msg.partition(), msg.offset()
            )

        except (json.JSONDecodeError, UnicodeDecodeError):
            logger.exception("Invalid JSON; offset not committed.")

except KeyboardInterrupt:
    logger.info("Shutdown requested.")

finally:
    consumer.close()
    db.close()
    logger.info("Consumer and database connection closed.")
