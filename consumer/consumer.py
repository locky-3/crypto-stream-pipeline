import json
import time
import logging

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

TOPIC = "crypto_trades"
KAFKA_BOOTSTRAP = "kafka:9092"

DB_CONFIG = {
    'host': 'postgres',
    'port': 5432,
    "dbname": "crypto",
    "user": "postgres",
    "password": "postgresDB",
}

INSERT_SQL = """
    INSERT INTO trades (symbol, price, quantity, trade_time, is_buyer_maker)
    VALUES (%s, %s, %s, to_timestamp(%s / 1000.0), %s)
"""


def create_consumer() -> KafkaConsumer:
    for attempt in range(1, 11):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="crypto-consumer-group",
            )
        except NoBrokersAvailable:
            print(f'Kafka is not ready, attempt {attempt}/10')
            time.sleep(5)
    raise RuntimeError('Failed to connect to Kafka')

def get_db_connection():
    for attempt in range(1, 11):
        try:
            return psycopg2.connect(**DB_CONFIG)
        except psycopg2.OperationalError:
            
            print(f"Postgres is not ready, attempt {attempt}/10")
            time.sleep(5)
    raise RuntimeError("Failed to connect to Postgres after 10 attempts")

def main():
    consumer = create_consumer()
    conn = get_db_connection()
    cur = conn.cursor()


    for message in consumer:
        trade = message.value
        cur.execute(INSERT_SQL, (trade["symbol"], trade["price"], trade["quantity"], trade["trade_time"], trade["is_buyer_maker"]))
        conn.commit()

if __name__ == "__main__":
    main()