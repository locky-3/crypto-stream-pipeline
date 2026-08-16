import json
import time
import logging
import os
import websocket
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP ='kafka:9092'
TOPIC = 'crypto_trades'
SYMBOL = os.environ.get("TRADE_SYMBOL", "btcusdt")
WS_URL = f'wss://stream.binance.com:9443/ws/{SYMBOL}@trade'

def create_producer() -> KafkaProducer:
    for attempt in range(1, 11):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            )
        except NoBrokersAvailable:
            print(f'Kafka is not ready, attempt {attempt}/10')
            time.sleep(5)
    raise RuntimeError('Failed to connect to Kafka')


def on_message(ws, message):
    data = json.loads(message)
    trade = {
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time": data["T"],
        "is_buyer_maker": data["m"],
    }
    producer = create_producer()
    producer.send(TOPIC, value=trade)

def on_open(ws):
    print('Connected to Binance WebSocket')

def on_error(ws, error):
    print(f'WebSocket error: {error}')

def on_close(ws, close_status_code, close_msg):
    print(f'Connection closed: {close_status_code} {close_msg}')

if __name__ == '__main__':
    while True:
        ws = websocket.WebSocketApp(WS_URL, on_open=on_open, on_message=on_message, on_error=on_error, on_close=on_close)
        ws.run_forever()
        time.sleep(5)