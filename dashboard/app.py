import time
import os
import pandas as pd
import psycopg2
import streamlit as st

DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "crypto",
    "user": "postgres",
    "password": "postgresDB",
}
SYMBOL = os.environ.get("TRADE_SYMBOL", "btcusdt").upper()


st.set_page_config(page_title="Crypto Live Stream", layout="wide")
st.title(f"Live {SYMBOL} — trades from Binance")

chart_slot = st.empty()
table_slot = st.empty()

def get_data():
    conn = psycopg2.connect(**DB_CONFIG)
    df = pd.read_sql(f"SELECT trade_time, price, quantity FROM trades WHERE symbol = '{SYMBOL}' ORDER BY trade_time DESC LIMIT 200", conn)
    conn.close()
    return df.sort_values('trade_time')

while True:
    df = get_data()
    chart_slot.line_chart(df.set_index("trade_time")["price"])
    time.sleep(3)