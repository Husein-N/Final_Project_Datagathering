import json
import time
import requests
from datetime import datetime
from kafka import KafkaProducer

API_KEY = "0bc999e90c1abd2685b5b485d1ea416130157882e069b6a335ad1914eb980e61"
API_URL = "https://min-api.cryptocompare.com/data/pricemultifull"

COINS = ["BTC", "ETH", "BNB"]
CURRENCY = "USD"

KAFKA_TOPIC = "raw_crypto_prices"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"


def fetch_prices():
    headers = {
        "Authorization": f"Apikey {API_KEY}"
    }

    params = {
        "fsyms": ",".join(COINS),
        "tsyms": CURRENCY
    }

    response = requests.get(API_URL, params=params, headers=headers)
    response.raise_for_status()
    return response.json()


def build_message(symbol: str, coin_data: dict) -> dict:
    utc_now = datetime.utcnow()
    local_now = datetime.now()

    return {
        "symbol": symbol,
        "price_usd": float(coin_data.get("PRICE", 0)),
        "volume_hour": float(coin_data.get("VOLUMEHOUR", 0)),
        "volume_day": float(coin_data.get("VOLUMEDAY", 0)),
        "market": coin_data.get("LASTMARKET"),
        "last_update": int(coin_data.get("LASTUPDATE", 0)),
        "ingestion_time_utc": utc_now.isoformat() + "Z",
        "ingestion_time_local": local_now.isoformat()
    }


def run():
    print("---- Kafka producer started (CryptoCompare) ----")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
        request_timeout_ms=30000
    )

    try:
        data = fetch_prices()
        message_count = 0

        for symbol in COINS:
            coin_data = data["RAW"][symbol][CURRENCY]
            message = build_message(symbol, coin_data)

            producer.send(KAFKA_TOPIC, message)
            message_count += 1

            print(f"[SENT #{message_count}] {message}")

        producer.flush()
        print(f"Successfully sent {message_count} messages")

    finally:
        producer.close()
