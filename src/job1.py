import json
import time
import pytz
import requests
from datetime import datetime
from kafka import KafkaProducer

# =========================
# CONFIGURATION
# =========================
API_KEY = "0bc999e90c1abd2685b5b485d1ea416130157882e069b6a335ad1914eb980e61"
API_URL = "https://min-api.cryptocompare.com/data/pricemultifull"

COINS = ["BTC", "ETH", "BNB"]
CURRENCY = "USD"

KAFKA_TOPIC = "raw_crypto_prices"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

FETCH_INTERVAL_SECONDS = 60  # fetch every 1 minute


# =========================
# KAFKA PRODUCER
# =========================
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


# =========================
# API FUNCTIONS
# =========================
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
    """
    Build a clean Kafka message from CryptoCompare API data
    """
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


# =========================
# MAIN LOOP (PSEUDO STREAMING)
# =========================
def run():
    print("----Kafka producer started (CryptoCompare)----")

    message_count = 0

    while True:
        try:
            data = fetch_prices()

            for symbol in COINS:
                coin_data = data["RAW"][symbol][CURRENCY]
                message = build_message(symbol, coin_data)

                producer.send(KAFKA_TOPIC, message)
                message_count += 1

                print(f"[SENT #{message_count}] {message}")

            producer.flush()
            time.sleep(FETCH_INTERVAL_SECONDS)

        except Exception as e:
            print("Error occurred:", e)
            time.sleep(10)


if __name__ == "__main__":
    run()
