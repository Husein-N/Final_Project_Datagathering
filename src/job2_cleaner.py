def run():
    import json
    import os
    import sqlite3
    import pandas as pd
    from kafka import KafkaConsumer


    KAFKA_TOPIC = "raw_crypto_prices"
    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    DB_PATH = os.path.join(BASE_DIR, "data", "app.db")
    #DB_PATH = os.path.abspath("final/data/app.db")


    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )


    records = []

    messages = consumer.poll(timeout_ms=5000)

    for topic_partition, batch in messages.items():
        for record in batch:
            records.append(record.value)

    consumer.close()

    if not records:
        print("No new Kafka messages to process.")
        return

    df = pd.DataFrame(records)


    df["symbol"] = df["symbol"].astype(str).str.upper()
    df["market"] = df["market"].astype(str)

    numeric_cols = ["price_usd", "volume_hour", "volume_day"]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=["price_usd"])
    df = df[df["price_usd"] > 0]

    df["last_update"] = pd.to_datetime(df["last_update"], unit="s", errors="coerce")
    df["ingestion_time_utc"] = pd.to_datetime(df["ingestion_time_utc"], errors="coerce")
    df["ingestion_time_local"] = pd.to_datetime(df["ingestion_time_local"], errors="coerce")

    df = df.drop_duplicates(subset=["symbol", "last_update", "price_usd"])


    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)

    df[[
        "symbol",
        "price_usd",
        "volume_hour",
        "volume_day",
        "market",
        "last_update",
        "ingestion_time_utc",
        "ingestion_time_local"
    ]].to_sql(
        "events",
        conn,
        if_exists="append",
        index=False
    )

    conn.close()

    print(f"Inserted {len(df)} cleaned records into SQLite.")
if __name__ == "__main__":
    run()
