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


    # A consumer group lets Kafka remember how far this job has read,
    # so each hourly run only gets messages it has not processed yet.
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="crypto_cleaner",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )

    try:
        # Read all new messages (poll returns at most 500 at a time)
        records = []
        while True:
            messages = consumer.poll(timeout_ms=5000)
            if not messages:
                break
            for topic_partition, batch in messages.items():
                for record in batch:
                    records.append(record.value)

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

        columns = [
            "symbol",
            "price_usd",
            "volume_hour",
            "volume_day",
            "market",
            "last_update",
            "ingestion_time_utc",
            "ingestion_time_local"
        ]


        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        conn = sqlite3.connect(DB_PATH)

        try:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    symbol TEXT,
                    price_usd REAL,
                    volume_hour REAL,
                    volume_day REAL,
                    market TEXT,
                    last_update TIMESTAMP,
                    ingestion_time_utc TIMESTAMP,
                    ingestion_time_local TIMESTAMP
                )
            """)
            # The same message can never be stored twice
            conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS ux_events_symbol_time
                ON events (symbol, ingestion_time_utc)
            """)

            # Load into a staging table, then copy only new rows into events
            df[columns].to_sql("events_staging", conn, if_exists="replace", index=False)
            cur = conn.execute(f"""
                INSERT OR IGNORE INTO events ({", ".join(columns)})
                SELECT {", ".join(columns)} FROM events_staging
            """)
            inserted = cur.rowcount
            conn.execute("DROP TABLE events_staging")
            conn.commit()
        finally:
            conn.close()

        # Tell Kafka these messages are done only after they are safely saved
        consumer.commit()

        print(f"Read {len(records)} messages; inserted {inserted} new cleaned records into SQLite.")

    finally:
        consumer.close()


if __name__ == "__main__":
    run()
