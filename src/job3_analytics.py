import os
import math
import sqlite3
import argparse
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(BASE_DIR, "data", "app.db")
#DB_PATH = os.path.abspath("data/app.db")

EVENTS_TABLE = "events"
EVENT_TIME_COL = "ingestion_time_local"


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    k = (len(values) - 1) * (p / 100)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return values[int(k)]
    return values[f] * (c - k) + values[c] * (k - f)


def run_daily_analytics(ds: str):
    # validate ds format
    datetime.strptime(ds, "%Y-%m-%d")

    # Ensure folder exists (safety)
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    # Create summary table
    cur.execute("""
    CREATE TABLE IF NOT EXISTS daily_summary (
        summary_date TEXT,
        asset TEXT,
        currency TEXT,
        min_price REAL,
        max_price REAL,
        avg_price REAL,
        count INTEGER,
        PRIMARY KEY (summary_date, asset, currency)
    )
    """)

    # Read events for that day
    rows = cur.execute(f"""
        SELECT symbol, market, price_usd
        FROM {EVENTS_TABLE}
        WHERE date({EVENT_TIME_COL}) = ?
    """, (ds,)).fetchall()

    groups = {}
    for r in rows:
        key = (r["symbol"], r["market"])
        groups.setdefault(key, []).append(r["price_usd"])

    inserted = 0
    for (asset, currency), prices in groups.items():
        prices = [p for p in prices if p is not None]
        if not prices:
            continue

        cur.execute("""
            INSERT OR REPLACE INTO daily_summary
            (summary_date, asset, currency, min_price, max_price, avg_price, count)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            ds,
            asset,
            currency,
            min(prices),
            max(prices),
            sum(prices) / len(prices),
            len(prices)
        ))
        inserted += 1

    conn.commit()
    conn.close()

    print(f"[OK] daily_summary ensured in: {DB_PATH}")
    print(f"[OK] Groups inserted/updated for {ds}: {inserted}")
    print(f"[INFO] Events read for {ds}: {len(rows)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ds", help="Date in YYYY-MM-DD. Default: today (local).")
    args = parser.parse_args()

    ds = args.ds or datetime.now().strftime("%Y-%m-%d")
    run_daily_analytics(ds)
