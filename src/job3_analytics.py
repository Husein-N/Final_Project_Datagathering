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

    # Compute daily min, max and average price per asset and market in SQL
    cur.execute(f"""
        INSERT OR REPLACE INTO daily_summary
            (summary_date, asset, currency, min_price, max_price, avg_price, count)
        SELECT ?, symbol, market,
               MIN(price_usd), MAX(price_usd), AVG(price_usd), COUNT(*)
        FROM {EVENTS_TABLE}
        WHERE date({EVENT_TIME_COL}) = ?
          AND price_usd IS NOT NULL
        GROUP BY symbol, market
    """, (ds, ds))
    inserted = cur.rowcount

    # Count all events for that day (for the log message)
    events_read = cur.execute(f"""
        SELECT COUNT(*) FROM {EVENTS_TABLE}
        WHERE date({EVENT_TIME_COL}) = ?
    """, (ds,)).fetchone()[0]

    conn.commit()
    conn.close()

    print(f"[OK] daily_summary ensured in: {DB_PATH}")
    print(f"[OK] Groups inserted/updated for {ds}: {inserted}")
    print(f"[INFO] Events read for {ds}: {events_read}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ds", help="Date in YYYY-MM-DD. Default: today (local).")
    args = parser.parse_args()

    ds = args.ds or datetime.now().strftime("%Y-%m-%d")
    run_daily_analytics(ds)
