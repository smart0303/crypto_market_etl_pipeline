import logging
import os
from datetime import datetime, timezone

import psycopg2
import requests

API_URL = "https://api.coingecko.com/api/v3/coins/markets"
DB = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "dbname": os.getenv("PGDATABASE", "crypto_db"),
    "user": os.getenv("PGUSER", "postgres"),
    "password": os.getenv("PGPASSWORD", "postgres"),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(message)s")
log = logging.getLogger(__name__)


def fetch_market_data():
    log.info("Fetching from CoinGecko")
    r = requests.get(
        API_URL,
        params={"vs_currency": "usd", "order": "market_cap_desc", "per_page": 10, "page": 1},
        timeout=30,
    )
    r.raise_for_status()
    return r.json()


def clean_market_records(records):
    now = datetime.now(timezone.utc)
    rows = []
    for row in records:
        price = row.get("current_price")
        if not row.get("id") or price is None or price <= 0:
            continue
        rows.append(
            {
                "coin_id": row["id"],
                "symbol": row["symbol"].upper(),
                "name": row["name"],
                "current_price": float(price),
                "market_cap": float(row.get("market_cap") or 0),
                "total_volume": float(row.get("total_volume") or 0),
                "price_change_24h": row.get("price_change_percentage_24h"),
                "fetched_at": now,
            }
        )
    log.info("Kept %s of %s records", len(rows), len(records))
    return rows


def init_schema(cur):
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_crypto (
            id SERIAL PRIMARY KEY,
            coin_id VARCHAR(64) NOT NULL,
            symbol VARCHAR(32) NOT NULL,
            name VARCHAR(128) NOT NULL,
            current_price NUMERIC(20, 8) NOT NULL,
            market_cap NUMERIC(24, 2) NOT NULL,
            total_volume NUMERIC(24, 2) NOT NULL,
            price_change_24h NUMERIC(10, 4),
            fetched_at TIMESTAMPTZ NOT NULL
        );
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS crypto_summary (
            id SERIAL PRIMARY KEY,
            run_at TIMESTAMPTZ NOT NULL,
            coin_count INTEGER NOT NULL,
            avg_price NUMERIC(20, 8) NOT NULL,
            total_market_cap NUMERIC(24, 2) NOT NULL,
            total_volume NUMERIC(24, 2) NOT NULL,
            top_symbol VARCHAR(32) NOT NULL,
            top_market_cap NUMERIC(24, 2) NOT NULL,
            avg_price_change_24h NUMERIC(10, 4)
        );
        """
    )


def load_raw(cur, rows):
    sql = """
        INSERT INTO raw_crypto (
            coin_id, symbol, name, current_price, market_cap,
            total_volume, price_change_24h, fetched_at
        ) VALUES (
            %(coin_id)s, %(symbol)s, %(name)s, %(current_price)s, %(market_cap)s,
            %(total_volume)s, %(price_change_24h)s, %(fetched_at)s
        )
    """
    for row in rows:
        cur.execute(sql, row)


def load_summary(cur, rows):
    top = max(rows, key=lambda r: r["market_cap"])
    changes = [r["price_change_24h"] for r in rows if r["price_change_24h"] is not None]
    summary = {
        "run_at": rows[0]["fetched_at"],
        "coin_count": len(rows),
        "avg_price": sum(r["current_price"] for r in rows) / len(rows),
        "total_market_cap": sum(r["market_cap"] for r in rows),
        "total_volume": sum(r["total_volume"] for r in rows),
        "top_symbol": top["symbol"],
        "top_market_cap": top["market_cap"],
        "avg_price_change_24h": sum(changes) / len(changes) if changes else None,
    }
    cur.execute(
        """
        INSERT INTO crypto_summary (
            run_at, coin_count, avg_price, total_market_cap, total_volume,
            top_symbol, top_market_cap, avg_price_change_24h
        ) VALUES (
            %(run_at)s, %(coin_count)s, %(avg_price)s, %(total_market_cap)s,
            %(total_volume)s, %(top_symbol)s, %(top_market_cap)s, %(avg_price_change_24h)s
        )
        """,
        summary,
    )
    return summary


def run_etl():
    rows = clean_market_records(fetch_market_data())
    if not rows:
        raise RuntimeError("No valid records to load")

    conn = psycopg2.connect(**DB)
    try:
        cur = conn.cursor()
        init_schema(cur)
        load_raw(cur, rows)
        summary = load_summary(cur, rows)
        conn.commit()
    finally:
        conn.close()

    log.info("Done: %s coins, top=%s", summary["coin_count"], summary["top_symbol"])
    return summary


if __name__ == "__main__":
    run_etl()
