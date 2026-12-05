
import sqlite3

DB_NAME = "stock_market.db"


def get_connection():

    return sqlite3.connect(DB_NAME)


def initialize_database():

    conn = get_connection()

    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_trades (

            id INTEGER PRIMARY KEY AUTOINCREMENT,

            symbol TEXT NOT NULL,

            price REAL NOT NULL,

            volume REAL,

            timestamp INTEGER,

            event_time TEXT,

            ingestion_time TEXT
        )
    """)

    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_symbol_time
        ON stock_trades(symbol, timestamp)
    """)

    conn.commit()
    conn.close()


def insert_trade(data):

    conn = get_connection()

    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO stock_trades (
            symbol,
            price,
            volume,
            timestamp,
            event_time,
            ingestion_time
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """, (
        data["symbol"],
        data["price"],
        data["volume"],
        data["timestamp"],
        data["event_time"],
        data["ingestion_time"]
    ))

    conn.commit()
    conn.close()
