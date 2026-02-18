"""
Database setup and helper functions for market data storage.
Uses SQLite with WAL mode for concurrent reads/writes.
"""

import sqlite3
import os
import logging
from config import DB_PATH, DATA_DIR

logger = logging.getLogger(__name__)


def get_connection():
    """Get a database connection with WAL mode enabled."""
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=10000")
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    """Create all tables if they don't exist."""
    conn = get_connection()
    cursor = conn.cursor()

    # Candles (OHLCV)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS candles (
            token TEXT NOT NULL,
            interval TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            num_trades INTEGER DEFAULT 0,
            PRIMARY KEY (token, interval, timestamp)
        )
    """)

    # Individual trades
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            side TEXT NOT NULL,
            price REAL NOT NULL,
            size REAL NOT NULL,
            trade_id TEXT,
            is_liquidation INTEGER DEFAULT 0
        )
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_trades_token_ts 
        ON trades(token, timestamp)
    """)

    # Orderbook snapshots (compressed)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS orderbook_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            mid_price REAL NOT NULL,
            spread REAL NOT NULL,
            bid_depth_1pct REAL NOT NULL,
            ask_depth_1pct REAL NOT NULL,
            bid_depth_5pct REAL NOT NULL,
            ask_depth_5pct REAL NOT NULL,
            top_bid REAL NOT NULL,
            top_ask REAL NOT NULL,
            bid_levels TEXT NOT NULL,
            ask_levels TEXT NOT NULL,
            imbalance REAL NOT NULL
        )
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_ob_token_ts 
        ON orderbook_snapshots(token, timestamp)
    """)

    # Funding rates
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS funding_rates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            funding_rate REAL NOT NULL,
            premium REAL,
            open_interest REAL,
            mark_price REAL,
            oracle_price REAL
        )
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_funding_token_ts 
        ON funding_rates(token, timestamp)
    """)

    # Liquidations
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS liquidations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            side TEXT NOT NULL,
            price REAL NOT NULL,
            size REAL NOT NULL,
            liq_price REAL
        )
    """)
    cursor.execute("""
        CREATE INDEX IF NOT EXISTS idx_liq_token_ts 
        ON liquidations(token, timestamp)
    """)

    # Collection stats (heartbeat)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS collector_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp INTEGER NOT NULL,
            trades_collected INTEGER DEFAULT 0,
            ob_snapshots INTEGER DEFAULT 0,
            candles_collected INTEGER DEFAULT 0,
            funding_collected INTEGER DEFAULT 0,
            errors INTEGER DEFAULT 0,
            uptime_seconds INTEGER DEFAULT 0
        )
    """)

    conn.commit()
    conn.close()
    logger.info("Database initialized at %s", DB_PATH)


def get_db_size_mb():
    """Get current database size in MB."""
    if os.path.exists(DB_PATH):
        return os.path.getsize(DB_PATH) / (1024 * 1024)
    return 0


def get_table_counts(conn):
    """Get row counts for all tables."""
    counts = {}
    for table in ["candles", "trades", "orderbook_snapshots", "funding_rates", "liquidations"]:
        cursor = conn.execute(f"SELECT COUNT(*) FROM {table}")
        counts[table] = cursor.fetchone()[0]
    return counts


def cleanup_old_data(conn, days_to_keep=90):
    """Remove data older than N days to manage disk space."""
    import time
    cutoff = int((time.time() - days_to_keep * 86400) * 1000)
    
    for table in ["trades", "orderbook_snapshots", "funding_rates", "liquidations"]:
        conn.execute(f"DELETE FROM {table} WHERE timestamp < ?", (cutoff,))
    
    conn.execute("DELETE FROM candles WHERE timestamp < ?", (cutoff,))
    conn.commit()
    conn.execute("PRAGMA optimize")
    logger.info("Cleaned up data older than %d days", days_to_keep)
