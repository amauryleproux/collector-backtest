"""
Quick status checker for the data collector.
Run: python3 status.py
"""

import sqlite3
import os
import sys
import time
from datetime import datetime, timezone

DB_PATH = "/home/ubuntu/hl-data/market_data.db"


def main():
    if not os.path.exists(DB_PATH):
        print("No database found. Collector hasn't started yet.")
        sys.exit(1)
    
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    
    db_size = os.path.getsize(DB_PATH) / (1024 * 1024)
    print(f"\n{'='*60}")
    print(f"  HL Data Collector Status")
    print(f"  DB size: {db_size:.1f} MB")
    print(f"{'='*60}\n")
    
    # Table counts
    tables = ["candles", "trades", "orderbook_snapshots", "funding_rates", "liquidations"]
    for table in tables:
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        
        # Get time range
        if count > 0:
            if table == "candles":
                first = conn.execute(f"SELECT MIN(timestamp) FROM {table}").fetchone()[0]
                last = conn.execute(f"SELECT MAX(timestamp) FROM {table}").fetchone()[0]
            else:
                first = conn.execute(f"SELECT MIN(timestamp) FROM {table}").fetchone()[0]
                last = conn.execute(f"SELECT MAX(timestamp) FROM {table}").fetchone()[0]
            
            first_dt = datetime.fromtimestamp(first / 1000, tz=timezone.utc).strftime("%m/%d %H:%M")
            last_dt = datetime.fromtimestamp(last / 1000, tz=timezone.utc).strftime("%m/%d %H:%M")
            age_min = (time.time() * 1000 - last) / 60000
            
            stale = " ⚠️  STALE" if age_min > 5 else " ✅"
            print(f"  {table:<25} {count:>10,} rows  |  {first_dt} → {last_dt}  ({age_min:.0f}m ago){stale}")
        else:
            print(f"  {table:<25} {count:>10,} rows  |  empty")
    
    # Per-token breakdown
    print(f"\n{'─'*60}")
    print(f"  Per-token trade counts (last 24h):")
    cutoff = int((time.time() - 86400) * 1000)
    rows = conn.execute(
        "SELECT token, COUNT(*), SUM(CASE WHEN is_liquidation=1 THEN 1 ELSE 0 END) "
        "FROM trades WHERE timestamp > ? GROUP BY token", (cutoff,)
    ).fetchall()
    for r in rows:
        print(f"    {r[0]}: {r[1]:,} trades, {r[2]:,} liquidations")
    
    # Latest funding rates
    print(f"\n{'─'*60}")
    print(f"  Latest funding rates:")
    for token in ["BTC", "ETH"]:
        row = conn.execute(
            "SELECT funding_rate, open_interest, mark_price FROM funding_rates "
            "WHERE token=? ORDER BY timestamp DESC LIMIT 1", (token,)
        ).fetchone()
        if row:
            fr = row[0] * 100
            oi = row[1]
            price = row[2]
            print(f"    {token}: {fr:+.4f}% | OI: ${oi:,.0f} | Mark: ${price:,.2f}")
    
    # Orderbook spread stats
    print(f"\n{'─'*60}")
    print(f"  Average spread (last 1h):")
    cutoff_1h = int((time.time() - 3600) * 1000)
    for token in ["BTC", "ETH"]:
        row = conn.execute(
            "SELECT AVG(spread), AVG(imbalance), COUNT(*) FROM orderbook_snapshots "
            "WHERE token=? AND timestamp > ?", (token, cutoff_1h)
        ).fetchone()
        if row and row[2] > 0:
            print(f"    {token}: spread=${row[0]:.2f} | imbalance={row[1]:.3f} | {row[2]} snapshots")
    
    # Heartbeat
    print(f"\n{'─'*60}")
    row = conn.execute(
        "SELECT * FROM collector_stats ORDER BY timestamp DESC LIMIT 1"
    ).fetchone()
    if row:
        uptime_h = row["uptime_seconds"] / 3600
        print(f"  Last heartbeat: uptime={uptime_h:.1f}h | errors={row['errors']}")
    
    print(f"\n{'='*60}\n")
    conn.close()


if __name__ == "__main__":
    main()
