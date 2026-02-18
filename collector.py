"""
Hyperliquid Market Data Collector

Collects:
- Trades via WebSocket (real-time)
- Orderbook snapshots via REST (every 10s)
- Candles via REST (1m, 5m, 15m)
- Funding rates via REST (every 5min)
- Liquidations via WebSocket

Runs 24/7 as a systemd service.
"""

import asyncio
import aiohttp
import json
import time
import logging
import signal
import sys
import os
from datetime import datetime, timezone

from config import (
    TOKENS, HL_REST_URL, HL_WS_URL,
    ORDERBOOK_SNAPSHOT_INTERVAL, ORDERBOOK_DEPTH,
    CANDLE_INTERVALS, FUNDING_POLL_INTERVAL,
    LOG_LEVEL, LOG_FILE, DATA_DIR
)
from database import init_db, get_connection, get_db_size_mb, get_table_counts

# Setup logging
os.makedirs(DATA_DIR, exist_ok=True)
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("collector")

# Global stats
stats = {
    "trades": 0,
    "ob_snapshots": 0,
    "candles": 0,
    "funding": 0,
    "liquidations": 0,
    "errors": 0,
    "start_time": time.time(),
    "last_trade_time": {},
    "last_ob_time": {},
}

# Graceful shutdown
shutdown_event = asyncio.Event()


def handle_signal(sig, frame):
    logger.info("Shutdown signal received")
    shutdown_event.set()


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


# ============================================================
# REST API helpers
# ============================================================

async def hl_post(session, payload):
    """Make a POST request to Hyperliquid info API."""
    try:
        async with session.post(HL_REST_URL, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                return await resp.json()
            else:
                logger.warning("API error %d: %s", resp.status, await resp.text())
                stats["errors"] += 1
                return None
    except Exception as e:
        logger.error("Request failed: %s", e)
        stats["errors"] += 1
        return None


async def fetch_orderbook(session, token):
    """Fetch L2 orderbook snapshot."""
    data = await hl_post(session, {
        "type": "l2Book",
        "coin": token
    })
    if not data:
        return None
    
    try:
        levels = data.get("levels", [[], []])
        bids = levels[0] if len(levels) > 0 else []
        asks = levels[1] if len(levels) > 1 else []
        return {"bids": bids, "asks": asks, "timestamp": int(time.time() * 1000)}
    except Exception as e:
        logger.error("Parse orderbook error: %s", e)
        return None


async def fetch_candles(session, token, interval, count=100):
    """Fetch recent candles."""
    # Convert interval to seconds
    interval_map = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600}
    interval_secs = interval_map.get(interval, 60)
    
    end_time = int(time.time() * 1000)
    start_time = end_time - (count * interval_secs * 1000)
    
    data = await hl_post(session, {
        "type": "candleSnapshot",
        "coin": token,
        "interval": interval,
        "startTime": start_time,
        "endTime": end_time
    })
    return data


async def fetch_funding(session, token):
    """Fetch current funding rate and market info."""
    # Get all asset contexts
    data = await hl_post(session, {"type": "metaAndAssetCtxs"})
    if not data or len(data) < 2:
        return None
    
    meta = data[0]
    asset_ctxs = data[1]
    
    # Find our token
    for i, asset in enumerate(meta.get("universe", [])):
        if asset.get("name") == token:
            if i < len(asset_ctxs):
                ctx = asset_ctxs[i]
                return {
                    "token": token,
                    "timestamp": int(time.time() * 1000),
                    "funding_rate": float(ctx.get("funding", 0)),
                    "premium": float(ctx.get("premium", 0)) if ctx.get("premium") else None,
                    "open_interest": float(ctx.get("openInterest", 0)),
                    "mark_price": float(ctx.get("markPx", 0)),
                    "oracle_price": float(ctx.get("oraclePx", 0)),
                }
    return None


# ============================================================
# WebSocket trade/liquidation collector
# ============================================================

async def ws_trade_collector():
    """Connect to WebSocket and collect trades for all tokens."""
    conn = get_connection()
    retry_delay = 1
    
    while not shutdown_event.is_set():
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(HL_WS_URL, heartbeat=20) as ws:
                    logger.info("WebSocket connected")
                    retry_delay = 1
                    
                    # Subscribe to trades for each token
                    for token in TOKENS:
                        await ws.send_json({
                            "method": "subscribe",
                            "subscription": {
                                "type": "trades",
                                "coin": token
                            }
                        })
                        logger.info("Subscribed to %s trades", token)
                    
                    async for msg in ws:
                        if shutdown_event.is_set():
                            break
                        
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                                channel = data.get("channel")
                                
                                if channel == "trades":
                                    trades_data = data.get("data", [])
                                    if trades_data:
                                        _store_trades(conn, trades_data)
                                
                            except json.JSONDecodeError:
                                pass
                            except Exception as e:
                                logger.error("WS message error: %s", e)
                                stats["errors"] += 1
                        
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            logger.warning("WebSocket closed/error")
                            break
                    
        except Exception as e:
            logger.error("WebSocket error: %s, retrying in %ds", e, retry_delay)
            stats["errors"] += 1
        
        if not shutdown_event.is_set():
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)
    
    conn.close()


def _store_trades(conn, trades_data):
    """Store trade data in database."""
    rows = []
    for t in trades_data:
        try:
            token = t.get("coin", "")
            if token not in TOKENS:
                continue
            
            ts = int(t.get("time", time.time() * 1000))
            side = t.get("side", "").upper()
            price = float(t.get("px", 0))
            size = float(t.get("sz", 0))
            trade_id = t.get("tid", "")
            
            # Check if it's a liquidation
            is_liq = 1 if t.get("liquidation", False) else 0
            
            rows.append((token, ts, side, price, size, trade_id, is_liq))
            
            stats["trades"] += 1
            stats["last_trade_time"][token] = ts
            
            # Also store liquidation separately
            if is_liq:
                conn.execute(
                    "INSERT INTO liquidations (token, timestamp, side, price, size) VALUES (?,?,?,?,?)",
                    (token, ts, side, price, size)
                )
                stats["liquidations"] += 1
                
        except Exception as e:
            logger.error("Trade parse error: %s", e)
            stats["errors"] += 1
    
    if rows:
        conn.executemany(
            "INSERT INTO trades (token, timestamp, side, price, size, trade_id, is_liquidation) "
            "VALUES (?,?,?,?,?,?,?)",
            rows
        )
        conn.commit()


# ============================================================
# Orderbook snapshot collector
# ============================================================

async def orderbook_collector():
    """Periodically snapshot orderbooks."""
    conn = get_connection()
    
    async with aiohttp.ClientSession() as session:
        while not shutdown_event.is_set():
            for token in TOKENS:
                try:
                    ob = await fetch_orderbook(session, token)
                    if ob:
                        _store_orderbook(conn, token, ob)
                except Exception as e:
                    logger.error("OB snapshot error for %s: %s", token, e)
                    stats["errors"] += 1
            
            # Wait for next snapshot
            try:
                await asyncio.wait_for(
                    shutdown_event.wait(), 
                    timeout=ORDERBOOK_SNAPSHOT_INTERVAL
                )
            except asyncio.TimeoutError:
                pass
    
    conn.close()


def _store_orderbook(conn, token, ob):
    """Process and store orderbook snapshot."""
    bids = ob["bids"]
    asks = ob["asks"]
    ts = ob["timestamp"]
    
    if not bids or not asks:
        return
    
    try:
        top_bid = float(bids[0]["px"])
        top_ask = float(asks[0]["px"])
        mid_price = (top_bid + top_ask) / 2
        spread = top_ask - top_bid
        
        # Calculate depth at 1% and 5% from mid
        bid_depth_1pct = _calc_depth(bids, mid_price, 0.01)
        ask_depth_1pct = _calc_depth(asks, mid_price, 0.01)
        bid_depth_5pct = _calc_depth(bids, mid_price, 0.05)
        ask_depth_5pct = _calc_depth(asks, mid_price, 0.05)
        
        # Imbalance = bid_depth / (bid_depth + ask_depth) at 1%
        total_depth = bid_depth_1pct + ask_depth_1pct
        imbalance = bid_depth_1pct / total_depth if total_depth > 0 else 0.5
        
        # Compress levels to JSON (top N levels only)
        bid_levels = json.dumps([
            {"p": float(b["px"]), "s": float(b["sz"])} 
            for b in bids[:ORDERBOOK_DEPTH]
        ])
        ask_levels = json.dumps([
            {"p": float(a["px"]), "s": float(a["sz"])} 
            for a in asks[:ORDERBOOK_DEPTH]
        ])
        
        conn.execute(
            """INSERT INTO orderbook_snapshots 
            (token, timestamp, mid_price, spread, bid_depth_1pct, ask_depth_1pct,
             bid_depth_5pct, ask_depth_5pct, top_bid, top_ask, bid_levels, ask_levels, imbalance)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (token, ts, mid_price, spread, bid_depth_1pct, ask_depth_1pct,
             bid_depth_5pct, ask_depth_5pct, top_bid, top_ask, bid_levels, ask_levels, imbalance)
        )
        conn.commit()
        
        stats["ob_snapshots"] += 1
        stats["last_ob_time"][token] = ts
        
    except Exception as e:
        logger.error("OB store error: %s", e)
        stats["errors"] += 1


def _calc_depth(levels, mid_price, pct):
    """Calculate total size within pct% of mid price."""
    total = 0
    for level in levels:
        price = float(level["px"])
        if abs(price - mid_price) / mid_price <= pct:
            total += float(level["sz"])
    return total


# ============================================================
# Candle collector
# ============================================================

async def candle_collector():
    """Periodically fetch and store candles."""
    conn = get_connection()
    
    async with aiohttp.ClientSession() as session:
        while not shutdown_event.is_set():
            for token in TOKENS:
                for interval in CANDLE_INTERVALS:
                    try:
                        candles = await fetch_candles(session, token, interval, count=5)
                        if candles:
                            _store_candles(conn, token, interval, candles)
                    except Exception as e:
                        logger.error("Candle fetch error %s %s: %s", token, interval, e)
                        stats["errors"] += 1
                    
                    await asyncio.sleep(0.3)  # Rate limit
            
            # Poll every 30 seconds
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=30)
            except asyncio.TimeoutError:
                pass
    
    conn.close()


def _store_candles(conn, token, interval, candles):
    """Store candle data (upsert)."""
    for c in candles:
        try:
            ts = int(c.get("t", 0))
            o = float(c.get("o", 0))
            h = float(c.get("h", 0))
            l = float(c.get("l", 0))
            cl = float(c.get("c", 0))
            v = float(c.get("v", 0))
            n = int(c.get("n", 0))
            
            conn.execute(
                """INSERT OR REPLACE INTO candles 
                (token, interval, timestamp, open, high, low, close, volume, num_trades)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (token, interval, ts, o, h, l, cl, v, n)
            )
            stats["candles"] += 1
        except Exception as e:
            logger.error("Candle store error: %s", e)
    
    conn.commit()


# ============================================================
# Funding rate collector
# ============================================================

async def funding_collector():
    """Periodically fetch funding rates."""
    conn = get_connection()
    
    async with aiohttp.ClientSession() as session:
        while not shutdown_event.is_set():
            for token in TOKENS:
                try:
                    funding = await fetch_funding(session, token)
                    if funding:
                        conn.execute(
                            """INSERT INTO funding_rates 
                            (token, timestamp, funding_rate, premium, open_interest, mark_price, oracle_price)
                            VALUES (?,?,?,?,?,?,?)""",
                            (funding["token"], funding["timestamp"], 
                             funding["funding_rate"], funding["premium"],
                             funding["open_interest"], funding["mark_price"],
                             funding["oracle_price"])
                        )
                        conn.commit()
                        stats["funding"] += 1
                except Exception as e:
                    logger.error("Funding fetch error %s: %s", token, e)
                    stats["errors"] += 1
            
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=FUNDING_POLL_INTERVAL)
            except asyncio.TimeoutError:
                pass
    
    conn.close()


# ============================================================
# Stats / heartbeat logger
# ============================================================

async def stats_logger():
    """Log collection stats every 5 minutes."""
    conn = get_connection()
    
    while not shutdown_event.is_set():
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=300)
        except asyncio.TimeoutError:
            pass
        
        if shutdown_event.is_set():
            break
        
        uptime = int(time.time() - stats["start_time"])
        db_size = get_db_size_mb()
        counts = get_table_counts(conn)
        
        # Check for stale data (no trades in 60s)
        now_ms = int(time.time() * 1000)
        for token in TOKENS:
            last_trade = stats["last_trade_time"].get(token, 0)
            if last_trade > 0 and (now_ms - last_trade) > 60000:
                logger.warning("STALE: No %s trades in %ds", token, (now_ms - last_trade) // 1000)
        
        logger.info(
            "HEARTBEAT | uptime=%ds | trades=%d | ob=%d | candles=%d | funding=%d | liqs=%d | errors=%d | db=%.1fMB | rows=%s",
            uptime, stats["trades"], stats["ob_snapshots"], stats["candles"],
            stats["funding"], stats["liquidations"], stats["errors"],
            db_size, json.dumps(counts)
        )
        
        # Store stats
        conn.execute(
            """INSERT INTO collector_stats 
            (timestamp, trades_collected, ob_snapshots, candles_collected, funding_collected, errors, uptime_seconds)
            VALUES (?,?,?,?,?,?,?)""",
            (int(time.time() * 1000), stats["trades"], stats["ob_snapshots"],
             stats["candles"], stats["funding"], stats["errors"], uptime)
        )
        conn.commit()
    
    conn.close()


# ============================================================
# Main
# ============================================================

async def main():
    logger.info("=" * 60)
    logger.info("Hyperliquid Data Collector starting")
    logger.info("Tokens: %s", TOKENS)
    logger.info("=" * 60)
    
    # Init database
    init_db()
    
    # Launch all collectors concurrently
    tasks = [
        asyncio.create_task(ws_trade_collector()),
        asyncio.create_task(orderbook_collector()),
        asyncio.create_task(candle_collector()),
        asyncio.create_task(funding_collector()),
        asyncio.create_task(stats_logger()),
    ]
    
    # Wait for shutdown
    await shutdown_event.wait()
    logger.info("Shutting down collectors...")
    
    # Cancel all tasks
    for task in tasks:
        task.cancel()
    
    await asyncio.gather(*tasks, return_exceptions=True)
    logger.info("All collectors stopped. Final stats: %s", json.dumps(stats, default=str))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error("Fatal error: %s", e)
        sys.exit(1)
