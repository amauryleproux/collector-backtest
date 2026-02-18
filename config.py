"""
Configuration for Hyperliquid Data Collector
"""

# Tokens to collect
TOKENS = ["BTC", "ETH"]

# Hyperliquid API
HL_REST_URL = "https://api.hyperliquid.xyz/info"
HL_WS_URL = "wss://api.hyperliquid.xyz/ws"

# Data collection settings
ORDERBOOK_SNAPSHOT_INTERVAL = 10  # seconds
ORDERBOOK_DEPTH = 20  # levels each side
CANDLE_INTERVALS = ["1m", "5m", "15m"]
FUNDING_POLL_INTERVAL = 300  # 5 minutes

# Database
DB_PATH = "/home/ubuntu/hl-data/market_data.db"
DATA_DIR = "/home/ubuntu/hl-data"

# Logging
LOG_LEVEL = "INFO"
LOG_FILE = "/home/ubuntu/hl-data/collector.log"
