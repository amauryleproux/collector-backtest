#!/bin/bash
# Setup script for HL Data Collector
# Run on your Digital Ocean server: bash setup.sh

set -e

echo "=== Hyperliquid Data Collector Setup ==="

# 1. Create directories
echo "[1/5] Creating directories..."
mkdir -p /home/ubuntu/hl-datacollector
mkdir -p /home/ubuntu/hl-data

# 2. Install dependencies
echo "[2/5] Installing Python dependencies..."
pip3 install aiohttp --break-system-packages 2>/dev/null || pip3 install aiohttp

# 3. Copy files (if running from the same directory)
echo "[3/5] Files should be in /home/ubuntu/hl-datacollector/"
echo "  Required files: config.py, database.py, collector.py, status.py"

# 4. Install systemd service
echo "[4/5] Installing systemd service..."
cp /home/ubuntu/hl-datacollector/hl-collector.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable hl-collector

# 5. Start
echo "[5/5] Starting collector..."
systemctl start hl-collector

echo ""
echo "=== DONE ==="
echo ""
echo "Useful commands:"
echo "  systemctl status hl-collector          # Check if running"
echo "  journalctl -u hl-collector -f          # Live logs"
echo "  journalctl -u hl-collector -n 50       # Last 50 log lines"
echo "  python3 /home/ubuntu/hl-datacollector/status.py   # Data stats"
echo "  systemctl restart hl-collector         # Restart"
echo ""
