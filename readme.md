# PumpScanner 4H

Async Python scanner built with `ccxt` and `aiohttp` that monitors the top 500 altcoins by market cap on the **4H timeframe**, detects high-momentum **Bullish Engulfing** candle breakouts, and dispatches instant alerts to **Telegram** with direct links to TradingView and CoinGecko.

## Features

- **Dynamic Altcoin Universe:** Fetches the top 500+ altcoins from CoinGecko and maps each token to the first available USDT spot market across major exchanges (`Binance` → `Bybit` → `Bitget` → `MEXC` → `Gate` → `KuCoin`), automatically excluding BTC, ETH, stablecoins, wrapped/staked assets, and tokenized gold.
- **Strict Bullish Engulfing & Momentum Filter:**
  - Body-to-body Bullish Engulfing confirmation (`close >= prev_open` and `open <= prev_close` within gap tolerance).
  - Minimum candle gain (`>= 5.0%`), volume spike (`>= 2.0x` 20-candle average), body expansion (`>= 1.5x` average), minimum quote volume (`>= $20,000`), and wick-to-body ratio filtering to eliminate low-liquidity noise.
- **ISP DNS Block Bypass (DoH):** Built-in asynchronous DNS-over-HTTPS resolver (Cloudflare `1.1.1.1` & Google `8.8.8.8`) with automatic system DNS fallback and optional HTTP/HTTPS proxy support.
- **Alert Tiering & Deduplication:** Classifies signals into `🚀 BREAKOUT`, `🔥 PUMP KENCANG`, and `🔥🔥 MEGA PUMP`, and tracks sent candle timestamps in `sent_alerts.json` (7-day retention) to prevent duplicate notifications.

## Installation

1. **Clone the repository and create a virtual environment:**
   ```bash
   git clone https://github.com/Naufal00487/PumpScanner.git
   cd PumpScanner
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment variables:**
   Create a `.env` file in the project root:
   ```env
   # Required
   TELEGRAM_BOT_TOKEN=your_telegram_bot_token
   TELEGRAM_CHAT_ID=your_chat_id_1,your_chat_id_2

   # Optional API & Network Settings
   COINGECKO_API_KEY=
   EXCHANGES=binance,bybit,bitget,mexc,gate,kucoin
   EXCHANGE_PROXY=
   EXCHANGE_TIMEOUT_MS=30000
   DOH_URL=https://1.1.1.1/dns-query,https://8.8.8.8/resolve
   LOAD_RETRIES=1

   # Universe & Scanner Tuning
   TOP_N=500
   POOL_BUFFER=300
   CONCURRENCY=15
   CLOSE_DELAY_SEC=10
   MAX_ALERTS_PER_SCAN=25
   UNIVERSE_TTL_H=12

   # Breakout Filter Thresholds
   MIN_GAIN_PCT=5.0
   MIN_VOL_SPIKE=2.0
   MIN_BODY_X=1.5
   MIN_CANDLE_QVOL_USDT=20000
   MIN_PREV_BODY_PCT=0.3
   MAX_WICK_BODY_RATIO=1.0
   GAP_TOL_PCT=0.1
   ```

## Usage

```bash
# Run continuously (scans right after every 4H candle close)
python pump_scanner.py

# Run a single scan on the latest closed 4H candle
python pump_scanner.py --once

# Test scan without sending Telegram messages
python pump_scanner.py --once --dry-run

# Verify Telegram bot connection
python pump_scanner.py --test-telegram

# Diagnose exchange connectivity & spot market loading
python pump_scanner.py --check-exchanges
```

## Running as a Systemd Service (Linux)

1. Copy `pump-scanner.service` to `/etc/systemd/system/` (adjust paths and user inside the service file if needed):
   ```bash
   sudo cp pump-scanner.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now pump-scanner.service
   ```
2. Check logs:
   ```bash
   journalctl -u pump-scanner.service -f
   ```