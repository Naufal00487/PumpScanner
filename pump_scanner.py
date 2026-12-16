#!/usr/bin/env python3
"""
Pump Scanner 4H - Bullish Engulfing -> Telegram

Universe : top 500 alts by market cap (CoinGecko), tanpa BTC/ETH/stablecoin/wrapped,
           termasuk micro cap. Tiap coin di-map ke exchange spot USDT pertama yang
           listing (binance -> bybit -> bitget -> mexc -> gate -> kucoin).
Trigger  : candle 4H yang BARU close = bullish engulfing (body-to-body)
           + filter "naik kenceng" (gain %, lonjakan volume, ukuran body, wick).
Alert    : Telegram, sekali per candle per coin (dedup disimpan di sent_alerts.json).

Jalankan:
  python pump_scanner.py                    # loop terus, scan tiap candle 4H close
  python pump_scanner.py --once             # scan candle 4H terakhir sekarang (test)
  python pump_scanner.py --once --dry-run   # print ke terminal, gak kirim Telegram
  python pump_scanner.py --test-telegram    # kirim pesan tes
"""
from __future__ import annotations

import argparse
import asyncio
import html
import json
import logging
import math
import os
import re
import socket
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean

import aiohttp
import ccxt.async_support as ccxt
from aiohttp.abc import AbstractResolver
from dotenv import load_dotenv

load_dotenv()

# ----------------------------------------------------------------------------
# CONFIG (semua bisa dioverride lewat .env)
# ----------------------------------------------------------------------------
def _f(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _i(name: str, default: int) -> int:
    return int(os.getenv(name, default))


TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TG_CHAT_IDS = [x.strip() for x in os.getenv("TELEGRAM_CHAT_ID", "").split(",") if x.strip()]  # owner/admin: selalu terima alert
TG_API_BASE = os.getenv("TELEGRAM_API_BASE", "https://api.telegram.org").rstrip("/")
# Daftar sendiri: siapa aja bisa chat bot -> /start (terima alert) dan /stop (berhenti)
SUBSCRIBE_ENABLED = os.getenv("SUBSCRIBE_ENABLED", "1").strip().lower() not in ("0", "off", "false", "no")
MAX_SUBSCRIBERS = int(os.getenv("MAX_SUBSCRIBERS", "100"))   # batas pelanggan, biar gak disalahgunakan
CG_API_KEY = os.getenv("COINGECKO_API_KEY", "")  # opsional (demo key gratis)
EXCHANGES = [x.strip().lower() for x in
             os.getenv("EXCHANGES", "binance,bybit,bitget,mexc,gate,kucoin").split(",") if x.strip()]
# Opsional: proxy khusus untuk koneksi ke exchange (kalau diblokir ISP), mis. http://user:pass@host:port
EXCHANGE_PROXY = os.getenv("EXCHANGE_PROXY", "").strip()
# Koneksi dari Indonesia ke exchange sering lambat -> timeout dilonggarkan + retry saat load market
EXCHANGE_TIMEOUT_MS = _i("EXCHANGE_TIMEOUT_MS", 30000)   # default ccxt cuma 10000
# DNS-over-HTTPS: ISP Indonesia membelokkan domain exchange lewat DNS (Internet Positif), dan sebagian
# membajak semua query DNS biasa. Dengan DoH, domain di-resolve lewat HTTPS ke Cloudflare/Google.
# Isi "off" untuk mematikan (pakai DNS sistem).
DOH_RAW = os.getenv("DOH_URL", "https://1.1.1.1/dns-query,https://8.8.8.8/resolve").strip()
DOH_URLS = [] if DOH_RAW.lower() in ("", "off", "none", "0") else [u.strip() for u in DOH_RAW.split(",") if u.strip()]
LOAD_RETRIES = _i("LOAD_RETRIES", 1)                     # ulang load market kalau timeout (0 = gak ulang)

TOP_N = _i("TOP_N", 500)                          # jumlah alt yang dipantau (yang benar-benar listing di exchange)
POOL_SIZE = TOP_N + _i("POOL_BUFFER", 300)        # kandidat dari CoinGecko (buat nutup RWA/stable/yang gak listing)
CONCURRENCY = _i("CONCURRENCY", 15)
CLOSE_DELAY_SEC = _i("CLOSE_DELAY_SEC", 10)       # tunggu sebentar setelah candle close
MAX_ALERTS_PER_SCAN = _i("MAX_ALERTS_PER_SCAN", 25)
UNIVERSE_TTL_H = _f("UNIVERSE_TTL_H", 12)

# Filter "naik kenceng"
MIN_GAIN_PCT = _f("MIN_GAIN_PCT", 5.0)            # gain candle sinyal (close vs open), %
MIN_VOL_SPIKE = _f("MIN_VOL_SPIKE", 2.0)          # volume candle / rata-rata 20 candle sebelumnya
MIN_BODY_X = _f("MIN_BODY_X", 1.5)                # body candle / rata-rata body 20 candle sebelumnya
MIN_CANDLE_QVOL = _f("MIN_CANDLE_QVOL_USDT", 20000)  # buang coin hantu (volume candle < ini)
MIN_PREV_BODY_PCT = _f("MIN_PREV_BODY_PCT", 0.3)  # candle bearish sebelumnya jangan doji
MAX_WICK_BODY_RATIO = _f("MAX_WICK_BODY_RATIO", 1.0)  # skip jika wick > body x rasio ini (0 = off)
GAP_TOL_PCT = _f("GAP_TOL_PCT", 0.1)              # toleransi gap open vs close sebelumnya (crypto sering gap tipis)

# EMA cross up: syarat tambahan, WAJIB terpenuhi bareng engulfing (engulfing tanpa cross = gak alert)
EMA_FAST = _i("EMA_FAST", 13)
EMA_SLOW = _i("EMA_SLOW", 21)
EMA_CROSS_LOOKBACK = _i("EMA_CROSS_LOOKBACK", 0)  # 0 = cross harus tepat di candle sinyal; n = boleh sampai n candle sebelumnya
EMA_MIN_CANDLES = _i("EMA_MIN_CANDLES", 30)       # coin dengan candle lebih sedikit dari ini dilewati (EMA belum valid)
FETCH_LIMIT = _i("FETCH_LIMIT", 150)              # jumlah candle 4H yang diambil (EMA butuh riwayat biar akurat)

LOOKBACK = 20
MIN_CANDLES = 12
PERIOD_S = 4 * 3600
PERIOD_MS = PERIOD_S * 1000

BASE_DIR = Path(__file__).resolve().parent
CACHE_FILE = BASE_DIR / "top_coins_cache.json"
SENT_FILE = BASE_DIR / "sent_alerts.json"
SUBS_FILE = BASE_DIR / "subscribers.json"

WIB = timezone(timedelta(hours=7))
DRY_RUN = False

EXCLUDE_SYMBOLS = {
    # majors
    "btc", "eth",
    # stablecoin
    "usdt", "usdc", "dai", "tusd", "fdusd", "usde", "usds", "busd", "usdd", "pyusd", "usdp", "gusd",
    "frax", "lusd", "susd", "eurc", "eurt", "usdy", "usd0", "usdb", "crvusd", "gho", "rlusd", "usdg",
    "bfusd", "susde", "usdt0", "usdx", "ustb", "buidl", "usyc", "usual", "xsgd", "tryb", "bidr",
    # wrapped / staked / bridged
    "wbtc", "weth", "steth", "wsteth", "reth", "cbeth", "cbbtc", "weeth", "ezeth", "rseth", "wbeth",
    "btcb", "tbtc", "solvbtc", "lbtc", "wbnb", "bnsol", "jitosol", "msol", "wsol", "meth", "oseth",
    "sfrxeth", "ethx", "usdtb", "stbtc", "pumpbtc", "unibtc",
    # tokenized gold
    "paxg", "xaut", "kau", "kag",
}
EXCLUDE_NAME_KEYWORDS = ("wrapped", "staked", "bridged", "restaked", "liquid staking", "stablecoin")

TV_EXCHANGE = {"binance": "BINANCE", "bybit": "BYBIT", "bitget": "BITGET",
               "mexc": "MEXC", "gate": "GATEIO", "kucoin": "KUCOIN", "okx": "OKX", "htx": "HTX",
               "lbank": "LBANK", "bitrue": "BITRUE"}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("pump-scanner")


# ----------------------------------------------------------------------------
# DETEKSI (fungsi murni, gampang di-test)
# ----------------------------------------------------------------------------
def ema(values: list[float], period: int) -> list[float]:
    """EMA standar (alpha = 2/(period+1)), seed = nilai pertama, sama seperti TradingView."""
    k = 2 / (period + 1)
    out: list[float] = []
    e = None
    for v in values:
        e = v if e is None else v * k + e * (1 - k)
        out.append(e)
    return out


def analyze(raw: list, target_open_ms: int) -> dict | None:
    """
    raw            : hasil ccxt fetch_ohlcv [[ts, o, h, l, c, v], ...]
    target_open_ms : open time candle 4H yang baru close
    Return dict metrik kalau lolos semua filter, selain itu None.
    """
    candles = [c for c in raw if c[0] <= target_open_ms]  # buang candle yang masih berjalan
    if len(candles) < MIN_CANDLES:
        return None
    cur, prev = candles[-1], candles[-2]
    # candle sinyal harus candle yang baru close & candle sebelumnya harus persis berurutan
    if cur[0] != target_open_ms or prev[0] != target_open_ms - PERIOD_MS:
        return None

    _, o, h, l, c, v = cur
    _, po, _ph, _pl, pc, _pv = prev
    if o <= 0 or po <= 0 or c <= 0:
        return None

    # --- Bullish engulfing, body-to-body ---
    if not (pc < po and c > o):                      # prev bearish, current bullish
        return None
    if o > pc * (1 + GAP_TOL_PCT / 100):             # open <= close sebelumnya (+toleransi gap)
        return None
    if c < po:                                       # close >= open sebelumnya
        return None
    prev_body_pct = (po - pc) / po * 100
    if prev_body_pct < MIN_PREV_BODY_PCT:
        return None

    # --- Filter naik kenceng ---
    gain = (c / o - 1) * 100
    if gain < MIN_GAIN_PCT:
        return None
    body = c - o
    if MAX_WICK_BODY_RATIO > 0 and max(h - c, o - l) > body * MAX_WICK_BODY_RATIO:
        return None
    qvol = v * c
    if qvol < MIN_CANDLE_QVOL:
        return None

    hist = candles[-1 - LOOKBACK:-1]
    avg_vol = mean(x[5] for x in hist)
    avg_body = mean(abs(x[4] - x[1]) / x[1] * 100 for x in hist if x[1] > 0)
    vol_x = v / avg_vol if avg_vol > 0 else 99.0
    body_x = gain / avg_body if avg_body > 0 else 99.0
    if vol_x < MIN_VOL_SPIKE or body_x < MIN_BODY_X:
        return None

    # --- EMA cross up (WAJIB, bareng engulfing) ---
    closes = [x[4] for x in candles]
    if len(closes) < EMA_MIN_CANDLES:
        return None
    ef, es = ema(closes, EMA_FAST), ema(closes, EMA_SLOW)
    if not ef[-1] > es[-1]:                          # EMA cepat harus di atas EMA lambat di candle sinyal
        return None
    last = len(closes) - 1
    crossed = any(ef[j - 1] <= es[j - 1] and ef[j] > es[j]
                  for j in range(max(1, last - EMA_CROSS_LOOKBACK), last + 1))
    if not crossed:                                  # engulfing tapi gak ada cross up -> skip
        return None

    chg24 = None
    if len(candles) >= 6 and candles[-6][1] > 0:
        chg24 = (c / candles[-6][1] - 1) * 100

    return {"open_ts": cur[0], "open": o, "high": h, "low": l, "close": c,
            "gain": gain, "vol_x": min(vol_x, 99.0), "body_x": min(body_x, 99.0),
            "qvol": qvol, "prev_body_pct": prev_body_pct, "chg24": chg24,
            "ema_fast": ef[-1], "ema_slow": es[-1]}


# ----------------------------------------------------------------------------
# UNIVERSE: CoinGecko top N -> mapping ke exchange
# ----------------------------------------------------------------------------
@dataclass
class Target:
    coin_id: str
    base: str
    name: str
    rank: int | None
    mcap: float
    exchange: str
    pair: str


@dataclass
class Book:
    name: str
    ex: ccxt.Exchange
    bases: dict  # BASE -> (pair, last_price)


async def fetch_coingecko(session: aiohttp.ClientSession) -> list[dict]:
    pages = -(-POOL_SIZE // 250)
    headers = {"x-cg-demo-api-key": CG_API_KEY} if CG_API_KEY else {}
    coins: list[dict] = []
    for page in range(1, pages + 1):
        params = {"vs_currency": "usd", "order": "market_cap_desc", "per_page": 250,
                  "page": page, "sparkline": "false"}
        for attempt in range(4):
            async with session.get("https://api.coingecko.com/api/v3/coins/markets",
                                   params=params, headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=30)) as r:
                if r.status == 200:
                    coins.extend(await r.json())
                    break
                if r.status == 429:
                    wait = 40 * (attempt + 1)
                    log.warning("CoinGecko rate limit, tunggu %ss", wait)
                    await asyncio.sleep(wait)
                    continue
                raise RuntimeError(f"CoinGecko HTTP {r.status}")
        else:
            raise RuntimeError("CoinGecko gagal setelah retry")
        await asyncio.sleep(2)
    return coins


async def get_top_coins(session: aiohttp.ClientSession) -> list[dict]:
    cached = None
    if CACHE_FILE.exists():
        try:
            cached = json.loads(CACHE_FILE.read_text())
        except Exception:
            cached = None
    if cached and cached.get("pool") == POOL_SIZE and time.time() - cached["ts"] < UNIVERSE_TTL_H * 3600:
        return cached["coins"]
    try:
        coins = await fetch_coingecko(session)
        CACHE_FILE.write_text(json.dumps({"ts": time.time(), "pool": POOL_SIZE, "coins": coins}))
        return coins
    except Exception as e:
        if cached:
            log.warning("CoinGecko gagal (%s) -> pakai cache lama", e)
            return cached["coins"]
        raise


def filter_alts(coins: list[dict]) -> list[dict]:
    out = []
    for c in coins:
        sym = (c.get("symbol") or "").lower()
        name = (c.get("name") or "").lower()
        if sym in EXCLUDE_SYMBOLS or any(k in name for k in EXCLUDE_NAME_KEYWORDS):
            continue
        if not c.get("current_price"):
            continue
        out.append(c)
    return out


class DoHResolver(AbstractResolver):
    """Resolver aiohttp via DNS-over-HTTPS. Kalau DoH gagal, jatuh ke DNS sistem."""

    def __init__(self, urls: list[str]):
        self.urls = urls
        self.cache: dict[str, tuple[float, list[str]]] = {}
        self._session: aiohttp.ClientSession | None = None
        self._fallback: AbstractResolver | None = None

    async def _query(self, host: str) -> list[str]:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(trust_env=False)
        last: Exception | None = None
        for url in self.urls:
            try:
                async with self._session.get(url, params={"name": host, "type": "A"},
                                             headers={"accept": "application/dns-json"},
                                             timeout=aiohttp.ClientTimeout(total=10)) as r:
                    data = await r.json(content_type=None)
                ips = [a["data"] for a in data.get("Answer", []) if a.get("type") == 1]
                if ips:
                    return ips
                last = OSError(f"{url}: gak ada A record untuk {host}")
            except Exception as e:
                last = e
        raise OSError(f"DoH gagal untuk {host}: {last}")

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET) -> list[dict]:
        hit = self.cache.get(host)
        if hit and hit[0] > time.time():
            ips = hit[1]
        else:
            try:
                ips = await self._query(host)
                self.cache[host] = (time.time() + 300, ips)
            except OSError as e:
                log.debug("%s -> pakai DNS sistem", e)
                if self._fallback is None:
                    self._fallback = aiohttp.ThreadedResolver()
                return await self._fallback.resolve(host, port, family)
        return [{"hostname": host, "host": ip, "port": port, "family": socket.AF_INET,
                 "proto": 0, "flags": socket.AI_NUMERICHOST} for ip in ips]

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
        if self._fallback is not None:
            await self._fallback.close()
            self._fallback = None


DOH: DoHResolver | None = DoHResolver(DOH_URLS) if DOH_URLS else None


def make_exchange(name: str) -> ccxt.Exchange | None:
    """Instance ccxt yang cuma load market SPOT.
    Default ccxt juga narik futures/options/daftar currency, jadi satu endpoint yang gak bisa
    diakses (diblokir ISP/region) bikin seluruh exchange kelihatan 'gagal' padahal spot-nya bisa."""
    cls = getattr(ccxt, name, None)
    if cls is None:
        return None
    cfg: dict = {"enableRateLimit": True, "timeout": EXCHANGE_TIMEOUT_MS,
                 "options": {"defaultType": "spot"}}
    if EXCHANGE_PROXY:
        cfg["httpsProxy"] = EXCHANGE_PROXY
        cfg["httpProxy"] = EXCHANGE_PROXY
    ex = cls(cfg)
    if DOH is not None and not EXCHANGE_PROXY:        # kalau pakai proxy, DNS diurus proxy
        ex.session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(resolver=DOH, family=socket.AF_INET, enable_cleanup_closed=True),
            trust_env=False)                          # ccxt memakai session ini dan menutupnya sendiri
    ex.has["fetchCurrencies"] = False                 # gak butuh daftar currency
    fm = ex.options.get("fetchMarkets")
    if isinstance(fm, dict):
        types = fm.get("types")
        if isinstance(types, list):                   # binance, bybit, bitget, kucoin, gate, okx
            fm["types"] = ["spot"]
        elif isinstance(types, dict):                 # htx, mexc: {'spot': True, 'linear': True, ...}
            for k in list(types):
                types[k] = (k == "spot")
    elif isinstance(fm, list):                        # ccxt versi lama
        ex.options["fetchMarkets"] = ["spot"]
    if name in ("mexc", "lbank") and hasattr(ex, "fetch_spot_markets"):
        ex.fetch_markets = ex.fetch_spot_markets      # selalu narik swap/perp kalau gak di-override
    return ex


async def open_book(name: str) -> Book | None:
    ex = make_exchange(name)
    if ex is None:
        log.warning("Exchange '%s' gak dikenal ccxt -> skip", name)
        return None
    tickers = None
    last_err: Exception | None = None
    for attempt in range(LOAD_RETRIES + 1):
        try:
            await ex.load_markets()
            tickers = await ex.fetch_tickers()
            break
        except ccxt.NetworkError as e:               # timeout / koneksi putus -> coba lagi
            last_err = e
            if attempt < LOAD_RETRIES:
                log.info("%s timeout/koneksi gagal (percobaan %d/%d), coba lagi...",
                         name, attempt + 1, LOAD_RETRIES + 1)
                await asyncio.sleep(2)
        except Exception as e:                       # error lain (mis. API berubah) -> gak usah diulang
            last_err = e
            break
    if tickers is None:
        log.warning("%s gagal dimuat -> skip | %s: %s", name, type(last_err).__name__, str(last_err)[:300])
        await ex.close()
        return None
    bases: dict = {}
    for m in ex.markets.values():
        if not m.get("spot") or m.get("quote") != "USDT" or m.get("active") is False:
            continue
        last = (tickers.get(m["symbol"]) or {}).get("last")
        if last:
            bases.setdefault(m["base"].upper(), (m["symbol"], float(last)))
    log.info("%s OK: %d pair spot USDT", name, len(bases))
    return Book(name, ex, bases)


def pick_market(coin: dict, books: list[Book]) -> tuple[str, str] | None:
    """Cari exchange pertama yang listing coin ini. Harga dicek vs CoinGecko biar gak salah
    token (banyak ticker kembar di micro cap)."""
    sym = coin["symbol"].upper()
    price = float(coin["current_price"])
    for b in books:
        for base, scale in ((sym, 1), ("1000" + sym, 1000), ("1M" + sym, 1_000_000)):
            hit = b.bases.get(base)
            if not hit:
                continue
            pair, last = hit
            if 0.6 <= (last / scale) / price <= 1.6:
                return b.name, pair
    return None


# ----------------------------------------------------------------------------
# TELEGRAM
# ----------------------------------------------------------------------------
SUBS: dict[str, dict] = {}   # chat_id (str) -> {"name", "username", "since"}


def load_subs() -> None:
    SUBS.clear()
    try:
        data = json.loads(SUBS_FILE.read_text())
        if isinstance(data, dict):
            SUBS.update({str(k): v for k, v in data.items() if isinstance(v, dict)})
    except FileNotFoundError:
        pass
    except Exception as e:
        log.warning("Gagal baca %s: %s", SUBS_FILE.name, e)


def save_subs() -> None:
    try:
        tmp = SUBS_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(SUBS, ensure_ascii=False, indent=1))
        tmp.replace(SUBS_FILE)
    except Exception as e:
        log.warning("Gagal simpan %s: %s", SUBS_FILE.name, e)


def recipients() -> list[str]:
    """Owner (TELEGRAM_CHAT_ID di .env) + semua pelanggan, tanpa duplikat."""
    out: list[str] = []
    for cid in [*TG_CHAT_IDS, *SUBS]:
        if cid not in out:
            out.append(cid)
    return out


def tg_url(method: str) -> str:
    return f"{TG_API_BASE}/bot{TG_TOKEN}/{method}"


async def tg_send(session: aiohttp.ClientSession, text: str, chat_ids: list[str] | None = None) -> bool:
    """Kirim ke chat_ids (default: owner di .env). True kalau minimal satu terkirim."""
    if DRY_RUN:
        print("-" * 50)
        print(html.unescape(re.sub(r"<[^>]+>", "", text)))
        return True
    ok_any = False
    targets = TG_CHAT_IDS if chat_ids is None else chat_ids
    for chat in targets:
        payload = {"chat_id": chat, "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True}
        for attempt in range(3):
            try:
                async with session.post(tg_url("sendMessage"), json=payload,
                                        timeout=aiohttp.ClientTimeout(total=20)) as r:
                    data = await r.json()
                    if r.status == 200:
                        ok_any = True
                        break
                    if r.status == 429:
                        await asyncio.sleep(data.get("parameters", {}).get("retry_after", 3) + 1)
                        continue
                    desc = str(data.get("description"))
                    log.error("Telegram %s (chat %s): %s", r.status, chat, desc)
                    # pelanggan yang blokir bot / keluar dari grup -> hapus dari daftar
                    if chat in SUBS and (r.status == 403 or (r.status == 400 and "chat not found" in desc.lower())):
                        SUBS.pop(chat, None)
                        save_subs()
                        log.info("Pelanggan %s dihapus (bot diblokir / chat gak ada). Total: %d", chat, len(SUBS))
                    break
            except Exception as e:
                log.warning("Telegram error: %s", e)
                await asyncio.sleep(2)
        if len(targets) > 1:
            await asyncio.sleep(0.05)                 # jaga di bawah batas kirim Telegram (~30 pesan/detik)
    return ok_any


def welcome_text() -> str:
    return ("✅ Kamu sudah terdaftar.\n\n"
            f"Kamu bakal dapat alert tiap candle 4H close kalau ada altcoin (top {TOP_N}) yang bullish "
            f"engulfing + EMA {EMA_FAST} cross up EMA {EMA_SLOW} + naik kenceng (gain dan volume spike).\n\n"
            "Ketik /stop kapan aja buat berhenti.\n\n"
            "⚠️ Ini cuma sinyal teknikal otomatis, bukan saran finansial. Risiko ditanggung sendiri.")


async def handle_update(session: aiohttp.ClientSession, upd: dict) -> None:
    """Proses satu pesan masuk: /start (daftar) dan /stop (berhenti)."""
    msg = upd.get("message")
    if not isinstance(msg, dict) or not isinstance(msg.get("text"), str):
        return
    chat = msg.get("chat") or {}
    if "id" not in chat:
        return
    cid = str(chat["id"])
    private = chat.get("type") == "private"
    words = msg["text"].strip().split()
    cmd = words[0].split("@")[0].lower() if words else ""      # "/start@NamaBot" -> "/start"
    frm = msg.get("from") or {}
    name = " ".join(x for x in (frm.get("first_name"), frm.get("last_name")) if x) or chat.get("title") or cid
    uname = frm.get("username") or chat.get("username") or ""
    is_owner = cid in TG_CHAT_IDS

    async def reply(text: str) -> None:
        await tg_send(session, text, [cid])

    if cmd == "/start":
        if is_owner:
            await reply(f"Kamu admin (ID ada di .env), jadi otomatis terima alert. Pelanggan terdaftar: {len(SUBS)}.")
        elif cid in SUBS:
            await reply("Kamu sudah terdaftar. Ketik /stop kalau mau berhenti.")
        elif len(SUBS) >= MAX_SUBSCRIBERS:
            await reply("Maaf, kuota pelanggan lagi penuh.")
        else:
            SUBS[cid] = {"name": name, "username": uname, "since": int(time.time())}
            save_subs()
            log.info("Pelanggan baru: %s (%s) id %s. Total: %d", name, uname, cid, len(SUBS))
            await reply(welcome_text())
            who = html.escape(name) + (f" (@{html.escape(uname)})" if uname else "")
            await tg_send(session, f"👤 Pelanggan baru: <b>{who}</b> · id <code>{cid}</code> · total {len(SUBS)}")
    elif cmd == "/stop":
        if is_owner:
            await reply("Kamu admin (ID ada di .env), jadi alert tetap jalan. Hapus ID-mu dari "
                        "TELEGRAM_CHAT_ID di .env kalau mau berhenti.")
        elif cid in SUBS:
            SUBS.pop(cid, None)
            save_subs()
            log.info("Pelanggan berhenti: %s id %s. Total: %d", name, cid, len(SUBS))
            await reply("🛑 Kamu sudah berhenti. Ketik /start kalau mau aktif lagi.")
            who = html.escape(name) + (f" (@{html.escape(uname)})" if uname else "")
            await tg_send(session, f"👋 Pelanggan berhenti: <b>{who}</b> · id <code>{cid}</code> · total {len(SUBS)}")
        else:
            await reply("Kamu belum terdaftar. Ketik /start buat mulai terima alert.")
    elif private:                                    # di grup, pesan biasa diabaikan
        await reply("Perintah: /start (mulai terima alert) dan /stop (berhenti).")


async def tg_poll_loop(session: aiohttp.ClientSession) -> None:
    """Baca pesan masuk lewat long polling, jalan bareng scanner."""
    offset = None
    while True:
        try:
            params: dict = {"timeout": 30, "allowed_updates": json.dumps(["message"])}
            if offset is not None:
                params["offset"] = offset
            async with session.get(tg_url("getUpdates"), params=params,
                                   timeout=aiohttp.ClientTimeout(total=45)) as r:
                status = r.status
                data = await r.json()
            if status != 200 or not data.get("ok"):
                if status == 409:
                    log.error("Telegram 409: %s | Token ini dipakai proses lain yang juga membaca pesan masuk "
                              "(mis. bot lain dengan token yang sama). Pakai token sendiri dari @BotFather.",
                              data.get("description"))
                    await asyncio.sleep(60)
                else:
                    log.warning("getUpdates %s: %s", status, data.get("description"))
                    await asyncio.sleep(10)
                continue
            for upd in data.get("result", []):
                offset = upd["update_id"] + 1
                try:
                    await handle_update(session, upd)
                except Exception:
                    log.exception("Gagal proses pesan Telegram")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Polling Telegram error: %s", e)
            await asyncio.sleep(5)


def fmt_price(p: float) -> str:
    if p >= 100:
        return f"{p:,.2f}"
    if p >= 1:
        return f"{p:.4f}"
    return f"{p:.{max(4, 3 - int(math.floor(math.log10(p))))}f}"


def fmt_usd(x: float) -> str:
    for unit, div in (("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if x >= div:
            return f"${x / div:.2f}{unit}"
    return f"${x:,.0f}"


def build_message(t: Target, s: dict) -> str:
    if s["gain"] >= 15 or s["vol_x"] >= 8:
        tier = "🔥🔥 MEGA PUMP"
    elif s["gain"] >= 8:
        tier = "🔥 PUMP KENCANG"
    else:
        tier = "🚀 BREAKOUT"
    close_dt = datetime.fromtimestamp((s["open_ts"] + PERIOD_MS) / 1000, WIB)
    tv = (f"https://www.tradingview.com/chart/?symbol="
          f"{TV_EXCHANGE.get(t.exchange, t.exchange.upper())}:{t.pair.replace('/', '')}")
    cg = f"https://www.coingecko.com/en/coins/{t.coin_id}"
    lines = [
        f"{tier} | <b>{html.escape(t.base)}/USDT</b>",
        f"Bullish Engulfing 4H · close {close_dt:%d %b %H:%M} WIB",
        "",
        f"💰 Close: <code>{fmt_price(s['close'])}</code> (<b>+{s['gain']:.1f}%</b> candle)",
        f"📊 Volume: <b>{s['vol_x']:.1f}x</b> rata-rata {LOOKBACK} candle ({fmt_usd(s['qvol'])})",
        f"📏 Body: {s['body_x']:.1f}x rata-rata",
        f"📐 EMA {EMA_FAST} cross up EMA {EMA_SLOW} ({fmt_price(s['ema_fast'])} > {fmt_price(s['ema_slow'])})",
    ]
    if s["chg24"] is not None:
        lines.append(f"📈 24h: {s['chg24']:+.1f}%")
    rank = f"#{t.rank}" if t.rank else "-"
    lines += [
        f"🏷 Rank MC {rank} · MCap {fmt_usd(t.mcap)} · {html.escape(t.name)}",
        f"🏦 {t.exchange.capitalize()} ({html.escape(t.pair)})",
        "",
        f'<a href="{tv}">TradingView</a> · <a href="{cg}">CoinGecko</a>',
    ]
    return "\n".join(lines)


# ----------------------------------------------------------------------------
# DEDUP
# ----------------------------------------------------------------------------
def load_sent() -> dict:
    try:
        data = json.loads(SENT_FILE.read_text())
    except Exception:
        return {}
    cutoff = time.time() - 7 * 86400
    return {k: v for k, v in data.items() if v > cutoff}


def save_sent(data: dict) -> None:
    try:
        SENT_FILE.write_text(json.dumps(data))
    except Exception as e:
        log.warning("Gagal simpan %s: %s", SENT_FILE.name, e)


# ----------------------------------------------------------------------------
# SCANNER
# ----------------------------------------------------------------------------
class Scanner:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.books: dict[str, Book] = {}
        self.targets: list[Target] = []
        self.universe_ts = 0.0

    async def close(self) -> None:
        for b in self.books.values():
            try:
                await b.ex.close()
            except Exception:
                pass
        self.books = {}
        if DOH is not None:
            await DOH.close()

    async def ensure_universe(self) -> None:
        if self.targets and time.time() - self.universe_ts < UNIVERSE_TTL_H * 3600:
            return
        await self.close()
        opened = await asyncio.gather(*(open_book(n) for n in EXCHANGES))
        books = [b for b in opened if b]
        if len(books) < len(EXCHANGES):
            log.warning("Cuma %d dari %d exchange yang kebaca. Kalau ISP lo blokir: jalankan "
                        "'python pump_scanner.py --check-exchanges', ganti DNS (1.1.1.1 / 8.8.8.8), "
                        "atau isi EXCHANGE_PROXY di .env", len(books), len(EXCHANGES))
        if not books:
            raise RuntimeError("Gak ada exchange yang bisa diakses. Cek koneksi/VPN atau ubah EXCHANGES di .env")
        self.books = {b.name: b for b in books}

        coins = filter_alts(await get_top_coins(self.session))
        targets, missing, seen = [], [], set()
        for c in coins:
            if len(targets) >= TOP_N:                 # sudah cukup TOP_N coin yang benar-benar listing
                break
            hit = pick_market(c, books)
            if not hit:
                missing.append(c["symbol"].upper())
                continue
            if hit in seen:                           # ticker kembar -> jangan scan pair yang sama dua kali
                continue
            seen.add(hit)
            targets.append(Target(c["id"], c["symbol"].upper(), c["name"], c.get("market_cap_rank"),
                                  c.get("market_cap") or 0, hit[0], hit[1]))
        self.targets = targets
        self.universe_ts = time.time()
        per_ex: dict[str, int] = {}
        for t in targets:
            per_ex[t.exchange] = per_ex.get(t.exchange, 0) + 1
        log.info("Universe: %d coin dipantau (target %d, dicek %d kandidat) %s",
                 len(targets), TOP_N, len(targets) + len(missing), per_ex)
        if len(targets) < TOP_N:
            log.warning("Baru %d dari %d. Naikkan POOL_BUFFER di .env kalau mau cari lebih dalam.",
                        len(targets), TOP_N)
        if missing:
            log.info("Gak ada di exchange manapun (%d): %s", len(missing), ", ".join(missing[:40]))

    async def scan_symbol(self, sem: asyncio.Semaphore, t: Target, target_open: int) -> dict | None:
        ex = self.books[t.exchange].ex
        raw = None
        async with sem:
            for attempt in range(3):
                try:
                    raw = await ex.fetch_ohlcv(t.pair, "4h", limit=max(FETCH_LIMIT, LOOKBACK + 12))
                    break
                except ccxt.NetworkError:
                    await asyncio.sleep(2 * (attempt + 1))
                except Exception as e:
                    log.debug("%s %s: %s", t.exchange, t.pair, e)
                    return None
        return analyze(raw, target_open) if raw else None

    async def run_scan(self) -> None:
        await self.ensure_universe()
        t0 = time.time()
        target_open = (int(t0 * 1000) // PERIOD_MS) * PERIOD_MS - PERIOD_MS
        label = datetime.fromtimestamp((target_open + PERIOD_MS) / 1000, WIB)
        log.info("Scan %d coin | candle 4H close %s WIB", len(self.targets), f"{label:%d %b %H:%M}")

        sem = asyncio.Semaphore(CONCURRENCY)
        results = await asyncio.gather(*(self.scan_symbol(sem, t, target_open) for t in self.targets))
        found = [(t, s) for t, s in zip(self.targets, results) if s]

        sent = load_sent()
        new = [(t, s) for t, s in found if f"{t.exchange}:{t.pair}:{s['open_ts']}" not in sent]
        new.sort(key=lambda x: x[1]["gain"], reverse=True)
        log.info("Selesai %.0fs | sinyal: %d (baru: %d)", time.time() - t0, len(found), len(new))

        for t, s in new[:MAX_ALERTS_PER_SCAN]:
            if await tg_send(self.session, build_message(t, s), recipients()) and not DRY_RUN:
                sent[f"{t.exchange}:{t.pair}:{s['open_ts']}"] = time.time()
            await asyncio.sleep(0.4)

        extra = new[MAX_ALERTS_PER_SCAN:]
        if extra:
            txt = "➕ Sinyal lain: " + ", ".join(f"{t.base} (+{s['gain']:.1f}%)" for t, s in extra[:40])
            if await tg_send(self.session, txt, recipients()) and not DRY_RUN:
                for t, s in extra:
                    sent[f"{t.exchange}:{t.pair}:{s['open_ts']}"] = time.time()
        if not DRY_RUN:
            save_sent(sent)

    async def loop(self) -> None:
        last_boundary = -1
        while True:
            now = time.time()
            boundary = int(now // PERIOD_S) * PERIOD_S
            run_at = boundary + CLOSE_DELAY_SEC
            # scan kalau candle baru close (maks 20 menit lalu, biar gak alert basi pas bot baru start)
            if boundary != last_boundary and now - boundary < 20 * 60:
                if now < run_at:
                    await asyncio.sleep(run_at - now)
                last_boundary = boundary
                try:
                    await self.run_scan()
                except Exception:
                    log.exception("Scan error")
            else:
                nxt = boundary + PERIOD_S + CLOSE_DELAY_SEC
                log.info("Scan berikutnya: %s WIB", f"{datetime.fromtimestamp(nxt, WIB):%d %b %H:%M:%S}")
                await asyncio.sleep(max(1, nxt - time.time()))


# ----------------------------------------------------------------------------
# MAIN
# ----------------------------------------------------------------------------
PROBES = {
    "binance": "https://api.binance.com/api/v3/ping",
    "bybit": "https://api.bybit.com/v5/market/time",
    "bitget": "https://api.bitget.com/api/v2/public/time",
    "mexc": "https://api.mexc.com/api/v3/ping",
    "kucoin": "https://api.kucoin.com/api/v1/timestamp",
    "gate": "https://api.gateio.ws/api/v4/spot/time",
    "okx": "https://www.okx.com/api/v5/public/time",
    "htx": "https://api.huobi.pro/v1/common/timestamp",
    "lbank": "https://api.lbkex.com/v2/timestamp.do",
    "bitrue": "https://openapi.bitrue.com/api/v1/ping",
}


async def check_exchanges(session: aiohttp.ClientSession) -> None:
    """Diagnostik: tes koneksi mentah + load market spot tiap exchange."""
    use_doh = DOH is not None and not EXCHANGE_PROXY
    print(f"Cek koneksi exchange (proxy: {EXCHANGE_PROXY or 'tidak ada'}, "
          f"DNS-over-HTTPS: {'aktif' if use_doh else 'mati'})\n")
    probe_session = session
    if use_doh:
        probe_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(resolver=DOH, family=socket.AF_INET), trust_env=False)
    for name in EXCHANGES:
        url = PROBES.get(name)
        if url:
            t0 = time.time()
            try:
                async with probe_session.get(url, proxy=EXCHANGE_PROXY or None,
                                       timeout=aiohttp.ClientTimeout(total=EXCHANGE_TIMEOUT_MS / 1000)) as r:
                    await r.read()
                    note = " (kemungkinan diblokir region/ISP)" if r.status in (403, 451) else ""
                    print(f"[{name}] probe HTTP {r.status} dalam {time.time() - t0:.1f}s{note}")
            except Exception as e:
                print(f"[{name}] probe GAGAL: {type(e).__name__}: {str(e)[:150]}")
        book = await open_book(name)
        if book:
            print(f"[{name}] OK: {len(book.bases)} pair spot USDT")
            await book.ex.close()
        else:
            print(f"[{name}] market spot GAGAL dimuat (detail di baris WARNING)")
        print()
    if probe_session is not session:
        await probe_session.close()
    if DOH is not None:
        await DOH.close()


async def main() -> None:
    global DRY_RUN
    ap = argparse.ArgumentParser(description="Pump scanner 4H bullish engulfing -> Telegram")
    ap.add_argument("--once", action="store_true", help="scan candle 4H terakhir sekali lalu keluar")
    ap.add_argument("--dry-run", action="store_true", help="print ke terminal, gak kirim Telegram")
    ap.add_argument("--test-telegram", action="store_true", help="kirim pesan tes ke Telegram")
    ap.add_argument("--check-exchanges", action="store_true",
                    help="tes koneksi ke tiap exchange (diagnostik), gak butuh Telegram")
    args = ap.parse_args()
    DRY_RUN = args.dry_run
    load_subs()

    if not (DRY_RUN or args.check_exchanges) and (not TG_TOKEN or not TG_CHAT_IDS):
        sys.exit("Isi TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID di file .env dulu (lihat .env.example)")

    async with aiohttp.ClientSession() as session:
        if args.check_exchanges:
            await check_exchanges(session)
            return
        if args.test_telegram:
            ok = await tg_send(session, "✅ Pump scanner terhubung ke Telegram.")
            log.info("Tes Telegram: %s", "berhasil" if ok else "GAGAL, cek token/chat id")
            return
        sc = Scanner(session)
        try:
            await sc.ensure_universe()
            if args.once:
                await sc.run_scan()
            else:
                await tg_send(session, f"✅ Pump scanner aktif · {len(sc.targets)} alts dipantau · TF 4H "
                                       f"· filter: gain ≥{MIN_GAIN_PCT:g}%, vol ≥{MIN_VOL_SPIKE:g}x, "
                                       f"EMA{EMA_FAST}/{EMA_SLOW} cross up · pelanggan: {len(SUBS)}")
                poller = asyncio.create_task(tg_poll_loop(session)) if SUBSCRIBE_ENABLED else None
                try:
                    await sc.loop()
                finally:
                    if poller:
                        poller.cancel()
                        await asyncio.gather(poller, return_exceptions=True)
        finally:
            await sc.close()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass