import asyncio
import time
import json
import os
import math
import re
from datetime import datetime
from typing import Dict, Any, Optional, List

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse, JSONResponse, StreamingResponse
from fastapi.templating import Jinja2Templates
import httpx

from bot.config import settings, CONFIG_PATH, fak_merged, fak_normalize
import bot.data as data
import bot.ws_data as ws_data
import bot.chainlink as chainlink
import bot.indicators as indicators
import bot.engines as engines
import bot.utils as utils
from bot.clob_trader import clob_trader, is_maintenance_error, MAINTENANCE_BACKOFF_S
from bot import polybolt
from bot import auth as bot_auth
from urllib.parse import parse_qs as _parse_qs
from fastapi.responses import RedirectResponse as _RedirectResponse

STATE_PATH = "state_data.json"
SIGNALS_PATH = os.path.join("logs", "signals.csv")
TELEGRAM_SUBS_PATH = "telegram_subscribers.json"

# ── WebSocket broadcast clients for real-time live PnL & dashboard ────────────
_ws_clients = set()

# ── Event-driven early entries & wakeups ───────────────────────────────────────
MIN_EVAL_INTERVAL_S = 0.005  # 5ms floor (~200 evals/s max) for zero-delay live entry
CTX_MAX_AGE_S = 4.0
POLY_WS_MAX_AGE_MS = 10000
MARK_CAPTURE_WINDOW_MS = 15_000

_market_event = asyncio.Event()
_loop_wake = asyncio.Event()
_entry_lock = asyncio.Lock()
_trade_lock = asyncio.Lock()
_in_flight_markets = set()
_BG_FUTURES = set()
_last_eval_ts = 0.0

def _wake_entry(data_payload=None):
    _market_event.set()

# ── Redemption state ──────────────────────────────────────────────────────────

# ── Global state ───────────────────────────────────────────────────────────────
state = {
    "latest_data": {},
    "last_update_ts": 0,
    "trading_mode": settings.MODE,
    "paper_balance": settings.PAPER_BALANCE_USD,
    "live_balance": 0.0,
    "precomputed_live_stake": 0.0,
    "balance_alert_sent_at": 0.0,
    "active_trades": [],
    "trade_history": [],
    "logs": [],
    "log_seq": 0,
    "last_trade_side": None,
    "last_balance_refresh": 0,
    # Trading is OFF until user presses Start.
    "running": False,
    "market_opens": {},
    "last_window_start": None,
    "last_seen_price": None,
    # Capital extractor
    "withdraw_state": "idle",  # "idle" | "in_progress" | "cooldown"
    "last_withdrawal": None,
    "withdraw_flat_since": None,
    "withdraw_submitted_at": None,
    "withdraw_locked_market": None,
    # Telegram
    "telegram_subscribers": [],
    # Event-driven execution
    "trade_ctx": None,
    "event_exec": None,
    # Exchange maintenance tracking (status page + order-rejection backoff)
    "maintenance_until": 0.0,
    "maintenance_error": None,
    "status_page_maintenance": {
        "active": False,
        "name": None,
        "url": "https://status.polymarket.com",
        "eta_ts": None,
        "checked_at": 0.0,
    },
    # Redeem tracking
}

POLYMARKET_STATUS_SUMMARY_URL = "https://status.polymarket.com/api/v2/summary.json"
MAINTENANCE_POLL_INTERVAL_S = 30.0

def _active_balance() -> float:
    if (state.get("trading_mode") or "paper").lower() == "live":
        return float(state.get("live_balance") or 0.0)
    return float(state.get("paper_balance") or 0.0)

def _maintenance_remaining_s() -> float:
    until = float(state.get("maintenance_until") or 0.0)
    if until <= 0.0:
        return 0.0
    rem = until - time.time()
    if rem <= 0.0:
        state["maintenance_until"] = 0.0
        state["maintenance_error"] = None
        if not (state.get("status_page_maintenance") or {}).get("active"):
            log_message("POLYMARKET MAINTENANCE backoff elapsed — resuming live entry checks")
        return 0.0
    return rem

def _is_in_maintenance() -> bool:
    sp = state.get("status_page_maintenance") or {}
    if sp.get("active"):
        return True
    return _maintenance_remaining_s() > 0.0

def log_message(msg: str):
    timestamp = datetime.now().strftime("%H:%M:%S")
    formatted = f"[{timestamp}] {msg}"
    print(formatted)
    state["logs"].append(formatted)
    state["log_seq"] = state.get("log_seq", 0) + 1
    if len(state["logs"]) > 100:
        state["logs"].pop(0)

clob_trader.set_log_hook(log_message)

def save_state():
    try:
        data_to_save = {
            "paper_balance": state["paper_balance"],
            "active_trades": state["active_trades"],
            "trade_history": state["trade_history"],
            "last_trade_side": state["last_trade_side"],
            "last_withdrawal": state.get("last_withdrawal"),
        }
        tmp_state = STATE_PATH + ".tmp"
        with open(tmp_state, "w") as f:
            json.dump(data_to_save, f, indent=2)
        os.replace(tmp_state, STATE_PATH)

        cfg_file = CONFIG_PATH if os.path.exists(CONFIG_PATH) else "config.json"
        if os.path.exists(cfg_file):
            with open(cfg_file, "r") as f:
                cfg = json.load(f)
            cfg["paper_balance_usd"] = state["paper_balance"]
            tmp_cfg = cfg_file + ".tmp"
            with open(tmp_cfg, "w") as f:
                json.dump(cfg, f, indent=2)
            os.replace(tmp_cfg, cfg_file)
    except Exception as e:
        print(f"Error saving state: {e}")

def load_state():
    try:
        load_telegram_subscribers()
        if os.path.exists(STATE_PATH):
            with open(STATE_PATH, "r") as f:
                loaded = json.load(f)
                state["paper_balance"] = loaded.get("paper_balance", settings.PAPER_BALANCE_USD)
                state["active_trades"] = loaded.get("active_trades", [])
                state["trade_history"] = loaded.get("trade_history", [])
                state["last_trade_side"] = loaded.get("last_trade_side")
                state["last_withdrawal"] = loaded.get("last_withdrawal")
                log_message(f"State loaded from {STATE_PATH}")
    except Exception as e:
        print(f"Error loading state: {e}")

# ── Telegram notifications & poller ───────────────────────────────────────────
def load_telegram_subscribers() -> List[int]:
    try:
        if os.path.exists(TELEGRAM_SUBS_PATH):
            with open(TELEGRAM_SUBS_PATH, "r") as f:
                subs = json.load(f)
                if isinstance(subs, list):
                    state["telegram_subscribers"] = [int(s) for s in subs]
                    return state["telegram_subscribers"]
    except Exception as e:
        print(f"Error loading telegram subscribers: {e}")
    return []

def save_telegram_subscribers():
    try:
        with open(TELEGRAM_SUBS_PATH, "w") as f:
            json.dump(state["telegram_subscribers"], f, indent=2)
    except Exception as e:
        print(f"Error saving telegram subscribers: {e}")

def add_telegram_subscriber(chat_id: int):
    if chat_id not in state["telegram_subscribers"]:
        state["telegram_subscribers"].append(chat_id)
        save_telegram_subscribers()

def remove_telegram_subscriber(chat_id: int):
    if chat_id in state["telegram_subscribers"]:
        state["telegram_subscribers"].remove(chat_id)
        save_telegram_subscribers()

async def send_telegram(text: str):
    if not settings.TELEGRAM_ENABLED or not settings.TELEGRAM_BOT_TOKEN:
        return
    subs = state["telegram_subscribers"]
    if not subs:
        return
    url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/sendMessage"
    proxy = ws_data.get_proxy_url_for(url)
    for chat_id in subs:
        try:
            async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
                await client.post(url, json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"})
        except Exception as e:
            print(f"Failed to send telegram to {chat_id}: {e}")

async def send_telegram_to(chat_id: int, text: str):
    if not settings.TELEGRAM_BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/sendMessage"
    proxy = ws_data.get_proxy_url_for(url)
    try:
        async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
            await client.post(url, json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"})
    except Exception as e:
        print(f"Failed to send telegram to {chat_id}: {e}")

async def telegram_poller():
    offset = 0
    while True:
        if not settings.TELEGRAM_ENABLED or not settings.TELEGRAM_BOT_TOKEN:
            await asyncio.sleep(5)
            continue
        try:
            url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/getUpdates"
            proxy = ws_data.get_proxy_url_for(url)
            async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=10.0) as client:
                resp = await client.get(url, params={"offset": offset, "timeout": 5})
                if resp.status_code == 200:
                    data_updates = resp.json().get("result", [])
                    for update in data_updates:
                        offset = max(offset, update.get("update_id", 0) + 1)
                        msg = update.get("message", {})
                        chat = msg.get("chat", {})
                        chat_id = chat.get("id")
                        text = (msg.get("text") or "").strip()
                        if not chat_id or not text:
                            continue
                        
                        cmd = text.split()[0].lower()
                        if cmd == "/start":
                            add_telegram_subscriber(chat_id)
                            await send_telegram_to(chat_id, f"🤖 *Subscribed to {settings.CANDLE_WINDOW_MINUTES}m Polymarket Bot alerts!* Use /status or /balance to check current status.")
                        elif cmd == "/stop":
                            remove_telegram_subscriber(chat_id)
                            await send_telegram_to(chat_id, "👋 *Unsubscribed from alerts.*")
                        elif cmd == "/status":
                            mode = state["trading_mode"].upper()
                            running = "🟢 RUNNING" if state["running"] else "🔴 STOPPED"
                            bal = _active_balance()
                            active_cnt = len(state["active_trades"])
                            msg_txt = f"📊 *Bot Status*\n• Status: {running}\n• Mode: {mode}\n• Balance: `${bal:.2f}`\n• Active Trades: `{active_cnt}`"
                            await send_telegram_to(chat_id, msg_txt)
                        elif cmd == "/balance":
                            bal = _active_balance()
                            funder = await asyncio.to_thread(clob_trader.get_funder) or "N/A"
                            await send_telegram_to(chat_id, f"💰 *Current Balance*\n• Balance: `${bal:.2f}`\n• Wallet: `{funder}`")
                        elif cmd == "/help":
                            await send_telegram_to(chat_id, "ℹ️ *Commands*\n/start - Subscribe\n/stop - Unsubscribe\n/status - Bot status\n/balance - Wallet balance")
        except Exception:
            pass
        await asyncio.sleep(2)

def _maintenance_snapshot() -> Dict[str, Any]:
    sp = state.get("status_page_maintenance") or {}
    if sp.get("active"):
        eta_ts = sp.get("eta_ts")
        rem_s = max(0, int(math.ceil(eta_ts - time.time()))) if eta_ts else 0
        eta_min = max(1, int(math.ceil(rem_s / 60.0))) if rem_s > 0 else None
        return {
            "active": True,
            "source": "status_page",
            "name": sp.get("name") or "Scheduled Maintenance",
            "message": sp.get("name") or "Polymarket exchange is in maintenance mode",
            "remaining_s": rem_s,
            "eta_minutes": eta_min,
            "url": sp.get("url") or "https://status.polymarket.com",
        }
    rem = _maintenance_remaining_s()
    if rem > 0:
        return {
            "active": True,
            "source": "order_rejected",
            "name": "Polymarket Exchange Maintenance",
            "message": state.get("maintenance_error") or "Polymarket exchange is in maintenance mode",
            "remaining_s": int(math.ceil(rem)),
            "eta_minutes": None,
            "url": "https://status.polymarket.com",
        }
    return {
        "active": False,
        "source": None,
        "name": None,
        "message": None,
        "remaining_s": 0,
        "eta_minutes": None,
        "url": "https://status.polymarket.com",
    }

async def check_polymarket_maintenance() -> bool:
    """Ping Polymarket's status summary API so maintenance mode is detected immediately
    (on startup and while idle), not only after a live order is rejected."""
    sp_prev = bool((state.get("status_page_maintenance") or {}).get("active"))
    try:
        proxy = ws_data.get_proxy_url_for(POLYMARKET_STATUS_SUMMARY_URL)
        async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=6.0) as client:
            resp = await client.get(POLYMARKET_STATUS_SUMMARY_URL)
            if resp.status_code != 200:
                return sp_prev
            payload = resp.json()
    except Exception:
        return sp_prev

    page_status = str((payload.get("page") or {}).get("status") or "").upper()
    active_list = [
        m for m in (payload.get("activeMaintenances") or [])
        if isinstance(m, dict) and str(m.get("status") or "").upper() == "INPROGRESS"
    ]
    is_maint = bool(active_list) or ("MAINTENANCE" in page_status)

    if is_maint:
        item = active_list[0] if active_list else {}
        name = str(item.get("name") or "Polymarket Exchange Maintenance")
        url = str(item.get("url") or "https://status.polymarket.com")
        eta_ts = None
        start_str = item.get("start")
        dur_min = item.get("duration")
        if start_str and dur_min:
            try:
                start_ts = datetime.fromisoformat(str(start_str).replace("Z", "+00:00")).timestamp()
                eta_ts = start_ts + float(dur_min) * 60.0
            except Exception:
                eta_ts = None
        state["status_page_maintenance"] = {
            "active": True,
            "name": name,
            "url": url,
            "eta_ts": eta_ts,
            "checked_at": time.time(),
        }
        if not sp_prev:
            eta_txt = ""
            if eta_ts and eta_ts > time.time():
                eta_txt = f" (est. ~{max(1, int(math.ceil((eta_ts - time.time()) / 60.0)))}m left)"
            log_message(f"POLYMARKET MAINTENANCE DETECTED (status page): {name}{eta_txt}")
            await broadcast_state()
        return True
    else:
        state["status_page_maintenance"] = {
            "active": False,
            "name": None,
            "url": "https://status.polymarket.com",
            "eta_ts": None,
            "checked_at": time.time(),
        }
        if sp_prev:
            log_message("POLYMARKET MAINTENANCE ENDED (status page) — exchange operational")
            await broadcast_state()
        return False

async def maintenance_monitor():
    """Background loop that checks Polymarket's status page on startup and every 30s."""
    while True:
        try:
            await check_polymarket_maintenance()
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        await asyncio.sleep(MAINTENANCE_POLL_INTERVAL_S)

# ── Live PnL and State WebSocket broadcast ────────────────────────────────────
async def broadcast_state():
    if not _ws_clients:
        return
    ts = state["latest_data"].get("trading_state") if isinstance(state.get("latest_data"), dict) else None
    if isinstance(ts, dict):
        ts["mode"] = state["trading_mode"]
        ts["balance"] = _active_balance()
        ts["candle_window_minutes"] = settings.CANDLE_WINDOW_MINUTES
        ts["maintenance"] = _maintenance_snapshot()
    msg = json.dumps({
        "type": "state_update",
        "data": state["latest_data"],
        "logs": state["logs"][-20:],
        "log_seq": state["log_seq"],
    })
    dead = set()
    for ws in list(_ws_clients):
        try:
            await ws.send_text(msg)
        except Exception:
            dead.add(ws)
    for ws in dead:
        _ws_clients.discard(ws)

# ── Background task streams ───────────────────────────────────────────────────
def get_ws_symbol_filter(symbol: str) -> str:
    s = symbol.upper()
    if s.endswith("USDT"):
        return s[:-4].lower()
    return s.lower()

binance_stream = ws_data.BinanceTradeStream(symbol=settings.SYMBOL, on_update=_wake_entry)
basis_tracker = indicators.BasisTracker(halflife_s=30.0)
binance_kline_1m = ws_data.BinanceKlineStream(symbol=settings.SYMBOL, interval="1m", limit=240)
binance_kline_5m = ws_data.BinanceKlineStream(symbol=settings.SYMBOL, interval="5m", limit=200)

def _on_poly_chainlink_tick(data_payload=None):
    if not isinstance(data_payload, dict):
        return
    w_ms = int(settings.CANDLE_WINDOW_MINUTES * 60_000)
    start = int(time.time() * 1000) // w_ms * w_ms
    win = state.get("market_opens", {}).get(start)
    if (win is None or win.get("chainlink") is None) and float(data_payload.get("updatedAt") or 0) >= start:
        _loop_wake.set()

polymarket_ws_stream = ws_data.PolymarketChainlinkStream(
    ws_url=settings.POLYMARKET_LIVE_DATA_WS_URL,
    symbol_includes=get_ws_symbol_filter(settings.SYMBOL),
    on_update=_on_poly_chainlink_tick
)
polymarket_clob_ws = ws_data.PolymarketClobMarketStream(on_update=_wake_entry)
chainlink_ws_stream = ws_data.ChainlinkPriceStream(aggregator=settings.get_aggregator(settings.SYMBOL))

# ── PATCH: price stream (config.json "price_stream"; bot/polybolt.py) ─────────────────────────
# Polymarket's own reference prices over its price socket: the live Chainlink price and the 60-second
# average (TWAP) the 5-minute markets are decided on. Uses the CLOB API credentials derived from
# settings.PRIVATE_KEY (hex private key or 12/24-word seed phrase) in BOTH Paper Mode and Live Mode.
def _ps_creds():
    """The CLOB API credentials derived from the private key / seed phrase, for the PolyBolt socket login.
    Works in Paper Mode as well as Live Mode. None without a key."""
    if not settings.PRIVATE_KEY:
        return None
    return clob_trader.get_polybolt_creds()


def _ps_on_live(ts: float, price: float) -> None:
    pass


def _ps_on_twap(ts: float, price: float) -> None:
    """When the 60-second TWAP average for the current window's opening arrives, wake update_loop
    immediately so the Price to Beat (polymarket_twap) is marked right away."""
    if not _ps_use("prices"):
        return
    w_ms = int(settings.CANDLE_WINDOW_MINUTES * 60_000)
    start_ms = int(time.time() * 1000) // w_ms * w_ms
    start_s = start_ms / 1000.0
    if start_s - 1e-6 <= ts <= start_s + _ps_tol():
        _loop_wake.set()
        _market_event.set()


polybolt_feed = polybolt.PolyBolt(
    get_creds=_ps_creds,
    enabled=lambda: polybolt.on(settings.PRICE_STREAM),
    log=lambda m: log_message(m),
    symbol=polybolt.symbol_for(settings.SYMBOL),
    proxy=ws_data.get_proxy_url_for(polybolt.URL) or None,
    on_live=_ps_on_live,
    on_twap=_ps_on_twap,
)
_ps_noted: set = set()            # window starts whose price-to-beat line is in the log
_ps_lag_said = [0.0]              # when the "stamped behind this computer's clock" line was last logged


def _ps_use(what: str) -> bool:
    return polybolt.use(settings.PRICE_STREAM, what)


def _ps_tol() -> float:
    return float((settings.PRICE_STREAM or {}).get("pick_tolerance_s") or 2.0)


def _ps_live_as_poly_ws(poly_ws: Dict[str, Any]) -> Dict[str, Any]:
    """update_loop: with "prices" on, Polymarket's live Chainlink price from the price socket, in the shape of
    the old Polymarket feed's last price — while it arrived within POLY_WS_MAX_AGE_MS. Uses local receipt time
    (live_at) for freshness so small PC clock skew (e.g. 2-3s) doesn't falsely reject live PolyBolt ticks."""
    if not _ps_use("prices"):
        return poly_ws
    live = polybolt_feed.live(POLY_WS_MAX_AGE_MS / 1000.0)
    if not live:
        return poly_ws
    behind_ms = (time.time() - live[0]) * 1000.0
    if behind_ms > 15000.0:
        if time.time() - _ps_lag_said[0] > 600:
            _ps_lag_said[0] = time.time()
            log_message(f"PRICE STREAM: its live price is stamped {behind_ms / 1000.0:.1f}s behind this computer's clock — "
                        "check PC clock sync (still using received feed while fresh)")
    recv_ms = (polybolt_feed.live_at or time.time()) * 1000.0
    return {"price": live[1], "updatedAt": live[0] * 1000.0, "receivedAt": recv_ms}


def _ps_strike(start_ms: int, strike_open: Optional[float], strike_source: str):
    """update_loop: the window's strike. With "prices" on and Polymarket's 60-second average for the window's
    start published: that average, which is the price to beat. Else the bot's own, as before."""
    if not _ps_use("prices"):
        return strike_open, strike_source
    ptb = polybolt_feed.twap_at(start_ms / 1000.0, _ps_tol())
    return (ptb, "polymarket_twap") if ptb is not None else (strike_open, strike_source)


def _ps_window_note(start_ms: int, window_ms: int, own_strike: Optional[float]) -> None:
    """update_loop: one log line per window once Polymarket's average for its start is in: the window's price
    to beat next to the bot's own strike, and how the window before it closed on these numbers."""
    if start_ms in _ps_noted or not polybolt.on(settings.PRICE_STREAM):
        return
    pt = polybolt_feed.twap_point_at(start_ms / 1000.0, _ps_tol())
    if pt is None or (own_strike is None and time.time() * 1000 - start_ms < MARK_CAPTURE_WINDOW_MS):
        return
    if len(_ps_noted) > 200:
        _ps_noted.clear()
    _ps_noted.add(start_ms)
    avg, late = pt[1], pt[0] - start_ms / 1000.0
    label = datetime.fromtimestamp(start_ms / 1000).strftime('%H:%M')
    text = (f"PRICE STREAM: Polymarket's 60-second average at {label}" + (f" (stamped {late:.1f}s after it)" if late >= 0.05 else "")
            + f" is {avg:,.2f}: the {label} window's price to beat.")
    if own_strike and abs(own_strike - avg) >= 0.005:
        gap = own_strike - avg
        text += f" The bot's own strike: {own_strike:,.2f} (${abs(gap):,.2f} {'higher' if gap >= 0 else 'lower'})."
    before = polybolt_feed.twap_at((start_ms - window_ms) / 1000.0, _ps_tol())
    if before is not None:
        prev = datetime.fromtimestamp((start_ms - window_ms) / 1000).strftime('%H:%M')
        text += (f" On these numbers the {prev} window closed {'UP' if avg >= before else 'DOWN'}: "
                 f"${abs(avg - before):,.2f} {'above' if avg >= before else 'below'} its price to beat {before:,.2f}.")
    log_message(text)


def _ps_settle_call(trade: Dict[str, Any]):
    """update_trades: (winner, closing average, opening average) on Polymarket's own 60-second averages, with
    "settle" on and both published; None otherwise (the bot then compares its own two prices, as before)."""
    start, end = trade.get("window_start_ms"), trade.get("end_ts")
    if not _ps_use("settle") or not start or not end:
        return None
    start, end = float(start) / 1000.0, float(end)
    dur = end - start
    if not (240 <= dur <= 360 or 840 <= dur <= 960 or abs(dur - settings.CANDLE_WINDOW_MINUTES * 60) <= 2.0):
        return None          # not one whole window: left to the bot's own rule
    opened = polybolt_feed.twap_at(start, _ps_tol())
    closed = polybolt_feed.twap_at(end, _ps_tol())
    if opened is None or closed is None:
        return None
    return ("UP" if closed >= opened else "DOWN"), closed, opened

def get_candle_window_timing(window_minutes: int) -> Dict[str, float]:
    now_ms = time.time() * 1000
    window_ms = window_minutes * 60_000
    start_ms = (now_ms // window_ms) * window_ms
    end_ms = start_ms + window_ms
    elapsed_ms = now_ms - start_ms
    remaining_ms = end_ms - now_ms
    return {
        "startMs": start_ms,
        "endMs": end_ms,
        "elapsedMs": elapsed_ms,
        "remainingMs": remaining_ms,
        "elapsedMinutes": elapsed_ms / 60_000,
        "remainingMinutes": remaining_ms / 60_000
    }

_cached_market = None
_cached_market_ts = 0.0
_cached_market_series = ""
_cached_markets_by_tf: Dict[int, Dict[str, Any]] = {}
_other_tf_strikes: Dict[int, float] = {}
_other_tf_snap_cache: Dict[str, Any] = {"ts": 0.0, "tf": None, "snap": {"ok": False}}


def _series_for_tf(tf: int) -> str:
    """Map current series/symbol to the matching 5m or 15m Polymarket series ID."""
    sym = (settings.SYMBOL or "BTCUSDT").upper()
    asset = sym.replace("USDT", "").replace("USD", "").lower()
    series_15m_to_5m = {
        "10192": "10684",  # BTC
        "10212": "10683",  # ETH
        "10191": "10683",  # ETH
        "10423": "10686",  # SOL
        "10422": "10685",  # XRP
        "11330": "11326",  # BNB
        "11328": "11325",  # DOGE
        "11329": "11327",  # HYPE
        "12518": "12517",  # ZEC
    }
    series_5m_to_15m = {v: k for k, v in series_15m_to_5m.items()}
    asset_defaults_15m = {
        "btc": "10192", "eth": "10212", "sol": "10423", "xrp": "10422",
        "bnb": "11330", "doge": "11328", "hype": "11329", "zec": "12518",
    }
    cur_sid = str(settings.POLYMARKET_SERIES_ID or "")
    if tf == 5:
        if cur_sid in series_15m_to_5m:
            return series_15m_to_5m[cur_sid]
        if cur_sid in series_5m_to_15m:
            return cur_sid
        return series_15m_to_5m.get(asset_defaults_15m.get(asset, "10192"), "10684")
    else:
        if cur_sid in series_5m_to_15m:
            return series_5m_to_15m[cur_sid]
        if cur_sid in series_15m_to_5m:
            return cur_sid
        return asset_defaults_15m.get(asset, "10192")


async def get_active_market(force: bool = False, series_id: Optional[str] = None,
                            window_minutes: Optional[int] = None) -> Optional[Dict[str, Any]]:
    global _cached_market, _cached_market_ts, _cached_market_series
    now = time.time()
    cwm = int(window_minutes or settings.CANDLE_WINDOW_MINUTES or 5)
    is_other = series_id is not None and str(series_id) != str(settings.POLYMARKET_SERIES_ID)
    curr_target = str(series_id) if series_id is not None else (settings.POLYMARKET_SLUG or settings.POLYMARKET_SERIES_ID)
    ttl = 20.0 if cwm <= 5 else 30.0
    buf = 10.0 if cwm <= 5 else 15.0

    if is_other:
        entry = _cached_markets_by_tf.get(cwm)
        if not force and entry and entry.get("target") == curr_target and entry.get("market"):
            end_date = entry["market"].get("endDate")
            if end_date:
                try:
                    end_ts = datetime.fromisoformat(end_date.replace('Z', '+00:00')).timestamp()
                    if end_ts > now + buf and (now - entry.get("ts", 0)) < ttl:
                        return entry["market"]
                except Exception:
                    pass
    elif not force and _cached_market and _cached_market_series == curr_target:
        end_date = _cached_market.get("endDate")
        if end_date:
            try:
                end_ts = datetime.fromisoformat(end_date.replace('Z', '+00:00')).timestamp()
                if end_ts > now + buf and (now - _cached_market_ts) < ttl:
                    return _cached_market
            except Exception:
                pass
        elif (now - _cached_market_ts) < ttl:
            return _cached_market

    market = None
    try:
        if settings.POLYMARKET_SLUG and not is_other:
            market = await data.fetch_market_by_slug(settings.POLYMARKET_SLUG)
        elif settings.POLYMARKET_AUTO_SELECT_LATEST:
            events = await data.fetch_live_events_by_series_id(curr_target)
            markets = data.flatten_event_markets(events)
            now_ms = now * 1000
            live_markets = [
                m for m in markets
                if m.get("endDate") and datetime.fromisoformat(m["endDate"].replace('Z', '+00:00')).timestamp() * 1000 > now_ms
            ]
            if live_markets:
                live_markets.sort(key=lambda x: x["endDate"])
                market = live_markets[0]
    except Exception as e:
        print(f"Warning: Market discovery error: {e}")

    if is_other:
        if market:
            _cached_markets_by_tf[cwm] = {"market": market, "ts": now, "target": curr_target}
        return (_cached_markets_by_tf.get(cwm) or {}).get("market")

    if market:
        _cached_market = market
        _cached_market_ts = now
        _cached_market_series = curr_target
    return _cached_market


async def fetch_view_only_snapshot(other_tf: int) -> Dict[str, Any]:
    """Lightweight cached snapshot for the non-active timeframe (view-only inspection on dashboard)."""
    now = time.time()
    if _other_tf_snap_cache.get("tf") == other_tf and (now - float(_other_tf_snap_cache.get("ts") or 0.0)) < 2.5:
        return _other_tf_snap_cache["snap"]
    sid = _series_for_tf(other_tf)
    market = await get_active_market(series_id=sid, window_minutes=other_tf)
    if not market:
        snap = {"ok": False, "reason": "market_not_found"}
        _other_tf_snap_cache.update(ts=now, tf=other_tf, snap=snap)
        return snap
    outcomes = market.get("outcomes", [])
    if isinstance(outcomes, str):
        outcomes = json.loads(outcomes)
    clob_token_ids = market.get("clobTokenIds", [])
    if isinstance(clob_token_ids, str):
        clob_token_ids = json.loads(clob_token_ids)
    outcome_prices = market.get("outcomePrices", [])
    if isinstance(outcome_prices, str):
        outcome_prices = json.loads(outcome_prices)
    up_tid = down_tid = None
    for i, outcome in enumerate(outcomes):
        tid = clob_token_ids[i] if i < len(clob_token_ids) else None
        if not tid:
            continue
        if outcome.lower() == settings.POLYMARKET_UP_LABEL.lower():
            up_tid = tid
        elif outcome.lower() == settings.POLYMARKET_DOWN_LABEL.lower():
            down_tid = tid
    up_buy = down_buy = None
    if up_tid and down_tid:
        try:
            up_buy, down_buy = await asyncio.gather(
                data.fetch_clob_price(up_tid, "buy"),
                data.fetch_clob_price(down_tid, "buy"),
                return_exceptions=True,
            )
            if isinstance(up_buy, Exception): up_buy = None
            if isinstance(down_buy, Exception): down_buy = None
        except Exception:
            pass
    up_idx = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_UP_LABEL.lower()), -1)
    dn_idx = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_DOWN_LABEL.lower()), -1)
    if up_buy is None and 0 <= up_idx < len(outcome_prices):
        try: up_buy = float(outcome_prices[up_idx])
        except Exception: pass
    if down_buy is None and 0 <= dn_idx < len(outcome_prices):
        try: down_buy = float(outcome_prices[dn_idx])
        except Exception: pass
    snap = {"ok": True, "market": market, "prices": {"up": up_buy, "down": down_buy}, "book_source": "rest"}
    _other_tf_snap_cache.update(ts=now, tf=other_tf, snap=snap)
    return snap

async def fetch_polymarket_snapshot() -> Dict[str, Any]:
    market = await get_active_market()
    if not market:
        return {"ok": False, "reason": "market_not_found"}

    outcomes = market.get("outcomes", [])
    if isinstance(outcomes, str):
        outcomes = json.loads(outcomes)

    clob_token_ids = market.get("clobTokenIds", [])
    if isinstance(clob_token_ids, str):
        clob_token_ids = json.loads(clob_token_ids)

    outcome_prices = market.get("outcomePrices", [])
    if isinstance(outcome_prices, str):
        outcome_prices = json.loads(outcome_prices)

    up_token_id = None
    down_token_id = None

    for i, outcome in enumerate(outcomes):
        token_id = clob_token_ids[i] if i < len(clob_token_ids) else None
        if not token_id: continue
        if outcome.lower() == settings.POLYMARKET_UP_LABEL.lower():
            up_token_id = token_id
        elif outcome.lower() == settings.POLYMARKET_DOWN_LABEL.lower():
            down_token_id = token_id

    up_index = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_UP_LABEL.lower()), -1)
    down_index = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_DOWN_LABEL.lower()), -1)

    gamma_yes = float(outcome_prices[up_index]) if up_index >= 0 and up_index < len(outcome_prices) else None
    gamma_no = float(outcome_prices[down_index]) if down_index >= 0 and down_index < len(outcome_prices) else None

    if not up_token_id or not down_token_id:
        return {"ok": False, "reason": "missing_token_ids"}

    # Update active tokens in the WebSocket stream
    polymarket_clob_ws.update_assets([up_token_id, down_token_id])
    # Pre-warm token metadata in CLOB client so live order signing has 0 network round trips
    if settings.PRIVATE_KEY:
        if up_token_id:
            clob_trader.warm_token(up_token_id)
        if down_token_id:
            clob_trader.warm_token(down_token_id)

    up_ws = polymarket_clob_ws.get_token_market(up_token_id)
    down_ws = polymarket_clob_ws.get_token_market(down_token_id)

    # Use WS best_ask if available, else fallback to REST
    up_buy = up_ws.get("best_ask")
    down_buy = down_ws.get("best_ask")

    if up_buy is None or down_buy is None:
        try:
            up_rest_price, down_rest_price = await asyncio.gather(
                data.fetch_clob_price(up_token_id, "buy") if up_buy is None else asyncio.sleep(0, result=up_buy),
                data.fetch_clob_price(down_token_id, "buy") if down_buy is None else asyncio.sleep(0, result=down_buy)
            )
            if up_buy is None: up_buy = up_rest_price
            if down_buy is None: down_buy = down_rest_price
        except Exception:
            pass

    # Build orderbook summaries using WS orderbooks if available, fallback to REST
    up_book_summary = None
    down_book_summary = None

    if up_ws.get("bids") or up_ws.get("asks"):
        up_book_summary = data.summarize_order_book(up_ws)
    if down_ws.get("bids") or down_ws.get("asks"):
        down_book_summary = data.summarize_order_book(down_ws)

    if not up_book_summary or not down_book_summary:
        try:
            up_book, down_book = await asyncio.gather(
                data.fetch_order_book(up_token_id) if not up_book_summary else asyncio.sleep(0, result={}),
                data.fetch_order_book(down_token_id) if not down_book_summary else asyncio.sleep(0, result={})
            )
            if not up_book_summary: up_book_summary = data.summarize_order_book(up_book)
            if not down_book_summary: down_book_summary = data.summarize_order_book(down_book)
        except Exception:
            if not up_book_summary:
                up_book_summary = {"bestBid": None, "bestAsk": up_buy, "spread": None, "bidLiquidity": None, "askLiquidity": None}
            if not down_book_summary:
                down_book_summary = {"bestBid": None, "bestAsk": down_buy, "spread": None, "bidLiquidity": None, "askLiquidity": None}

    # Track whether the book data came from WS or REST
    book_source = "ws" if ((up_ws.get("bids") or up_ws.get("asks")) and (down_ws.get("bids") or down_ws.get("asks"))) else "rest"

    # Smooth out prices with previous valid state ONLY for the same market ID (never across window rollover)
    mkt_id = str(market.get("id") or "")
    same_mkt = bool(mkt_id and state.get("last_poly_market_id") == mkt_id)
    if mkt_id and not same_mkt:
        state["last_poly_market_id"] = mkt_id
        state["last_poly_up"] = None
        state["last_poly_down"] = None

    final_up = up_buy if up_buy is not None else gamma_yes
    final_down = down_buy if down_buy is not None else gamma_no
    if final_up is not None:
        state["last_poly_up"] = final_up
    elif same_mkt:
        final_up = state.get("last_poly_up")

    if final_down is not None:
        state["last_poly_down"] = final_down
    elif same_mkt:
        final_down = state.get("last_poly_down")

    return {
        "ok": True,
        "market": market,
        "prices": {
            "up": final_up,
            "down": final_down
        },
        "token_ids": {
            "up": up_token_id,
            "down": down_token_id
        },
        "orderbook": {
            "up": up_book_summary,
            "down": down_book_summary
        },
        "book_source": book_source
    }

async def execute_trade(decision: Dict[str, Any], market_prices: Dict[str, Any], market: Dict[str, Any], strike_open: Optional[float], token_ids: Dict[str, Any], orderbook: Optional[Dict[str, Any]] = None,
                        strike_source: str = "chainlink_ws", window_start_ms: Optional[int] = None,
                        open_reason: str = "ev_entry"):
    if decision["action"] != "ENTER":
        return decision.get("reason", "no_trade")

    cur_mkt_id = str(market.get("id"))
    async with _trade_lock:
        # CONSTRAINT: Only one position per market window — do NOT block entering a new window while an old one is resolving
        if cur_mkt_id in _in_flight_markets or any(str(t.get("market_id")) == cur_mkt_id for t in state["active_trades"]):
            return "slot_busy"

        if state["withdraw_state"] == "in_progress":
            return "withdraw_in_progress"

        if state["trading_mode"] == "live" and _is_in_maintenance():
            return "exchange_maintenance"

        if strike_open is None:
            return "no_strike"

        side = decision["side"]
        price = market_prices["up"] if side == "UP" else market_prices["down"]
        if price is None:
            return "no_price"

        balance = _active_balance()
        risk_type = (settings.RISK_TYPE or "percent").lower()
        if risk_type == "fixed":
            amount_to_risk = float(settings.RISK_VALUE)
        else:
            amount_to_risk = (float(settings.RISK_VALUE) / 100.0) * balance

        if amount_to_risk <= 0:
            return "stake_zero"

        ob = (orderbook or {}).get("up" if side == "UP" else "down") or {}
        ask_liq_shares = ob.get("askLiquidity")
        if ask_liq_shares is not None and price > 0:
            ask_liq_usd = ask_liq_shares * price
            if ask_liq_usd < settings.MIN_BOOK_LIQUIDITY_USD:
                log_message(f"Skip {side}: thin book (${ask_liq_usd:.2f} ask liquidity)")
                return "thin_book"
            amount_to_risk = min(amount_to_risk, ask_liq_usd)

        if balance < amount_to_risk or amount_to_risk <= 0:
            print(f"Insufficient balance ({balance}) or invalid risk amount ({amount_to_risk})")
            return "insufficient_balance"

        end_date_str = market.get("endDate")
        end_ts = 0
        if end_date_str:
            try:
                end_ts = datetime.fromisoformat(end_date_str.replace('Z', '+00:00')).timestamp()
            except Exception:
                pass
        if not end_ts:
            end_ts = time.time() + settings.CANDLE_WINDOW_MINUTES * 60

        token_id = token_ids.get("up") if side == "UP" else token_ids.get("down")
        trade = {
            "trade_id": f"{cur_mkt_id}_{int(time.time() * 1000)}",
            "market_id": market["id"],
            "market_slug": market.get("slug"),
            "side": side,
            "token_id": token_id,
            "entry_price": price,
            "amount": amount_to_risk,
            "shares": amount_to_risk / price,
            "entry_time": datetime.now().isoformat(),
            "status": "OPEN",
            "settlement_price": None,
            "profit_loss": None,
            "strike_price": strike_open,
            "strike_source": strike_source,
            "window_start_ms": int(window_start_ms) if window_start_ms is not None else None,
            "open_reason": open_reason,
            "close_price": None,
            "end_ts": end_ts,
            "mode": state["trading_mode"],
        }

        if state["trading_mode"] == "paper":
            state["paper_balance"] -= amount_to_risk
            state["active_trades"].append(trade)
            state["last_trade_side"] = side
            save_state()

            msg = f"Executed PAPER trade: {side} @ {price:.4f} for {market.get('slug')} (Amount: ${amount_to_risk:.2f})"
            log_message(msg)
            await send_telegram(f"🟢 *PAPER Trade Entered*\n• Side: `{side}`\n• Price: `{price:.4f}`\n• Stake: `${amount_to_risk:.2f}`\n• Market: `{market.get('slug')}`")
            return "entered"

        if not token_id:
            log_message(f"LIVE trade aborted: missing token_id for side {side}")
            return "missing_token_id"

        # ── Direct LIVE path: reserve slot under lock, then sign & fire immediately (0 awaits before wire) ──
        trade["live_status"] = "FILLING"
        trade["live_attempts"] = 0
        state["precomputed_live_stake"] = round(amount_to_risk, 2)

        _in_flight_markets.add(cur_mkt_id)
        state["active_trades"].append(trade)
        state["last_trade_side"] = side

    # Lock released: execute_live_fak runs synchronously right into rust_clob.post_order_async() with ZERO delay
    try:
        await clob_trader.execute_live_fak(
            trade,
            evaluated_price=price,
            state=state,
            log=log_message,
            save=save_state,
            broadcast=broadcast_state,
            telegram=send_telegram,
            ws_client=polymarket_clob_ws,
        )
    finally:
        if trade.get("live_status") != "FILLED" or float(trade.get("live_shares") or 0.0) <= 0:
            if trade in state["active_trades"]:
                state["active_trades"] = [t for t in state["active_trades"] if t is not trade]
                await asyncio.to_thread(save_state)
                await broadcast_state()
        _in_flight_markets.discard(cur_mkt_id)
    return "entered" if trade.get("live_status") == "FILLED" else "live_order_failed"

async def maybe_flip_position(decision: Dict[str, Any], poly_snapshot: Dict[str, Any], time_left_min: Optional[float]):
    if not settings.FLIP_ENABLED:
        return
    if decision.get("action") != "ENTER" or not state["active_trades"]:
        return

    new_side = decision["side"]
    new_prob = decision.get("prob", 0) or 0
    if new_prob < settings.FLIP_MIN_CONVICTION:
        return
    if time_left_min is not None and time_left_min < settings.FLIP_MIN_MINUTES_LEFT:
        return

    market = poly_snapshot["market"]
    prices = poly_snapshot["prices"]
    token_ids = poly_snapshot.get("token_ids", {})
    orderbook = poly_snapshot.get("orderbook", {})

    cur_trades = [t for t in state["active_trades"] if str(t.get("market_id")) == str(market.get("id"))]
    if not cur_trades:
        return
    trade = cur_trades[0]
    if trade["side"] == new_side:
        return

    held_key = "up" if trade["side"] == "UP" else "down"
    ob = orderbook.get(held_key) or {}
    exit_price = ob.get("bestBid") or prices.get(held_key)
    if not exit_price or exit_price <= 0:
        log_message(f"FLIP aborted: no exit price for {trade['side']}")
        return

    if state["trading_mode"] == "live":
        token_id = token_ids.get(held_key)
        result = await asyncio.to_thread(clob_trader.place_market_sell, token_id, trade["shares"], exit_price)
        if not result.get("ok"):
            if is_maintenance_error(result.get("error")):
                state["maintenance_until"] = time.time() + MAINTENANCE_BACKOFF_S
                state["maintenance_error"] = "Polymarket exchange is in maintenance mode"
                log_message(f"POLYMARKET MAINTENANCE during flip sell — backing off for {int(MAINTENANCE_BACKOFF_S)}s")
            else:
                log_message(f"FLIP sell FAILED ({trade['side']}): {result.get('error')} — position kept")
            return
        if result.get("fill_price"):
            exit_price = float(result["fill_price"])
        trade["exit_order_id"] = result.get("order_id")
    else:
        state["paper_balance"] += trade["shares"] * exit_price

    trade["status"] = "CLOSED"
    trade["exit_time"] = datetime.now().isoformat()
    trade["exit_reason"] = "flip"
    trade["resolution"] = "flip_exit"
    trade["settlement_price_at_expiry"] = exit_price
    trade["open_price"] = trade.get("strike_price")
    trade["close_price"] = state.get("last_seen_price")
    trade["profit_loss"] = (trade["shares"] * exit_price) - trade["amount"]
    state["trade_history"].append(_archive(trade))
    state["active_trades"] = [t for t in state["active_trades"] if t is not trade]
    state["last_trade_side"] = None
    save_state()
    log_message(f"FLIP: closed {trade['side']} @ {exit_price:.2f} (P/L ${trade['profit_loss']:.2f}); opening {new_side}")
    return new_side

def mark_window_open(start_ms: int, window_ms: int, current_price: Optional[float],
                      spot_price: Optional[float], price_source: Optional[str],
                      price_is_fresh: bool = True) -> Dict[str, Any]:
    opens = state["market_opens"]
    prev_ws = state.get("last_window_start")

    # On rollover, freeze the PRIOR window's close
    if prev_ws is not None and prev_ws != start_ms and prev_ws in opens:
        if opens[prev_ws].get("close") is None and state.get("last_seen_price"):
            opens[prev_ws]["close"] = state["last_seen_price"]
    if current_price:
        state["last_seen_price"] = current_price

    observed_prev = prev_ws is not None and abs((start_ms - window_ms) - prev_ws) < 2000
    if start_ms not in opens:
        opens[start_ms] = {"chainlink": None, "binance": None,
                           "close": None, "genuine": observed_prev}
        for k in list(opens.keys()):
            if k < start_ms - 4 * window_ms:
                del opens[k]

    win = opens[start_ms]
    since_start = time.time() * 1000 - start_ms
    if (win["chainlink"] is None and current_price and price_is_fresh
            and 0 <= since_start < MARK_CAPTURE_WINDOW_MS):
        win["chainlink"] = current_price
        win["binance"] = spot_price
        win["genuine"] = True
        log_message(f"Window open marked @ eventStartTime: Chainlink {current_price:.2f} "
                    f"({price_source}) / Binance {spot_price if spot_price else '-'}")
    elif win["chainlink"] is None and since_start >= MARK_CAPTURE_WINDOW_MS:
        if not win.get("skip_logged"):
            win["skip_logged"] = True
            log_message(f"Window open not captured (started late mid-window): No strike @ eventStartTime — skipping trading this window")
    state["last_window_start"] = start_ms
    return win

async def _redeem_win(trade: Dict[str, Any], market: Optional[Dict[str, Any]],
                      up_index: int, down_index: int, winning_index: int):
    condition_id = (market or {}).get("conditionId") or (market or {}).get("condition_id")
    if not condition_id:
        trade["redeem"] = {"ok": False, "error": "missing_condition_id"}
        log_message(f"REDEEM skipped for {trade['market_slug']}: no conditionId on the market")
        return

    amounts = [0.0, 0.0]
    idx = up_index if winning_index == up_index else down_index
    if 0 <= idx < len(amounts):
        amounts[idx] = float(trade.get("shares") or 0.0)

    neg_risk = bool((market or {}).get("negRisk") or (market or {}).get("neg_risk") or False)
    try:
        res = await asyncio.to_thread(clob_trader.redeem, condition_id, amounts, neg_risk)
    except Exception as e:
        res = {"ok": False, "error": f"{type(e).__name__}: {e}"}

    trade["redeem"] = res
    if res.get("ok"):
        log_message(f"REDEEM ok for {trade['market_slug']}: {amounts[idx]:.2f} shares (tx {res.get('tx')})")
    else:
        log_message(f"REDEEM FAILED for {trade['market_slug']}: {res.get('error')} "
                    f"— redeem manually via dashboard to free the capital")

def _archive(trade: Dict[str, Any]) -> Dict[str, Any]:
    for k in ("_market", "_market_closed", "order_response"):
        trade.pop(k, None)
    return trade

async def update_trades(current_prices: Dict[str, Any]):
    # Snapshot pattern to prevent mid-pass mutations from dropping concurrent trades
    active_snapshot = list(state["active_trades"])
    settled_trades = []
    trades_changed = False
    now_ts = time.time()

    cur_price = current_prices.get("chainlink") or current_prices.get("spot")
    SETTLEMENT_GRACE_SECONDS = 180 if settings.CANDLE_WINDOW_MINUTES <= 5 else 300

    for trade in active_snapshot:
        if cur_price:
            trade["last_price"] = cur_price

        end_ts = trade.get("end_ts", 0)
        if not end_ts:
            try:
                end_ts = datetime.fromisoformat(trade["entry_time"]).timestamp() + settings.CANDLE_WINDOW_MINUTES * 60
            except Exception:
                end_ts = now_ts
        expired = now_ts >= end_ts
        trade["awaiting_resolution"] = expired

        if expired and trade.get("close_price") is None:
            frozen_close = cur_price or trade.get("last_price")
            if frozen_close:
                trade["close_price"] = frozen_close

        market = trade.get("_market")
        poll_every = 3.0 if expired else 30.0
        if trade.get("last_api_check", 0) < now_ts - poll_every:
            try:
                fetched = await data.fetch_market_by_slug(trade["market_slug"])
            except Exception:
                fetched = None
            trade["last_api_check"] = now_ts
            if fetched is not None:
                market = fetched
                trade["_market"] = fetched
                trade["_market_closed"] = bool(fetched.get("closed"))
        market_closed = trade.get("_market_closed", False)
        if market_closed:
            trade["awaiting_resolution"] = True

        if not expired and not market_closed:
            trade["awaiting_resolution"] = False
            continue

        outcomes = []
        outcome_prices = []
        if market:
            outcomes = market.get("outcomes", [])
            if isinstance(outcomes, str): outcomes = json.loads(outcomes)
            outcome_prices = market.get("outcomePrices", [])
            if isinstance(outcome_prices, str): outcome_prices = json.loads(outcome_prices)
        if not outcomes:
            outcomes = [settings.POLYMARKET_UP_LABEL, settings.POLYMARKET_DOWN_LABEL]

        up_index = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_UP_LABEL.lower()), 0)
        down_index = next((i for i, x in enumerate(outcomes) if x.lower() == settings.POLYMARKET_DOWN_LABEL.lower()), 1)

        winning_index = -1
        resolution = None
        for i, p in enumerate(outcome_prices):
            try:
                if float(p) > 0.9:
                    winning_index = i
                    resolution = "polymarket_settled"
                    break
            except Exception:
                pass

        strike = trade.get("strike_price")
        settlement_price = (trade.get("close_price") or trade.get("settlement_price_at_expiry")
                            or trade.get("last_price") or cur_price)
        _pt = _ps_settle_call(trade)             # PATCH: price stream — Polymarket's own two 60s TWAP averages (open & close)
        if _pt:
            strike, settlement_price = _pt[2], _pt[1]
            trade["strike_price"] = strike
            trade["open_price"] = strike
            trade["settlement_price_at_expiry"] = trade["close_price"] = settlement_price
            trade["settle_feed"] = "polymarket_twap"

        if winning_index == -1 and (expired or market_closed):
            if trade.get("expired_at") is None:
                trade["expired_at"] = now_ts
            waited = now_ts - trade["expired_at"]

            if not _pt and waited < settings.AUTHORITATIVE_SETTLE_WAIT_S:
                continue

            if _pt:
                winning_index = up_index if _pt[0] == "UP" else down_index
                resolution = "close_vs_open"
                trade["settle_wait_s"] = round(waited, 1)
                log_message(f"SETTLEMENT for {trade['market_slug']}: "
                            f"resolved locally on Polymarket's 60-second averages (close {settlement_price:.2f} vs open {strike:.2f} => {_pt[0]})")
            elif strike and settlement_price:
                trade["settlement_price_at_expiry"] = settlement_price
                winning_index = up_index if settlement_price > strike else down_index
                resolution = "close_vs_open"
                trade["settle_wait_s"] = round(waited, 1)
                log_message(f"SETTLEMENT FALLBACK for {trade['market_slug']}: Polymarket resolution unavailable after {waited:.0f}s — resolved locally via {resolution} ({settlement_price:.2f} vs strike {strike:.2f})")

        if winning_index == -1:
            first_seen = trade.get("unresolved_since")
            if first_seen is None:
                trade["unresolved_since"] = now_ts
                continue
            if now_ts - first_seen < SETTLEMENT_GRACE_SECONDS:
                continue
            trade["status"] = "VOID"
            trade["exit_reason"] = "void"
            trade["exit_time"] = datetime.now().isoformat()
            trade["profit_loss"] = 0.0
            if trade.get("mode", "paper") == "paper":
                state["paper_balance"] += trade["amount"]
            state["trade_history"].append(_archive(trade))
            settled_trades.append(trade)
            trades_changed = True
            log_message(f"VOID: Trade for {trade['market_slug']} unresolved past grace; stake refunded (paper).")
            continue

        won = ((trade["side"] == "UP" and winning_index == up_index) or
               (trade["side"] == "DOWN" and winning_index == down_index))

        open_px = strike
        close_px = trade.get("close_price") or settlement_price
        trade["open_price"] = open_px
        trade["close_price"] = close_px
        trade["resolution"] = resolution or "unknown"
        if open_px and close_px:
            move_side = "UP" if close_px > open_px else "DOWN"
            dir_txt = f"open {open_px:.2f} -> close {close_px:.2f} ({move_side} by {abs(close_px - open_px):.2f})"
        else:
            dir_txt = f"open {open_px} -> close {close_px}"

        if won:
            payout = trade["shares"] * 1.0
            if trade.get("mode", "paper") == "paper":
                state["paper_balance"] += payout
            trade["profit_loss"] = payout - trade["amount"]
            log_message(f"WIN: {trade['side']} on {trade['market_slug']}: {dir_txt} "
                        f"[{trade['resolution']}]. Profit: ${trade['profit_loss']:.2f}")
            await send_telegram(f"🏆 *WIN: {trade['side']}*\n• Profit: `+${trade['profit_loss']:.2f}`\n• Details: {dir_txt}\n• Market: `{trade['market_slug']}`")
            if trade.get("mode") == "live":
                await _redeem_win(trade, market, up_index, down_index, winning_index)
        else:
            trade["profit_loss"] = -trade["amount"]
            log_message(f"LOSS: {trade['side']} on {trade['market_slug']}: {dir_txt} "
                        f"[{trade['resolution']}]. Loss: ${trade['profit_loss']:.2f}")
            await send_telegram(f"❌ *LOSS: {trade['side']}*\n• Loss: `-${trade['amount']:.2f}`\n• Details: {dir_txt}\n• Market: `{trade['market_slug']}`")

        trade["status"] = "CLOSED"
        trade["exit_reason"] = trade.get("exit_reason") or "settled"
        trade["exit_time"] = datetime.now().isoformat()
        trade["settlement_price_at_expiry"] = trade.get("settlement_price_at_expiry") or settlement_price
        trade["winning_outcome"] = outcomes[winning_index] if 0 <= winning_index < len(outcomes) else None
        state["trade_history"].append(_archive(trade))
        settled_trades.append(trade)
        trades_changed = True

    if settled_trades:
        settled_ids = {id(t) for t in settled_trades}
        state["active_trades"] = [t for t in state["active_trades"] if id(t) not in settled_ids]
    if trades_changed:
        save_state()

# ── Balance Target Alert (Telegram Only — On-Chain Auto-Withdraw Disabled) ────
async def maybe_auto_withdraw(equity: float, poly_snapshot: Dict[str, Any]):
    state["withdraw_state"] = "idle"
    if not settings.TELEGRAM_ENABLED:
        state["balance_alert_sent_at"] = 0.0
        return
    if (state.get("trading_mode") or "paper").lower() == "paper":
        return
    trigger = float(getattr(settings, "WITHDRAW_TRIGGER_BALANCE", 0.0) or 0.0)
    if trigger <= 0:
        return
    if equity < trigger:
        state["balance_alert_sent_at"] = 0.0
        return

    now_ts = time.time()
    last_sent = float(state.get("balance_alert_sent_at") or 0.0)
    if now_ts - last_sent < 1800.0:
        return

    state["balance_alert_sent_at"] = now_ts
    log_message(
        f"BALANCE ALERT: Trigger reached (${equity:.2f} >= ${trigger:.2f}) — "
        f"sending Telegram alert (on-chain auto-withdraw is disabled)."
    )
    await send_telegram(
        f"💰 *Balance Target Reached (TOG {settings.CANDLE_WINDOW_MINUTES}m)*\n"
        f"• Live Equity: `${equity:.2f}`\n"
        f"• Trigger Balance: `${trigger:.2f}`\n"
        f"• Auto-withdrawal is disabled for security — please withdraw manually."
    )

# ── Event-driven early evaluation & watcher ───────────────────────────────────
def entry_block_reason(ctx: Dict[str, Any]) -> Optional[str]:
    if not state["running"]:
        return "stopped"
    if state["withdraw_state"] == "in_progress":
        return "withdraw_in_progress"
    if state["trading_mode"] == "live" and _is_in_maintenance():
        return "exchange_maintenance"
    if not ctx:
        return "no_context"
    _mid = str((ctx.get("market") or {}).get("id") or "")
    if _mid and _mid in _in_flight_markets:
        return "slot_busy"
    if ctx.get("slot_busy"):
        return "slot_busy"
    if not ctx.get("price_is_fresh"):
        return "stale_feed"
    if ctx.get("strike_open") is None:
        return "no_strike"
    if not ctx.get("market_ok"):
        return "market_not_ready"
    return None

async def evaluate_entry(reason: str = "event"):
    global _last_eval_ts
    if _entry_lock.locked():
        return
    async with _entry_lock:
        now = time.time()
        if now - _last_eval_ts < MIN_EVAL_INTERVAL_S:
            return
        _last_eval_ts = now

        ctx = state.get("trade_ctx")
        if not ctx:
            return
        if now - ctx.get("built_at", 0) > CTX_MAX_AGE_S:
            return

        block = entry_block_reason(ctx)
        if block:
            return

        spot_price = binance_stream.get_last().get("price")
        if not spot_price:
            return

        if ctx.get("settlement_ms"):
            tau_s = max(0.5, (ctx["settlement_ms"] - now * 1000.0) / 1000.0)
        else:
            tau_s = max(0.5, ctx["time_left_min"] * 60.0 - max(0.0, now - ctx.get("built_at", now)))
        sigma_s = ctx.get("sigma_s")
        model_spot = basis_tracker.adjust(spot_price, now) if ctx.get("use_basis") else spot_price
        fair_up = indicators.fair_prob_up(model_spot, ctx["target_open"], tau_s, sigma_s)

        market_up = ctx["prices"]["up"]
        market_down = ctx["prices"]["down"]

        up_ws_sum = polymarket_clob_ws.get_summary(ctx["token_ids"].get("up"), max_age_s=settings.MAX_BOOK_AGE_S)
        down_ws_sum = polymarket_clob_ws.get_summary(ctx["token_ids"].get("down"), max_age_s=settings.MAX_BOOK_AGE_S)
        if up_ws_sum and up_ws_sum.get("bestAsk"):
            market_up = up_ws_sum["bestAsk"]
        if down_ws_sum and down_ws_sum.get("bestAsk"):
            market_down = down_ws_sum["bestAsk"]

        decision = engines.decide_ev({
            "mcProbUp": fair_up,
            "priceUp": market_up,
            "priceDown": market_down,
            "minProb": settings.MIN_PROB_EV,
            "evThreshold": settings.EV_THRESHOLD,
            "rsi": ctx["rsi"],
            "haExhaustedGreen": ctx["ha_exhausted_green"],
            "haExhaustedRed": ctx["ha_exhausted_red"],
            "impulse": binance_stream.get_impulse(engines.IMPULSE_LOOKBACK_S),
            "spotPrice": spot_price,
            "sigmaPerSqrtS": sigma_s,
        })

        if decision.get("action") == "ENTER":
            market_prices = {"up": market_up, "down": market_down}
            live_ob = dict(ctx.get("orderbook", {}))
            if up_ws_sum:
                live_ob["up"] = up_ws_sum
            if down_ws_sum:
                live_ob["down"] = down_ws_sum
            exec_res = await execute_trade(
                decision, market_prices, ctx["market"], ctx["strike_open"],
                ctx["token_ids"], live_ob,
                strike_source=ctx["strike_source"], window_start_ms=ctx["start_ms"],
                open_reason=f"event_entry_{reason}"
            )
            state["event_exec"] = {
                "ts": datetime.now().isoformat(),
                "side": decision["side"],
                "reason": reason,
                "result": exec_res
            }
            if exec_res == "entered":
                await broadcast_state()

async def entry_watcher():
    while True:
        try:
            await _market_event.wait()
            _market_event.clear()
            await evaluate_entry(reason="trade_tick")
        except Exception:
            await asyncio.sleep(0.1)


async def seed_kline_buffers():
    try:
        k1m, k5m = await asyncio.gather(
            data.fetch_klines(settings.SYMBOL, "1m", 240),
            data.fetch_klines(settings.SYMBOL, "5m", 200)
        )
        binance_kline_1m.set_candles(k1m)
        binance_kline_5m.set_candles(k5m)
        log_message(f"Seeded Binance kline buffers (1m/5m) for {settings.SYMBOL}")
    except Exception as e:
        log_message(f"Failed to seed kline buffers: {e}")

# ── Main update loop ──────────────────────────────────────────────────────────
async def update_loop():
    csv_header = [
        "timestamp", "entry_minute", "time_left_min", "signal",
        "model_up", "model_down", "mkt_up", "mkt_down", "edge_up", "edge_down",
        "recommendation", "reason", "exec_result"
    ]

    while True:
        try:
            timing = get_candle_window_timing(settings.CANDLE_WINDOW_MINUTES)

            binance_ws = binance_stream.get_last()
            if not binance_ws.get("price"):
                poly_ws_last = polymarket_ws_stream.get_last()
                cl_ws_last = chainlink_ws_stream.get_last()
                binance_ws["price"] = poly_ws_last.get("price") or cl_ws_last.get("price")
            poly_ws = polymarket_ws_stream.get_last()
            poly_ws = _ps_live_as_poly_ws(poly_ws)   # PATCH: price stream — Polymarket's live price from the price socket, while "prices" is on and it is fresh
            cl_ws = chainlink_ws_stream.get_last()

            need_rest_spot = not (binance_ws and binance_ws.get("price"))
            need_rest_cl = not (poly_ws.get("price") or cl_ws.get("price"))
            results = await asyncio.gather(
                data.fetch_last_price(settings.SYMBOL) if need_rest_spot else asyncio.sleep(0, result=None),
                chainlink.chainlink_fetcher.fetch_chainlink_btc_usd() if need_rest_cl else asyncio.sleep(0, result={}),
                fetch_polymarket_snapshot(),
                return_exceptions=True
            )

            last_price = results[0] if not isinstance(results[0], Exception) else None
            chainlink_data = results[1] if not isinstance(results[1], Exception) else {}
            poly_snapshot = results[2] if not isinstance(results[2], Exception) else {"ok": False}

            klines_1m = binance_kline_1m.get_candles()
            klines_5m = binance_kline_5m.get_candles()

            spot_price = binance_ws.get("price") if binance_ws and binance_ws.get("price") else last_price

            # Settle feed & freshness
            current_price = None
            price_source = None
            price_is_fresh = True
            poly_updated = poly_ws.get("receivedAt") or poly_ws.get("updatedAt") or 0
            if poly_ws.get("price"):
                current_price = poly_ws["price"]
                price_source = "Polymarket WS"
                if poly_updated > 0:
                    age_ms = (time.time() * 1000) - poly_updated
                    if age_ms > POLY_WS_MAX_AGE_MS:
                        price_is_fresh = False
            elif cl_ws.get("price"):
                current_price = cl_ws["price"]
                price_source = "Chainlink RPC WS"
            elif chainlink_data.get("price"):
                current_price = chainlink_data["price"]
                price_source = "Chainlink RPC REST"

            window_ms = settings.CANDLE_WINDOW_MINUTES * 60_000
            event_start_ms = None
            if poly_snapshot.get("ok"):
                _mkt = poly_snapshot["market"]
                _esr = _mkt.get("eventStartTime") or _mkt.get("gameStartTime")
                if _esr:
                    try:
                        event_start_ms = int(datetime.fromisoformat(str(_esr).replace('Z', '+00:00')).timestamp() * 1000)
                    except Exception:
                        event_start_ms = None
                if event_start_ms is None and _mkt.get("endDate"):
                    try:
                        event_start_ms = int(datetime.fromisoformat(_mkt["endDate"].replace('Z', '+00:00')).timestamp() * 1000) - window_ms
                    except Exception:
                        event_start_ms = None
            if event_start_ms is None:
                event_start_ms = int(timing["startMs"])

            start_ms = event_start_ms
            win = mark_window_open(start_ms, window_ms, current_price, spot_price, price_source, price_is_fresh=price_is_fresh)

            own_strike = win["chainlink"]
            strike_open = own_strike
            strike_source = "chainlink_ws"
            # PATCH: price stream — the price to beat, once Polymarket has published it; and its line in the log
            strike_open, strike_source = _ps_strike(start_ms, strike_open, strike_source)
            if strike_open is not None and win.get("chainlink") is None:
                win["chainlink"] = strike_open
                win["genuine"] = True
            if strike_source == "polymarket_twap" and strike_open is not None:
                for _t in state.get("active_trades", []):
                    if _t.get("window_start_ms") == int(start_ms) and _t.get("strike_source") != "polymarket_twap":
                        _t["strike_price"] = strike_open
                        _t["strike_source"] = "polymarket_twap"
            _ps_window_note(start_ms, window_ms, own_strike)

            model_open = None
            for c in reversed(klines_5m):
                if c["openTime"] == start_ms or (c["openTime"] <= start_ms < c["openTime"] + 300_000):
                    model_open = c["open"]
                    break
            model_open = model_open or win.get("binance") or spot_price

            # Update smoothed Binance - Chainlink basis and compare basis-adjusted spot
            # directly against Polymarket's actual TWAP strike_open (Price to Beat).
            if spot_price and current_price and price_is_fresh:
                basis_tracker.update(spot_price, current_price)
            use_basis = basis_tracker.ready()
            model_spot = basis_tracker.adjust(spot_price) if use_basis else spot_price
            target_open = (strike_open if use_basis else model_open) if strike_open is not None else None

            settlement_ms = None
            if poly_snapshot["ok"] and poly_snapshot["market"].get("endDate"):
                settlement_ms = datetime.fromisoformat(poly_snapshot["market"]["endDate"].replace('Z', '+00:00')).timestamp() * 1000

            tau_s = max(0.5, (settlement_ms - time.time() * 1000.0) / 1000.0) if settlement_ms else max(0.5, timing["remainingMs"] / 1000.0)
            time_left_min = tau_s / 60.0

            vol_span_1m = 15 if settings.CANDLE_WINDOW_MINUTES <= 5 else 30
            sigma_s = (indicators.ewma_vol_per_sqrt_s(klines_1m, span=vol_span_1m, bar_seconds=60.0)
                       or indicators.ewma_vol_per_sqrt_s(klines_5m, span=12, bar_seconds=300.0))
            sigma_5m = (sigma_s * math.sqrt(300.0)) if sigma_s else None
            fair_up = indicators.fair_prob_up(model_spot or 0, target_open or 0, tau_s, sigma_s)
            fair_data = {
                "prob_up": fair_up,
                "prob_down": 1.0 - fair_up,
                "bias": "BULLISH" if fair_up > 0.6 else "BEARISH" if fair_up < 0.4 else "NEUTRAL",
                "tau_s": round(tau_s, 1),
                "sigma_5m": sigma_5m,
            }

            closes = [c["close"] for c in klines_1m]
            rsi_now = indicators.compute_rsi(closes, settings.RSI_PERIOD)

            consec = indicators.count_consecutive(indicators.compute_heiken_ashi(klines_1m))
            consec_5m = {"color": None, "count": 0}
            if len(klines_5m) >= 20:
                consec_5m = indicators.count_consecutive(indicators.compute_heiken_ashi(klines_5m))

            market_up = poly_snapshot["prices"]["up"] if poly_snapshot["ok"] else None
            market_down = poly_snapshot["prices"]["down"] if poly_snapshot["ok"] else None

            market_implied_up = None
            if market_up is not None and market_down is not None and (market_up + market_down) > 0:
                market_implied_up = market_up / (market_up + market_down)
            edge = {
                "marketUp": market_implied_up,
                "marketDown": (1 - market_implied_up) if market_implied_up is not None else None,
                "edgeUp": (fair_up - market_implied_up) if market_implied_up is not None else None,
                "edgeDown": ((1 - fair_up) - (1 - market_implied_up)) if market_implied_up is not None else None,
            }
            prob_view = {"adjustedUp": fair_up, "adjustedDown": 1 - fair_up}

            EB = engines.EXHAUSTION_BARS
            def _is(color, count, want):
                return color == want and (count or 0) >= EB

            ha_exhausted_green = _is(consec["color"], consec["count"], "green") or _is(consec_5m["color"], consec_5m["count"], "green")
            ha_exhausted_red = _is(consec["color"], consec["count"], "red") or _is(consec_5m["color"], consec_5m["count"], "red")

            decision = engines.decide_ev({
                "mcProbUp": fair_up,
                "priceUp": market_up,
                "priceDown": market_down,
                "minProb": settings.MIN_PROB_EV,
                "evThreshold": settings.EV_THRESHOLD,
                "rsi": rsi_now,
                "haExhaustedGreen": ha_exhausted_green,
                "haExhaustedRed": ha_exhausted_red,
                "impulse": binance_stream.get_impulse(engines.IMPULSE_LOOKBACK_S),
                "spotPrice": spot_price,
                "sigmaPerSqrtS": sigma_s,
            })

            # Publish trade_ctx for event watcher early entries
            if poly_snapshot.get("ok"):
                state["trade_ctx"] = {
                    "built_at": time.time(),
                    "start_ms": start_ms,
                    "settlement_ms": settlement_ms,
                    "target_open": target_open,
                    "use_basis": use_basis,
                    "strike_open": strike_open,
                    "strike_source": strike_source,
                    "time_left_min": time_left_min,
                    "sigma_s": sigma_s,
                    "sigma_5m": sigma_5m,
                    "rsi": rsi_now,
                    "ha_exhausted_green": ha_exhausted_green,
                    "ha_exhausted_red": ha_exhausted_red,
                    "prices": poly_snapshot["prices"],
                    "token_ids": poly_snapshot["token_ids"],
                    "orderbook": poly_snapshot.get("orderbook", {}),
                    "market": poly_snapshot["market"],
                    "market_ok": True,
                    "price_is_fresh": price_is_fresh,
                    "slot_busy": any(str(t.get("market_id")) == str(poly_snapshot["market"].get("id")) for t in state["active_trades"]) if (poly_snapshot.get("ok") and poly_snapshot.get("market")) else False,
                }

            current_prices_dict = {"spot": spot_price, "chainlink": current_price}

            exec_result = None
            withdraw_paused = state["withdraw_state"] == "in_progress" or (state["withdraw_state"] == "cooldown" and not settings.WITHDRAW_AUTO_RESUME)
            maint_active = (state["trading_mode"] == "live" and _is_in_maintenance())
            if poly_snapshot["ok"] and state["running"] and not withdraw_paused and not maint_active:
                async with _entry_lock:
                    flipped = await maybe_flip_position(decision, poly_snapshot, time_left_min)
                    exec_result = await execute_trade(
                        decision, poly_snapshot["prices"], poly_snapshot["market"], strike_open,
                        poly_snapshot.get("token_ids", {}), poly_snapshot.get("orderbook", {}),
                        strike_source=strike_source, window_start_ms=start_ms,
                        open_reason="flip_entry" if flipped else "ev_entry")
            elif not state["running"]:
                exec_result = "stopped"
            elif withdraw_paused:
                exec_result = "withdraw_in_progress"
            elif maint_active:
                exec_result = "exchange_maintenance"

            # Check if event executor fired
            if state.get("event_exec"):
                ee = state.pop("event_exec")
                if not exec_result or exec_result in ("no_trade", "stopped"):
                    exec_result = f"event({ee.get('reason')}:{ee.get('result')})"

            await update_trades(current_prices_dict)

            # Mark open positions
            open_value = 0.0
            for t in state["active_trades"]:
                mark = None
                if poly_snapshot["ok"] and str(t.get("market_id")) == str(poly_snapshot["market"].get("id")):
                    ob = (poly_snapshot.get("orderbook") or {}).get("up" if t["side"] == "UP" else "down") or {}
                    mark = ob.get("bestBid") or (market_up if t["side"] == "UP" else market_down)
                if mark:
                    t["mark_price"] = mark
                    t["unrealized_pl"] = (t["shares"] * mark) - t["amount"]
                    open_value += t["shares"] * mark
                else:
                    t["unrealized_pl"] = None
                    open_value += t["amount"]

            # Live balance refresh
            if state["trading_mode"] == "live":
                now_ts = time.time()
                if now_ts - state.get("last_balance_refresh", 0) > 30:
                    real_bal = await asyncio.to_thread(clob_trader.get_usdc_balance)
                    if real_bal is not None:
                        state["live_balance"] = real_bal
                        state["precomputed_live_stake"] = clob_trader.bot_stake(real_bal, settings)
                    state["last_balance_refresh"] = now_ts

            active_bal = _active_balance()
            total_equity = active_bal + open_value
            await maybe_auto_withdraw(total_equity, poly_snapshot)

            signal_label = f"BUY {decision['side']}" if decision["action"] == "ENTER" else "NO TRADE"
            utils.append_csv_row(SIGNALS_PATH, csv_header, [
                datetime.now().isoformat(), timing["elapsedMinutes"], time_left_min,
                signal_label, fair_up, 1 - fair_up, market_up, market_down,
                edge["edgeUp"], edge["edgeDown"], f"{decision['side']}:{decision['phase']}:{decision['strength']}" if decision["action"] == "ENTER" else "NO_TRADE",
                decision.get("reason", ""), exec_result or ""
            ])

            active_tf = 5 if int(settings.CANDLE_WINDOW_MINUTES or 5) <= 5 else 15
            other_tf = 15 if active_tf == 5 else 5
            prices_active = {
                "spot": spot_price,
                "chainlink": current_price,
                "chainlink_source": price_source,
                "poly_up": market_up,
                "poly_down": market_down,
                "window_open": strike_open,
                "window_open_source": strike_source,
                "model_open": model_open,
                "window_start_ms": start_ms,
                "price_is_fresh": price_is_fresh,
                "book_source": poly_snapshot.get("book_source") if poly_snapshot.get("ok") else None,
                "price_stream": polybolt_feed.view() if polybolt.on(settings.PRICE_STREAM) else None,
            }
            indicators_active = {
                "rsi": rsi_now,
                "heiken": consec,
                "heiken_5m": consec_5m,
                "fair": fair_data,
            }
            analysis_active = {
                "probability": prob_view, "edge": edge, "decision": decision,
            }

            # View-only snapshot for the non-active timeframe (only fetched when a dashboard WS client is connected)
            other_view_data = None
            if _ws_clients:
                try:
                    other_snap = await fetch_view_only_snapshot(other_tf)
                    other_timing = get_candle_window_timing(other_tf)
                    other_mkt = other_snap.get("market") if other_snap.get("ok") else None
                    other_w_ms = other_tf * 60_000
                    other_start_ms = None
                    if other_mkt:
                        _oesr = other_mkt.get("eventStartTime") or other_mkt.get("gameStartTime")
                        if _oesr:
                            try:
                                other_start_ms = int(datetime.fromisoformat(str(_oesr).replace('Z', '+00:00')).timestamp() * 1000)
                            except Exception:
                                other_start_ms = None
                        if other_start_ms is None and other_mkt.get("endDate"):
                            try:
                                other_start_ms = int(datetime.fromisoformat(other_mkt["endDate"].replace('Z', '+00:00')).timestamp() * 1000) - other_w_ms
                            except Exception:
                                other_start_ms = None
                    if other_start_ms is None:
                        other_start_ms = int(other_timing["startMs"])

                    other_m_up = other_snap.get("prices", {}).get("up") if other_snap.get("ok") else None
                    other_m_down = other_snap.get("prices", {}).get("down") if other_snap.get("ok") else None
                    other_implied_up = None
                    if other_m_up is not None and other_m_down is not None and (other_m_up + other_m_down) > 0:
                        other_implied_up = other_m_up / (other_m_up + other_m_down)

                    other_model_open = None
                    for c in reversed(klines_5m):
                        if c["openTime"] == other_start_ms or (c["openTime"] <= other_start_ms < c["openTime"] + 300_000):
                            other_model_open = c["open"]
                            break
                    other_strike = _other_tf_strikes.get(other_start_ms)
                    if other_strike is None and current_price and price_is_fresh:
                        if 0 <= (time.time() * 1000 - other_start_ms) < MARK_CAPTURE_WINDOW_MS:
                            _other_tf_strikes[other_start_ms] = current_price
                            other_strike = current_price
                    if _ps_use("prices"):
                        other_ptb = polybolt_feed.twap_at(other_start_ms / 1000.0, _ps_tol())
                        if other_ptb is not None:
                            other_strike = other_ptb
                            _other_tf_strikes[other_start_ms] = other_ptb
                    for k_old in list(_other_tf_strikes.keys()):
                        if k_old < other_start_ms - 4 * other_w_ms:
                            del _other_tf_strikes[k_old]

                    other_tau_s = max(0.5, other_timing["remainingMs"] / 1000.0)
                    if other_strike is None:
                        other_fair_up = 0.50
                        other_decision = {"action": "NO_TRADE", "side": None, "phase": "EV", "strength": "EV", "reason": "no_strike"}
                    else:
                        other_target = other_strike if use_basis else (other_model_open or spot_price or other_strike)
                        other_fair_up = indicators.fair_prob_up(model_spot or 0, other_target, other_tau_s, sigma_s)
                        other_decision = engines.decide_ev({
                            "mcProbUp": other_fair_up,
                            "priceUp": other_m_up,
                            "priceDown": other_m_down,
                            "minProb": settings.MIN_PROB_EV,
                            "evThreshold": settings.EV_THRESHOLD,
                            "rsi": rsi_now,
                            "haExhaustedGreen": ha_exhausted_green,
                            "haExhaustedRed": ha_exhausted_red,
                            "impulse": binance_stream.get_impulse(engines.IMPULSE_LOOKBACK_S),
                            "spotPrice": spot_price,
                            "sigmaPerSqrtS": sigma_s,
                        })
                    other_view_data = {
                        "timeframe": other_tf,
                        "is_trading": False,
                        "timing": other_timing,
                        "market": other_mkt,
                        "prices": {
                            "spot": spot_price,
                            "chainlink": current_price,
                            "chainlink_source": price_source,
                            "poly_up": other_m_up,
                            "poly_down": other_m_down,
                            "window_open": other_strike,
                            "window_open_source": "view_only",
                            "model_open": other_model_open,
                            "window_start_ms": other_start_ms,
                            "price_is_fresh": price_is_fresh,
                            "book_source": "rest",
                        },
                        "indicators": {
                            "rsi": rsi_now,
                            "heiken": consec,
                            "heiken_5m": consec_5m,
                            "fair": {
                                "prob_up": other_fair_up,
                                "prob_down": 1.0 - other_fair_up,
                                "bias": "BULLISH" if other_fair_up > 0.6 else "BEARISH" if other_fair_up < 0.4 else "NEUTRAL",
                                "tau_s": round(other_tau_s, 1),
                                "sigma_5m": sigma_5m,
                            },
                        },
                        "analysis": {
                            "probability": {"adjustedUp": other_fair_up, "adjustedDown": 1.0 - other_fair_up},
                            "edge": {
                                "marketUp": other_implied_up,
                                "marketDown": (1 - other_implied_up) if other_implied_up is not None else None,
                                "edgeUp": (other_fair_up - other_implied_up) if other_implied_up is not None else None,
                                "edgeDown": ((1 - other_fair_up) - (1 - other_implied_up)) if other_implied_up is not None else None,
                            },
                            "decision": other_decision,
                        },
                    }
                except Exception:
                    other_view_data = None

            tf_data = {
                str(active_tf): {
                    "timeframe": active_tf,
                    "is_trading": True,
                    "timing": timing,
                    "market": poly_snapshot.get("market") if poly_snapshot["ok"] else None,
                    "prices": prices_active,
                    "indicators": indicators_active,
                    "analysis": analysis_active,
                }
            }
            if other_view_data is not None:
                tf_data[str(other_tf)] = other_view_data

            state["latest_data"] = {
                "timestamp": datetime.now().isoformat(),
                "timing": timing,
                "market": poly_snapshot.get("market") if poly_snapshot["ok"] else None,
                "tf_data": tf_data,
                "trading_state": {
                    "mode": state["trading_mode"],
                    "running": state["running"],
                    "candle_window_minutes": active_tf,
                    "balance": active_bal,
                    "equity": total_equity,
                    "open_value": open_value,
                    "active_trades": state["active_trades"],
                    "history_count": len(state["trade_history"]),
                    "risk": {"type": settings.RISK_TYPE, "value": settings.RISK_VALUE},
                    "symbol": settings.SYMBOL,
                    "withdraw_state": state["withdraw_state"],
                    "last_withdrawal": state.get("last_withdrawal"),
                    "withdraw": {
                        "enabled": settings.AUTO_WITHDRAW_ENABLED,
                        "state": "ARMED" if state["withdraw_state"] == "idle" else state["withdraw_state"].upper(),
                        "amount": settings.WITHDRAW_AMOUNT,
                        "trigger_balance": settings.WITHDRAW_TRIGGER_BALANCE
                    },
                    "maintenance": _maintenance_snapshot()
                },
                "prices": prices_active,
                "indicators": indicators_active,
                "analysis": analysis_active,
            }
            state["last_update_ts"] = time.time()

            await broadcast_state()

        except Exception as e:
            print(f"Error in update loop: {e}")

        await _wait_next_pass()


async def _wait_next_pass():
    """Sleep until update_loop's next pass: POLL_INTERVAL_MS as before, but never past the
    next window opening (the pass at the open used to come up to POLL_INTERVAL_MS late),
    and right away when _loop_wake is set (the new window's first Chainlink price or TWAP)."""
    poll_s = settings.POLL_INTERVAL_MS / 1000
    w_ms = settings.CANDLE_WINDOW_MINUTES * 60_000
    to_open_s = (w_ms - (time.time() * 1000) % w_ms) / 1000 + 0.002
    if not _loop_wake.is_set():
        try:
            await asyncio.wait_for(_loop_wake.wait(), timeout=max(0.0, min(poll_s, to_open_s)))
        except asyncio.TimeoutError:
            pass
    _loop_wake.clear()


async def order_conn_keeper():
    """Keep Polymarket CLOB TCP+TLS connection hot 24/7 so live orders never pay a cold handshake."""
    while True:
        try:
            await asyncio.sleep(15.0)
            if settings.PRIVATE_KEY and clob_trader.is_ready():
                await clob_trader.run_io(clob_trader.keep_warm)
        except asyncio.CancelledError:
            break
        except Exception:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    load_state()
    await seed_kline_buffers()

    tasks = [
        asyncio.create_task(binance_stream.start()),
        asyncio.create_task(binance_kline_1m.start()),
        asyncio.create_task(binance_kline_5m.start()),
        asyncio.create_task(polymarket_ws_stream.start()),
        asyncio.create_task(polymarket_clob_ws.start()),
        asyncio.create_task(chainlink_ws_stream.start()),
        asyncio.create_task(polybolt_feed.run_forever()),  # PATCH: price stream — connects to Polymarket price socket
        asyncio.create_task(update_loop()),
        asyncio.create_task(telegram_poller()),
        asyncio.create_task(entry_watcher()),
        asyncio.create_task(order_conn_keeper()),
        asyncio.create_task(maintenance_monitor()),
    ]
    log_message(polybolt.status_line(settings.PRICE_STREAM))   # PATCH: price stream
    log_message(clob_trader.fak_status_line(settings.LIVE_FAK))

    # Pre-warm CLOB trader client, TLS connection, and live balance in background thread if private key set
    if settings.PRIVATE_KEY:
        async def _warm_live():
            try:
                if (getattr(settings, "MODE", "paper") or "paper").lower() == "live":
                    await asyncio.to_thread(clob_trader.ensure_ready)
                    await clob_trader.run_io(clob_trader.keep_warm)
                    bal = await asyncio.to_thread(clob_trader.get_usdc_balance)
                    if bal is not None:
                        state["live_balance"] = bal
                        state["precomputed_live_stake"] = clob_trader.bot_stake(bal, settings)
                        await broadcast_state()
                else:
                    await asyncio.to_thread(clob_trader.get_polybolt_creds)
                polybolt_feed.wake()
            except Exception as e:
                log_message(f"CLOB pre-warm note: {e}")
        asyncio.create_task(_warm_live())

    yield

    for task in tasks:
        task.cancel()

    polybolt_feed.closed = True
    binance_stream.close()
    binance_kline_1m.close()
    binance_kline_5m.close()
    polymarket_ws_stream.close()
    polymarket_clob_ws.close()
    chainlink_ws_stream.close()

app = FastAPI(title="Polymarket BTC 5m/15m Assistant", lifespan=lifespan)
templates = Jinja2Templates(directory="templates")
app.add_middleware(bot_auth.DashboardAuthMiddleware)
_BOT_AUTH_LABEL = "TOG"


@app.get("/login", response_class=HTMLResponse)
async def get_login_page(request: Request):
    if bot_auth.validate_session_cookies(dict(request.cookies)):
        return _RedirectResponse(url="/", status_code=303)
    resp = templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "bot_label": _BOT_AUTH_LABEL,
            "configured": bot_auth.auth_is_configured(),
            "error": "",
            "csrf_token": "",
        },
    )
    csrf_tok = bot_auth.issue_login_csrf(resp, request)
    resp_with_tok = templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "bot_label": _BOT_AUTH_LABEL,
            "configured": bot_auth.auth_is_configured(),
            "error": "",
            "csrf_token": csrf_tok,
        },
    )
    for k, v in resp.raw_headers:
        if k.lower() == b"set-cookie":
            resp_with_tok.raw_headers.append((k, v))
    return resp_with_tok


@app.post("/login", response_class=HTMLResponse)
async def post_login(request: Request):
    client_ip = request.client.host if request.client else "unknown"
    allowed, retry_s = bot_auth.check_rate_limit(client_ip)
    if not allowed:
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={
                "bot_label": _BOT_AUTH_LABEL,
                "configured": bot_auth.auth_is_configured(),
                "error": f"Too many login attempts. Please wait {retry_s}s and try again.",
                "csrf_token": "",
            },
            status_code=429,
        )

    raw_body = (await request.body()).decode("utf-8", errors="ignore")
    parsed = _parse_qs(raw_body, keep_blank_values=True)
    username = (parsed.get("username") or [""])[0]
    password = (parsed.get("password") or [""])[0]
    csrf_token = (parsed.get("csrf_token") or [""])[0]

    def _fail_login(msg: str, code: int = 401):
        tmp = templates.TemplateResponse(
            request=request,
            name="login.html",
            context={"bot_label": _BOT_AUTH_LABEL, "configured": bot_auth.auth_is_configured(), "error": msg, "csrf_token": ""},
            status_code=code,
        )
        new_csrf = bot_auth.issue_login_csrf(tmp, request)
        out = templates.TemplateResponse(
            request=request,
            name="login.html",
            context={"bot_label": _BOT_AUTH_LABEL, "configured": bot_auth.auth_is_configured(), "error": msg, "csrf_token": new_csrf},
            status_code=code,
        )
        for k, v in tmp.raw_headers:
            if k.lower() == b"set-cookie":
                out.raw_headers.append((k, v))
        return out

    if not bot_auth.verify_login_csrf(request, csrf_token):
        return _fail_login("Session expired — please try signing in again.", code=403)

    if not bot_auth.check_credentials(username, password):
        bot_auth.record_failed_login(client_ip)
        return _fail_login("Invalid username or password.", code=401)

    bot_auth.clear_failed_logins(client_ip)
    token = bot_auth.create_session(username.strip())
    resp = _RedirectResponse(url="/", status_code=303)
    bot_auth.set_session_cookie(resp, request, token)
    return resp


@app.post("/logout")
async def post_logout(request: Request):
    user = bot_auth.validate_session_cookies(dict(request.cookies))
    if user:
        bot_auth.invalidate_all_sessions(user)
    resp = _RedirectResponse(url="/login", status_code=303)
    bot_auth.clear_session_cookie(resp, request)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    if not bot_auth.verify_websocket_auth(websocket):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    _ws_clients.add(websocket)
    try:
        init_msg = json.dumps({
            "type": "state_update",
            "data": state["latest_data"],
            "logs": state["logs"][-30:],
            "log_seq": state["log_seq"],
        })
        await websocket.send_text(init_msg)
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        _ws_clients.discard(websocket)

@app.get("/", response_class=HTMLResponse)
async def get_dashboard(request: Request):
    return templates.TemplateResponse(request=request, name="index.html")

@app.get("/settings", response_class=HTMLResponse)
async def get_settings_page(request: Request):
    return templates.TemplateResponse(request=request, name="settings.html")

@app.get("/api/latest")
async def get_latest():
    return state["latest_data"]

@app.get("/api/logs")
async def get_logs():
    return state["logs"]

DOWNLOADABLE = {
    "signals": (SIGNALS_PATH, "text/csv"),
    "trades": (STATE_PATH, "application/json"),
}

@app.get("/api/files")
async def list_files():
    out = []
    for key, (path, _) in DOWNLOADABLE.items():
        exists = os.path.exists(path)
        row_cnt = None
        if exists and path.endswith(".csv"):
            try:
                with open(path, encoding="utf-8", errors="ignore") as _f:
                    row_cnt = max(0, sum(1 for _ in _f) - 1)
            except Exception:
                row_cnt = None
        out.append({
            "key": key,
            "name": os.path.basename(path),
            "exists": exists,
            "size": os.path.getsize(path) if exists else 0,
            "rows": row_cnt,
            "modified": (datetime.fromtimestamp(os.path.getmtime(path)).isoformat()
                         if exists else None),
        })
    return out

@app.get("/api/download/{key}")
async def download_file(key: str):
    entry = DOWNLOADABLE.get(key)
    if not entry:
        return JSONResponse({"error": "unknown_file"}, status_code=404)
    path, media = entry
    if not os.path.exists(path):
        return JSONResponse({"error": "not_generated_yet", "path": path}, status_code=404)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    base, ext = os.path.splitext(os.path.basename(path))
    dl_name = f"{settings.CANDLE_WINDOW_MINUTES}m-{base}-{stamp}{ext}"
    snapshot_size = os.path.getsize(path)

    def _iter_snapshot():
        remaining = snapshot_size
        with open(path, "rb") as f:
            while remaining > 0:
                chunk = f.read(min(65536, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                yield chunk

    return StreamingResponse(
        _iter_snapshot(),
        media_type=media,
        headers={
            "Content-Disposition": f'attachment; filename="{dl_name}"',
            "Cache-Control": "no-store",
        },
    )

def _reflect_running_now():
    ts = state["latest_data"].get("trading_state")
    if isinstance(ts, dict):
        ts["running"] = state["running"]

@app.post("/api/start")
async def start_trading():
    state["running"] = True
    _reflect_running_now()
    log_message("Trading STARTED by user")
    await send_telegram("🟢 *Trading STARTED by user*")
    await broadcast_state()
    return {"ok": True, "running": True}

@app.post("/api/stop")
async def stop_trading():
    state["running"] = False
    _reflect_running_now()
    log_message("Trading STOPPED by user")
    await send_telegram("🔴 *Trading STOPPED by user*")
    await broadcast_state()
    return {"ok": True, "running": False}

@app.get("/api/available-series")
async def get_available_series(timeframe: Optional[str] = None):
    return await data.fetch_available_series(timeframe)

@app.get("/api/settings")
async def get_settings():
    def mask(v: str) -> str:
        return v[:6] + "..." + v[-4:] if v and len(v) > 10 else v

    masked_pk = mask(settings.PRIVATE_KEY)

    return {
        "mode": settings.MODE,
        "paper_balance_usd": settings.PAPER_BALANCE_USD,
        "private_key": masked_pk,
        "live": {
            "funder_address": settings.FUNDER_ADDRESS,
            "order_signer": settings.ORDER_SIGNER,
            "relayer_api_key": mask(settings.RELAYER_API_KEY),
            "alchemy_api_key": mask(settings.ALCHEMY_API_KEY),
            "max_slippage": settings.CLOB_MAX_SLIPPAGE,
            "exit_max_retries": settings.EXIT_MAX_RETRIES,
            "allow_partial_fill": settings.CLOB_ALLOW_PARTIAL_FILL
        },
        "live_fak": fak_merged(settings.LIVE_FAK),
        "polymarket": {
            "series_id": settings.POLYMARKET_SERIES_ID,
            "gamma_base_url": settings.GAMMA_BASE_URL,
            "clob_base_url": settings.CLOB_BASE_URL,
            "live_ws_url": settings.POLYMARKET_LIVE_DATA_WS_URL,
            "up_label": settings.POLYMARKET_UP_LABEL,
            "down_label": settings.POLYMARKET_DOWN_LABEL
        },
        "trading": {
            "symbol": settings.SYMBOL,
            "candle_window_minutes": settings.CANDLE_WINDOW_MINUTES,
            "risk_type": settings.RISK_TYPE,
            "risk_value": settings.RISK_VALUE
        },
        "ev": {
            "ev_threshold": settings.EV_THRESHOLD,
            "min_prob": settings.MIN_PROB_EV,
            "min_book_liquidity_usd": settings.MIN_BOOK_LIQUIDITY_USD,
            "max_book_age_s": settings.MAX_BOOK_AGE_S
        },
        "flip": {
            "enabled": settings.FLIP_ENABLED,
            "min_conviction": settings.FLIP_MIN_CONVICTION,
            "min_minutes_left": settings.FLIP_MIN_MINUTES_LEFT
        },
        "telegram": {
            "enabled": settings.TELEGRAM_ENABLED,
            "bot_token": mask(settings.TELEGRAM_BOT_TOKEN),
            "trigger_balance": settings.WITHDRAW_TRIGGER_BALANCE
        }
    }

@app.post("/api/settings")
async def post_settings(new_settings: Dict[str, Any]):
    global binance_stream, polymarket_ws_stream, chainlink_ws_stream, binance_kline_1m, binance_kline_5m, _cached_market, _cached_market_ts
    old_symbol = settings.SYMBOL
    old_series_id = settings.POLYMARKET_SERIES_ID
    old_mode = (settings.MODE or "paper").lower()
    old_pk = settings.PRIVATE_KEY
    old_funder = settings.FUNDER_ADDRESS
    old_signer = settings.ORDER_SIGNER
    old_relayer = settings.RELAYER_API_KEY
    old_alchemy = settings.ALCHEMY_API_KEY

    from bot.config import normalize_private_key, encrypt_private_key, normalize_funder_address, normalize_order_signer
    new_settings.pop("auth", None)  # never let UI settings overwrite auth credentials
    new_pk = new_settings.get("private_key")
    if new_pk and "..." in new_pk:
        new_settings["private_key"] = encrypt_private_key(settings.PRIVATE_KEY) if settings.PRIVATE_KEY else ""
    elif new_pk:
        try:
            settings.PRIVATE_KEY = normalize_private_key(new_pk)
            new_settings["private_key"] = encrypt_private_key(settings.PRIVATE_KEY)
        except Exception as e:
            return JSONResponse({"status": "error", "error": f"invalid_private_key: {e}"}, status_code=400)
    elif new_pk == "":
        settings.PRIVATE_KEY = ""
        new_settings["private_key"] = ""

    if "live_fak" in new_settings and isinstance(new_settings["live_fak"], dict):
        try:
            norm_cf = fak_normalize(new_settings["live_fak"], settings.LIVE_FAK)
            settings.LIVE_FAK = norm_cf
            settings.COPY_RETRY_INTERVAL_MS = int(norm_cf.get("retry_interval_ms", 100))
            settings.COPY_MAX_RETRIES = int(norm_cf.get("max_retries", 5))
            new_settings["live_fak"] = norm_cf
        except ValueError as e:
            return JSONResponse({"status": "error", "error": f"invalid_live_fak: {e}"}, status_code=400)

    # Unmask secrets BEFORE merging and writing config.json so masked placeholders never corrupt disk
    if isinstance(new_settings.get("live"), dict):
        lv_in = new_settings["live"]
        rk = lv_in.get("relayer_api_key")
        if rk and "..." not in str(rk):
            settings.RELAYER_API_KEY = str(rk).strip()
            lv_in["relayer_api_key"] = settings.RELAYER_API_KEY
            new_settings.setdefault("relayer", {})["api_key"] = settings.RELAYER_API_KEY
        elif rk:
            lv_in["relayer_api_key"] = settings.RELAYER_API_KEY
        ak = lv_in.get("alchemy_api_key")
        if ak and "..." not in str(ak):
            settings.ALCHEMY_API_KEY = str(ak).strip()
            lv_in["alchemy_api_key"] = settings.ALCHEMY_API_KEY
            new_settings.setdefault("chainlink", {})["alchemy_api_key"] = settings.ALCHEMY_API_KEY
        elif ak:
            lv_in["alchemy_api_key"] = settings.ALCHEMY_API_KEY

    if isinstance(new_settings.get("telegram"), dict):
        tg_in = new_settings["telegram"]
        tg_tok = tg_in.get("bot_token")
        if tg_tok and "..." in str(tg_tok):
            tg_in["bot_token"] = settings.TELEGRAM_BOT_TOKEN

    cfg_file = CONFIG_PATH if os.path.exists(CONFIG_PATH) else "config.json"
    existing_cfg = {}
    if os.path.exists(cfg_file):
        try:
            with open(cfg_file, "r") as f:
                existing_cfg = json.load(f)
        except Exception:
            existing_cfg = {}

    def deep_merge(base, override):
        for k, v in override.items():
            if isinstance(v, dict) and isinstance(base.get(k), dict):
                deep_merge(base[k], v)
            else:
                base[k] = v
        return base

    old_paper_cfg = settings.PAPER_BALANCE_USD
    merged_cfg = deep_merge(existing_cfg, new_settings)
    tmp_cfg = CONFIG_PATH + ".tmp"
    with open(tmp_cfg, "w") as f:
        json.dump(merged_cfg, f, indent=2)
    os.replace(tmp_cfg, CONFIG_PATH)

    new_mode = str(new_settings.get("mode", settings.MODE) or "paper").strip().lower()
    if new_mode not in ("paper", "live"):
        new_mode = settings.MODE
    settings.MODE = new_mode
    new_settings["mode"] = new_mode
    settings.PAPER_BALANCE_USD = float(new_settings.get("paper_balance_usd", settings.PAPER_BALANCE_USD))

    _tf_switched = False
    if "trading" in new_settings:
        t = new_settings["trading"]
        settings.SYMBOL = t.get("symbol", settings.SYMBOL)
        settings.RISK_TYPE = t.get("risk_type", settings.RISK_TYPE)
        settings.RISK_VALUE = float(t.get("risk_value", settings.RISK_VALUE))
        if "candle_window_minutes" in t:
            try:
                new_cwm = int(t["candle_window_minutes"])
                if new_cwm in (5, 15) and new_cwm != settings.CANDLE_WINDOW_MINUTES:
                    old_cwm = settings.CANDLE_WINDOW_MINUTES
                    settings.CANDLE_WINDOW_MINUTES = new_cwm
                    sym = (settings.SYMBOL or "BTCUSDT").upper()
                    asset = sym.replace("USDT", "").replace("USD", "").lower()
                    settings.POLYMARKET_SERIES_ID = _series_for_tf(new_cwm)
                    settings.POLYMARKET_SERIES_SLUG = f"{asset}-up-or-down-{new_cwm}m"
                    _tf_switched = True
                    if settings.FLIP_MIN_MINUTES_LEFT >= new_cwm:
                        settings.FLIP_MIN_MINUTES_LEFT = 3.0 if new_cwm == 5 else 9.0
                    merged_cfg.setdefault("trading", {})["candle_window_minutes"] = new_cwm
                    merged_cfg.setdefault("polymarket", {})["series_id"] = settings.POLYMARKET_SERIES_ID
                    merged_cfg.setdefault("polymarket", {})["series_slug"] = settings.POLYMARKET_SERIES_SLUG
                    merged_cfg.setdefault("flip", {})["min_minutes_left"] = settings.FLIP_MIN_MINUTES_LEFT
                    tmp_cfg2 = CONFIG_PATH + ".tmp"
                    with open(tmp_cfg2, "w") as _f2:
                        json.dump(merged_cfg, _f2, indent=2)
                    os.replace(tmp_cfg2, CONFIG_PATH)
                    state["trade_ctx"] = None
                    state["market_opens"].clear()
                    state["last_window_start"] = None
                    _cached_markets_by_tf.clear()
                    _other_tf_snap_cache.update(ts=0.0, tf=None, snap={"ok": False})
                    _cached_market = None
                    _cached_market_ts = 0.0
                    log_message(f"Market window timeframe switched from {old_cwm}m to {new_cwm}m (series {settings.POLYMARKET_SERIES_ID}).")
            except Exception:
                pass

    if "ev" in new_settings:
        e = new_settings["ev"]
        settings.EV_THRESHOLD = float(e.get("ev_threshold", settings.EV_THRESHOLD))
        settings.MIN_PROB_EV = float(e.get("min_prob", settings.MIN_PROB_EV))
        settings.MIN_BOOK_LIQUIDITY_USD = float(e.get("min_book_liquidity_usd", settings.MIN_BOOK_LIQUIDITY_USD))
        if "max_book_age_s" in e:
            settings.MAX_BOOK_AGE_S = float(e["max_book_age_s"])

    if "flip" in new_settings:
        f = new_settings["flip"]
        if "enabled" in f:
            settings.FLIP_ENABLED = bool(f["enabled"])
        settings.FLIP_MIN_CONVICTION = float(f.get("min_conviction", settings.FLIP_MIN_CONVICTION))
        settings.FLIP_MIN_MINUTES_LEFT = float(f.get("min_minutes_left", settings.FLIP_MIN_MINUTES_LEFT))

    if "polymarket" in new_settings:
        p = new_settings["polymarket"]
        if not _tf_switched or (p.get("series_id") and str(p.get("series_id")) != str(old_series_id)):
            settings.POLYMARKET_SERIES_ID = p.get("series_id", settings.POLYMARKET_SERIES_ID)
        if settings.POLYMARKET_SERIES_ID != old_series_id:
            _cached_market = None
            _cached_market_ts = 0.0
            _cached_markets_by_tf.clear()
            _other_tf_snap_cache.update(ts=0.0, tf=None, snap={"ok": False})
        settings.POLYMARKET_UP_LABEL = p.get("up_label", settings.POLYMARKET_UP_LABEL)
        settings.POLYMARKET_DOWN_LABEL = p.get("down_label", settings.POLYMARKET_DOWN_LABEL)

    if "live" in new_settings:
        lv = new_settings["live"]
        if "funder_address" in lv:
            settings.FUNDER_ADDRESS = normalize_funder_address(lv.get("funder_address") or "")
        if "order_signer" in lv:
            settings.ORDER_SIGNER = normalize_order_signer(lv.get("order_signer")) or "auto"
        if "max_slippage" in lv:
            settings.CLOB_MAX_SLIPPAGE = float(lv["max_slippage"])
        if "exit_max_retries" in lv:
            settings.EXIT_MAX_RETRIES = int(lv["exit_max_retries"])
        if "allow_partial_fill" in lv:
            settings.CLOB_ALLOW_PARTIAL_FILL = bool(lv["allow_partial_fill"])

        rk = lv.get("relayer_api_key")
        if rk and "..." not in rk:
            settings.RELAYER_API_KEY = rk
            new_settings.setdefault("relayer", {})["api_key"] = rk
        elif rk:
            lv["relayer_api_key"] = settings.RELAYER_API_KEY
        ak = lv.get("alchemy_api_key")
        if ak and "..." not in ak:
            settings.ALCHEMY_API_KEY = ak
            new_settings.setdefault("chainlink", {})["alchemy_api_key"] = ak
        elif ak:
            lv["alchemy_api_key"] = settings.ALCHEMY_API_KEY

    if "telegram" in new_settings:
        tg = new_settings["telegram"]
        if "enabled" in tg:
            settings.TELEGRAM_ENABLED = bool(tg["enabled"])
            settings.AUTO_WITHDRAW_ENABLED = settings.TELEGRAM_ENABLED
        if "trigger_balance" in tg and tg["trigger_balance"] is not None:
            settings.WITHDRAW_TRIGGER_BALANCE = float(tg["trigger_balance"])
        tok = tg.get("bot_token")
        if tok and "..." not in tok:
            settings.TELEGRAM_BOT_TOKEN = str(tok).strip()

    creds_changed = (
        settings.PRIVATE_KEY != old_pk
        or settings.FUNDER_ADDRESS != old_funder
        or settings.ORDER_SIGNER != old_signer
        or settings.RELAYER_API_KEY != old_relayer
        or settings.ALCHEMY_API_KEY != old_alchemy
    )
    mode_changed = settings.MODE != old_mode

    state["trading_mode"] = settings.MODE
    if "paper_balance_usd" in new_settings and abs(settings.PAPER_BALANCE_USD - old_paper_cfg) > 1e-9:
        state["paper_balance"] = settings.PAPER_BALANCE_USD
    if mode_changed:
        log_message(f"Trading mode switched: {old_mode.upper()} -> {settings.MODE.upper()}")
        if settings.MODE == "live":
            state["last_balance_refresh"] = 0

    polybolt_feed.set_symbol(polybolt.symbol_for(settings.SYMBOL))   # PATCH: price stream — follows the bot's symbol
    if creds_changed or (mode_changed and settings.MODE == "live"):
        async def _rewarm_clob():
            try:
                if creds_changed:
                    await asyncio.to_thread(clob_trader.reset)
                if settings.PRIVATE_KEY:
                    if settings.MODE == "live":
                        await asyncio.to_thread(clob_trader.ensure_ready)
                        bal = await asyncio.to_thread(clob_trader.get_usdc_balance)
                        if bal is not None:
                            state["live_balance"] = bal
                            state["precomputed_live_stake"] = clob_trader.bot_stake(bal, settings)
                            state["last_balance_refresh"] = time.time()
                            await broadcast_state()
                    else:
                        await asyncio.to_thread(clob_trader.get_polybolt_creds)
            except Exception as e:
                log_message(f"CLOB/PolyBolt refresh note: {e}")
            polybolt_feed.wake()
        asyncio.create_task(_rewarm_clob())
    else:
        polybolt_feed.wake()                                         # wake immediately if key or price_stream changed

    _loop_wake.set()

    if settings.SYMBOL != old_symbol:
        basis_tracker.reset()
        binance_stream.close()
        binance_stream = ws_data.BinanceTradeStream(symbol=settings.SYMBOL, on_update=_wake_entry)
        asyncio.create_task(binance_stream.start())

        binance_kline_1m.close()
        binance_kline_1m = ws_data.BinanceKlineStream(symbol=settings.SYMBOL, interval="1m", limit=240)
        asyncio.create_task(binance_kline_1m.start())

        binance_kline_5m.close()
        binance_kline_5m = ws_data.BinanceKlineStream(symbol=settings.SYMBOL, interval="5m", limit=200)
        asyncio.create_task(binance_kline_5m.start())

        await seed_kline_buffers()

        polymarket_ws_stream.close()
        polymarket_ws_stream = ws_data.PolymarketChainlinkStream(
            ws_url=settings.POLYMARKET_LIVE_DATA_WS_URL,
            symbol_includes=get_ws_symbol_filter(settings.SYMBOL),
            on_update=_on_poly_chainlink_tick
        )
        asyncio.create_task(polymarket_ws_stream.start())

        chainlink_ws_stream.close()
        chainlink_ws_stream = ws_data.ChainlinkPriceStream(aggregator=settings.get_aggregator(settings.SYMBOL))
        asyncio.create_task(chainlink_ws_stream.start())

    await broadcast_state()
    return {"status": "ok"}

@app.post("/api/setup-wallet")
async def setup_wallet(body: Optional[Dict[str, Any]] = None):
    body = body or {}
    pk = body.get("private_key")
    if pk and "..." not in str(pk):
        from bot.config import normalize_private_key
        try:
            settings.PRIVATE_KEY = normalize_private_key(str(pk))
        except Exception:
            pass
    rk = body.get("relayer_api_key")
    if rk and "..." not in str(rk):
        settings.RELAYER_API_KEY = str(rk).strip()
    ak = body.get("alchemy_api_key")
    if ak and "..." not in str(ak):
        settings.ALCHEMY_API_KEY = str(ak).strip()
    fa = body.get("funder_address")
    if fa is not None and "..." not in str(fa):
        from bot.config import normalize_funder_address
        settings.FUNDER_ADDRESS = normalize_funder_address(str(fa))
    await asyncio.to_thread(clob_trader.reset)
    polybolt_feed.wake()
    try:
        result = await asyncio.to_thread(clob_trader.ensure_setup)
        if result.get("ok"):
            if result.get("skipped"):
                log_message("Wallet setup: already done this session")
            else:
                log_message(f"Wallet setup complete ({result.get('approvals', 0)} approvals)")
        else:
            log_message(f"Wallet setup failed: {result.get('error')}")
    except Exception as e:
        log_message(f"Wallet setup error: {e}")
        result = {"ok": False, "error": str(e)}

    eoa_addr = clob_trader.get_eoa_address() if clob_trader else None
    result["eoa"] = eoa_addr
    result["funder"] = (clob_trader.get_funder_address() if clob_trader else None) or eoa_addr
    return result

@app.post("/api/test-connection")
async def test_connection(body: Optional[Dict[str, Any]] = None):
    body = body or {}
    pk = body.get("private_key")
    if pk and "..." not in str(pk):
        from bot.config import normalize_private_key
        try:
            settings.PRIVATE_KEY = normalize_private_key(str(pk))
        except Exception:
            pass
    rk = body.get("relayer_api_key")
    if rk and "..." not in str(rk):
        settings.RELAYER_API_KEY = str(rk).strip()
    ak = body.get("alchemy_api_key")
    if ak and "..." not in str(ak):
        settings.ALCHEMY_API_KEY = str(ak).strip()
    fa = body.get("funder_address")
    if fa is not None and "..." not in str(fa):
        from bot.config import normalize_funder_address
        settings.FUNDER_ADDRESS = normalize_funder_address(str(fa))

    # Persist tested credentials (with encrypted private key) so they survive restarts
    cfg_file = CONFIG_PATH if os.path.exists(CONFIG_PATH) else "config.json"
    try:
        cfg = {}
        if os.path.exists(cfg_file):
            with open(cfg_file, "r", encoding="utf-8") as f:
                cfg = json.load(f)
        changed = False
        if pk and "..." not in str(pk) and settings.PRIVATE_KEY:
            from bot.config import encrypt_private_key as _enc_pk
            cfg["private_key"] = _enc_pk(settings.PRIVATE_KEY)
            changed = True
        if rk and "..." not in str(rk):
            cfg.setdefault("live", {})["relayer_api_key"] = settings.RELAYER_API_KEY
            cfg.setdefault("relayer", {})["api_key"] = settings.RELAYER_API_KEY
            changed = True
        if ak and "..." not in str(ak):
            cfg.setdefault("live", {})["alchemy_api_key"] = settings.ALCHEMY_API_KEY
            cfg.setdefault("chainlink", {})["alchemy_api_key"] = settings.ALCHEMY_API_KEY
            changed = True
        if fa is not None and "..." not in str(fa):
            cfg.setdefault("live", {})["funder_address"] = settings.FUNDER_ADDRESS
            changed = True
        if changed:
            tmp_cfg = cfg_file + ".tmp"
            with open(tmp_cfg, "w", encoding="utf-8") as f:
                json.dump(cfg, f, indent=2)
            os.replace(tmp_cfg, cfg_file)
    except Exception as e:
        print(f"Warning: Failed to persist keys in test_connection: {e}")

    await asyncio.to_thread(clob_trader.reset)
    polybolt_feed.wake()
    try:
        result = await asyncio.to_thread(clob_trader.test_connection)
        if result.get("ok"):
            log_message(f"Connection OK — EOA {result.get('eoa')}, trading from "
                        f"{result.get('funder')} (sig type {result.get('chosen_signature_type')}, "
                        f"{result.get('wallet_source') or 'auto'})")
            if result.get("wallet_warning"):
                log_message(result["wallet_warning"])
        else:
            log_message(f"Connection test failed: {result.get('error')}")
    except Exception as e:
        result = {"ok": False, "error": str(e)}

    if not result.get("eoa") and settings.PRIVATE_KEY:
        eoa_addr = clob_trader.get_eoa_address() if clob_trader else None
        if eoa_addr:
            result["eoa"] = eoa_addr
    return result

@app.post("/api/enable-auto-redeem")
async def enable_auto_redeem(body: Optional[Dict[str, Any]] = None):
    body = body or {}
    pk = body.get("private_key")
    if pk and "..." not in str(pk):
        from bot.config import normalize_private_key
        try:
            settings.PRIVATE_KEY = normalize_private_key(str(pk))
        except Exception:
            pass
    rk = body.get("relayer_api_key")
    if rk and "..." not in str(rk):
        settings.RELAYER_API_KEY = str(rk).strip()
    ak = body.get("alchemy_api_key")
    if ak and "..." not in str(ak):
        settings.ALCHEMY_API_KEY = str(ak).strip()
    await asyncio.to_thread(clob_trader.reset)
    polybolt_feed.wake()
    try:
        result = await asyncio.to_thread(clob_trader.enable_auto_redeem)
        log_message("Auto-redeem enabled" if result.get("ok")
                    else f"Auto-redeem failed: {result.get('error')}")
    except Exception as e:
        result = {"ok": False, "error": str(e)}
    eoa_addr = clob_trader.get_eoa_address() if clob_trader else None
    result["eoa"] = eoa_addr
    result["funder"] = (clob_trader.get_funder_address() if clob_trader else None) or eoa_addr
    return result

@app.get("/api/telegram-subscribers")
async def get_telegram_subscribers():
    subs = state.get("telegram_subscribers", [])
    out = []
    for s in subs:
        out.append({
            "chat_id": s,
            "name": f"Chat {s}",
            "type": "chat"
        })
    return {"subscribers": out, "count": len(out)}

@app.post("/api/telegram-unsubscribe")
async def post_telegram_unsubscribe(req: Dict[str, Any]):
    chat_id = req.get("chat_id")
    if chat_id is not None:
        try:
            cid = int(chat_id)
            remove_telegram_subscriber(cid)
            return {"ok": True}
        except (ValueError, TypeError):
            pass
    return {"ok": False, "error": "invalid_chat_id"}

@app.post("/api/test-telegram")
async def post_test_telegram():
    if not settings.TELEGRAM_BOT_TOKEN:
        return {"ok": False, "error": "No bot token configured"}
    subs = state.get("telegram_subscribers", [])
    if not subs:
        return {"ok": False, "error": "No subscribers yet. Send /start to the bot on Telegram first."}

    test_msg = f"🔔 *Polymarket {settings.CANDLE_WINDOW_MINUTES}m Assistant Test Notification*\nTelegram alerts are functioning properly!"
    sent_count = 0
    errors = []
    for chat_id in subs:
        try:
            url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/sendMessage"
            proxy = ws_data.get_proxy_url_for(url)
            async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
                resp = await client.post(url, json={"chat_id": chat_id, "text": test_msg, "parse_mode": "Markdown"})
                if resp.status_code == 200:
                    sent_count += 1
                else:
                    errors.append(f"HTTP {resp.status_code}")
        except Exception as e:
            errors.append(str(e))

    if sent_count > 0:
        return {"ok": True, "count": sent_count}
    return {"ok": False, "error": "; ".join(errors) if errors else "Failed to send message"}

@app.get("/health")
async def health():
    return {"status": "ok", "last_update": state["last_update_ts"], "mode": state["trading_mode"],
            "running": state["running"]}

@app.get("/history")
async def get_history():
    return state["trade_history"]

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
