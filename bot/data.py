import httpx
from datetime import datetime, timezone
from .config import settings
from typing import List, Dict, Optional
from .net_utils import get_proxy_url_for

BINANCE_REST_HOSTS = [
    "https://data-api.binance.vision",
    "https://api.binance.com",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com"
]

def to_number(x) -> Optional[float]:
    try:
        if x is None:
            return None
        n = float(x)
        return n
    except (TypeError, ValueError):
        return None

async def fetch_klines(symbol: str, interval: str, limit: int) -> List[Dict]:
    """Fetch historical klines with automatic multi-endpoint fallback and validation
    to guarantee full dataset for indicator computation (HA and RSI)."""
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    last_err = None

    seen_hosts = set()
    hosts = []
    for h in [settings.BINANCE_BASE_URL] + BINANCE_REST_HOSTS:
        if h and h not in seen_hosts:
            seen_hosts.add(h)
            hosts.append(h)

    for host in hosts:
        url = f"{host}/api/v3/klines"
        proxy = get_proxy_url_for(url)
        try:
            async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
                res = await client.get(url, params=params)
                if res.status_code != 200:
                    continue
                data = res.json()
                if not isinstance(data, list) or len(data) == 0:
                    continue
                klines = [{
                    "openTime": int(k[0]),
                    "open": to_number(k[1]),
                    "high": to_number(k[2]),
                    "low": to_number(k[3]),
                    "close": to_number(k[4]),
                    "volume": to_number(k[5]),
                    "closeTime": int(k[6])
                } for k in data if len(k) >= 7 and to_number(k[4]) is not None]
                if len(klines) >= min(limit, 15):
                    return klines
        except Exception as e:
            last_err = e
            continue

    if last_err:
        print(f"Warning: fetch_klines failed after trying all endpoints: {last_err}")
    return []

async def fetch_last_price(symbol: str) -> Optional[float]:
    params = {"symbol": symbol}
    seen_hosts = set()
    hosts = []
    for h in [settings.BINANCE_BASE_URL] + BINANCE_REST_HOSTS:
        if h and h not in seen_hosts:
            seen_hosts.add(h)
            hosts.append(h)

    for host in hosts:
        url = f"{host}/api/v3/ticker/price"
        proxy = get_proxy_url_for(url)
        try:
            async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=3.0) as client:
                res = await client.get(url, params=params)
                if res.status_code == 200:
                    data = res.json()
                    p = to_number(data.get("price"))
                    if p and p > 0:
                        return p
        except Exception:
            continue
    return None

async def fetch_market_by_slug(slug: str) -> Optional[Dict]:
    url = f"{settings.GAMMA_BASE_URL}/markets"
    params = {"slug": slug}
    proxy = get_proxy_url_for(url)
    async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=8.0) as client:
        res = await client.get(url, params=params)
        res.raise_for_status()
        data = res.json()
    market = data[0] if isinstance(data, list) and data else data
    return market if market else None

async def fetch_live_events_by_series_id(series_id: str, limit: int = 20) -> List[Dict]:
    url = f"{settings.GAMMA_BASE_URL}/events"
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    params = {
        "series_id": series_id,
        "active": "true",
        "closed": "false",
        "end_date_min": now_iso,
        "limit": limit
    }
    proxy = get_proxy_url_for(url)
    async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=8.0) as client:
        res = await client.get(url, params=params)
        res.raise_for_status()
        data = res.json()
    return data if isinstance(data, list) else []

async def fetch_available_series(timeframe: Optional[str] = None) -> List[Dict]:
    """Fetch available Up or Down series for both 15m and 5m market strategies."""
    url = f"{settings.GAMMA_BASE_URL}/events"
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    proxy = get_proxy_url_for(url)

    series_map: Dict[str, Dict] = {
        "10192": {"series_id": "10192", "title": "[15M] BTC Up or Down 15m", "slug": "btc-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "10212": {"series_id": "10212", "title": "[15M] ETH Up or Down 15m", "slug": "eth-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "10423": {"series_id": "10423", "title": "[15M] SOL Up or Down 15m", "slug": "sol-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "10422": {"series_id": "10422", "title": "[15M] XRP Up or Down 15m", "slug": "xrp-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "11330": {"series_id": "11330", "title": "[15M] BNB Up or Down 15m", "slug": "bnb-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "11328": {"series_id": "11328", "title": "[15M] DOGE Up or Down 15m", "slug": "doge-up-or-down-15m", "timeframe": "15m", "candle_window_minutes": 15},
        "10684": {"series_id": "10684", "title": "[5M] BTC Up or Down 5m", "slug": "btc-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
        "10683": {"series_id": "10683", "title": "[5M] ETH Up or Down 5m", "slug": "eth-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
        "10686": {"series_id": "10686", "title": "[5M] SOL Up or Down 5m", "slug": "sol-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
        "10685": {"series_id": "10685", "title": "[5M] XRP Up or Down 5m", "slug": "xrp-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
        "11326": {"series_id": "11326", "title": "[5M] BNB Up or Down 5m", "slug": "bnb-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
        "11325": {"series_id": "11325", "title": "[5M] DOGE Up or Down 5m", "slug": "doge-up-or-down-5m", "timeframe": "5m", "candle_window_minutes": 5},
    }

    tags_to_check = [("102467", "15m", 15), ("102892", "5m", 5)]
    if timeframe == "15m":
        tags_to_check = [("102467", "15m", 15)]
    elif timeframe == "5m":
        tags_to_check = [("102892", "5m", 5)]

    async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=8.0) as client:
        for tag_id, tf, mins in tags_to_check:
            try:
                params = {
                    "active": "true",
                    "closed": "false",
                    "end_date_min": now_iso,
                    "limit": 100,
                    "tag_id": tag_id,
                }
                res = await client.get(url, params=params)
                if res.status_code != 200:
                    continue
                events = res.json()
                for e in events:
                    if not isinstance(e, dict):
                        continue
                    series_slug = e.get("seriesSlug", "") or ""
                    if f"up-or-down-{tf}" not in series_slug:
                        continue
                    sid = e.get("series_id")
                    if not sid and e.get("series") and isinstance(e["series"], list) and len(e["series"]) > 0:
                        sid = e["series"][0].get("id")
                    if sid:
                        asset = series_slug.split("-")[0].upper()
                        series_map[str(sid)] = {
                            "series_id": str(sid),
                            "title": f"[{tf.upper()}] {asset} Up or Down {tf}",
                            "slug": series_slug,
                            "timeframe": tf,
                            "candle_window_minutes": mins,
                        }
            except Exception:
                continue

    out = list(series_map.values())
    if timeframe in ("5m", "15m"):
        out = [s for s in out if s.get("timeframe") == timeframe]
    return sorted(out, key=lambda x: (x.get("candle_window_minutes", 15), x["title"]))

async def fetch_available_5m_series() -> List[Dict]:
    return await fetch_available_series("5m")

async def fetch_available_15m_series() -> List[Dict]:
    return await fetch_available_series("15m")

def flatten_event_markets(events: List[Dict]) -> List[Dict]:
    out = []
    for e in events:
        markets = e.get("markets", [])
        if isinstance(markets, list):
            out.extend(markets)
    return out

async def fetch_clob_price(token_id: str, side: str) -> Optional[float]:
    url = f"{settings.CLOB_BASE_URL}/price"
    params = {"token_id": token_id, "side": side}
    proxy = get_proxy_url_for(url)
    async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
        res = await client.get(url, params=params)
        res.raise_for_status()
        data = res.json()
    return to_number(data.get("price"))

async def fetch_order_book(token_id: str) -> Dict:
    url = f"{settings.CLOB_BASE_URL}/book"
    params = {"token_id": token_id}
    proxy = get_proxy_url_for(url)
    async with httpx.AsyncClient(proxy=proxy if proxy else None, timeout=5.0) as client:
        res = await client.get(url, params=params)
        res.raise_for_status()
        return res.json()

def summarize_order_book(book: Dict, depth_levels: int = 5) -> Dict:
    bids = book.get("bids", [])
    asks = book.get("asks", [])

    best_bid = None
    if bids:
        for lvl in bids:
            p = to_number(lvl.get("price"))
            if p is not None:
                best_bid = max(best_bid, p) if best_bid is not None else p

    best_ask = None
    if asks:
        for lvl in asks:
            p = to_number(lvl.get("price"))
            if p is not None:
                best_ask = min(best_ask, p) if best_ask is not None else p

    spread = best_ask - best_bid if best_bid is not None and best_ask is not None else None
    bid_liquidity = sum(to_number(lvl.get("size")) or 0 for lvl in bids[:depth_levels])
    ask_liquidity = sum(to_number(lvl.get("size")) or 0 for lvl in asks[:depth_levels])

    return {
        "bestBid": best_bid,
        "bestAsk": best_ask,
        "spread": spread,
        "bidLiquidity": bid_liquidity,
        "askLiquidity": ask_liquidity
    }

def sweep_sell(bids: List[Dict], size: float) -> Optional[float]:
    """Calculate the effective VWAP sell price for `size` shares against order book bids.
    Returns None if book has 0 liquidity."""
    if not bids or size <= 0:
        return None
    sorted_bids = []
    for b in bids:
        p = to_number(b.get("price"))
        s = to_number(b.get("size"))
        if p is not None and s is not None and s > 0:
            sorted_bids.append((p, s))
    sorted_bids.sort(key=lambda x: x[0], reverse=True)

    rem = size
    total_val = 0.0
    total_size = 0.0
    for p, s in sorted_bids:
        take = min(rem, s)
        total_val += take * p
        total_size += take
        rem -= take
        if rem <= 0:
            break
    if total_size <= 0:
        return None
    return total_val / total_size
