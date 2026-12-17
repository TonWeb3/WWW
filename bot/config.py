import os
import json
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import List, Dict, Any, Optional

CONFIG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config.json"))


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8', extra='ignore')

    MODE: str = "paper"  # "paper" or "live"
    PAPER_BALANCE_USD: float = 1000.0
    PRIVATE_KEY: str = ""
    AUTH_USERNAME: str = ""
    AUTH_PASSWORD_HASH: str = ""

    # ── Live trading (Polymarket CLOB V2) ───────────────────────────────────────
    # The wallet is DERIVED from PRIVATE_KEY (hex key or 12/24-word seed phrase) and
    # auto-detected: deposit-wallet (V2, signature_type 3) first, then legacy proxy /
    # safe — whichever actually holds pUSD. Optionally override via FUNDER_ADDRESS.
    CLOB_MAX_SLIPPAGE: float = 0.05  # marketable-limit buffer above the quote (probability units)
    EXIT_MAX_RETRIES: int = 3
    FUNDER_ADDRESS: str = ""         # optional explicit deposit/funder wallet override
    ORDER_SIGNER: str = "auto"       # order signer mode: auto, wallet, or eoa
    CLOB_ALLOW_PARTIAL_FILL: bool = True  # FAK / partial fills allowed for thin books
    RELAYER_API_KEY: str = ""        # Polymarket relayer API key (sponsors gasless on-chain setup)
    ALCHEMY_API_KEY: str = ""        # optional: dedicated Polygon RPC for chain reads

    # ── FAK & Entry Retries ─────────────────────────────────────────────────────
    COPY_RETRY_INTERVAL_MS: int = 100
    COPY_MAX_RETRIES: int = 5
    LIVE_FAK: Dict[str, Any] = {}

    SYMBOL: str = "BTCUSDT"
    BINANCE_BASE_URL: str = "https://api.binance.com"
    GAMMA_BASE_URL: str = "https://gamma-api.polymarket.com"
    CLOB_BASE_URL: str = "https://clob.polymarket.com"

    POLL_INTERVAL_MS: int = 500
    CANDLE_WINDOW_MINUTES: int = 5

    # Risk per trade: "percent" = RISK_VALUE% of balance; "fixed" = RISK_VALUE dollars.
    RISK_TYPE: str = "percent"
    RISK_VALUE: float = 10.0

    # ── Latency-arb entry engine ────────────────────────────────────────────────
    # Fair probability (fast, from Binance spot) vs Polymarket's implied price.
    # Enter when EV = fair - ask_price clears EV_THRESHOLD (the book looks stale).
    EV_THRESHOLD: float = 0.04          # require >= this expected value per $1 share (after price)
    MIN_PROB_EV: float = 0.55           # don't bet near-coinflips even if EV looks positive
    MIN_BOOK_LIQUIDITY_USD: float = 20.0  # skip if the ask side can't absorb the stake
    MAX_BOOK_AGE_S: float = 3.0

    # After a window expires, wait this long for Polymarket to publish its OFFICIAL
    # outcome before falling back to our own close-vs-open comparison. Without this the
    # local fallback always won the race and the authoritative result was never used.
    AUTHORITATIVE_SETTLE_WAIT_S: float = 60.0

    # Close-and-flip the open position on a strong opposite signal
    FLIP_ENABLED: bool = False
    FLIP_MIN_CONVICTION: float = 0.80   # opposite side's adjusted prob must be >= this
    FLIP_MIN_MINUTES_LEFT: float = 3.0  # and at least this much time left in the 5m window

    RSI_PERIOD: int = 14

    # ── Capital Extractor (Auto-Withdrawal) ─────────────────────────────────────
    AUTO_WITHDRAW_ENABLED: bool = False
    WITHDRAW_TRIGGER_BALANCE: float = 200.0
    WITHDRAW_AMOUNT: float = 100.0
    WITHDRAW_ADDRESS: str = ""
    WITHDRAW_AUTO_RESUME: bool = True
    WITHDRAW_RESUME_AFTER: str = "flat"  # "flat" or "next_window"

    # ── Telegram Notifications ─────────────────────────────────────────────────
    TELEGRAM_ENABLED: bool = False
    TELEGRAM_BOT_TOKEN: str = ""

    # Polymarket
    POLYMARKET_SLUG: str = os.getenv("POLYMARKET_SLUG", "")
    POLYMARKET_SERIES_ID: str = os.getenv("POLYMARKET_SERIES_ID", "10684")
    POLYMARKET_SERIES_SLUG: str = os.getenv("POLYMARKET_SERIES_SLUG", "btc-up-or-down-5m")
    POLYMARKET_AUTO_SELECT_LATEST: bool = os.getenv("POLYMARKET_AUTO_SELECT_LATEST", "true").lower() == "true"
    POLYMARKET_LIVE_DATA_WS_URL: str = os.getenv("POLYMARKET_LIVE_WS_URL", "wss://ws-live-data.polymarket.com")
    POLYMARKET_UP_LABEL: str = os.getenv("POLYMARKET_UP_LABEL", "Up")
    POLYMARKET_DOWN_LABEL: str = os.getenv("POLYMARKET_DOWN_LABEL", "Down")

    # Chainlink
    POLYGON_RPC_URL: str = os.getenv("POLYGON_RPC_URL", "https://polygon.drpc.org")
    POLYGON_RPC_URLS: List[str] = [url.strip() for url in os.getenv("POLYGON_RPC_URLS", "").split(",") if url.strip()]
    POLYGON_WSS_URL: str = os.getenv("POLYGON_WSS_URL", "wss://polygon-bor-rpc.publicnode.com")
    POLYGON_WSS_URLS: List[str] = [url.strip() for url in os.getenv("POLYGON_WSS_URLS", "").split(",") if url.strip()]
    CHAINLINK_BTC_USD_AGGREGATOR: str = os.getenv("CHAINLINK_BTC_USD_AGGREGATOR", "0xc907E116054Ad103354f2D350FD2514433D57F6f")

    CHAINLINK_AGGREGATORS: Dict[str, str] = {
        "BTC": "0xc907E116054Ad103354f2D350FD2514433D57F6f",
        "ETH": "0xF9680D99D6C9589e2a93a78A04A279e509205945",
        "SOL": "0x39771505D18301D239916F4C88367A6010F7D2e3",
        "XRP": "0x3454796324D6469C3110996E2E10972688045F19",
        "DOGE": "0xbAf93Ba318f77363f82E8896a2E830206121D506",
        "BNB": "0x82a6C67606bdc0409f959f60608226064223A57c"
    }

    def alchemy_rpc_url(self) -> str:
        """Dedicated Polygon RPC for chain reads (pUSD balance, wallet derivation).
        Empty string => the library's default public RPC."""
        return f"https://polygon-mainnet.g.alchemy.com/v2/{self.ALCHEMY_API_KEY}" if self.ALCHEMY_API_KEY else ""

    def get_aggregator(self, symbol: str) -> str:
        s = symbol.upper()
        if s.endswith("USDT"): s = s[:-4]
        return self.CHAINLINK_AGGREGATORS.get(s, self.CHAINLINK_BTC_USD_AGGREGATOR)

    # Proxy
    HTTP_PROXY: str = os.getenv("HTTP_PROXY", os.getenv("http_proxy", ""))
    HTTPS_PROXY: str = os.getenv("HTTPS_PROXY", os.getenv("https_proxy", ""))
    ALL_PROXY: str = os.getenv("ALL_PROXY", os.getenv("all_proxy", ""))
    PRICE_STREAM: Dict[str, Any] = {}

def normalize_funder_address(addr: str) -> str:
    """Validate and checksum user-specified funder/deposit wallet address."""
    addr = (addr or "").strip()
    if not addr or not addr.startswith("0x") or len(addr) != 42:
        return ""
    try:
        from eth_utils import to_checksum_address
        return to_checksum_address(addr)
    except Exception:
        return addr


def normalize_private_key(secret: str) -> str:
    """Accept either a raw hex private key or a 12/24-word seed phrase and return a
    hex private key. EOA only — the trading wallet is derived from this secret and
    nothing else. Returns "" for empty input. Raises if a seed phrase can't be parsed."""
    secret = (secret or "").strip()
    if not secret:
        return ""
    # A mnemonic is several space-separated words; a private key is a single token.
    if len(secret.split()) >= 12:
        from eth_account import Account
        Account.enable_unaudited_hdwallet_features()
        key = Account.from_mnemonic(secret).key.hex()
        return key if key.startswith("0x") else "0x" + key
    return secret


def normalize_order_signer(val: Any) -> Optional[str]:
    """Validate order signer setting: auto, wallet, or eoa."""
    if not val:
        return "auto"
    s = str(val).strip().lower()
    if s in ("auto", "wallet", "eoa"):
        return s
    return None


# ── Private key & secret encryption at rest (config.json) ─────────────────────
_DPAPI_PREFIX = "dpapi:"
_FERNET_PREFIX = "fernet:"
_SCRYPT_PREFIX = "scrypt:"


def is_encrypted_private_key(val: str) -> bool:
    s = (val or "").strip()
    return s.startswith(_DPAPI_PREFIX) or s.startswith(_FERNET_PREFIX)


def _dpapi_protect(data: bytes) -> bytes:
    import ctypes
    from ctypes import wintypes

    class DATA_BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    crypt32.CryptProtectData.argtypes = [
        ctypes.POINTER(DATA_BLOB), wintypes.LPCWSTR, ctypes.POINTER(DATA_BLOB),
        ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(DATA_BLOB),
    ]
    crypt32.CryptProtectData.restype = wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p

    in_buf = ctypes.create_string_buffer(data, len(data))
    in_blob = DATA_BLOB(len(data), in_buf)
    out_blob = DATA_BLOB()
    if not crypt32.CryptProtectData(
        ctypes.byref(in_blob), "PolymarketBotPrivateKey", None, None, None, 0x1, ctypes.byref(out_blob)
    ):
        raise RuntimeError(f"DPAPI CryptProtectData failed (err={ctypes.GetLastError()})")
    try:
        return ctypes.string_at(out_blob.pbData, out_blob.cbData)
    finally:
        kernel32.LocalFree(out_blob.pbData)


def _dpapi_unprotect(data: bytes) -> bytes:
    import ctypes
    from ctypes import wintypes

    class DATA_BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    crypt32.CryptUnprotectData.argtypes = [
        ctypes.POINTER(DATA_BLOB), ctypes.POINTER(wintypes.LPWSTR), ctypes.POINTER(DATA_BLOB),
        ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(DATA_BLOB),
    ]
    crypt32.CryptUnprotectData.restype = wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p

    in_buf = ctypes.create_string_buffer(data, len(data))
    in_blob = DATA_BLOB(len(data), in_buf)
    out_blob = DATA_BLOB()
    if not crypt32.CryptUnprotectData(
        ctypes.byref(in_blob), None, None, None, None, 0x1, ctypes.byref(out_blob)
    ):
        raise RuntimeError(f"DPAPI CryptUnprotectData failed (err={ctypes.GetLastError()})")
    try:
        return ctypes.string_at(out_blob.pbData, out_blob.cbData)
    finally:
        kernel32.LocalFree(out_blob.pbData)


def _get_fernet():
    from cryptography.fernet import Fernet
    key = (os.environ.get("BOT_KEY_ENCRYPTION_KEY") or "").strip()
    if not key:
        key_path = os.path.join(os.path.expanduser("~"), ".polymarket_bot_master.key")
        if os.path.exists(key_path):
            with open(key_path, "r", encoding="utf-8") as f:
                key = f.read().strip()
        else:
            key = Fernet.generate_key().decode("ascii")
            with open(key_path, "w", encoding="utf-8") as f:
                f.write(key)
            try:
                os.chmod(key_path, 0o600)
            except Exception:
                pass
    return Fernet(key.encode("ascii"))


def encrypt_private_key(secret: str) -> str:
    """Encrypt a private key for storage in config.json (Windows DPAPI or Fernet)."""
    s = (secret or "").strip()
    if not s:
        return ""
    if is_encrypted_private_key(s):
        return s
    norm = normalize_private_key(s)
    if not norm:
        return ""
    import base64, sys
    if sys.platform == "win32":
        blob = _dpapi_protect(norm.encode("utf-8"))
        return _DPAPI_PREFIX + base64.b64encode(blob).decode("ascii")
    token = _get_fernet().encrypt(norm.encode("utf-8")).decode("ascii")
    return _FERNET_PREFIX + token


def decrypt_private_key(stored: str) -> str:
    """Decrypt a stored private key from config.json (passes legacy plaintext through)."""
    s = (stored or "").strip()
    if not s:
        return ""
    import base64, sys
    if s.startswith(_DPAPI_PREFIX):
        if sys.platform != "win32":
            print("Warning: Found Windows DPAPI-encrypted secret on non-Windows OS; please re-enter it in config.json.")
            return ""
        raw = base64.b64decode(s[len(_DPAPI_PREFIX):])
        return _dpapi_unprotect(raw).decode("utf-8")
    if s.startswith(_FERNET_PREFIX):
        token = s[len(_FERNET_PREFIX):].encode("ascii")
        return _get_fernet().decrypt(token).decode("utf-8")
    return s


def encrypt_secret(value: str) -> str:
    """Encrypt an arbitrary secret string at rest (DPAPI on Windows, Fernet on Linux/macOS)."""
    s = (value or "").strip()
    if not s:
        return ""
    if is_encrypted_private_key(s):
        return s
    import base64, sys
    if sys.platform == "win32":
        blob = _dpapi_protect(s.encode("utf-8"))
        return _DPAPI_PREFIX + base64.b64encode(blob).decode("ascii")
    token = _get_fernet().encrypt(s.encode("utf-8")).decode("ascii")
    return _FERNET_PREFIX + token


def decrypt_secret(stored: str) -> str:
    """Decrypt a secret encrypted by encrypt_secret (passes legacy plaintext through)."""
    return decrypt_private_key(stored)


def is_hashed_password(val: str) -> bool:
    return (val or "").strip().startswith(_SCRYPT_PREFIX)


def hash_password(password: str) -> str:
    """Hash a dashboard password using memory-hard scrypt with a unique 16-byte salt."""
    p = password or ""
    if not p:
        return ""
    if is_hashed_password(p):
        return p.strip()
    import base64, hashlib
    salt = os.urandom(16)
    dk = hashlib.scrypt(p.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32)
    return f"{_SCRYPT_PREFIX}{base64.b64encode(salt).decode('ascii')}:{base64.b64encode(dk).decode('ascii')}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Constant-time verification of a plaintext password against a stored scrypt hash."""
    s = (stored_hash or "").strip()
    if not password or not s.startswith(_SCRYPT_PREFIX):
        return False
    import base64, hashlib, hmac
    try:
        body = s[len(_SCRYPT_PREFIX):]
        salt_b64, dk_b64 = body.split(":", 1)
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(dk_b64)
        actual = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=len(expected))
        return hmac.compare_digest(actual, expected)
    except Exception:
        return False


# ── FAK & Entry Retries config helpers ────────────────────────────────────────
FAK_DEFAULTS: Dict[str, Any] = {
    "enabled": True,
    "order_type": "FAK",
    "cap_cents": 5.0,
    "high_cap_cents": 5.0,
    "high_from_price": 0.55,
    "stake_pct": 0.0,
    "max_retries": 5,
    "retry_interval_ms": 100,
    "count_fee": True,
    "fee_rate": 0.05,
}

_FAK_RANGES: Dict[str, Any] = {
    "cap_cents": (0.0, 99.0, "cap_cents must be 0 to 99"),
    "high_cap_cents": (0.0, 99.0, "high_cap_cents must be 0 to 99"),
    "high_from_price": (0.01, 1.0, "high_from_price must be 0.01 to 1"),
    "stake_pct": (0.0, 100.0, "stake_pct must be 0 to 100"),
    "max_retries": (1.0, 20.0, "max_retries must be 1 to 20"),
    "retry_interval_ms": (10.0, 5000.0, "retry_interval_ms must be 10 to 5000"),
    "fee_rate": (0.0, 1.0, "fee_rate must be 0 to 1"),
}


def _fak_bool(v: Any, label: str = "value") -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)) and v in (0, 1):
        return bool(v)
    if isinstance(v, str) and v.strip().lower() in ("true", "false", "1", "0", "on", "off", "yes", "no"):
        return v.strip().lower() in ("true", "1", "on", "yes")
    raise ValueError(f"{label} must be true or false")


def _fak_num(v: Any) -> Optional[float]:
    if isinstance(v, bool) or v is None:
        return None
    try:
        import math
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def fak_merged(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    out = dict(FAK_DEFAULTS)
    if not isinstance(cfg, dict):
        return out
    ot = str(cfg.get("order_type") or "FAK").strip().upper()
    if ot in ("FAK", "FOK"):
        out["order_type"] = ot
    for k in ("enabled", "count_fee"):
        if k in cfg:
            try:
                out[k] = _fak_bool(cfg[k], k)
            except ValueError:
                pass
    for k, (lo, hi, _) in _FAK_RANGES.items():
        x = _fak_num(cfg.get(k))
        if x is not None and lo <= x <= hi:
            out[k] = int(round(x)) if k in ("max_retries", "retry_interval_ms") else float(x)
    return out


def fak_normalize(cfg: Any, base: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    if not isinstance(cfg, dict):
        raise ValueError("live_fak settings must be an object")
    target = dict(fak_merged(base) if base else FAK_DEFAULTS)
    out: Dict[str, Any] = {}
    if "order_type" in cfg:
        ot = str(cfg.get("order_type") or "").strip().upper()
        if ot in ("FAK", "FOK"):
            out["order_type"] = ot
        else:
            raise ValueError("order_type must be FAK or FOK")
    for k in ("enabled", "count_fee"):
        if k in cfg:
            out[k] = _fak_bool(cfg[k], k)
    for k, (lo, hi, msg) in _FAK_RANGES.items():
        if k in cfg and cfg[k] is not None:
            x = _fak_num(cfg[k])
            if x is None or not (lo <= x <= hi):
                raise ValueError(msg)
            out[k] = int(round(x)) if k in ("max_retries", "retry_interval_ms") else round(float(x), 4)
    target.update(out)
    return fak_merged(target)


def load_settings():
    base_settings = Settings()
    try:                                   # PATCH: price stream — its defaults
        from bot import polybolt as _polybolt
        base_settings.PRICE_STREAM = _polybolt.merged({})
    except Exception:
        base_settings.PRICE_STREAM = {}
    base_settings.LIVE_FAK = dict(FAK_DEFAULTS)
    config_path = CONFIG_PATH if os.path.exists(CONFIG_PATH) else "config.json"
    if os.path.exists(config_path):
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                config_data = json.load(f)

            _cfg_dirty = False
            if "mode" in config_data: base_settings.MODE = config_data["mode"]
            if "paper_balance_usd" in config_data: base_settings.PAPER_BALANCE_USD = config_data["paper_balance_usd"]

            if "auth" in config_data and isinstance(config_data["auth"], dict):
                _auth = config_data["auth"]
                _raw_user = str(_auth.get("username") or "").strip()
                _raw_pass = str(_auth.get("password") or "")
                if _raw_user:
                    base_settings.AUTH_USERNAME = decrypt_secret(_raw_user).strip()
                    if base_settings.AUTH_USERNAME and not is_encrypted_private_key(_raw_user):
                        _auth["username"] = encrypt_secret(base_settings.AUTH_USERNAME)
                        _cfg_dirty = True
                if _raw_pass:
                    if is_hashed_password(_raw_pass):
                        base_settings.AUTH_PASSWORD_HASH = _raw_pass.strip()
                    else:
                        base_settings.AUTH_PASSWORD_HASH = hash_password(_raw_pass)
                        _auth["password"] = base_settings.AUTH_PASSWORD_HASH
                        _cfg_dirty = True

            if "private_key" in config_data and str(config_data["private_key"] or "").strip():
                _raw_pk = str(config_data["private_key"]).strip()
                base_settings.PRIVATE_KEY = normalize_private_key(decrypt_private_key(_raw_pk))
                if base_settings.PRIVATE_KEY and not is_encrypted_private_key(_raw_pk):
                    config_data["private_key"] = encrypt_private_key(base_settings.PRIVATE_KEY)
                    _cfg_dirty = True

            if _cfg_dirty:
                try:
                    _tmp_cfg = f"{config_path}.tmp"
                    with open(_tmp_cfg, "w", encoding="utf-8") as _wf:
                        json.dump(config_data, _wf, indent=2)
                    os.replace(_tmp_cfg, config_path)
                except Exception:
                    pass

            if "live_fak" in config_data:
                try:
                    base_settings.LIVE_FAK = fak_normalize(config_data["live_fak"])
                    base_settings.COPY_RETRY_INTERVAL_MS = int(base_settings.LIVE_FAK.get("retry_interval_ms", 100))
                    base_settings.COPY_MAX_RETRIES = int(base_settings.LIVE_FAK.get("max_retries", 5))
                except Exception as e:
                    print(f"Warning: Failed to load live_fak config: {e}")

            if "relayer" in config_data:
                rl = config_data["relayer"]
                if "api_key" in rl and rl["api_key"]: base_settings.RELAYER_API_KEY = str(rl["api_key"]).strip()

            if "live" in config_data:
                live = config_data["live"]
                if "max_slippage" in live: base_settings.CLOB_MAX_SLIPPAGE = float(live["max_slippage"])
                if "exit_max_retries" in live: base_settings.EXIT_MAX_RETRIES = int(live["exit_max_retries"])
                if "allow_partial_fill" in live: base_settings.CLOB_ALLOW_PARTIAL_FILL = bool(live["allow_partial_fill"])
                if "order_signer" in live: base_settings.ORDER_SIGNER = normalize_order_signer(live["order_signer"]) or "auto"
                if "funder_address" in live and live["funder_address"]:
                    base_settings.FUNDER_ADDRESS = normalize_funder_address(live["funder_address"])
                if "relayer_api_key" in live and live["relayer_api_key"]:
                    base_settings.RELAYER_API_KEY = str(live["relayer_api_key"]).strip()
                if "alchemy_api_key" in live and live["alchemy_api_key"]:
                    base_settings.ALCHEMY_API_KEY = str(live["alchemy_api_key"]).strip()
            if "funder_address" in config_data and not base_settings.FUNDER_ADDRESS:
                base_settings.FUNDER_ADDRESS = normalize_funder_address(config_data["funder_address"])

            if "polymarket" in config_data:
                poly = config_data["polymarket"]
                if "gamma_base_url" in poly: base_settings.GAMMA_BASE_URL = poly["gamma_base_url"]
                if "clob_base_url" in poly: base_settings.CLOB_BASE_URL = poly["clob_base_url"]
                if "live_ws_url" in poly: base_settings.POLYMARKET_LIVE_DATA_WS_URL = poly["live_ws_url"]
                if "series_id" in poly: base_settings.POLYMARKET_SERIES_ID = poly["series_id"]
                if "series_slug" in poly: base_settings.POLYMARKET_SERIES_SLUG = poly["series_slug"]
                if "auto_select_latest" in poly: base_settings.POLYMARKET_AUTO_SELECT_LATEST = poly["auto_select_latest"]
                if "up_label" in poly: base_settings.POLYMARKET_UP_LABEL = poly["up_label"]
                if "down_label" in poly: base_settings.POLYMARKET_DOWN_LABEL = poly["down_label"]

            if "trading" in config_data:
                trading = config_data["trading"]
                if "symbol" in trading: base_settings.SYMBOL = trading["symbol"]
                if "binance_base_url" in trading: base_settings.BINANCE_BASE_URL = trading["binance_base_url"]
                if "candle_window_minutes" in trading: base_settings.CANDLE_WINDOW_MINUTES = trading["candle_window_minutes"]
                if "poll_interval_ms" in trading: base_settings.POLL_INTERVAL_MS = trading["poll_interval_ms"]
                if "risk_type" in trading: base_settings.RISK_TYPE = trading["risk_type"]
                if "risk_value" in trading: base_settings.RISK_VALUE = trading["risk_value"]

            if "ev" in config_data:
                ev = config_data["ev"]
                if "ev_threshold" in ev: base_settings.EV_THRESHOLD = float(ev["ev_threshold"])
                if "min_prob" in ev: base_settings.MIN_PROB_EV = float(ev["min_prob"])
                if "min_book_liquidity_usd" in ev: base_settings.MIN_BOOK_LIQUIDITY_USD = float(ev["min_book_liquidity_usd"])
                if "max_book_age_s" in ev: base_settings.MAX_BOOK_AGE_S = float(ev["max_book_age_s"])

            if "settlement" in config_data:
                st = config_data["settlement"]
                if "authoritative_settle_wait_s" in st:
                    base_settings.AUTHORITATIVE_SETTLE_WAIT_S = float(st["authoritative_settle_wait_s"])

            if "flip" in config_data:
                flip = config_data["flip"]
                if "enabled" in flip: base_settings.FLIP_ENABLED = bool(flip["enabled"])
                if "min_conviction" in flip: base_settings.FLIP_MIN_CONVICTION = float(flip["min_conviction"])
                if "min_minutes_left" in flip: base_settings.FLIP_MIN_MINUTES_LEFT = float(flip["min_minutes_left"])

            if "telegram" in config_data:
                tg = config_data["telegram"]
                if "enabled" in tg:
                    base_settings.TELEGRAM_ENABLED = bool(tg["enabled"])
                    base_settings.AUTO_WITHDRAW_ENABLED = base_settings.TELEGRAM_ENABLED
                if "bot_token" in tg: base_settings.TELEGRAM_BOT_TOKEN = str(tg["bot_token"]).strip()
                if "trigger_balance" in tg: base_settings.WITHDRAW_TRIGGER_BALANCE = float(tg["trigger_balance"])

            if "chainlink" in config_data:
                cl = config_data["chainlink"]
                if "polygon_rpc_url" in cl: base_settings.POLYGON_RPC_URL = cl["polygon_rpc_url"]
                if "polygon_wss_url" in cl: base_settings.POLYGON_WSS_URL = cl["polygon_wss_url"]
                if "btc_usd_aggregator" in cl: base_settings.CHAINLINK_BTC_USD_AGGREGATOR = cl["btc_usd_aggregator"]
                if "alchemy_api_key" in cl and not base_settings.ALCHEMY_API_KEY:
                    base_settings.ALCHEMY_API_KEY = str(cl["alchemy_api_key"]).strip()

            if "price_stream" in config_data:
                try:
                    from bot import polybolt as _polybolt
                    base_settings.PRICE_STREAM = _polybolt.normalize(config_data["price_stream"], base_settings.PRICE_STREAM)
                except Exception as e:
                    print(f"Warning: Failed to load price_stream config: {e}")

            # Legacy flat keys fallback
            if "auto_withdraw_enabled" in config_data and "capital_extractor" not in config_data:
                base_settings.AUTO_WITHDRAW_ENABLED = bool(config_data["auto_withdraw_enabled"])
            if "withdraw_trigger_balance" in config_data and "capital_extractor" not in config_data:
                base_settings.WITHDRAW_TRIGGER_BALANCE = float(config_data["withdraw_trigger_balance"])
            if "withdraw_amount" in config_data and "capital_extractor" not in config_data:
                base_settings.WITHDRAW_AMOUNT = float(config_data["withdraw_amount"])
            if "withdraw_address" in config_data and "capital_extractor" not in config_data:
                base_settings.WITHDRAW_ADDRESS = str(config_data["withdraw_address"]).strip()
            if "telegram_enabled" in config_data and "telegram" not in config_data:
                base_settings.TELEGRAM_ENABLED = bool(config_data["telegram_enabled"])
            if "telegram_bot_token" in config_data and "telegram" not in config_data:
                base_settings.TELEGRAM_BOT_TOKEN = str(config_data["telegram_bot_token"]).strip()

        except Exception as e:
            print(f"Warning: Failed to load config.json: {e}")

    return base_settings

settings = load_settings()
