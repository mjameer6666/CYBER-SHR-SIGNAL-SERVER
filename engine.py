"""CYBER SHR 1K Signal Engine — public market data analysis.

দুই মোড:
- spot (ডিফল্ট, আগের আচরণ): Binance Futures fapi প্রথমে, দেশ থেকে
  আটকানো (451) হলে Binance Spot mirror (funding/OI নেই)।
- futures: Binance Futures এখান থেকে ও Render থেকে 451 আটকানো, তাই
  Bitget USDT-Futures public ডেটা (আসল funding/OI/order book/long-short),
  Bitget ব্যর্থ হলে OKX USDT-SWAP fallback। দাম Binance-এর প্রায় একই,
  হুবহু নয়। আসল order কখনো নয়।
"""
from __future__ import annotations
import asyncio
import html as _html
import re
import time
import xml.etree.ElementTree as _ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from config import CONFIG
from indicators import candle_features, rsi as _rsi, atr_pct as _atr_pct

BASE = "https://fapi.binance.com"
SPOT_BASE = "https://data-api.binance.vision"
BITGET_BASE = "https://api.bitget.com"
OKX_BASE = "https://www.okx.com"

ENGINE_VERSION = "4.17.0"

FUTURES_SOURCE_LABELS = {
    "bitget": "Bitget ডেটা (দাম প্রায় একই)",
    "okx": "OKX ডেটা (দাম প্রায় একই)",
}


def futures_source_label(source: str | None) -> str:
    return FUTURES_SOURCE_LABELS.get(source or "bitget", FUTURES_SOURCE_LABELS["bitget"])


# শেষ কোন উৎস থেকে ডেটা এসেছে (health/scan-এ দেখানোর জন্য)
_data_mode = {"mode": "unknown"}

# Futures ডেটার অবস্থা (health-এর জন্য)
_futures_state: dict[str, Any] = {
    "source": None,          # শেষ সফল উৎস: "bitget" / "okx"
    "last_ok_at": None,      # epoch ms
    "last_error": None,      # শেষ ব্যর্থতার সংক্ষিপ্ত বিবরণ
    "universe_symbols": 0,   # শেষ universe-এ মোট কয়েন
}


def get_data_source() -> str:
    mode = _data_mode["mode"]
    if mode == "futures":
        return "futures"
    if mode == "spot-mirror":
        return "spot-mirror (funding/OI নেই)"
    return "unknown"


def get_futures_status() -> dict[str, Any]:
    """Futures ডেটার অবস্থা — /health-এ দেখানোর জন্য।"""
    return {
        "available": True,
        "primary": "bitget",
        "fallback": "okx",
        "last_source": _futures_state["source"],
        "data_source": futures_source_label(_futures_state["source"]),
        "last_ok_at": _futures_state["last_ok_at"],
        "last_error": _futures_state["last_error"],
        "universe_symbols": _futures_state["universe_symbols"],
        "oi_cache_symbols": len(_oi_cache),
        "note": (
            "Binance Futures এই দেশ/Render থেকে 451 আটকানো বলে Futures ডেটা "
            "Bitget থেকে আসে (ব্যর্থ হলে OKX)। দাম প্রায় একই, হুবহু নয়। আসল order নয়।"
        ),
    }


# আসল MTF: 4h/1h দিক, 15m সেটআপ, 5m এন্ট্রি (primary interval আলাদা হতে পারে)
INTERVALS = ("5m", "15m", "1h", "4h")
_MTF_WEIGHTS = {"4h": 3, "1h": 2, "15m": 1, "5m": 1}

# Stablecoin/fiat base — এগুলোতে BUY/SELL সিগন্যাল ও paper ট্রেড অর্থহীন
# (লাইভে UUSDT-তে SELL paper position খুলেছিল)। Universe থেকে বাদ।
_STABLE_BASES = {
    "USDC", "FDUSD", "TUSD", "DAI", "BUSD", "USDP", "USD1", "U", "USDE",
    "PYUSD", "USDS", "GUSD", "FRAX", "LUSD", "SUSD", "USDX", "RLUSD",
    "BFUSD", "EUR", "AEUR", "GBP", "XUSD", "USDG", "USDF", "USDY",
}
# Binance leveraged token (BTCUP ইত্যাদি) — সাধারণ কয়েনের সঙ্গে গুলাবেন না
# বলে নির্দিষ্ট তালিকা (JUP-এর মতো নাম যাতে বাদ না পড়ে)।
_LEVERAGED_SYMBOLS = {
    f"{b}{suf}USDT"
    for b in ("BTC", "ETH", "BNB", "XRP", "ADA", "LINK", "DOT", "LTC",
              "EOS", "TRX", "XLM", "ATOM", "BCH", "FIL", "AAVE", "DOGE",
              "SOL", "AVAX", "MATIC", "NEAR", "UNI", "SXP", "1INCH")
    for suf in ("UP", "DOWN", "BULL", "BEAR")
}


def _is_excluded_symbol(symbol: str) -> bool:
    symbol = str(symbol or "").upper()
    if symbol in _LEVERAGED_SYMBOLS:
        return True
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    return base in _STABLE_BASES

_INTERVAL_MS = {
    "1m": 60_000, "3m": 180_000, "5m": 300_000, "15m": 900_000,
    "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000,
}
_BITGET_GRANULARITY = {
    "1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m",
    "1h": "1H", "4h": "4H", "1d": "1D",
}
_OKX_BAR = {
    "1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m",
    "1h": "1H", "4h": "4H", "1d": "1Dutc",
}

# Simple in-memory universe cache (spot ও futures আলাদা)
_universe_cache: dict[str, Any] = {"ts": 0.0, "symbols": []}
_futures_universe_cache: dict[str, Any] = {"ts": 0.0, "symbols": [], "source": None}

# Open interest-এর আগের দেখা মান (source+symbol অনুযায়ী)।
# % বদল এই snapshot-এর সঙ্গে মাপা হয়; snapshot ~৫ মিনিট পরপর নবায়ন হয়
# যাতে বদলটা অর্থবহ হয় (প্রতি সেকেন্ডে বদলালে সবসময় প্রায় 0 আসত)।
# সার্ভার restart হলে প্রথম দেখায় বদল 0 — সৎ হিসাব।
_OI_SNAPSHOT_SEC = 300
# (source, symbol) -> [(ts, value), ...] শেষ ~১০ মিনিটের ইতিহাস
_oi_cache: dict[tuple[str, str], list[tuple[float, float]]] = {}


def _oi_baseline(source: str, symbol: str, current: float) -> float:
    """~৫ মিনিট আগের OI মান ফেরত দেয় (rolling), যাতে % বদল অর্থবহ হয়।

    আগের সংস্করণে snapshot নবায়নের পরের সব scan-এ বদল ~0 আসত, শুধু
    ৫ মিনিটে একবার আসল বদল দেখা যেত। ইতিহাস না থাকলে (restart-এর পর
    প্রথম দেখা) current-ই ফেরত — বদল 0, সৎ হিসাব।
    """
    now = time.time()
    hist = _oi_cache.setdefault((source, symbol), [])
    hist.append((now, current))
    # ১০ মিনিটের পুরোনো ফেলে দাও, কিন্তু অন্তত একটা পুরোনো রাখো
    while len(hist) > 2 and now - hist[0][0] > 600:
        hist.pop(0)
    target = now - _OI_SNAPSHOT_SEC
    older = [v for ts, v in hist if ts <= target]
    if older:
        return older[-1]
    # ৫ মিনিট আগের ডেটা নেই; সবচেয়ে পুরোনোটা অন্তত ৬০ সেকেন্ড আগের হলে সেটাই
    if hist and now - hist[0][0] >= 60:
        return hist[0][1]
    return current


def _futures_ok(source: str) -> None:
    _futures_state["source"] = source
    _futures_state["last_ok_at"] = int(time.time() * 1000)


def _futures_err(source: str, exc: Exception) -> None:
    _futures_state["last_error"] = f"{source}: {type(exc).__name__}: {exc}"[:200]


def _okx_inst_id(symbol: str) -> str:
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    return f"{base}-USDT-SWAP"


def _normalize_candle(ts, o, h, l, c, base_vol, quote_vol, interval: str) -> list:
    """Bitget/OKX candle → Binance kline ফরম্যাট (indicators/backtest/ml অপরিবর্তিত)।

    [openTime, open, high, low, close, baseVol, closeTime, quoteVol,
     0, takerBuyBase, takerBuyQuote, 0]
    taker ভাগ জানা নেই বলে অর্ধেক (neutral 0.5) ধরা হয়।
    """
    open_time = int(float(ts))
    base_v = _safe_num(base_vol)
    quote_v = _safe_num(quote_vol)
    return [
        open_time,
        str(o), str(h), str(l), str(c),
        str(base_v),
        open_time + _INTERVAL_MS.get(interval, 300_000) - 1,
        str(quote_v),
        0,
        str(base_v / 2),
        str(quote_v / 2),
        0,
    ]


def _safe_num(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# Cache: candle হিসাব শুধু বন্ধ candle দিয়ে হয়, তাই একই timeframe-এর
# ডেটা পরের candle বন্ধ হওয়া পর্যন্ত হুবহু একই — cache-এর মেয়াদ সেই
# সীমানা পর্যন্ত রাখলে ফল বদলায় না, কিন্তু বারবার scan প্রায় সঙ্গে
# সঙ্গে আসে (আগে মাত্র ১৫ সেকেন্ড cache ছিল, ১০০ কয়েনে ~৩৩ সেকেন্ড)।
_DEEP_CACHE_TTL = 25.0
_kline_cache: dict[tuple, tuple[float, Any]] = {}   # key -> (expiry, value)
_deep_cache: dict[tuple, tuple[float, Any]] = {}


def _cache_get(cache: dict, key: tuple, ttl: float | None = None):
    hit = cache.get(key)
    if hit and time.time() < hit[0]:
        return hit[1]
    return None


def _cache_put(cache: dict, key: tuple, value: Any, ttl: float = 15.0) -> None:
    if len(cache) > 4000:
        cache.clear()
    cache[key] = (time.time() + ttl, value)


def _kline_ttl(interval: str, end_time: int | None = None) -> float:
    """পরের candle বন্ধ হওয়া পর্যন্ত সেকেন্ড (ঐতিহাসিক ডেটা ১ ঘণ্টা)।"""
    if end_time:
        return 3600.0
    sec = _INTERVAL_MS.get(interval, 300_000) / 1000.0
    remain = sec - (time.time() % sec)
    # 4h/1d সীমানা উৎসভেদে আলাদা হতে পারে — সর্বোচ্চ ১ ঘণ্টা cache
    return max(5.0, min(remain + 2.0, 3600.0))


# Singleflight: একই ডেটা একসঙ্গে অনেকে চাইলে upstream-এ একটাই request
_inflight: dict[tuple, "asyncio.Future"] = {}


async def _singleflight(key: tuple, factory):
    fut = _inflight.get(key)
    if fut is not None:
        return await asyncio.shield(fut)
    fut = asyncio.get_running_loop().create_future()
    _inflight[key] = fut
    try:
        result = await factory()
        fut.set_result(result)
        return result
    except BaseException as exc:
        fut.set_exception(exc)
        # কেউ অপেক্ষা না করলে "exception never retrieved" সতর্কতা এড়াতে
        fut.exception()
        raise
    finally:
        _inflight.pop(key, None)


def _is_geo_block(exc: Exception) -> bool:
    """Binance Futures দেশ থেকে আটকানো (451/403) কিনা।"""
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) in (451, 403)


# একসঙ্গে upstream request-এর সীমা — বেশি parallel হলে Bitget 429 দেয়,
# retry-তে scan আরও ধীর হয়। ৩২টা একসঙ্গে যথেষ্ট দ্রুত ও নিরাপদ।
_http_sem: asyncio.Semaphore | None = None


def _get_http_sem() -> asyncio.Semaphore:
    global _http_sem
    if _http_sem is None:
        _http_sem = asyncio.Semaphore(32)
    return _http_sem


# tickers থেকে পাওয়া সব কয়েনের funding (এক call-এ) — deep_data-তে
# কয়েনপ্রতি আলাদা current-fund-rate call বাঁচে
_ticker_funding: dict[str, tuple[float, float]] = {}
# long/short ratio ৫ মিনিটে বদলায় — আলাদা cache
_ls_cache: dict[str, tuple[float, float]] = {}


class BinancePublic:
    """market="spot" (ডিফল্ট): Binance Futures প্রথমে, 451 হলে Spot mirror।
    market="futures": Bitget USDT-Futures, ব্যর্থ হলে OKX USDT-SWAP fallback।"""

    def __init__(self, client: httpx.AsyncClient, market: str = "spot"):
        self.client = client
        self.market = market if market in ("spot", "futures") else "spot"
        self.mode = _data_mode["mode"] if _data_mode["mode"] != "unknown" else None
        # futures মোডে শেষ সফল উৎস ("bitget"/"okx"); symbol অনুযায়ীও রাখা
        # হয় যাতে scan-এ এক কয়েন fallback হলেও বাকিদের লেবেল না বদলায়।
        self.futures_source: str | None = None
        self._symbol_source: dict[str, str] = {}

    @property
    def data_source(self) -> str:
        if self.market == "futures":
            return futures_source_label(self.futures_source)
        if self.mode == "spot-mirror":
            return "spot-mirror (funding/OI নেই)"
        return "futures"

    def data_source_for(self, symbol: str) -> str:
        if self.market == "futures":
            return futures_source_label(
                self._symbol_source.get(symbol) or self.futures_source
            )
        return self.data_source

    def _set_futures_source(self, source: str, symbol: str | None = None):
        self.futures_source = source
        if symbol:
            self._symbol_source[symbol] = source
        _futures_ok(source)

    def _set_mode(self, mode: str):
        self.mode = mode
        _data_mode["mode"] = mode

    async def _get_json(self, url: str, params: dict | None = None):
        """GET + 429/5xx-এ সীমিত retry (Retry-After মান্য, সর্বোচ্চ ৩ সেকেন্ড)।
        timeout ৮ সেকেন্ড — একটা ধীর কয়েন পুরো scan আটকে রাখবে না।"""
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                async with _get_http_sem():
                    response = await self.client.get(url, params=params, timeout=8)
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as exc:
                last_exc = exc
                status = exc.response.status_code
                if status != 429 and status < 500:
                    raise
                if attempt == 2:
                    raise
                try:
                    wait = float(exc.response.headers.get("Retry-After") or 0)
                except (TypeError, ValueError):
                    wait = 0.0
                await asyncio.sleep(min(max(wait, 0.4 * (attempt + 1)), 3.0))
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt >= 1:  # নেটওয়ার্ক ভুলে একবারই retry — দেরি কমাতে
                    raise
                await asyncio.sleep(0.4)
        raise last_exc  # pragma: no cover

    async def get(self, path: str, params: dict | None = None):
        return await self._get_json(BASE + path, params=params)

    async def get_spot(self, path: str, params: dict | None = None):
        return await self._get_json(SPOT_BASE + path, params=params)

    async def _get_bitget(self, path: str, params: dict | None = None):
        payload = await self._get_json(BITGET_BASE + path, params=params)
        if str(payload.get("code")) != "00000":
            raise RuntimeError(f"Bitget error {payload.get('code')}: {payload.get('msg')}")
        return payload.get("data")

    async def _get_okx(self, path: str, params: dict | None = None):
        payload = await self._get_json(OKX_BASE + path, params=params)
        if str(payload.get("code")) != "0":
            raise RuntimeError(f"OKX error {payload.get('code')}: {payload.get('msg')}")
        return payload.get("data")

    # ---------- Futures (Bitget প্রধান, OKX fallback) ----------
    async def _futures_tickers_bitget(self) -> list[dict]:
        rows = await self._get_bitget(
            "/api/v2/mix/market/tickers", {"productType": "USDT-FUTURES"}
        )
        out = []
        for t in rows or []:
            symbol = str(t.get("symbol") or "")
            if not symbol.endswith("USDT") or not symbol.isalnum():
                continue
            out.append({
                "symbol": symbol,
                "lastPrice": _safe_num(t.get("lastPr")),
                # Bitget change24h ভগ্নাংশে আসে (0.118 = +11.8%)
                "priceChangePercent": _safe_num(t.get("change24h")) * 100,
                "quoteVolume": _safe_num(t.get("quoteVolume")),
                "funding_rate": _safe_num(t.get("fundingRate")),
            })
        if not out:
            raise RuntimeError("Bitget tickers empty")
        now = time.time()
        for t in out:
            _ticker_funding[t["symbol"]] = (now + 180, t["funding_rate"])
        return out

    async def _futures_tickers_okx(self) -> list[dict]:
        rows = await self._get_okx(
            "/api/v5/market/tickers", {"instType": "SWAP"}
        )
        out = []
        for t in rows or []:
            inst = str(t.get("instId") or "")
            if not inst.endswith("-USDT-SWAP"):
                continue
            symbol = inst[: -len("-USDT-SWAP")] + "USDT"
            if not symbol.isalnum():
                continue
            last = _safe_num(t.get("last"))
            open24 = _safe_num(t.get("open24h"))
            out.append({
                "symbol": symbol,
                "lastPrice": last,
                "priceChangePercent": ((last / open24 - 1) * 100) if open24 else 0.0,
                # volCcy24h বেস কয়েনে; দাম দিয়ে গুণ করে USDT volume আন্দাজ
                "quoteVolume": _safe_num(t.get("volCcy24h")) * last,
                "funding_rate": 0.0,
            })
        if not out:
            raise RuntimeError("OKX tickers empty")
        return out

    async def futures_tickers(self) -> list[dict]:
        """সব Futures ticker Binance-আকারে (universe/gainers/losers-এর জন্য)।"""
        try:
            rows = await self._futures_tickers_bitget()
            self._set_futures_source("bitget")
            return [r for r in rows if not _is_excluded_symbol(r["symbol"])]
        except Exception as exc:
            _futures_err("bitget", exc)
            rows = await self._futures_tickers_okx()
            self._set_futures_source("okx")
            return [r for r in rows if not _is_excluded_symbol(r["symbol"])]

    async def _futures_klines_bitget(self, symbol: str, interval: str, limit: int,
                                     end_time: int | None = None):
        params = {
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "granularity": _BITGET_GRANULARITY.get(interval, "5m"),
            "limit": limit,
        }
        if end_time:
            params["endTime"] = end_time
        rows = await self._get_bitget("/api/v2/mix/market/candles", params)
        if not rows:
            raise RuntimeError(f"Bitget candles empty for {symbol}")
        # Bitget পুরোনো → নতুন ক্রমে দেয়; [ts,o,h,l,c,baseVol,quoteVol]
        return [
            _normalize_candle(r[0], r[1], r[2], r[3], r[4], r[5], r[6], interval)
            for r in rows
        ]

    async def _futures_klines_okx(self, symbol: str, interval: str, limit: int,
                                  end_time: int | None = None):
        params = {
            "instId": _okx_inst_id(symbol),
            "bar": _OKX_BAR.get(interval, "5m"),
            # OKX একবারে সর্বোচ্চ 300টা দেয়
            "limit": min(limit, 300),
        }
        if end_time:
            params["after"] = end_time
        rows = await self._get_okx("/api/v5/market/candles", params)
        if not rows:
            raise RuntimeError(f"OKX candles empty for {symbol}")
        # OKX নতুন → পুরোনো ক্রমে দেয়; [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm]
        return [
            _normalize_candle(r[0], r[1], r[2], r[3], r[4], r[6], r[7], interval)
            for r in reversed(rows)
        ]

    async def _futures_klines(self, symbol: str, interval: str, limit: int,
                              end_time: int | None = None):
        try:
            rows = await self._futures_klines_bitget(symbol, interval, limit, end_time)
            self._set_futures_source("bitget", symbol)
            return rows
        except Exception as exc:
            _futures_err("bitget", exc)
            try:
                rows = await self._futures_klines_okx(symbol, interval, limit, end_time)
            except Exception as okx_exc:
                _futures_err("okx", okx_exc)
                raise
            self._set_futures_source("okx", symbol)
            return rows

    async def _futures_deep_bitget(self, symbol: str, interval: str):
        period = interval if interval in ("5m", "15m") else "5m"
        base = {"symbol": symbol, "productType": "USDT-FUTURES"}
        # funding tickers-এর এক call থেকেই পাওয়া যায় (৩ মিনিট cache);
        # long/short ৫ মিনিট cache — দুটোতেই কয়েনপ্রতি call বাঁচে
        fund_hit = _ticker_funding.get(symbol)
        ls_hit = _ls_cache.get(symbol)
        calls: dict[str, Any] = {
            "depth": self._get_bitget(
                "/api/v2/mix/market/merge-depth",
                {**base, "precision": "scale0", "limit": 20}),
            "oi": self._get_bitget("/api/v2/mix/market/open-interest", base),
        }
        if not fund_hit or time.time() >= fund_hit[0]:
            calls["funding"] = self._get_bitget(
                "/api/v2/mix/market/current-fund-rate", base)
        if not ls_hit or time.time() >= ls_hit[0]:
            calls["ls"] = self._get_bitget(
                "/api/v2/mix/market/account-long-short",
                {**base, "period": period})
        keys = list(calls)
        parts = dict(zip(keys, await asyncio.gather(
            *calls.values(), return_exceptions=True)))
        # depth/funding/OI অপরিহার্য; long-short না এলে neutral 1.0
        for name in ("depth", "funding", "oi"):
            if isinstance(parts.get(name), Exception):
                raise parts[name]
        depth_raw = parts["depth"]
        depth = {
            "bids": [[str(p), str(q)] for p, q in (depth_raw.get("bids") or [])[:20]],
            "asks": [[str(p), str(q)] for p, q in (depth_raw.get("asks") or [])[:20]],
        }
        if "funding" in parts:
            funding = _safe_num((parts["funding"] or [{}])[0].get("fundingRate"))
            _ticker_funding[symbol] = (time.time() + 180, funding)
        else:
            funding = fund_hit[1]
        oi_list = (parts["oi"] or {}).get("openInterestList") or [{}]
        oi_value = _safe_num(oi_list[0].get("size"))
        if "ls" in parts and isinstance(parts["ls"], list) and parts["ls"]:
            long_short = _safe_num(parts["ls"][-1].get("longShortAccountRatio"), 1.0) or 1.0
            _ls_cache[symbol] = (time.time() + 300, long_short)
        elif ls_hit:
            long_short = ls_hit[1]
        else:
            long_short = 1.0
        return depth, funding, oi_value, long_short

    async def _futures_deep_okx(self, symbol: str):
        inst = _okx_inst_id(symbol)
        depth_raw, funding_raw, oi_raw = await asyncio.gather(
            self._get_okx("/api/v5/market/books", {"instId": inst, "sz": 20}),
            self._get_okx("/api/v5/public/funding-rate", {"instId": inst}),
            self._get_okx(
                "/api/v5/public/open-interest",
                {"instType": "SWAP", "instId": inst},
            ),
            return_exceptions=True,
        )
        for part in (depth_raw, funding_raw, oi_raw):
            if isinstance(part, Exception):
                raise part
        book = (depth_raw or [{}])[0]
        depth = {
            "bids": [[str(r[0]), str(r[1])] for r in (book.get("bids") or [])[:20]],
            "asks": [[str(r[0]), str(r[1])] for r in (book.get("asks") or [])[:20]],
        }
        funding = _safe_num((funding_raw or [{}])[0].get("fundingRate"))
        # oiCcy = বেস কয়েনে open interest
        oi_value = _safe_num((oi_raw or [{}])[0].get("oiCcy"))
        # OKX fallback-এ long/short নেওয়া হয় না — neutral 1.0
        return depth, funding, oi_value, 1.0

    async def _futures_deep_data(self, symbol: str, interval: str):
        """Binance deep_data-র আকারে ফেরত: (depth, oi_hist, premium, ls, taker)।

        funding/OI/order book/long-short আসল মান; taker ratio Bitget/OKX
        public থেকে পাওয়া যায় না বলে neutral 1.0 (score-এ দিক দেয় না)।
        OI % বদল মেমোরি ক্যাশের আগের snapshot-এর সঙ্গে।
        """
        try:
            depth, funding, oi_value, long_short = await self._futures_deep_bitget(
                symbol, interval
            )
            source = "bitget"
        except Exception as exc:
            _futures_err("bitget", exc)
            try:
                depth, funding, oi_value, long_short = await self._futures_deep_okx(symbol)
            except Exception as okx_exc:
                _futures_err("okx", okx_exc)
                # দুটোই ব্যর্থ — analyze_symbol PARTIAL দেখাবে
                return (okx_exc, [], {}, [], [])
            source = "okx"
        self._set_futures_source(source, symbol)
        baseline = _oi_baseline(source, symbol, oi_value)
        oi_hist = [
            {"sumOpenInterest": baseline, "sumOpenInterestValue": baseline},
            {"sumOpenInterest": oi_value, "sumOpenInterestValue": oi_value},
        ]
        return (
            depth,
            oi_hist,
            {"lastFundingRate": funding},
            [{"longShortRatio": long_short}],
            [{"buySellRatio": 1.0}],
        )

    async def universe(self, limit: int = 100) -> list[str]:
        if self.market == "futures":
            return await self._futures_universe(limit)
        now = time.time()
        if (
            _universe_cache["symbols"]
            and now - _universe_cache["ts"] < CONFIG.universe_cache_sec
            and limit > 0
            and limit <= len(_universe_cache["symbols"])
        ):
            return _universe_cache["symbols"][:limit]
        try:
            if self.mode == "spot-mirror":
                raise RuntimeError("spot mode")
            info, tickers = await asyncio.gather(
                self.get("/fapi/v1/exchangeInfo"),
                self.get("/fapi/v1/ticker/24hr"),
            )
            eligible = {
                x["symbol"]
                for x in info["symbols"]
                if x.get("status") == "TRADING"
                and x.get("quoteAsset") == "USDT"
                and x.get("contractType") == "PERPETUAL"
            }
            self._set_mode("futures")
        except Exception as exc:
            # শুধু দেশ-ব্লক (451/403) হলেই স্থায়ীভাবে spot-mirror ধরা হয়।
            # সাময়িক 429/নেটওয়ার্ক ভুলে পুরো সার্ভার spot মোডে আটকে যাবে না;
            # এই call-এর জন্য spot fallback চলবে, পরের call আবার futures চেষ্টা করবে।
            geo = _is_geo_block(exc) or str(exc) == "spot mode"
            info, tickers = await asyncio.gather(
                self.get_spot("/api/v3/exchangeInfo"),
                self.get_spot("/api/v3/ticker/24hr"),
            )
            eligible = {
                x["symbol"]
                for x in info["symbols"]
                if x.get("status") == "TRADING"
                and x.get("quoteAsset") == "USDT"
                and x.get("isSpotTradingAllowed", True)
            }
            if geo:
                self._set_mode("spot-mirror")
            else:
                self.mode = "spot-mirror"  # শুধু এই instance-এর জন্য
        liquid = [
            x for x in tickers
            if x.get("symbol") in eligible and not _is_excluded_symbol(x.get("symbol", ""))
        ]
        liquid.sort(key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
        symbols = [x["symbol"] for x in liquid]
        _universe_cache["ts"] = now
        _universe_cache["symbols"] = symbols
        if limit > 0:
            symbols = symbols[:limit]
        return symbols

    async def _futures_universe(self, limit: int = 100) -> list[str]:
        """Bitget USDT-Futures কয়েন quoteVolume অনুযায়ী (VVV-র মতো
        শুধু-Futures কয়েনসহ); Bitget ব্যর্থ হলে OKX SWAP তালিকা।"""
        now = time.time()
        cache = _futures_universe_cache
        if (
            cache["symbols"]
            and now - cache["ts"] < CONFIG.universe_cache_sec
            and limit > 0
            and limit <= len(cache["symbols"])
        ):
            if cache.get("source"):
                self.futures_source = cache["source"]
            return cache["symbols"][:limit]
        tickers = await self.futures_tickers()
        liquid = [t for t in tickers if t["quoteVolume"] > 0 and t["lastPrice"] > 0]
        liquid.sort(key=lambda t: t["quoteVolume"], reverse=True)
        symbols = [t["symbol"] for t in liquid]
        cache["ts"] = now
        cache["symbols"] = symbols
        cache["source"] = self.futures_source
        _futures_state["universe_symbols"] = len(symbols)
        if limit > 0:
            symbols = symbols[:limit]
        return symbols

    async def klines(self, symbol: str, interval: str, limit: int | None = None,
                     end_time: int | None = None):
        limit = limit or CONFIG.kline_limit
        cache_key = (self.market, symbol, interval, limit, end_time)
        cached = _cache_get(_kline_cache, cache_key)
        if cached is not None:
            return cached
        return await _singleflight(
            ("klines",) + cache_key,
            lambda: self._klines_uncached(symbol, interval, limit, end_time, cache_key),
        )

    async def _klines_uncached(self, symbol: str, interval: str, limit: int,
                               end_time: int | None, cache_key: tuple):
        ttl = _kline_ttl(interval, end_time)
        if self.market == "futures":
            rows = await self._futures_klines(symbol, interval, limit, end_time)
            _cache_put(_kline_cache, cache_key, rows, ttl)
            return rows
        params: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": limit}
        if end_time:
            params["endTime"] = end_time
        if self.mode != "spot-mirror":
            try:
                rows = await self.get("/fapi/v1/klines", params)
                self._set_mode("futures")
                _cache_put(_kline_cache, cache_key, rows, ttl)
                return rows
            except Exception as exc:
                # ভুল symbol (400) বা 429-এ পুরো সার্ভার spot মোডে যাবে না;
                # শুধু দেশ-ব্লকেই স্থায়ী spot-mirror।
                if _is_geo_block(exc):
                    self._set_mode("spot-mirror")
                elif getattr(getattr(exc, "response", None), "status_code", None) == 400:
                    raise
                else:
                    self.mode = "spot-mirror"
        rows = await self.get_spot("/api/v3/klines", params)
        _cache_put(_kline_cache, cache_key, rows, ttl)
        return rows

    async def deep_data(self, symbol: str, interval: str):
        cache_key = (self.market, self.mode, symbol, interval)
        cached = _cache_get(_deep_cache, cache_key)
        if cached is not None:
            return cached

        async def _fetch():
            result = await self._deep_data_uncached(symbol, interval)
            # ব্যর্থ (Exception-ওয়ালা) ফল cache নয় — পরের call আবার চেষ্টা করবে
            if not any(isinstance(v, Exception) for v in result):
                _cache_put(_deep_cache, cache_key, result, _DEEP_CACHE_TTL)
            return result

        return await _singleflight(("deep",) + cache_key, _fetch)

    async def _deep_data_uncached(self, symbol: str, interval: str):
        if self.market == "futures":
            return await self._futures_deep_data(symbol, interval)
        if self.mode == "spot-mirror":
            # Spot-এ funding/OI/long-short/taker নেই — neutral মান, score চলবে
            try:
                depth = await self.get_spot(
                    "/api/v3/depth", {"symbol": symbol, "limit": 20}
                )
            except Exception as exc:
                depth = exc
            return (depth, [], {}, [], [])
        period = interval if interval in ("5m", "15m") else "5m"
        calls = await asyncio.gather(
            self.get("/fapi/v1/depth", {"symbol": symbol, "limit": 20}),
            self.get(
                "/futures/data/openInterestHist",
                {"symbol": symbol, "period": period, "limit": 2},
            ),
            self.get("/fapi/v1/premiumIndex", {"symbol": symbol}),
            self.get(
                "/futures/data/globalLongShortAccountRatio",
                {"symbol": symbol, "period": period, "limit": 1},
            ),
            self.get(
                "/futures/data/takerlongshortRatio",
                {"symbol": symbol, "period": period, "limit": 1},
            ),
            return_exceptions=True,
        )
        return calls

    async def spot_tickers(self):
        """সব Spot ticker (gainers/losers/new coin-এর জন্য)।"""
        info, tickers = await asyncio.gather(
            self.get_spot("/api/v3/exchangeInfo"),
            self.get_spot("/api/v3/ticker/24hr"),
        )
        eligible = {
            x["symbol"] for x in info["symbols"]
            if x.get("status") == "TRADING" and x.get("quoteAsset") == "USDT"
            and x.get("isSpotTradingAllowed", True)
        }
        return [
            t for t in tickers
            if t.get("symbol") in eligible and not _is_excluded_symbol(t.get("symbol", ""))
        ]

    async def daily_age_days(self, symbol: str, cap: int = 31):
        """দৈনিক candle সংখ্যা দিয়ে বয়স আন্দাজ (cap-এর বেশি হলে পুরোনো)।"""
        try:
            if self.market == "futures":
                rows = await self._futures_klines(symbol, "1d", cap)
            else:
                rows = await self.get_spot(
                    "/api/v3/klines", {"symbol": symbol, "interval": "1d", "limit": cap}
                )
            return len(rows)
        except Exception:
            return None


# BTC ট্রেন্ড ক্যাশ (market অনুযায়ী, ২ মিনিট) — প্রতিটা altcoin-এর জন্য
# আলাদা করে BTC ডেটা টানলে scan ধীর ও rate-limit ঝুঁকি বাড়ে।
_btc_trend_cache: dict[str, tuple[float, int, str]] = {}


async def btc_trend(api: "BinancePublic") -> tuple[int, str]:
    """BTC 1h/4h ট্রেন্ড: দুটোই একদিকে হলে সেই দিক, নইলে 0 (নিরপেক্ষ)।
    শুধু বন্ধ candle দিয়ে হিসাব — পরের 1h candle বন্ধ হওয়া পর্যন্ত cache।"""
    now = time.time()
    hit = _btc_trend_cache.get(api.market)
    if hit and now < hit[0]:
        return hit[1], hit[2]

    async def _fetch():
        try:
            rows_1h, rows_4h = await asyncio.gather(
                api.klines("BTCUSDT", "1h"), api.klines("BTCUSDT", "4h"))
            t1 = int(candle_features(rows_1h)["trend"])
            t4 = int(candle_features(rows_4h)["trend"])
            direction = t4 if t1 == t4 else 0
            label = {1: "ওপরে", -1: "নিচে", 0: "নিরপেক্ষ"}[direction]
            detail = f"BTC ট্রেন্ড (1h/4h): {label}"
            expiry = time.time() + _kline_ttl("1h")
        except Exception:
            direction, detail = 0, "BTC ট্রেন্ডের ডেটা আসেনি — ফিল্টার প্রয়োগ হয়নি"
            expiry = time.time() + 60
        _btc_trend_cache[api.market] = (expiry, direction, detail)
        return direction, detail

    return await _singleflight(("btc_trend", api.market), _fetch)


def _score_components(primary: dict, feats: dict, deep_parts: tuple) -> dict:
    """Return {name: (direction in {-1,0,1}, weight)} plus _diag."""
    cfg = CONFIG
    depth, oi_hist, premium, ls_ratio, taker_ratio = deep_parts

    # পরিমাণ (qty) নয়, USDT মূল্য (price×qty) দিয়ে imbalance
    bid_val = sum(_safe_num(x[0]) * _safe_num(x[1]) for x in depth.get("bids", []))
    ask_val = sum(_safe_num(x[0]) * _safe_num(x[1]) for x in depth.get("asks", []))
    best_bid = _safe_num(depth["bids"][0][0]) if depth.get("bids") else 0.0
    best_ask = _safe_num(depth["asks"][0][0]) if depth.get("asks") else 0.0
    spread_pct = ((best_ask - best_bid) / best_bid * 100) if best_bid > 0 and best_ask > best_bid else 0.0
    book_imbalance = (bid_val - ask_val) / (bid_val + ask_val) if bid_val + ask_val else 0.0

    oi_change = 0.0
    open_interest = 0.0
    if isinstance(oi_hist, list) and oi_hist:
        open_interest = _safe_num(oi_hist[-1].get("sumOpenInterest"))
    if isinstance(oi_hist, list) and len(oi_hist) >= 2:
        old = _safe_num(oi_hist[-2].get("sumOpenInterestValue"))
        new = _safe_num(oi_hist[-1].get("sumOpenInterestValue"))
        oi_change = ((new - old) / old * 100) if old else 0.0

    funding = _safe_num(premium.get("lastFundingRate")) if isinstance(premium, dict) else 0.0
    long_ratio = (
        _safe_num(ls_ratio[-1].get("longShortRatio"))
        if isinstance(ls_ratio, list) and ls_ratio
        else 1.0
    )
    taker_buy_sell = (
        _safe_num(taker_ratio[-1].get("buySellRatio"))
        if isinstance(taker_ratio, list) and taker_ratio
        else 1.0
    )

    trend_dir = int(primary["trend"])
    # আসল MTF ওজন: 4h দিক (3), 1h দিক (2), 15m সেটআপ (1), 5m এন্ট্রি (1)
    mtf_votes = sum(_MTF_WEIGHTS[tf] * feats[tf]["trend"] for tf in INTERVALS if tf in feats)
    mtf_dir = 1 if mtf_votes >= 3 else (-1 if mtf_votes <= -3 else 0)
    mom_dir = int(primary["momentum"])

    volume_dir = 0
    if primary["volume_ratio"] >= cfg.volume_spike:
        if primary["taker_buy_ratio"] > cfg.taker_buy_bull:
            volume_dir = 1
        elif primary["taker_buy_ratio"] < cfg.taker_buy_bear:
            volume_dir = -1

    book_dir = (
        1 if book_imbalance > cfg.book_imbalance else (-1 if book_imbalance < -cfg.book_imbalance else 0)
    )
    oi_dir = 0
    if oi_change > cfg.oi_change_pct:
        if primary["close"] > primary["ema21"]:
            oi_dir = 1
        elif primary["close"] < primary["ema21"]:
            oi_dir = -1

    funding_dir = -1 if funding > cfg.funding_extreme else (1 if funding < -cfg.funding_extreme else 0)
    taker_dir = (
        1
        if taker_buy_sell > cfg.taker_ratio_bull
        else (-1 if taker_buy_sell < cfg.taker_ratio_bear else 0)
    )
    breakout_dir = int(primary["breakout"])

    adx_dir = 0
    if primary.get("adx", 0) >= cfg.adx_trend_min:
        adx_dir = trend_dir

    risk_ok = 1 if cfg.min_atr_pct <= primary["atr_pct"] <= cfg.max_atr_pct else 0

    components = {
        "trend": (trend_dir, cfg.weight_trend),
        "momentum": (mom_dir, cfg.weight_momentum),
        "volume_delta": (volume_dir if volume_dir else taker_dir, cfg.weight_volume),
        "order_book": (book_dir, cfg.weight_order_book),
        "open_interest": (oi_dir, cfg.weight_open_interest),
        "funding": (funding_dir, cfg.weight_funding),
        "multi_timeframe": (mtf_dir, cfg.weight_mtf),
        "breakout": (breakout_dir, cfg.weight_breakout),
        "adx": (adx_dir, cfg.weight_adx),
        # risk_filter দিকহীন: আগে dir=1 থাকায় BUY সবসময় +5 পেত, SELL পেত না।
        # এখন analyze_symbol-এ দুই দিকেই সমানভাবে যোগ হয়।
        "risk_filter": (0, cfg.weight_risk),
    }
    components["_diag"] = {
        "book_imbalance": book_imbalance,
        "oi_change": oi_change,
        "open_interest": open_interest,
        "funding": funding,
        "long_ratio": long_ratio,
        "taker_buy_sell": taker_buy_sell,
        "mtf_votes": mtf_votes,
        "risk_ok": bool(risk_ok),
        "spread_pct": spread_pct,
    }
    return components


_funding_hist_cache: dict[str, tuple[float, list[float]]] = {}
_btc_return_cache: dict[tuple, tuple[float, float | None]] = {}


async def funding_history(api: "BinancePublic", symbol: str) -> list[float]:
    """গত ~১০০ funding-এর ইতিহাস; funding ৮ ঘণ্টায় একবার বদলায় বলে
    ১ ঘণ্টা cache (ব্যর্থ হলে ১০ মিনিট — বারবার ব্যর্থ call নয়)।"""
    now = time.time()
    hit = _funding_hist_cache.get(symbol)
    if hit and now < hit[0]:
        return hit[1]

    async def _fetch():
        hist: list[float] = []
        try:
            if api.market == "futures":
                rows = await api._get_bitget(
                    "/api/v2/mix/market/history-fund-rate",
                    {"symbol": symbol, "productType": "USDT-FUTURES", "pageSize": 100})
                hist = [_safe_num(r.get("fundingRate")) for r in (rows or []) if isinstance(r, dict)]
            else:
                rows = await api.get("/fapi/v1/fundingRate", {"symbol": symbol, "limit": 100})
                hist = [_safe_num(r.get("fundingRate")) for r in (rows or []) if isinstance(r, dict)]
        except Exception:
            hist = []
        _funding_hist_cache[symbol] = (time.time() + (3600 if hist else 600), hist)
        return hist

    return await _singleflight(("funding_hist", api.market, symbol), _fetch)


def _percentile_of(hist: list[float], current: float) -> float | None:
    if len(hist) < 20:
        return None
    return sum(1 for x in hist if x <= current) / len(hist) * 100


async def funding_percentile(api: "BinancePublic", symbol: str, current: float) -> float | None:
    """গত ~১০০ funding-এর মধ্যে এখনকার percentile (0-100); ডেটা না এলে None।"""
    return _percentile_of(await funding_history(api, symbol), current)


async def btc_return_12(api: "BinancePublic", interval: str) -> float | None:
    """BTC-র 12-candle রিটার্ন % (RS হিসাবের জন্য) — বন্ধ candle-এর হিসাব
    বলে পরের candle বন্ধ হওয়া পর্যন্ত cache।"""
    key = (api.market, interval)
    hit = _btc_return_cache.get(key)
    if hit and time.time() < hit[0]:
        return hit[1]

    async def _fetch():
        ret = None
        try:
            ret = float(candle_features(await api.klines("BTCUSDT", interval))["return_12_pct"])
        except Exception:
            ret = None
        _btc_return_cache[key] = (
            time.time() + (_kline_ttl(interval) if ret is not None else 60), ret)
        return ret

    return await _singleflight(("btc_return",) + key, _fetch)


# ---------- প্ল্যাটফর্ম গবেষণা ফিচার (ফ্রি পাবলিক API) ----------
_positioning_cache: dict[str, tuple[float, dict]] = {}
_binance_stats_blocked_until = 0.0
_positioning_ok = False          # একবার সফল হলে parallel চলতে পারে
_positioning_probe_lock: asyncio.Lock | None = None
_fear_greed_cache: tuple[float, dict | None] = (0.0, None)


async def positioning_panel(api: "BinancePublic", symbol: str, interval: str) -> dict:
    """Binance ফ্রি statistics: global/top-trader long-short, taker, basis।

    সার্ভার থেকে Binance Futures আটকানো (451) থাকলে একবার ব্যর্থ হয়ে
    ১০ মিনিট আর চেষ্টা নয় (scan-এ ১০০ কয়েনে বারবার কল নয়) — তখন
    মান None ও সৎ নোট। ফোনের সরাসরি Binance মোডে আসল মান পাওয়া যায়।
    """
    global _binance_stats_blocked_until
    now = time.time()
    hit = _positioning_cache.get(symbol)
    if hit and now < hit[0]:
        return hit[1]
    empty = {
        "global_long_short": None, "top_account_long_short": None,
        "top_position_long_short": None, "taker_buy_sell_stats": None,
        "basis_pct": None,
        "note": "ডেটা সার্ভারে আটকানো — আসেনি",
    }
    # Binance এই সার্ভার থেকে দেশ-ব্লক (451) জানা থাকলে প্রতিটা কয়েনে
    # ৫টা করে ব্যর্থ call করে scan ধীর করার মানে নেই — সরাসরি সৎ নোট।
    if _data_mode["mode"] == "spot-mirror" or now < _binance_stats_blocked_until:
        _positioning_cache[symbol] = (now + 600, empty)
        return empty
    if not _positioning_ok:
        # প্রথমবার একটা কয়েন দিয়েই যাচাই — আটকানো থাকলে ১০০ কয়েনে
        # ৫টা করে ব্যর্থ call হবে না, বাকিরা অপেক্ষা করে সৎ নোট পাবে
        global _positioning_probe_lock
        if _positioning_probe_lock is None:
            _positioning_probe_lock = asyncio.Lock()
        async with _positioning_probe_lock:
            hit = _positioning_cache.get(symbol)
            if hit and time.time() < hit[0]:
                return hit[1]
            if _positioning_ok or time.time() < _binance_stats_blocked_until:
                pass  # নিচে স্বাভাবিক পথে যাবে / blocked নোট পাবে
            else:
                return await _positioning_fetch(api, symbol, interval, empty)
        if time.time() < _binance_stats_blocked_until:
            _positioning_cache[symbol] = (time.time() + 600, empty)
            return empty
    return await _positioning_fetch(api, symbol, interval, empty)


async def _positioning_fetch(api: "BinancePublic", symbol: str,
                             interval: str, empty: dict) -> dict:
    global _binance_stats_blocked_until, _positioning_ok
    now = time.time()
    period = interval if interval in ("5m", "15m") else "5m"
    base = {"symbol": symbol, "period": period, "limit": 1}
    try:
        g, ta, tp, tk, bs = await asyncio.gather(
            api.get("/futures/data/globalLongShortAccountRatio", base),
            api.get("/futures/data/topLongShortAccountRatio", base),
            api.get("/futures/data/topLongShortPositionRatio", base),
            api.get("/futures/data/takerlongshortRatio", base),
            api.get("/futures/data/basis",
                    {"pair": symbol, "contractType": "PERPETUAL", "period": period, "limit": 1}),
        )
        def last_ratio(rows, key):
            if isinstance(rows, list) and rows and isinstance(rows[-1], dict):
                v = _safe_num(rows[-1].get(key), 0.0)
                return v if v > 0 else None
            return None
        basis_pct = None
        if isinstance(bs, list) and bs and isinstance(bs[-1], dict):
            b = _safe_num(bs[-1].get("basisRate"), 0.0)
            basis_pct = b * 100 if b else None
        out = {
            "global_long_short": last_ratio(g, "longShortRatio"),
            "top_account_long_short": last_ratio(ta, "longShortRatio"),
            "top_position_long_short": last_ratio(tp, "longShortRatio"),
            "taker_buy_sell_stats": last_ratio(tk, "buySellRatio"),
            "basis_pct": basis_pct,
            "note": "Binance ফ্রি ডেটা",
        }
        if all(out[k] is None for k in out if k != "note"):
            _binance_stats_blocked_until = now + 3600
            _positioning_cache[symbol] = (now + 600, empty)
            return empty
        _positioning_ok = True
        _positioning_cache[symbol] = (now + 300, out)
        return out
    except Exception:
        _binance_stats_blocked_until = now + 3600
        _positioning_cache[symbol] = (now + 600, empty)
        return empty


async def fear_greed(api: "BinancePublic") -> dict | None:
    """Alternative.me Fear & Greed (ফ্রি, দৈনিক) — সোশ্যাল ডেটা নয়, বাজারের মেজাজ।"""
    global _fear_greed_cache
    now = time.time()
    if now < _fear_greed_cache[0]:
        return _fear_greed_cache[1]

    async def _fetch():
        global _fear_greed_cache
        try:
            data = await api._get_json("https://api.alternative.me/fng/", {"limit": 1})
            row = (data.get("data") or [{}])[0]
            out = {"value": int(_safe_num(row.get("value"))),
                   "label": str(row.get("value_classification") or "")}
            _fear_greed_cache = (time.time() + 3600, out)
            return out
        except Exception:
            _fear_greed_cache = (time.time() + 600, None)
            return None

    return await _singleflight(("fear_greed",), _fetch)



# ---------- ফ্রি খবর (RSS, key লাগে না) ----------
# যাচাই করা ফ্রি উৎস (2026-12-25): CoinTelegraph, Decrypt, The Block,
# CryptoSlate — সব public RSS। CoinDesk/CryptoPanic/Binance announcement
# RSS আটকানো/বন্ধ বলে নেওয়া হয়নি। সাজানো খবর নয়: শিরোনাম+উৎস+সময়।
NEWS_FEEDS = (
    ("CoinTelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("The Block", "https://www.theblock.co/rss.xml"),
    ("CryptoSlate", "https://cryptoslate.com/feed/"),
)
# ticker -> খবরে ব্যবহৃত নাম (শুধু মিল খোঁজার জন্য)
COIN_NAMES = {
    "BTC": ("bitcoin",), "ETH": ("ethereum", "ether"), "SOL": ("solana",),
    "XRP": ("xrp", "ripple"), "DOGE": ("dogecoin",), "ADA": ("cardano",),
    "BNB": ("bnb", "binance coin"), "AVAX": ("avalanche",),
    "LINK": ("chainlink",), "DOT": ("polkadot",), "MATIC": ("polygon",),
    "POL": ("polygon",), "LTC": ("litecoin",), "BCH": ("bitcoin cash",),
    "NEAR": ("near protocol",), "UNI": ("uniswap",), "ATOM": ("cosmos",),
    "XLM": ("stellar",), "ETC": ("ethereum classic",),
    "FIL": ("filecoin",), "ARB": ("arbitrum",), "OP": ("optimism",),
    "INJ": ("injective",), "SUI": ("sui",), "APT": ("aptos",),
    "PEPE": ("pepe",), "SHIB": ("shiba",), "TRX": ("tron",),
    "TON": ("toncoin",), "HBAR": ("hedera",), "VET": ("vechain",),
    "AAVE": ("aave",), "MKR": ("maker",), "GRT": ("the graph",),
    "ALGO": ("algorand",), "FTM": ("fantom",), "SAND": ("sandbox",),
    "MANA": ("decentraland",), "AXS": ("axie",), "THETA": ("theta",),
    "EOS": ("eos",), "XTZ": ("tezos",), "FLOW": ("flow",),
    "IMX": ("immutable",), "STX": ("stacks",), "RUNE": ("thorchain",),
    "KAS": ("kaspa",), "TIA": ("celestia",), "SEI": ("sei",),
    "WLD": ("worldcoin", "world coin"), "JUP": ("jupiter",),
    "PYTH": ("pyth",), "ENA": ("ethena",), "ONDO": ("ondo",),
    "RENDER": ("render",), "RNDR": ("render",), "FET": ("fetch.ai",),
    "TAO": ("bittensor",), "HYPE": ("hyperliquid",), "ZEC": ("zcash",),
    "XMR": ("monero",), "DASH": ("dash",), "CRV": ("curve",),
    "LDO": ("lido",), "SNX": ("synthetix",), "COMP": ("compound",),
    "SUSHI": ("sushiswap",), "1INCH": ("1inch",), "ENS": ("ethereum name",),
    "DYDX": ("dydx",), "GMX": ("gmx",), "PENDLE": ("pendle",),
    "STRK": ("starknet",), "ZK": ("zksync",), "WIF": ("dogwifhat",),
    "BONK": ("bonk",), "FLOKI": ("floki",), "NEIRO": ("neiro",),
    "POPCAT": ("popcat",), "MEW": ("cat in a dogs world",),
    "ORDI": ("ordinals",), "SATS": ("sats",), "NOT": ("notcoin",),
    "DOGS": ("dogs",), "HMSTR": ("hamster kombat",), "CATI": ("catizen",),
    "EIGEN": ("eigenlayer",), "ETHFI": ("ether.fi",),
    "SUPER": ("superfarm",), "POWR": ("power ledger",),
    "GALA": ("gala",), "CHZ": ("chiliz",), "APE": ("apecoin",),
    "BLUR": ("blur",), "MASK": ("mask network",), "CFX": ("conflux",),
    "KAVA": ("kava",), "ROSE": ("oasis",), "ZIL": ("zilliqa",),
    "IOTA": ("iota",), "NEO": ("neo",), "QTUM": ("qtum",),
    "WAVES": ("waves",), "ONT": ("ontology",), "ZRX": ("0x",),
    "BAT": ("basic attention",), "ENJ": ("enjin",), "ONE": ("harmony",),
    "CELO": ("celo",), "ANKR": ("ankr",), "AUDIO": ("audius",),
    "SKL": ("skale",), "LRC": ("loopring",), "OMG": ("omg",),
    "DGB": ("digibyte",), "RVN": ("ravencoin",), "ICX": ("icon",),
    "KSM": ("kusama",), "BAND": ("band protocol",), "OCEAN": ("ocean",),
    "NMR": ("numeraire",), "STORJ": ("storj",), "AR": ("arweave",),
    "AKT": ("akash",), "GLM": ("golem",), "CVC": ("civic",),
    "STMX": ("stormx",), "LPT": ("livepeer",), "RAD": ("radicle",),
    "REQ": ("request",), "TRB": ("tellor",), "MLN": ("enzyme",),
    "PAXG": ("pax gold",), "USDC": ("usdc", "circle"),
    "USDT": ("usdt", "tether"),
}
_news_cache: tuple[float, list[dict]] = (0.0, [])


def _age_bn(ts: float) -> str:
    mins = max(0, int((time.time() - ts) / 60))
    if mins < 60:
        return f"{mins} মিনিট আগে"
    hours = mins // 60
    if hours < 24:
        return f"{hours} ঘণ্টা আগে"
    return f"{hours // 24} দিন আগে"


def _parse_rss(xml_text: str, source: str) -> list[dict]:
    items = []
    try:
        root = _ET.fromstring(xml_text)
    except Exception:
        return items
    for node in root.iter("item"):
        title = _html.unescape((node.findtext("title") or "").strip())
        if not title:
            continue
        desc = _html.unescape(re.sub(r"<[^>]+>", " ", node.findtext("description") or ""))
        link = (node.findtext("link") or "").strip()
        ts = 0.0
        raw_date = node.findtext("pubDate") or ""
        try:
            dt = parsedate_to_datetime(raw_date)
            if dt is not None:
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                ts = dt.timestamp()
        except Exception:
            ts = 0.0
        items.append({"title": title[:160], "source": source, "link": link,
                      "ts": ts, "text": (title + " " + desc).lower()})
    return items


async def _fetch_news(api: "BinancePublic") -> list[dict]:
    global _news_cache
    now = time.time()
    if now < _news_cache[0] and _news_cache[1]:
        return _news_cache[1]

    async def _one(source: str, url: str) -> list[dict]:
        try:
            async with _get_http_sem():
                resp = await api.client.get(
                    url, timeout=8,
                    headers={"User-Agent": "Mozilla/5.0 CYBER-SHR-Signal"})
            resp.raise_for_status()
            return _parse_rss(resp.text, source)
        except Exception:
            return []

    async def _fetch():
        global _news_cache
        parts = await asyncio.gather(*(_one(s, u) for s, u in NEWS_FEEDS))
        items = [it for part in parts for it in part]
        items.sort(key=lambda x: x["ts"], reverse=True)
        if items:
            _news_cache = (time.time() + 900, items[:200])  # ১৫ মিনিট cache
        else:
            # ব্যর্থ হলে পুরোনো cache-ই থাকুক, ৫ মিনিট পর আবার চেষ্টা
            _news_cache = (time.time() + 300, _news_cache[1])
        return _news_cache[1]

    return await _singleflight(("news_rss",), _fetch)


async def news_for_symbol(api: "BinancePublic", symbol: str) -> dict:
    """কয়েনের নামে সাম্প্রতিক খবর (ফ্রি RSS)। না থাকলে সৎ লেখা।"""
    base = re.sub(r"(USDT|USDC|USD|PERP)$", "", symbol.upper())
    base = re.sub(r"^1000", "", base)
    names = COIN_NAMES.get(base, ())
    # ticker নিজে: ছোট/সাধারণ শব্দ হলে শুধু নাম দিয়ে মিল (ভুল মিল এড়াতে)
    terms = list(names)
    if len(base) >= 3 and base.lower() not in ("one", "flow", "super", "near", "mask", "rose", "dash", "dogs", "sats", "not", "ape", "blur", "render", "waves", "audio", "req", "ar", "op"):
        terms.append(base.lower())
    try:
        items = await _fetch_news(api)
    except Exception:
        items = []
    if not items:
        return {"items": [], "note_bn": "খবর আনা যায়নি (ফ্রি RSS সাড়া দেয়নি) — বড় খবরে নিজে দেখো",
                "sources": [s for s, _ in NEWS_FEEDS]}
    matched = []
    patterns = [re.compile(r"\b" + re.escape(t) + r"\b") for t in terms]
    cutoff = time.time() - 48 * 3600
    for it in items:
        if it["ts"] and it["ts"] < cutoff:
            continue
        if any(pat.search(it["text"]) for pat in patterns):
            matched.append(it)
        if len(matched) >= 3:
            break
    out = [{"title": m["title"], "source": m["source"],
            "age_bn": _age_bn(m["ts"]) if m["ts"] else "", "link": m["link"]}
           for m in matched]
    note = ("" if out else f"আজ {base}-এর বড় খবর নেই (ফ্রি RSS-এ)")
    return {"items": out, "note_bn": note,
            "sources": [s for s, _ in NEWS_FEEDS]}


def liquidation_zones_model(price: float, open_interest_qty: float) -> dict:
    """আনুমানিক liquidation জোন — মডেলের অনুমান, আসল অর্ডার নয়।

    OI + সাধারণ leverage (10x/25x/50x) ধরে হিসাব (CoinGlass/Hyblock-এর
    heatmap-ও একই ধরনের মডেল)। Binance আসল liquidation লেভেল দেয় না।
    """
    oi_usdt = open_interest_qty * price if price > 0 else 0.0
    zones = []
    for lev in (10, 25, 50):
        dist = 0.9 / lev  # maintenance margin বাদে আনুমানিক দূরত্ব
        zones.append({"side": "long", "leverage": lev,
                      "price": price * (1 - dist), "dist_pct": -dist * 100,
                      "est_usdt": oi_usdt / 6})
        zones.append({"side": "short", "leverage": lev,
                      "price": price * (1 + dist), "dist_pct": dist * 100,
                      "est_usdt": oi_usdt / 6})
    nearest = min(zones, key=lambda z: abs(z["dist_pct"])) if zones else None
    return {
        "zones": zones, "nearest": nearest, "oi_usdt_est": oi_usdt,
        "note": "অনুমান — আসল অর্ডারের তালিকা নয়",
    }




def pump_sell_analysis(rows_15m, rows_1d, change_pct: float,
                       funding_rate: float | None = None) -> dict[str, Any]:
    """সবচেয়ে বেশি ওঠা কয়েনের পাম্প-শেষ (exhaustion) SELL হিসাব — বন্ধ candle-এ।

    লক্ষণ: RSI চরম, volume কমছে, funding চরম, হাই থেকে নামতে শুরু,
    RSI bearish ডাইভারজেন্স। SL হাইয়ের ওপরে (ATR-ভিত্তিক), TP = 1.5R।
    আসল order নয়, লাভের গ্যারান্টি নেই — পাম্প আরও বাড়তে পারে।
    """
    now_ms = int(time.time() * 1000)
    closed = [r for r in (rows_15m or []) if int(r[6]) < now_ms]
    if len(closed) < 20:
        return {"sell_score": 0, "label_bn": "ডেটা কম — SELL হিসাব হয়নি",
                "signs_bn": [], "data_ok": False}
    highs = [float(r[2]) for r in closed]
    lows = [float(r[3]) for r in closed]
    closes = [float(r[4]) for r in closed]
    vols = [float(r[5]) for r in closed]
    price = closes[-1]
    daily_highs = [float(r[2]) for r in (rows_1d or [])] or highs
    listing_high = max(daily_highs)
    recent_high = max(highs[-40:])
    dist_high_pct = (price / listing_high - 1) * 100 if listing_high else 0.0
    rsi_v = _rsi(closes)
    atr_v = _atr_pct(highs, lows, closes)
    avg_vol = sum(vols[-21:-1]) / 20 if len(vols) >= 21 else (sum(vols[:-1]) / max(len(vols) - 1, 1))
    vol_ratio = vols[-1] / avg_vol if avg_vol else 0.0
    vol_recent = sum(vols[-3:]) / 3
    vol_before = sum(vols[-13:-3]) / 10 if len(vols) >= 13 else avg_vol
    score = 0
    signs: list[str] = []
    if change_pct >= 50:
        score += 10; signs.append(f"২৪ ঘণ্টায় প্রচুর হাই (+{change_pct:.0f}%)")
    elif change_pct >= 20:
        score += 5; signs.append(f"২৪ ঘণ্টায় অনেক উঠেছে (+{change_pct:.0f}%)")
    if rsi_v >= 75:
        score += 25; signs.append(f"RSI চরম ({rsi_v:.0f}) — কেনার ভিড় শেষের দিকে")
    elif rsi_v >= 65:
        score += 15; signs.append(f"RSI বেশি ({rsi_v:.0f})")
    if vol_before > 0 and vol_recent < vol_before * 0.6:
        score += 20; signs.append("Volume কমছে — পাম্পের জোর কমছে")
    elif vol_ratio < 0.8:
        score += 10; signs.append(f"Volume দুর্বল ({vol_ratio:.2f}x)")
    if funding_rate is not None and funding_rate >= CONFIG.funding_extreme:
        score += 20; signs.append(f"Funding চরম ({funding_rate*100:.3f}%) — BUY ভিড় বেশি")
    elif funding_rate is not None and funding_rate >= 0.0002:
        score += 10; signs.append(f"Funding বেশি ({funding_rate*100:.3f}%)")
    dropping = len(closes) >= 2 and closes[-1] < closes[-2]
    if dist_high_pct <= -3 and dropping:
        score += 20; signs.append(f"হাই থেকে {abs(dist_high_pct):.1f}% নেমে এসেছে — নামতে শুরু করেছে")
    elif dist_high_pct <= -1:
        score += 10; signs.append(f"হাই থেকে {abs(dist_high_pct):.1f}% নিচে")
    if len(closes) >= 30:
        rsi_prev = _rsi(closes[:-10])
        if highs[-1] >= max(highs[-20:-10]) and rsi_v < rsi_prev - 3:
            score += 15; signs.append("RSI bearish ডাইভারজেন্স — দাম হাই, জোর কম")
    score = min(100, score)
    if score >= 60 and len(signs) >= 3:
        label = "পাম্প শেষ — SELL"
    elif score >= 40:
        label = "SELL নজরে রাখো"
    else:
        label = "এখনো নয় — WAIT"
    sl_pct = min(8.0, max(0.5, 1.2 * atr_v)) if atr_v > 0 else 2.0
    sl_price = max(recent_high * 1.002, listing_high * 1.002 if dist_high_pct > -5 else 0,
                   price * (1 + sl_pct / 100))
    risk = sl_price - price
    tp_price = max(price - 1.5 * risk, price * 0.5)
    return {
        "sell_score": score, "label_bn": label, "signs_bn": signs,
        "data_ok": True, "price": price, "rsi": round(rsi_v, 1),
        "atr_pct": round(atr_v, 3), "volume_ratio": round(vol_ratio, 2),
        "listing_high": listing_high,
        "dist_from_high_pct": round(dist_high_pct, 2),
        "funding_rate": funding_rate,
        "entry_price": price, "sl_price": sl_price, "tp_price": tp_price,
        "sl_pct": round((sl_price / price - 1) * 100, 2) if price else 0.0,
        "tp_pct": round((1 - tp_price / price) * 100, 2) if price else 0.0,
        "warning_bn": ("⚠️ পাম্প করা কয়েনে ঝুঁকি বেশি — পাম্প আরও বাড়তে পারে। "
                       "স্টপ লস ছাড়া SELL নয়, লাভের গ্যারান্টি নেই। আসল order অ্যাপ পাঠায় না।"),
    }

def _early_warning(primary: dict, feats: dict, direction: str,
                   score: int) -> dict:
    """আগাম সতর্কতা + 'দেরি হয়ে গেছে' যাচাই (শুধু বন্ধ candle)।

    সমস্যা: Score-এর বড় ওজন ট্রেন্ড/গতি/MTF-তে — এগুলো দাম ওঠার
    পরেই মেলে, তাই সিগন্যাল চূড়ায় আসে, তারপর দাম কমে। এই হিসাব
    breakout-এর আগের চিহ্ন (সীমার কাছে দাম, squeeze, ভলিউম বাড়া,
    RSI দ্রুত ওঠা, ছোট timeframe ঘোরা) দিয়ে আগেভাগে 'প্রস্তুত
    থাকো' বলে, আর দাম অনেক বেড়ে গেলে (RSI চরম, EMA থেকে অনেক
    দূরে) 'দেরি হয়ে গেছে, এখন ঢুকো না' বলে। আগাম ইঙ্গিত
    নিশ্চিত নয় — লেখায় সেটা স্পষ্ট থাকে।
    """
    buy = direction == "BUY"
    target = 1 if buy else -1
    price = primary.get("close", 0.0)
    atr = primary.get("atr_pct") or 0.0
    rsi_v = primary.get("rsi", 50.0)
    signs: list[str] = []
    early_score = 0

    dist_level = (primary.get("dist_resistance_pct", 99.0) if buy
                  else primary.get("dist_support_pct", 99.0))
    near_limit = max(0.25, 0.6 * atr)
    if 0 <= dist_level <= near_limit and not primary.get("breakout"):
        early_score += 25
        signs.append(
            f"দাম {'রেজিস্ট্যান্সের' if buy else 'সাপোর্টের'} কাছে "
            f"({dist_level:.2f}% দূরে) — ভাঙলেই {'ওপরে' if buy else 'নিচে'} যেতে পারে")
    if primary.get("squeeze_ratio", 1.0) <= 0.75:
        early_score += 20
        signs.append("দাম চেপে এসেছে (squeeze) — বড় নড়াচড়া আসতে পারে")
    vol_trend = primary.get("volume_trend", 0.0)
    if vol_trend >= 1.3 or primary.get("volume_ratio", 0) >= 1.4:
        early_score += 20
        signs.append(f"ভলিউম বাড়ছে ({max(vol_trend, primary.get('volume_ratio', 0)):.1f}x)")
    rsi_slope = primary.get("rsi_slope_3", 0.0)
    if buy and rsi_slope >= 4 and 48 <= rsi_v <= 68:
        early_score += 15
        signs.append(f"RSI দ্রুত উঠছে ({rsi_v:.0f}, +{rsi_slope:.0f})")
    elif not buy and rsi_slope <= -4 and 32 <= rsi_v <= 52:
        early_score += 15
        signs.append(f"RSI দ্রুত নামছে ({rsi_v:.0f}, {rsi_slope:.0f})")
    small_tf = [tf for tf in ("3m", "5m") if tf in feats]
    if any(feats[tf].get("momentum") == target or feats[tf].get("trend") == target
           for tf in small_tf):
        early_score += 15
        signs.append(f"ছোট timeframe ({'/'.join(small_tf)}) আগেই {direction} দিকে ঘুরেছে")
    if buy and primary.get("higher_low") and primary.get("ema9_slope_pct", 0) > 0:
        early_score += 5
        signs.append("নিচের সীমা উঠছে (higher low)")
    elif not buy and primary.get("lower_high") and primary.get("ema9_slope_pct", 0) < 0:
        early_score += 5
        signs.append("ওপরের সীমা নামছে (lower high)")

    # ---- দেরি যাচাই: দাম ইতিমধ্যে অনেক গেছে কিনা ----
    ext_atr = primary.get("extension_atr", 0.0) * target
    ret4_atr = (primary.get("return_4_pct", 0.0) * target / atr) if atr else 0.0
    ret12_atr = (primary.get("return_12_pct", 0.0) * target / atr) if atr else 0.0
    rsi_extreme = rsi_v if buy else 100 - rsi_v
    wick_against = (primary.get("upper_wick_ratio", 0) if buy
                    else primary.get("lower_wick_ratio", 0))
    divergence_against = primary.get("divergence", 0) == -target
    late_level = 0
    if ((rsi_extreme >= 75 and ext_atr >= 2.2)
            or (ret12_atr >= 4 and rsi_extreme >= 70)
            or (rsi_extreme >= 72 and divergence_against and wick_against >= 0.4)
            or ext_atr >= 3.2):
        late_level = 2
    elif (rsi_extreme >= 70 or ext_atr >= 2.0 or ret4_atr >= 2.2
          or (rsi_extreme >= 67 and ret12_atr >= 3)):
        late_level = 1

    resistance = primary.get("resistance", price)
    support = primary.get("support", price)
    trigger = resistance * 1.001 if buy else support * 0.999
    if buy:
        pullback = resistance if price > resistance else primary.get("ema9", price)
        if pullback >= price:
            pullback = price * (1 - 0.5 * atr / 100) if atr else price
    else:
        pullback = support if price < support else primary.get("ema9", price)
        if pullback <= price:
            pullback = price * (1 + 0.5 * atr / 100) if atr else price

    if late_level == 2:
        level, label = "LATE", "⛔ দেরি হয়ে গেছে — এখন ঢুকো না"
        advice = (f"দাম অনেক {'বেড়ে' if buy else 'কমে'} গেছে (RSI {rsi_v:.0f}) — "
                  f"এখন {direction} নিলে উল্টো যাওয়ার ঝুঁকি বেশি। "
                  f"দাম {pullback:.6g}-এর কাছে ফিরলে (pullback) তখন ভাবো।")
    elif late_level == 1:
        level, label = "LATE_WARN", "⚠️ দেরি হচ্ছে — সাবধানে"
        advice = (f"সিগন্যাল এসেছে কিন্তু দাম আগেই অনেক {'উঠেছে' if buy else 'নেমেছে'} "
                  f"(RSI {rsi_v:.0f})। ছোট সাইজে বা pullback-এ "
                  f"({pullback:.6g}-এর কাছে) ঢোকা নিরাপদ, TP কাছেই রাখো।")
    elif 50 <= score < 60 and len(signs) >= 2 and early_score >= 40:
        level, label = "PREPARE", f"👀 প্রস্তুত থাকো — {direction} আসতে পারে"
        advice = (f"আগাম ইঙ্গিত, নিশ্চিত নয়। Score {score} — সিগন্যালের কাছাকাছি। "
                  f"দাম {trigger:.6g} {'পার হলে' if buy else 'নিচে গেলে'} নজর রাখো, "
                  f"এখনই ঢুকো না।")
    elif score < 50 and len(signs) >= 3 and early_score >= 55:
        level, label = "EARLY", f"👀 আগাম ইঙ্গিত — {direction} দিকে তৈরি হচ্ছে"
        advice = ("আগাম ইঙ্গিত, নিশ্চিত নয়। এখন ঢুকো না — "
                  f"দাম {trigger:.6g} {'পার হলে' if buy else 'নিচে গেলে'} আর "
                  "Score ৬০ পার হলে তখন সিগন্যাল।")
    else:
        level, label, advice = "NONE", "", ""
    return {
        "level": level,
        "label_bn": label,
        "advice_bn": advice,
        "early_score": early_score,
        "signs_bn": signs,
        "late_level": late_level,
        "extension_atr": round(ext_atr, 2),
        "dist_level_pct": round(dist_level, 3),
        "trigger_price": trigger,
        "pullback_price": pullback,
        "note_bn": "আগাম ইঙ্গিত, নিশ্চিত নয় — বন্ধ candle-এর হিসাব",
    }


async def analyze_symbol(
    api: BinancePublic,
    symbol: str,
    interval: str,
    sem: asyncio.Semaphore,
) -> dict[str, Any]:
    async with sem:
        try:
            # বন্ধ candle-ই শুধু: candle_features চলমান (repaint) candle বাদ দেয়।
            # স্বাধীন সব ডেটা একসঙ্গে টানা হয় (আগে funding/positioning/
            # Fear&Greed/BTC ট্রেন্ড পরপর আসত বলে scan ধীর হতো)।
            fetch_tfs = list(dict.fromkeys([interval, *INTERVALS]))
            is_btc = symbol == "BTCUSDT"
            (kline_sets, deep, btc_pair, btc_ret, fg, news) = await asyncio.gather(
                asyncio.gather(*(api.klines(symbol, tf) for tf in fetch_tfs)),
                api.deep_data(symbol, interval),
                (asyncio.sleep(0, result=(0, "BTC নিজেই — ফিল্টার প্রযোজ্য নয়"))
                 if is_btc else btc_trend(api)),
                (asyncio.sleep(0, result=None) if is_btc
                 else btc_return_12(api, interval)),
                fear_greed(api),
                news_for_symbol(api, symbol),
            )
            feats = {
                tf: candle_features(rows) for tf, rows in zip(fetch_tfs, kline_sets)
            }
            primary = feats[interval]

            missing = [
                name
                for name, val in zip(
                    ("order_book", "open_interest", "funding", "long_short", "taker_ratio"),
                    deep,
                )
                if isinstance(val, Exception)
            ]
            if missing:
                return {
                    "symbol": symbol,
                    "signal": "WAIT",
                    "score": 0,
                    "reason": "Incomplete market data: " + ", ".join(missing),
                    "aligned_factors": 0,
                    "data_status": "PARTIAL",
                    "market": api.market,
                    "open_interest": 0.0,
                    "funding_rate": 0.0,
                    "data_source": api.data_source_for(symbol),
                }

            components = _score_components(primary, feats, tuple(deep))
            diag = components.pop("_diag")

            directional = {k: v for k, v in components.items() if k != "risk_filter"}
            long_points = sum(w for d, w in directional.values() if d > 0)
            short_points = sum(w for d, w in directional.values() if d < 0)
            direction = "BUY" if long_points >= short_points else "SELL"
            risk_points = CONFIG.weight_risk if diag.get("risk_ok") else 0
            score = max(long_points, short_points) + risk_points
            target = 1 if direction == "BUY" else -1
            aligned = sum(1 for d, _ in directional.values() if d == target)
            if diag.get("risk_ok"):
                aligned += 1

            # আগাম ইঙ্গিতের জন্য ছোট timeframe (3m) শুধু কাছাকাছি
            # score হলেই টানা হয় — ১০০ কয়েনের সবার জন্য নয় (scan ধীর হবে)
            if score >= 40 and "3m" not in feats:
                try:
                    feats["3m"] = candle_features(await api.klines(symbol, "3m"))
                except Exception:
                    pass
            early = _early_warning(primary, feats, direction, score)

            # ভারী অতিরিক্ত ডেটা (funding ইতিহাস + positioning) শুধু
            # সিগন্যালের কাছাকাছি score হলেই টানা হয় — ১০০ কয়েনের
            # বেশিরভাগই WAIT, তাদের জন্য ৬টা করে call scan ধীর করে।
            if score >= 50:
                funding_hist, positioning = await asyncio.gather(
                    funding_history(api, symbol),
                    positioning_panel(api, symbol, interval),
                )
            else:
                funding_hist = []
                positioning = {
                    "global_long_short": None, "top_account_long_short": None,
                    "top_position_long_short": None,
                    "taker_buy_sell_stats": None, "basis_pct": None,
                    "note": "Score কম বলে এই ডেটা টানা হয়নি",
                }

            # ---- v4.11.0 ফিল্টার ও সতর্কতা ----
            warnings: list[str] = []
            blocked = False
            # ভলিউম + লিকুইডিটি: spread বেশি বা volume শুকিয়ে গেলে সিগন্যাল নয়
            if diag.get("spread_pct", 0) > 0.15:
                blocked = True
                warnings.append(f"⚠️ কেনা-বেচার ফারাক বেশি ({diag['spread_pct']:.2f}%) — সিগন্যাল বন্ধ")
            if primary["volume_ratio"] < 0.4:
                blocked = True
                warnings.append(f"⚠️ ভলিউম খুব কম ({primary['volume_ratio']:.2f}x) — সিগন্যাল বন্ধ")
            # ফান্ডিং + OI একসঙ্গে: দাম ও OI বিপরীত দিকে গেলে টেকসই নয়
            ret4 = primary.get("return_4_pct", 0)
            if direction == "BUY" and ret4 > 0.3 and diag["oi_change"] < -0.5:
                score = max(0, score - 5)
                warnings.append("⚠️ দাম উঠলেও Open Interest কমছে — ওঠা টেকসই নাও হতে পারে")
            if direction == "SELL" and ret4 < -0.3 and diag["oi_change"] < -0.5:
                score = max(0, score - 5)
                warnings.append("⚠️ দাম ও Open Interest দুটোই কমছে — নামা টেকসই নাও হতে পারে")
            if abs(diag["funding"]) > CONFIG.funding_extreme and diag["oi_change"] > 0.5:
                warnings.append("⚠️ একদিকে ভিড় বেশি — হঠাৎ উল্টো ঝাঁকুনি হতে পারে")
            # BTC ট্রেন্ড ফিল্টার: বাজারের বিরুদ্ধে altcoin সিগন্যাল বন্ধ
            btc_dir, btc_detail = btc_pair
            if btc_dir == -1 and direction == "BUY":
                blocked = True
                warnings.append("⛔ BTC নিচের দিকে — এই কয়েনে BUY বন্ধ")
            if btc_dir == 1 and direction == "SELL":
                blocked = True
                warnings.append("⛔ BTC ওপরের দিকে — এই কয়েনে SELL বন্ধ")

            # Regime: ADX + EMA21 ঢাল
            slope = primary.get("ema21_slope_pct", 0)
            if primary.get("adx", 0) >= 25 and abs(slope) >= 0.05:
                regime_bn = "ট্রেন্ডিং (ওপরে)" if slope > 0 else "ট্রেন্ডিং (নিচে)"
            elif primary.get("adx", 0) < 20 or abs(slope) < 0.02:
                regime_bn = "সাইডওয়ে (পাশাপাশি)"
            else:
                regime_bn = "দুর্বল ট্রেন্ড"
            if regime_bn.startswith("সাইডওয়ে") and primary.get("breakout", 0) != 0 and (
                (direction == "BUY" and primary["breakout"] > 0)
                or (direction == "SELL" and primary["breakout"] < 0)):
                score = max(0, score - 5)
                warnings.append("⚠️ পাশাপাশি বাজারে সীমা ভাঙা প্রায়ই ভুয়া হয়")
            # Funding percentile (ইতিহাস আগেই সমান্তরালে আনা হয়েছে)
            funding_pctile = _percentile_of(funding_hist, diag["funding"])
            if funding_pctile is not None and funding_pctile >= 90:
                warnings.append("⚠️ BUY ভিড় চরম — হঠাৎ নিচে ঝাঁকুনি হতে পারে")
                if direction == "BUY":
                    score = max(0, score - 3)
            if funding_pctile is not None and funding_pctile <= 10:
                warnings.append("⚠️ SELL ভিড় চরম — হঠাৎ ওপরে ঝাঁকুনি হতে পারে")
                if direction == "SELL":
                    score = max(0, score - 3)
            # আপেক্ষিক শক্তি BTC-র তুলনায় (12 candle)
            if symbol == "BTCUSDT":
                rs_vs_btc = 0.0
            else:
                rs_vs_btc = (primary.get("return_12_pct", 0) - btc_ret) if btc_ret is not None else None
            if rs_vs_btc is not None and direction == "BUY" and rs_vs_btc < -2.0:
                score = max(0, score - 3)
                warnings.append(f"⚠️ BTC-র তুলনায় দুর্বল ({rs_vs_btc:+.1f}%)")
            if rs_vs_btc is not None and direction == "SELL" and rs_vs_btc > 2.0:
                score = max(0, score - 3)
                warnings.append(f"⚠️ BTC-র তুলনায় শক্তিশালী ({rs_vs_btc:+.1f}%)")

            # ---- প্ল্যাটফর্ম গবেষণা ফিচার (ফ্রি ডেটা, আগেই সমান্তরালে আনা) ----
            gls = positioning.get("global_long_short")
            tls = positioning.get("top_position_long_short") or positioning.get("top_account_long_short")
            if gls is not None and gls >= 2.5:
                warnings.append(f"⚠️ BUY ভিড় অনেক বেশি (Long/Short {gls:.2f})")
                if direction == "BUY":
                    score = max(0, score - 3)
            if gls is not None and gls <= 0.4:
                warnings.append(f"⚠️ SELL ভিড় অনেক বেশি (Long/Short {gls:.2f})")
                if direction == "SELL":
                    score = max(0, score - 3)
            if gls is not None and tls is not None and abs(tls - gls) >= 0.8:
                warnings.append(
                    "🐋 বড়রা তুলনায় বেশি BUY দিকে" if tls > gls
                    else "🐋 বড়রা তুলনায় বেশি SELL দিকে")
            cvd_pct = primary.get("cvd_20_pct", 0.0)
            cvd_real = bool(primary.get("taker_data_real"))
            if cvd_real and direction == "BUY" and primary.get("return_12_pct", 0) > 0.5 and cvd_pct < -2:
                score = max(0, score - 3)
                warnings.append("⚠️ দাম উঠলেও কেনার চাপ কম (CVD নিচে)")
            if cvd_real and direction == "SELL" and primary.get("return_12_pct", 0) < -0.5 and cvd_pct > 2:
                score = max(0, score - 3)
                warnings.append("⚠️ দাম নামলেও বেচার চাপ কম (CVD ওপরে)")
            if fg is not None and fg["value"] <= 20 and direction == "SELL":
                warnings.append(f"😱 বাজারে চরম ভয় ({fg['value']}) — SELL-এ হঠাৎ ওপরে লাফ হতে পারে")
            if fg is not None and fg["value"] >= 80 and direction == "BUY":
                warnings.append(f"🤑 বাজারে চরম লোভ ({fg['value']}) — BUY-তে হঠাৎ পড়তে পারে")
            liq = liquidation_zones_model(primary["close"], diag.get("open_interest", 0.0))
            nearest_liq = liq.get("nearest") or {}
            if nearest_liq and abs(nearest_liq.get("dist_pct", 99)) <= 2.0:
                warnings.append(
                    f"🧲 কাছেই liquidation জোন ({nearest_liq.get('side')} "
                    f"{nearest_liq.get('leverage')}x, {nearest_liq.get('dist_pct', 0):+.1f}%, অনুমান)")

            # সব score কাটছাঁটের পর আগাম/দেরি স্তর আবার হিসাব
            early = _early_warning(primary, feats, direction, score)
            # দেরি: চূড়ায় সিগন্যাল এলে score কমে / গুরুতর হলে বন্ধ —
            # দাম বেড়ে যাওয়ার পর সিগন্যাল, তারপর উল্টো যাওয়ার সমস্যা ঠেকাতে
            if early["late_level"] == 2:
                score = max(0, score - 10)
                blocked = True
                warnings.insert(0, "⛔ দেরি হয়ে গেছে — এখন ঢুকো না, pullback-এর অপেক্ষা করো")
            elif early["late_level"] == 1 and score >= 60:
                score = max(0, score - 5)
                warnings.insert(0, "⚠️ দেরি হচ্ছে — দাম আগেই অনেক গেছে, pullback-এ ঢোকা নিরাপদ")
            if direction == "BUY" and primary.get("rsi", 0) >= 70:
                warnings.append(f"⚠️ RSI {primary['rsi']:.0f} — দাম অনেক উঠেছে, হঠাৎ নামতে পারে")
            if direction == "SELL" and primary.get("rsi", 100) <= 30:
                warnings.append(f"⚠️ RSI {primary['rsi']:.0f} — দাম অনেক নেমেছে, হঠাৎ উঠতে পারে")
            mtf_dir = components["multi_timeframe"][0]
            # MTF একই দিকে হলে সবচেয়ে ভালো; বিপরীত দিকে হলে সিগন্যাল নয়।
            # মাঝামাঝি (0) হলে score/aligned দিয়েই সিদ্ধান্ত।
            mtf_ok = (not CONFIG.require_mtf) or mtf_dir != -target
            signal = (
                direction
                if score >= CONFIG.min_score
                and aligned >= CONFIG.min_aligned
                and mtf_ok
                and not blocked
                else "WAIT"
            )
            if signal != "WAIT" and score >= CONFIG.strong_score:
                strength, strength_label = "STRONG", "শক্ত সিগন্যাল"
            elif signal != "WAIT":
                strength, strength_label = "NORMAL", "সাধারণ সিগন্যাল"
            else:
                strength, strength_label = "NONE", ""
            reason = (
                f"{strength_label} • Score {score} • মিলেছে {aligned}/10"
                if signal != "WAIT"
                else f"শর্ত মেলেনি • Score {score}/{CONFIG.min_score} • মিলেছে {aligned}/10"
                + (" • বড় টাইমফ্রেম উল্টো দিকে" if not mtf_ok else "")
                + (" • ফিল্টারে আটকেছে" if blocked else "")
            )
            smart_alerts: list[str] = []
            if signal != "WAIT" and score >= 80:
                smart_alerts.append(f"🔔 খুব শক্ত সিগন্যাল (Score {score})")
            if primary.get("retest", 0) == 1:
                smart_alerts.append("🔔 ভাঙা সীমা ধরে আছে — BUY নজরে রাখো")
            if primary.get("retest", 0) == -1:
                smart_alerts.append("🔔 ভাঙা সীমার নিচে আটকে — SELL নজরে রাখো")
            if primary.get("divergence", 0) == 1:
                smart_alerts.append("🔔 দাম নিচে, RSI ওপরে — ওপরে ঘুরতে পারে")
            if primary.get("divergence", 0) == -1:
                smart_alerts.append("🔔 দাম ওপরে, RSI নিচে — দুর্বল হতে পারে")
            if early["level"] in ("PREPARE", "EARLY"):
                smart_alerts.append(
                    f"👀 প্রস্তুত থাকো: {symbol} {direction} আসতে পারে "
                    f"(Score {score}, আগাম ইঙ্গিত — নিশ্চিত নয়)")
            if early["level"] == "LATE":
                smart_alerts.append(f"⛔ {symbol} দেরি হয়ে গেছে — এখন {direction} নয়")
            price = primary["close"]
            # v4.11.0 ATR-ভিত্তিক SL/TP: SL = 1.2 x ATR% (সীমা 0.5-3%), TP = 1.5R
            atr_now = primary.get("atr_pct") or 0.0
            sl_pct = min(3.0, max(0.5, 1.2 * atr_now)) if atr_now > 0 else CONFIG.paper_sl_pct
            # দেরি হলে TP কাছেই (1R) — চূড়া থেকে দূরের TP বাস্তবসম্মত নয়;
            # সামনে রেজিস্ট্যান্স/সাপোর্ট থাকলে TP তার আগেই (প্রথম বাধা)
            tp_pct = sl_pct * (1.0 if early["late_level"] >= 1 else 1.5)
            _level_dist = early.get("dist_level_pct", 99.0)
            if 0.4 * sl_pct < _level_dist < tp_pct:
                tp_pct = _level_dist
            if direction == "BUY":
                sl_price = price * (1 - sl_pct / 100)
                tp_price = price * (1 + tp_pct / 100)
            else:
                sl_price = price * (1 + sl_pct / 100)
                tp_price = price * (1 - tp_pct / 100)

            # কার্ডের সহজ লেখা: কেন (৩ লাইন), ঝুঁকি, উপাদান বাংলায়
            _names = {"trend": "ট্রেন্ড", "momentum": "গতি",
                      "volume_delta": "ভলিউমের চাপ", "order_book": "অর্ডার বই",
                      "open_interest": "Open Interest", "funding": "Funding",
                      "multi_timeframe": "বড় টাইমফ্রেম", "breakout": "সীমা ভাঙা",
                      "adx": "ট্রেন্ডের জোর", "risk_filter": "ঝুঁকি"}
            def _why_text(key):
                up = target > 0
                return {
                    "trend": "ট্রেন্ড ওপরে" if up else "ট্রেন্ড নিচে",
                    "momentum": f"গতি {direction} দিকে (RSI {primary.get('rsi', 0):.0f})",
                    "volume_delta": "ভলিউমে কেনার চাপ" if up else "ভলিউমে বেচার চাপ",
                    "order_book": "অর্ডার বইয়ে কেনার চাপ বেশি" if up else "অর্ডার বইয়ে বেচার চাপ বেশি",
                    "multi_timeframe": f"বড় টাইমফ্রেমও {direction} দিকে",
                    "open_interest": f"Open Interest {direction} দিকেই বাড়ছে",
                    "funding": "SELL ভিড় বেশি — উল্টো ওঠার ঝোঁক" if up else "BUY ভিড় বেশি — উল্টো নামার ঝোঁক",
                    "breakout": "ওপরের সীমা ভেঙেছে" if up else "নিচের সীমা ভেঙেছে",
                    "adx": f"ট্রেন্ডের জোর আছে (ADX {primary.get('adx', 0):.0f})",
                }.get(key, key)
            _matched = sorted(
                ((k, w) for k, (d, w) in components.items()
                 if k != "risk_filter" and d == target),
                key=lambda kv: -kv[1])
            why_bn = ([_why_text(k) for k, _ in _matched[:3]]
                      if _matched else [f"কোনো হিসাবই {direction} দিকে মেলেনি"])
            risk_bn = (early["advice_bn"] if early["level"] in ("LATE", "LATE_WARN")
                       else warnings[0] if warnings else
                       "এখন ঢুকো না — শর্ত পুরো মেলেনি।" if signal == "WAIT"
                       else "SL মেনে চলো — লাভের গ্যারান্টি নেই।")
            components_bn = []
            for k, (d, w) in components.items():
                name = _names.get(k, k)
                if k == "risk_filter":
                    components_bn.append(
                        "✅ ঝুঁকি স্বাভাবিক (+%d)" % w if diag.get("risk_ok")
                        else "❌ ঝুঁকি স্বাভাবিক নয় (0)")
                elif d == 0:
                    components_bn.append(f"➖ {name}: নিরপেক্ষ (0)")
                elif d == target:
                    components_bn.append(
                        f"✅ {name} {'ওপরে' if d > 0 else 'নিচে'} (+{w})")
                else:
                    components_bn.append(
                        f"❌ {name} {'ওপরে' if d > 0 else 'নিচে'} (উল্টো দিকে)")
            # পজিশন সাইজ: paper ব্যালেন্স ধরে ঝুঁকি % অনুযায়ী (আসল order নয়)
            risk_usdt = CONFIG.paper_starting_balance * CONFIG.paper_risk_pct / 100
            pos_usdt = min(CONFIG.paper_starting_balance, risk_usdt / (sl_pct / 100)) if sl_pct > 0 else 0.0
            return {
                "symbol": symbol,
                "signal": signal,
                "directional_bias": direction,
                "score": score,
                "score_is_probability": False,
                "aligned_factors": aligned,
                "price": primary["close"],
                "rsi": round(primary["rsi"], 2),
                "atr_pct": round(primary["atr_pct"], 3),
                "adx": round(primary.get("adx", 0), 2),
                "volume_ratio": round(primary["volume_ratio"], 2),
                "order_book_imbalance": round(diag["book_imbalance"], 3),
                "open_interest": diag.get("open_interest", 0.0),
                "open_interest_change_pct": round(diag["oi_change"], 3),
                "funding_rate": diag["funding"],
                "market": api.market,
                "long_short_ratio": diag["long_ratio"],
                "taker_buy_sell_ratio": diag["taker_buy_sell"],
                "price_vs_vwap_pct": round(primary.get("price_vs_vwap_pct", 0), 3),
                "timeframe_trend": {tf: feats[tf]["trend"] for tf in INTERVALS},
                "component_scores": {
                    k: {"dir": d, "weight": w} for k, (d, w) in components.items()
                },
                "components_bn": components_bn,
                "why_bn": why_bn,
                "risk_bn": risk_bn,
                "reason": reason,
                "strength": strength,
                "strength_label_bn": strength_label,
                "volume_spike": bool(primary["volume_ratio"] >= 2.0),
                "entry_price": price,
                "sl_price": sl_price,
                "tp_price": tp_price,
                "closes": primary.get("closes_tail", []),
                "ema9_dist_pct": round(primary.get("ema9_dist_pct", 0), 3),
                "ema21_dist_pct": round(primary.get("ema21_dist_pct", 0), 3),
                "ema50_dist_pct": round(primary.get("ema50_dist_pct", 0), 3),
                "macd_hist_pct": round(primary.get("macd_hist_pct", 0), 4),
                "return_1_pct": round(primary.get("return_1_pct", 0), 3),
                "return_4_pct": round(primary.get("return_4_pct", 0), 3),
                "return_12_pct": round(primary.get("return_12_pct", 0), 3),
                "body_pct": round(primary.get("body_pct", 0), 3),
                "upper_wick_ratio": round(primary.get("upper_wick_ratio", 0), 3),
                "lower_wick_ratio": round(primary.get("lower_wick_ratio", 0), 3),
                "range_pct": round(primary.get("range_pct", 0), 3),
                "candle_dir": primary.get("candle_dir", 0),
                "taker_buy_ratio": round(primary.get("taker_buy_ratio", 0.5), 3),
                "breakout": primary.get("breakout", 0),
                "ml_probability": None,
                "data_status": "COMPLETE",
                # কোন factor-এর ডেটা এই মোডে নেই (score-এর সর্বোচ্চ সীমা কমে)
                "missing_factors": (
                    ["open_interest", "funding"] if api.market == "spot" and api.mode == "spot-mirror"
                    else ["volume_delta"] if api.market == "futures"
                    else []
                ),
                "max_possible_score": (
                    100 - CONFIG.weight_open_interest - CONFIG.weight_funding
                    if api.market == "spot" and api.mode == "spot-mirror"
                    else 100 - CONFIG.weight_volume if api.market == "futures"
                    else 100
                ),
                "data_source": api.data_source_for(symbol),
                "candle_policy": "closed candles only (repaint বন্ধ)",
                "warnings_bn": warnings,
                "regime_bn": regime_bn,
                "ema21_slope_pct": round(slope, 3),
                "funding_percentile": (round(funding_pctile, 1) if funding_pctile is not None else None),
                "rs_vs_btc_pct": (round(rs_vs_btc, 2) if rs_vs_btc is not None else None),
                "smart_alerts_bn": smart_alerts,
                "cooldown_note": "একই সিগন্যালে ৪ ঘণ্টা বারবার অ্যালার্ট নয়",
                "btc_trend": btc_detail,
                "btc_trend_dir": btc_dir,
                "spread_pct": round(diag.get("spread_pct", 0), 3),
                "mtf_detail": {tf: feats[tf]["trend"] for tf in INTERVALS if tf in feats},
                "suggested_position_usdt": round(pos_usdt, 2),
                "suggested_qty": (pos_usdt / price) if price else 0.0,
                "position_size_note": f"Paper {CONFIG.paper_starting_balance:.0f} USDT, ঝুঁকি {CONFIG.paper_risk_pct}% — আসল order নয়",
                "early_warning": early,
                "early_level": early["level"],
                "early_label_bn": early["label_bn"],
                "entry_advice_bn": early["advice_bn"],
                "news": news,
                "news_warning": news.get("note_bn", ""),
                "positioning": positioning,
                "fear_greed": fg,
                "cvd_20_pct": (round(cvd_pct, 2) if cvd_real else None),
                "cvd_note": ("কেনা-বেচার চাপ (শেষ ২০ candle)"
                             if cvd_real else
                             "ডেটা এই উৎসে নেই"),
                "liquidation_zones": liq,
                "paid_data_note": "কিছু ডেটা পেইড, ফ্রি নেই — দেখানো হয় না। API key কাউকে দিয়ো না।",
                "engine_version": ENGINE_VERSION,
            }
        except Exception as exc:
            # upstream URL/ভেতরের বিবরণ বাইরে নয়; শুধু ধরন + HTTP status
            status = getattr(getattr(exc, "response", None), "status_code", None)
            detail = f"HTTP {status}" if status else type(exc).__name__
            if isinstance(exc, ValueError):
                detail = str(exc)[:120]
            return {
                "symbol": symbol,
                "signal": "WAIT",
                "score": 0,
                "aligned_factors": 0,
                "reason": f"Scan error: {detail}",
                "data_status": "ERROR",
                "market": api.market,
                "open_interest": 0.0,
                "funding_rate": 0.0,
                "data_source": api.data_source_for(symbol),
            }
