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
import time
from typing import Any

import httpx

from config import CONFIG
from indicators import candle_features

BASE = "https://fapi.binance.com"
SPOT_BASE = "https://data-api.binance.vision"
BITGET_BASE = "https://api.bitget.com"
OKX_BASE = "https://www.okx.com"

ENGINE_VERSION = "4.5.0"

FUTURES_SOURCE_LABELS = {
    "bitget": "futures-bitget (Binance Futures আটকানো, দাম প্রায় একই)",
    "okx": "futures-okx (Binance Futures আটকানো, দাম প্রায় একই)",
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


INTERVALS = ("1m", "3m", "5m", "15m")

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
_oi_cache: dict[tuple[str, str], dict[str, float]] = {}


def _oi_baseline(source: str, symbol: str, current: float) -> float:
    """আগের snapshot মান ফেরত দেয় (বদল মাপার ভিত্তি), দরকারে নবায়ন করে।"""
    now = time.time()
    entry = _oi_cache.get((source, symbol))
    if entry is None:
        _oi_cache[(source, symbol)] = {"value": current, "ts": now}
        return current
    baseline = entry["value"]
    if now - entry["ts"] >= _OI_SNAPSHOT_SEC:
        _oi_cache[(source, symbol)] = {"value": current, "ts": now}
    return baseline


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

    async def get(self, path: str, params: dict | None = None):
        response = await self.client.get(BASE + path, params=params, timeout=15)
        response.raise_for_status()
        return response.json()

    async def get_spot(self, path: str, params: dict | None = None):
        response = await self.client.get(SPOT_BASE + path, params=params, timeout=15)
        response.raise_for_status()
        return response.json()

    async def _get_bitget(self, path: str, params: dict | None = None):
        response = await self.client.get(BITGET_BASE + path, params=params, timeout=15)
        response.raise_for_status()
        payload = response.json()
        if str(payload.get("code")) != "00000":
            raise RuntimeError(f"Bitget error {payload.get('code')}: {payload.get('msg')}")
        return payload.get("data")

    async def _get_okx(self, path: str, params: dict | None = None):
        response = await self.client.get(OKX_BASE + path, params=params, timeout=15)
        response.raise_for_status()
        payload = response.json()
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
            return rows
        except Exception as exc:
            _futures_err("bitget", exc)
            rows = await self._futures_tickers_okx()
            self._set_futures_source("okx")
            return rows

    async def _futures_klines_bitget(self, symbol: str, interval: str, limit: int):
        rows = await self._get_bitget(
            "/api/v2/mix/market/candles",
            {
                "symbol": symbol,
                "productType": "USDT-FUTURES",
                "granularity": _BITGET_GRANULARITY.get(interval, "5m"),
                "limit": limit,
            },
        )
        if not rows:
            raise RuntimeError(f"Bitget candles empty for {symbol}")
        # Bitget পুরোনো → নতুন ক্রমে দেয়; [ts,o,h,l,c,baseVol,quoteVol]
        return [
            _normalize_candle(r[0], r[1], r[2], r[3], r[4], r[5], r[6], interval)
            for r in rows
        ]

    async def _futures_klines_okx(self, symbol: str, interval: str, limit: int):
        rows = await self._get_okx(
            "/api/v5/market/candles",
            {
                "instId": _okx_inst_id(symbol),
                "bar": _OKX_BAR.get(interval, "5m"),
                # OKX একবারে সর্বোচ্চ 300টা দেয়
                "limit": min(limit, 300),
            },
        )
        if not rows:
            raise RuntimeError(f"OKX candles empty for {symbol}")
        # OKX নতুন → পুরোনো ক্রমে দেয়; [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm]
        return [
            _normalize_candle(r[0], r[1], r[2], r[3], r[4], r[6], r[7], interval)
            for r in reversed(rows)
        ]

    async def _futures_klines(self, symbol: str, interval: str, limit: int):
        try:
            rows = await self._futures_klines_bitget(symbol, interval, limit)
            self._set_futures_source("bitget", symbol)
            return rows
        except Exception as exc:
            _futures_err("bitget", exc)
            try:
                rows = await self._futures_klines_okx(symbol, interval, limit)
            except Exception as okx_exc:
                _futures_err("okx", okx_exc)
                raise
            self._set_futures_source("okx", symbol)
            return rows

    async def _futures_deep_bitget(self, symbol: str, interval: str):
        period = interval if interval in ("5m", "15m") else "5m"
        base = {"symbol": symbol, "productType": "USDT-FUTURES"}
        depth_raw, funding_raw, oi_raw, ls_raw = await asyncio.gather(
            self._get_bitget(
                "/api/v2/mix/market/merge-depth",
                {**base, "precision": "scale0", "limit": 20},
            ),
            self._get_bitget("/api/v2/mix/market/current-fund-rate", base),
            self._get_bitget("/api/v2/mix/market/open-interest", base),
            self._get_bitget(
                "/api/v2/mix/market/account-long-short",
                {**base, "period": period},
            ),
            return_exceptions=True,
        )
        # depth/funding/OI অপরিহার্য; long-short না এলে neutral 1.0
        for part in (depth_raw, funding_raw, oi_raw):
            if isinstance(part, Exception):
                raise part
        depth = {
            "bids": [[str(p), str(q)] for p, q in (depth_raw.get("bids") or [])[:20]],
            "asks": [[str(p), str(q)] for p, q in (depth_raw.get("asks") or [])[:20]],
        }
        funding = _safe_num((funding_raw or [{}])[0].get("fundingRate"))
        oi_list = (oi_raw or {}).get("openInterestList") or [{}]
        oi_value = _safe_num(oi_list[0].get("size"))
        long_short = 1.0
        if isinstance(ls_raw, list) and ls_raw:
            # তালিকার শেষটা সবচেয়ে নতুন
            long_short = _safe_num(ls_raw[-1].get("longShortAccountRatio"), 1.0) or 1.0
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
        except Exception:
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
            self._set_mode("spot-mirror")
        liquid = [x for x in tickers if x.get("symbol") in eligible]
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

    async def klines(self, symbol: str, interval: str, limit: int | None = None):
        limit = limit or CONFIG.kline_limit
        if self.market == "futures":
            return await self._futures_klines(symbol, interval, limit)
        params = {"symbol": symbol, "interval": interval, "limit": limit}
        if self.mode != "spot-mirror":
            try:
                rows = await self.get("/fapi/v1/klines", params)
                self._set_mode("futures")
                return rows
            except Exception:
                self._set_mode("spot-mirror")
        return await self.get_spot("/api/v3/klines", params)

    async def deep_data(self, symbol: str, interval: str):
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
        self._set_mode("spot-mirror")
        return [t for t in tickers if t.get("symbol") in eligible]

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


def _score_components(primary: dict, feats: dict, deep_parts: tuple) -> dict:
    """Return {name: (direction in {-1,0,1}, weight)} plus _diag."""
    cfg = CONFIG
    depth, oi_hist, premium, ls_ratio, taker_ratio = deep_parts

    bid_qty = sum(_safe_num(x[1]) for x in depth.get("bids", []))
    ask_qty = sum(_safe_num(x[1]) for x in depth.get("asks", []))
    book_imbalance = (bid_qty - ask_qty) / (bid_qty + ask_qty) if bid_qty + ask_qty else 0.0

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
    mtf_votes = sum(feats[tf]["trend"] for tf in INTERVALS)
    mtf_dir = 1 if mtf_votes >= 2 else (-1 if mtf_votes <= -2 else 0)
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
        "risk_filter": (risk_ok, cfg.weight_risk),
    }
    components["_diag"] = {
        "book_imbalance": book_imbalance,
        "oi_change": oi_change,
        "open_interest": open_interest,
        "funding": funding,
        "long_ratio": long_ratio,
        "taker_buy_sell": taker_buy_sell,
        "mtf_votes": mtf_votes,
    }
    return components


async def analyze_symbol(
    api: BinancePublic,
    symbol: str,
    interval: str,
    sem: asyncio.Semaphore,
) -> dict[str, Any]:
    async with sem:
        try:
            kline_sets = await asyncio.gather(
                *(api.klines(symbol, tf) for tf in INTERVALS)
            )
            feats = {
                tf: candle_features(rows) for tf, rows in zip(INTERVALS, kline_sets)
            }
            primary = feats[interval]
            deep = await api.deep_data(symbol, interval)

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
                    "data_status": "PARTIAL",
                    "market": api.market,
                    "open_interest": 0.0,
                    "funding_rate": 0.0,
                    "data_source": api.data_source_for(symbol),
                }

            components = _score_components(primary, feats, tuple(deep))
            diag = components.pop("_diag")

            long_points = sum(w for d, w in components.values() if d > 0)
            short_points = sum(w for d, w in components.values() if d < 0)
            direction = "BUY" if long_points >= short_points else "SELL"
            score = max(long_points, short_points)
            target = 1 if direction == "BUY" else -1
            aligned = sum(1 for d, _ in components.values() if d == target)

            mtf_dir = components["multi_timeframe"][0]
            # MTF একই দিকে হলে সবচেয়ে ভালো; বিপরীত দিকে হলে সিগন্যাল নয়।
            # মাঝামাঝি (0) হলে score/aligned দিয়েই সিদ্ধান্ত।
            mtf_ok = (not CONFIG.require_mtf) or mtf_dir != -target
            signal = (
                direction
                if score >= CONFIG.min_score
                and aligned >= CONFIG.min_aligned
                and mtf_ok
                else "WAIT"
            )
            if signal != "WAIT" and score >= CONFIG.strong_score:
                strength, strength_label = "STRONG", "শক্ত সিগন্যাল"
            elif signal != "WAIT":
                strength, strength_label = "NORMAL", "সাধারণ সিগন্যাল"
            else:
                strength, strength_label = "NONE", ""
            reason = (
                f"{strength_label}: score {score}, aligned {aligned}/10"
                if signal != "WAIT"
                else f"শর্ত মেলেনি: score {score}/{CONFIG.min_score}, aligned {aligned}/{CONFIG.min_aligned}"
                + (", MTF বিপরীতে" if not mtf_ok else "")
            )
            price = primary["close"]
            if direction == "BUY":
                sl_price = price * (1 - CONFIG.paper_sl_pct / 100)
                tp_price = price * (1 + CONFIG.paper_tp_pct / 100)
            else:
                sl_price = price * (1 + CONFIG.paper_sl_pct / 100)
                tp_price = price * (1 - CONFIG.paper_tp_pct / 100)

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
                "data_source": api.data_source_for(symbol),
                "candle_policy": "closed candles only",
                "engine_version": ENGINE_VERSION,
            }
        except Exception as exc:
            return {
                "symbol": symbol,
                "signal": "WAIT",
                "score": 0,
                "reason": f"Scan error: {type(exc).__name__}: {exc}",
                "data_status": "ERROR",
                "market": api.market,
                "open_interest": 0.0,
                "funding_rate": 0.0,
                "data_source": api.data_source_for(symbol),
            }
