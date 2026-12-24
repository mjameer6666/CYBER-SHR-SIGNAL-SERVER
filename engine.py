"""CYBER SHR 1K Signal Engine V3 — public market data analysis."""
from __future__ import annotations
import asyncio
import time
from typing import Any

import httpx

from config import CONFIG
from indicators import candle_features

BASE = "https://fapi.binance.com"
SPOT_BASE = "https://data-api.binance.vision"

# শেষ কোন উৎস থেকে ডেটা এসেছে (health/scan-এ দেখানোর জন্য)
_data_mode = {"mode": "unknown"}


def get_data_source() -> str:
    mode = _data_mode["mode"]
    if mode == "futures":
        return "futures"
    if mode == "spot-mirror":
        return "spot-mirror (funding/OI নেই)"
    return "unknown"
INTERVALS = ("1m", "3m", "5m", "15m")

# Simple in-memory universe cache
_universe_cache: dict[str, Any] = {"ts": 0.0, "symbols": []}


def _safe_num(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


class BinancePublic:
    """Futures প্রথমে; দেশ থেকে আটকানো (451) হলে Spot mirror fallback।"""

    def __init__(self, client: httpx.AsyncClient):
        self.client = client
        self.mode = _data_mode["mode"] if _data_mode["mode"] != "unknown" else None

    @property
    def data_source(self) -> str:
        if self.mode == "spot-mirror":
            return "spot-mirror (funding/OI নেই)"
        return "futures"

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

    async def universe(self, limit: int = 100) -> list[str]:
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

    async def klines(self, symbol: str, interval: str, limit: int | None = None):
        limit = limit or CONFIG.kline_limit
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
                    "data_source": api.data_source,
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
                "open_interest_change_pct": round(diag["oi_change"], 3),
                "funding_rate": diag["funding"],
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
                "data_source": api.data_source,
                "candle_policy": "closed candles only",
                "engine_version": "3.0.0",
            }
        except Exception as exc:
            return {
                "symbol": symbol,
                "signal": "WAIT",
                "score": 0,
                "reason": f"Scan error: {type(exc).__name__}: {exc}",
                "data_status": "ERROR",
                "data_source": api.data_source,
            }
