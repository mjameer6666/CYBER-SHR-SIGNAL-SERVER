"""Technical indicators used by the signal engine."""
from __future__ import annotations
import math
from typing import Any


def ema(values: list[float], period: int) -> float:
    if len(values) < period:
        return float("nan")
    alpha = 2.0 / (period + 1)
    out = sum(values[:period]) / period
    for x in values[period:]:
        out = alpha * x + (1 - alpha) * out
    return out


def ema_series(values: list[float], period: int) -> list[float]:
    if len(values) < period:
        return []
    alpha = 2.0 / (period + 1)
    out = [sum(values[:period]) / period]
    for x in values[period:]:
        out.append(alpha * x + (1 - alpha) * out[-1])
    return out


def rsi(values: list[float], period: int = 14) -> float:
    if len(values) <= period:
        return 50.0
    gains, losses = [], []
    for a, b in zip(values[-period - 1 : -1], values[-period:]):
        d = b - a
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0 if avg_gain else 50.0
    rs = avg_gain / avg_loss
    return 100 - 100 / (1 + rs)


def atr_pct(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> float:
    if len(closes) < period + 1 or closes[-1] == 0:
        return 0.0
    trs = []
    for i in range(1, len(closes)):
        trs.append(
            max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
        )
    return (sum(trs[-period:]) / period) / closes[-1] * 100


def adx(
    highs: list[float],
    lows: list[float],
    closes: list[float],
    period: int = 14,
) -> float:
    """Average Directional Index (trend strength, not direction)."""
    n = len(closes)
    if n < period + 2:
        return 0.0
    plus_dm, minus_dm, tr_list = [], [], []
    for i in range(1, n):
        up = highs[i] - highs[i - 1]
        down = lows[i - 1] - lows[i]
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        tr_list.append(
            max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
        )

    def wilder_smooth(arr: list[float], p: int) -> list[float]:
        if len(arr) < p:
            return []
        s = [sum(arr[:p])]
        for x in arr[p:]:
            s.append(s[-1] - s[-1] / p + x)
        return s

    atr_s = wilder_smooth(tr_list, period)
    plus_s = wilder_smooth(plus_dm, period)
    minus_s = wilder_smooth(minus_dm, period)
    if not atr_s or not plus_s or not minus_s:
        return 0.0
    dx_list = []
    for a, p, m in zip(atr_s, plus_s, minus_s):
        if a == 0:
            dx_list.append(0.0)
            continue
        plus_di = 100 * p / a
        minus_di = 100 * m / a
        denom = plus_di + minus_di
        dx_list.append(0.0 if denom == 0 else abs(plus_di - minus_di) / denom * 100)
    if len(dx_list) < period:
        return dx_list[-1] if dx_list else 0.0
    return sum(dx_list[-period:]) / period


def macd_hist(closes: list[float]) -> float:
    """MACD histogram. O(n) — আগের O(n²) সংস্করণের হুবহু একই মান।"""
    if len(closes) < 35:
        return 0.0
    ema12 = ema_series(closes, 12)  # ema12[k] = EMA of closes[:12+k]
    ema26 = ema_series(closes, 26)  # ema26[k] = EMA of closes[:26+k]
    # macd[j] = ema12 of closes[:26+j] - ema26 of closes[:26+j]
    series = [ema12[j + 14] - ema26[j] for j in range(len(ema26))]
    if len(series) < 9:
        return series[-1] if series else 0.0
    signal = ema(series, 9)
    return series[-1] - signal


def vwap_from_klines(highs, lows, closes, qvols) -> float:
    """Approximate session VWAP from recent closed candles (quote-volume weighted)."""
    if not closes:
        return float("nan")
    typical = [(h + l + c) / 3 for h, l, c in zip(highs, lows, closes)]
    num = sum(t * q for t, q in zip(typical, qvols))
    den = sum(qvols)
    return num / den if den else closes[-1]


def candle_features(rows: list[list[Any]], now_ms: int | None = None) -> dict[str, float]:
    """Extract features from kline rows. Uses only fully closed candles."""
    import time

    if now_ms is None:
        now_ms = int(time.time() * 1000)
    closed = [r for r in rows if int(r[6]) < now_ms]
    if len(closed) < 40:
        raise ValueError("Not enough closed candles")

    opens = [float(r[1]) for r in closed]
    highs = [float(r[2]) for r in closed]
    lows = [float(r[3]) for r in closed]
    closes = [float(r[4]) for r in closed]
    vols = [float(r[5]) for r in closed]
    qvols = [float(r[7]) for r in closed]
    taker_buy_quote = [float(r[10]) for r in closed]

    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    # 40-49টা candle থাকলে ema(closes, 50) NaN দিত, trend নীরবে 0 হয়ে যেত।
    # যতটা ডেটা আছে ততটা দিয়েই হিসাব (নতুন কয়েনে আন্দাজ, NaN নয়)।
    ema50 = ema(closes, 50) if len(closes) >= 50 else ema(closes, len(closes))
    rsi_v = rsi(closes)
    hist = macd_hist(closes)
    atr = atr_pct(highs, lows, closes)
    adx_v = adx(highs, lows, closes)
    vwap = vwap_from_klines(highs[-30:], lows[-30:], closes[-30:], qvols[-30:])

    avg_vol = sum(vols[-21:-1]) / 20 if len(vols) >= 21 else sum(vols[:-1]) / max(len(vols) - 1, 1)
    vol_ratio = vols[-1] / avg_vol if avg_vol else 0.0
    taker_ratio = taker_buy_quote[-1] / qvols[-1] if qvols[-1] else 0.5
    # CVD/delta (footprint-এর সরল রূপ): প্রতি candle delta = taker buy - taker sell (quote)
    deltas = [2 * tb - q for tb, q in zip(taker_buy_quote, qvols)]
    cvd_20 = sum(deltas[-20:])
    cvd_20_vol = sum(qvols[-20:])
    cvd_20_pct = cvd_20 / cvd_20_vol * 100 if cvd_20_vol else 0.0
    # taker ডেটা নিরপেক্ষ (Bitget/OKX candle-এ অর্ধেক ধরা) হলে CVD অর্থহীন
    taker_data_real = any(abs(tb * 2 - q) > 1e-9 for tb, q in zip(taker_buy_quote[-20:], qvols[-20:]))

    recent_high = max(highs[-21:-1])
    recent_low = min(lows[-21:-1])
    breakout = 1.0 if closes[-1] > recent_high else (-1.0 if closes[-1] < recent_low else 0.0)

    price_vs_vwap = 0.0
    if not math.isnan(vwap) and vwap:
        price_vs_vwap = (closes[-1] - vwap) / vwap * 100

    trend = 1.0 if ema9 > ema21 > ema50 else (-1.0 if ema9 < ema21 < ema50 else 0.0)
    momentum = (
        1.0
        if rsi_v >= 55 and hist > 0
        else (-1.0 if rsi_v <= 45 and hist < 0 else 0.0)
    )

    ema21_prev = ema(closes[:-5], 21) if len(closes) > 26 else ema21
    ema21_slope_pct = (ema21 / ema21_prev - 1) * 100 if ema21_prev else 0.0
    # RSI ডাইভারজেন্স: দাম নতুন নিচে কিন্তু RSI ওপরে = +1, উল্টোটা -1
    divergence = 0.0
    if len(closes) >= 30:
        rsi_prev = rsi(closes[:-10])
        if lows[-1] < min(lows[-20:-10]) and rsi_v > rsi_prev + 3:
            divergence = 1.0
        elif highs[-1] > max(highs[-20:-10]) and rsi_v < rsi_prev - 3:
            divergence = -1.0
    # Breakout retest: ভাঙা level-এর কাছে ফিরে ধরে আছে কিনা
    lvl_high = max(highs[-31:-11]); lvl_low = min(lows[-31:-11])
    retest = 0.0
    if any(c > lvl_high for c in closes[-11:-1]) and lvl_high <= closes[-1] <= lvl_high * 1.003:
        retest = 1.0
    elif any(c < lvl_low for c in closes[-11:-1]) and lvl_low * 0.997 <= closes[-1] <= lvl_low:
        retest = -1.0
    # ---- আগাম সতর্কতার ফিচার (সবই বন্ধ candle থেকে, repaint নয়) ----
    # রেজিস্ট্যান্স/সাপোর্ট: শেষ candle বাদে আগের ২০টার সীমা — দাম সীমার
    # কাছে এলে breakout-এর আগেই বোঝা যায়, ভাঙার পর নয়।
    resistance = max(highs[-21:-1]); support = min(lows[-21:-1])
    dist_resistance_pct = (resistance - closes[-1]) / closes[-1] * 100 if closes[-1] else 0.0
    dist_support_pct = (closes[-1] - support) / closes[-1] * 100 if closes[-1] else 0.0
    # Squeeze: শেষ ৫ candle-এর range আগের তুলনায় চেপে এসেছে কিনা
    ranges = [(h - l) / c * 100 if c else 0.0 for h, l, c in zip(highs, lows, closes)]
    range_recent = sum(ranges[-5:]) / 5
    range_prior = sum(ranges[-25:-5]) / 20 if len(ranges) >= 25 else range_recent
    squeeze_ratio = range_recent / range_prior if range_prior else 1.0
    # ভলিউম বাড়ছে কিনা: শেষ ৩ candle বনাম তার আগের ২০
    vol_recent = sum(vols[-3:]) / 3
    vol_prior = sum(vols[-23:-3]) / 20 if len(vols) >= 23 else avg_vol
    volume_trend = vol_recent / vol_prior if vol_prior else 0.0
    # RSI কত দ্রুত বাড়ছে/কমছে (৩ candle আগে থেকে)
    rsi_3ago = rsi(closes[:-3]) if len(closes) > 20 else rsi_v
    rsi_slope_3 = rsi_v - rsi_3ago
    # EMA9-এর ঢাল ও higher-low / lower-high (ঘুরে দাঁড়ানোর আগাম চিহ্ন)
    ema9_prev = ema(closes[:-3], 9) if len(closes) > 12 else ema9
    ema9_slope_pct = (ema9 / ema9_prev - 1) * 100 if ema9_prev else 0.0
    higher_low = 1.0 if min(lows[-3:]) > min(lows[-8:-3]) else 0.0
    lower_high = 1.0 if max(highs[-3:]) < max(highs[-8:-3]) else 0.0
    # দাম EMA21 থেকে কত ATR দূরে — বেশি দূরে মানেই চূড়ায়/দেরি
    extension_atr = ((closes[-1] - ema21) / closes[-1] * 100 / atr) if atr else 0.0
    body = abs(closes[-1] - opens[-1])
    rng = max(highs[-1] - lows[-1], 1e-12)
    return {
        "close": closes[-1],
        "closes_tail": closes[-40:],
        "ema9_dist_pct": (closes[-1] - ema9) / closes[-1] * 100 if closes[-1] else 0.0,
        "ema21_dist_pct": (closes[-1] - ema21) / closes[-1] * 100 if closes[-1] else 0.0,
        "ema50_dist_pct": (closes[-1] - ema50) / closes[-1] * 100 if closes[-1] and ema50 == ema50 else 0.0,
        "macd_hist_pct": hist / closes[-1] * 100 if closes[-1] else 0.0,
        "return_1_pct": (closes[-1] / closes[-2] - 1) * 100 if len(closes) > 1 and closes[-2] else 0.0,
        "return_4_pct": (closes[-1] / closes[-5] - 1) * 100 if len(closes) > 4 and closes[-5] else 0.0,
        "return_12_pct": (closes[-1] / closes[-13] - 1) * 100 if len(closes) > 12 and closes[-13] else 0.0,
        "body_pct": body / closes[-1] * 100 if closes[-1] else 0.0,
        "upper_wick_ratio": (highs[-1] - max(opens[-1], closes[-1])) / rng,
        "lower_wick_ratio": (min(opens[-1], closes[-1]) - lows[-1]) / rng,
        "range_pct": rng / closes[-1] * 100 if closes[-1] else 0.0,
        "candle_dir": 1.0 if closes[-1] >= opens[-1] else -1.0,
        "ema9": ema9,
        "ema21": ema21,
        "ema50": ema50,
        "rsi": rsi_v,
        "macd_hist": hist,
        "volume_ratio": vol_ratio,
        "taker_buy_ratio": taker_ratio,
        "delta_last_quote": deltas[-1] if deltas else 0.0,
        "cvd_20_quote": cvd_20,
        "cvd_20_pct": cvd_20_pct,
        "taker_data_real": 1.0 if taker_data_real else 0.0,
        "atr_pct": atr,
        "adx": adx_v,
        "vwap": vwap,
        "price_vs_vwap_pct": price_vs_vwap,
        "breakout": breakout,
        "ema21_slope_pct": ema21_slope_pct,
        "divergence": divergence,
        "retest": retest,
        "trend": trend,
        "momentum": momentum,
        "resistance": resistance,
        "support": support,
        "dist_resistance_pct": dist_resistance_pct,
        "dist_support_pct": dist_support_pct,
        "squeeze_ratio": squeeze_ratio,
        "volume_trend": volume_trend,
        "rsi_slope_3": rsi_slope_3,
        "ema9_slope_pct": ema9_slope_pct,
        "higher_low": higher_low,
        "lower_high": lower_high,
        "extension_atr": extension_atr,
        "opens": opens,
        "highs": highs,
        "lows": lows,
        "closes": closes,
    }
