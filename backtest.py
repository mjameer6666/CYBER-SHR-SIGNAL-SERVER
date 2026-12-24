"""Walk-forward backtest, multi-symbol, and parameter sweep (research only)."""
from __future__ import annotations
import itertools
from typing import Any

from config import CONFIG
from indicators import ema, rsi, macd_hist, atr_pct, adx


def _raw_components(closes, highs, lows, vols, qvols, taker_buy_quote) -> dict | None:
    """Parameter-নিরপেক্ষ কাঁচা মান — sweep-এ একবার হিসাব করে সব combo-তে ব্যবহার।"""
    if len(closes) < 50:
        return None
    ema9 = ema(closes, 9)
    ema21 = ema(closes, 21)
    ema50 = ema(closes, 50)
    rsi_v = rsi(closes)
    hist = macd_hist(closes)
    atr = atr_pct(highs, lows, closes)
    adx_v = adx(highs, lows, closes)
    trend = 1 if ema9 > ema21 > ema50 else (-1 if ema9 < ema21 < ema50 else 0)
    momentum = 1 if rsi_v >= 55 and hist > 0 else (-1 if rsi_v <= 45 and hist < 0 else 0)
    avg_vol = sum(vols[-21:-1]) / 20
    vol_ratio = vols[-1] / avg_vol if avg_vol else 0
    taker_r = taker_buy_quote[-1] / qvols[-1] if qvols[-1] else 0.5
    recent_high = max(highs[-21:-1])
    recent_low = min(lows[-21:-1])
    breakout = 1 if closes[-1] > recent_high else (-1 if closes[-1] < recent_low else 0)
    return {
        "trend": trend, "momentum": momentum, "vol_ratio": vol_ratio,
        "taker_r": taker_r, "breakout": breakout, "adx": adx_v,
        "atr_pct": atr, "close": closes[-1],
        "risk_ok": 1 if CONFIG.min_atr_pct <= atr <= CONFIG.max_atr_pct else 0,
    }


def _direction_from_raw(raw, *, min_score=65, min_aligned=3,
                        volume_spike=1.25, adx_min=20.0) -> dict[str, Any]:
    if raw is None:
        return {"signal": "WAIT", "score": 0}
    volume_dir = 0
    if raw["vol_ratio"] >= volume_spike:
        if raw["taker_r"] > 0.53:
            volume_dir = 1
        elif raw["taker_r"] < 0.47:
            volume_dir = -1
    adx_dir = raw["trend"] if raw["adx"] >= adx_min else 0
    directional = [
        (raw["trend"], 25),
        (raw["momentum"], 20),
        (volume_dir, 20),
        (raw["breakout"], 15),
        (adx_dir, 10),
    ]
    # risk_ok দিকহীন (আগে BUY সবসময় +10 পেত, SELL পেত না — engine-এর মতোই বাগ)
    long_pts = sum(w for d, w in directional if d > 0)
    short_pts = sum(w for d, w in directional if d < 0)
    direction = "BUY" if long_pts >= short_pts else "SELL"
    score = max(long_pts, short_pts) + (10 if raw["risk_ok"] else 0)
    target = 1 if direction == "BUY" else -1
    aligned = sum(1 for d, _ in directional if d == target) + (1 if raw["risk_ok"] else 0)
    signal = direction if score >= min_score and aligned >= min_aligned else "WAIT"
    return {
        "signal": signal,
        "score": score,
        "directional_bias": direction,
        "close": raw["close"],
        "atr_pct": raw["atr_pct"],
    }


def _precompute_raw(klines) -> list:
    """প্রতিটা index-এর কাঁচা component একবার (sweep-এর ১০৮ combo-র জন্য)।"""
    out: list = [None] * len(klines)
    closes_all = [float(r[4]) for r in klines]
    highs_all = [float(r[2]) for r in klines]
    lows_all = [float(r[3]) for r in klines]
    vols_all = [float(r[5]) for r in klines]
    qvols_all = [float(r[7]) for r in klines]
    taker_all = [float(r[10]) for r in klines]
    for i in range(60, len(klines)):
        lo = max(0, i - 199)
        out[i] = _raw_components(
            closes_all[lo:i + 1], highs_all[lo:i + 1], lows_all[lo:i + 1],
            vols_all[lo:i + 1], qvols_all[lo:i + 1], taker_all[lo:i + 1],
        )
    return out


def run_backtest(
    klines: list[list[Any]],
    hold_bars: int = 6,
    fee_bps: float | None = None,
    min_score: int = 65,
    min_aligned: int = 3,
    volume_spike: float = 1.25,
    adx_min: float = 20.0,
    _precomputed: list | None = None,
) -> dict[str, Any]:
    fee_bps = fee_bps if fee_bps is not None else CONFIG.backtest_fee_bps
    fee = fee_bps / 10000.0

    trades: list[dict[str, Any]] = []
    i = 60
    n = len(klines)
    raw_list = _precomputed if _precomputed is not None else _precompute_raw(klines)
    while i < n - hold_bars - 1:
        sig = _direction_from_raw(
            raw_list[i],
            min_score=min_score,
            min_aligned=min_aligned,
            volume_spike=volume_spike,
            adx_min=adx_min,
        )
        if sig["signal"] == "WAIT":
            i += 1
            continue

        # সিগন্যাল candle i-এর close জানার পর একই close-এ entry অসম্ভব
        # (lookahead-ঘেঁষা); পরের candle-এর open-এ entry।
        entry = float(klines[i + 1][1])
        if entry <= 0:
            i += 1
            continue
        side = 1 if sig["signal"] == "BUY" else -1
        exit_i = min(i + 1 + hold_bars, n - 1)
        exit_price = float(klines[exit_i][4])
        ret = side * (exit_price - entry) / entry - 2 * fee
        trades.append(
            {
                "entry_index": i + 1,
                "signal_index": i,
                "exit_index": exit_i,
                "side": sig["signal"],
                "entry": entry,
                "exit": exit_price,
                "return_pct": round(ret * 100, 4),
                "score": sig["score"],
            }
        )
        i = exit_i + 1

    if not trades:
        return {
            "trades": 0,
            "win_rate": None,
            "avg_return_pct": None,
            "total_return_pct": 0.0,
            "max_drawdown_pct": 0.0,
            "params": {
                "hold_bars": hold_bars,
                "min_score": min_score,
                "min_aligned": min_aligned,
                "volume_spike": volume_spike,
                "adx_min": adx_min,
            },
            "note": "No trades generated on this sample",
        }

    rets = [t["return_pct"] for t in trades]
    wins = sum(1 for r in rets if r > 0)
    # compounded equity (আগে শুধু যোগ করা হতো, বড় return-এ ভুল)
    equity = 1.0
    peak = 1.0
    max_dd = 0.0
    for r in rets:
        equity *= 1 + r / 100.0
        peak = max(peak, equity)
        max_dd = min(max_dd, (equity / peak - 1) * 100)
    total_return = (equity - 1) * 100

    return {
        "trades": len(trades),
        "wins": wins,
        "losses": len(trades) - wins,
        "win_rate": round(wins / len(trades) * 100, 2),
        "avg_return_pct": round(sum(rets) / len(rets), 4),
        "total_return_pct": round(total_return, 4),
        "max_drawdown_pct": round(max_dd, 4),
        "params": {
            "hold_bars": hold_bars,
            "min_score": min_score,
            "min_aligned": min_aligned,
            "volume_spike": volume_spike,
            "adx_min": adx_min,
            "fee_bps_per_side": fee_bps,
            "fee_bps_roundtrip": fee_bps * 2,
        },
        "sample_trades": trades[:15],
        "note": (
            "Heuristic backtest on closed candles only; entry at next candle open. "
            "এই কৌশল লাইভ engine-এর হুবহু নয় (MTF/order book/OI/funding নেই, "
            "ওজন আলাদা) — ফল লাইভ সিগন্যালের প্রমাণ নয়। Futures ডেটায় taker "
            "তথ্য না থাকায় volume factor কখনো জ্বলে না।"
        ),
    }


def run_multi_symbol_backtest(
    symbol_klines: dict[str, list[list[Any]]],
    hold_bars: int = 6,
    **kwargs,
) -> dict[str, Any]:
    """Run independent walk-forward per symbol and aggregate."""
    per_symbol = {}
    all_rets: list[float] = []
    total_trades = 0
    total_wins = 0

    for symbol, klines in symbol_klines.items():
        summary = run_backtest(klines, hold_bars=hold_bars, **kwargs)
        per_symbol[symbol] = {
            "trades": summary.get("trades", 0),
            "wins": summary.get("wins", 0),
            "losses": summary.get("losses", 0),
            "win_rate": summary.get("win_rate"),
            "avg_return_pct": summary.get("avg_return_pct"),
            "total_return_pct": summary.get("total_return_pct"),
            "max_drawdown_pct": summary.get("max_drawdown_pct"),
        }
        total_trades += summary.get("trades") or 0
        total_wins += summary.get("wins") or 0
        # reconstruct approx returns from sample is incomplete; use avg * trades
        if summary.get("trades") and summary.get("avg_return_pct") is not None:
            all_rets.extend([summary["avg_return_pct"]] * summary["trades"])

    if total_trades == 0:
        return {
            "symbols": list(symbol_klines.keys()),
            "trades": 0,
            "win_rate": None,
            "avg_return_pct": None,
            "per_symbol": per_symbol,
            "note": "No trades across symbols",
        }

    return {
        "symbols": list(symbol_klines.keys()),
        "trades": total_trades,
        "wins": total_wins,
        "win_rate": round(total_wins / total_trades * 100, 2) if total_trades else None,
        "avg_return_pct": round(sum(all_rets) / len(all_rets), 4) if all_rets else None,
        "per_symbol": per_symbol,
        "params": {"hold_bars": hold_bars, **kwargs},
        "note": "Multi-symbol independent walk-forward aggregate.",
    }


def parameter_sweep(
    klines: list[list[Any]],
    hold_bars_grid: list[int] | None = None,
    min_score_grid: list[int] | None = None,
    volume_spike_grid: list[float] | None = None,
    adx_min_grid: list[float] | None = None,
    top_n: int = 10,
) -> dict[str, Any]:
    """Grid search over a small parameter space; rank by total_return then win_rate."""
    hold_bars_grid = hold_bars_grid or [4, 6, 8, 12]
    min_score_grid = min_score_grid or [55, 65, 75]
    volume_spike_grid = volume_spike_grid or [1.1, 1.25, 1.5]
    adx_min_grid = adx_min_grid or [15.0, 20.0, 25.0]

    precomputed = _precompute_raw(klines)
    results = []
    for hb, ms, vs, adx_m in itertools.product(
        hold_bars_grid, min_score_grid, volume_spike_grid, adx_min_grid
    ):
        s = run_backtest(
            klines,
            hold_bars=hb,
            min_score=ms,
            volume_spike=vs,
            adx_min=adx_m,
            _precomputed=precomputed,
        )
        if (s.get("trades") or 0) < 3:
            continue
        results.append(
            {
                "hold_bars": hb,
                "min_score": ms,
                "volume_spike": vs,
                "adx_min": adx_m,
                "trades": s["trades"],
                "win_rate": s["win_rate"],
                "avg_return_pct": s["avg_return_pct"],
                "total_return_pct": s["total_return_pct"],
                "max_drawdown_pct": s["max_drawdown_pct"],
            }
        )

    results.sort(
        key=lambda x: (x["total_return_pct"] or -999, x["win_rate"] or 0),
        reverse=True,
    )
    return {
        "combinations_tested": len(hold_bars_grid)
        * len(min_score_grid)
        * len(volume_spike_grid)
        * len(adx_min_grid),
        "combinations_with_trades": len(results),
        "top": results[:top_n],
        "note": "In-sample sweep only — overfit risk is high. Validate out-of-sample.",
    }
