"""Feature store + optional LightGBM/sklearn signal model (research)."""
from __future__ import annotations
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from config import CONFIG

# Optional heavy deps
try:
    import numpy as np
except ImportError:
    np = None  # type: ignore

try:
    import lightgbm as lgb
except ImportError:
    lgb = None  # type: ignore

try:
    from sklearn.ensemble import GradientBoostingClassifier
    from sklearn.model_selection import train_test_split
    from sklearn.metrics import accuracy_score, classification_report
except ImportError:
    GradientBoostingClassifier = None  # type: ignore
    train_test_split = None  # type: ignore
    accuracy_score = None  # type: ignore
    classification_report = None  # type: ignore


# শুধু যেগুলো ঐতিহাসিক ট্রেনিংয়ে আসল মান পাওয়া যায় সেগুলোই।
# আগে order_book/OI/funding/long_short/taker_ratio ট্রেনিংয়ে সবসময় neutral
# (ধ্রুবক) ছিল — মডেল সেগুলো শিখতই না, অথচ live-এ বদলানো মান যেত।
# score/aligned-ও বাদ: live score দিকহীন (BUY 70 আর SELL 70 একই সংখ্যা),
# ট্রেনিংয়ে ছিল কৃত্রিম signed মান — দুটো মিলত না, মডেল বিভ্রান্ত হতো।
FEATURE_KEYS = [
    "rsi", "atr_pct", "adx", "volume_ratio",
    "price_vs_vwap_pct",
    "trend_1m", "trend_3m", "trend_5m", "trend_15m",
    "ema9_dist_pct", "ema21_dist_pct", "ema50_dist_pct", "macd_hist_pct",
    "return_1_pct", "return_4_pct", "return_12_pct", "body_pct",
    "upper_wick_ratio", "lower_wick_ratio", "range_pct", "candle_dir",
    "taker_buy_ratio", "breakout",
]


def _fs_conn(path: str | None = None) -> sqlite3.Connection:
    p = path or CONFIG.feature_store_path
    c = sqlite3.connect(p, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


def init_feature_store(path: str | None = None) -> None:
    conn = _fs_conn(path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS features (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                interval TEXT,
                label INTEGER,
                payload TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_feat_symbol_ts ON features(symbol, ts DESC)"
        )
        conn.commit()
    finally:
        conn.close()


def _f(value, default: float) -> float:
    """None/NaN/inf হলে default; আসল 0 মান 0-ই থাকে (আগে `or` দিয়ে বদলে যেত)।"""
    import math

    try:
        v = float(value)
    except (TypeError, ValueError):
        return default
    return v if math.isfinite(v) else default


def extract_feature_row(result: dict[str, Any]) -> dict[str, float]:
    tf = result.get("timeframe_trend") or {}
    return {
        "rsi": _f(result.get("rsi"), 50),
        "atr_pct": _f(result.get("atr_pct"), 0),
        "adx": _f(result.get("adx"), 0),
        "volume_ratio": _f(result.get("volume_ratio"), 1),
        "price_vs_vwap_pct": _f(result.get("price_vs_vwap_pct"), 0),
        "trend_1m": _f(tf.get("1m"), 0),
        "trend_3m": _f(tf.get("3m"), 0),
        "trend_5m": _f(tf.get("5m"), 0),
        "trend_15m": _f(tf.get("15m"), 0),
        "ema9_dist_pct": _f(result.get("ema9_dist_pct"), 0),
        "ema21_dist_pct": _f(result.get("ema21_dist_pct"), 0),
        "ema50_dist_pct": _f(result.get("ema50_dist_pct"), 0),
        "macd_hist_pct": _f(result.get("macd_hist_pct"), 0),
        "return_1_pct": _f(result.get("return_1_pct"), 0),
        "return_4_pct": _f(result.get("return_4_pct"), 0),
        "return_12_pct": _f(result.get("return_12_pct"), 0),
        "body_pct": _f(result.get("body_pct"), 0),
        "upper_wick_ratio": _f(result.get("upper_wick_ratio"), 0),
        "lower_wick_ratio": _f(result.get("lower_wick_ratio"), 0),
        "range_pct": _f(result.get("range_pct"), 0),
        "candle_dir": _f(result.get("candle_dir"), 0),
        "taker_buy_ratio": _f(result.get("taker_buy_ratio"), 0.5),
        "breakout": _f(result.get("breakout"), 0),
    }


def store_features(
    results: list[dict[str, Any]],
    interval: str = "5m",
    path: str | None = None,
) -> int:
    """Store COMPLETE scan rows. Label left NULL until outcome labeling."""
    conn = _fs_conn(path)
    try:
        n = 0
        now = int(time.time() * 1000)
        for r in results:
            if r.get("data_status") != "COMPLETE":
                continue
            feat = extract_feature_row(r)
            # label জানা নেই (ভবিষ্যৎ ফল) — আগে directional bias-কেই label
            # বসানো হতো, ফলে "labeled_rows" আসল ফল না হয়েও পূর্ণ দেখাত।
            label = None
            conn.execute(
                "INSERT INTO features (ts, symbol, interval, label, payload) VALUES (?,?,?,?,?)",
                (now, r.get("symbol"), interval, label, json.dumps(feat)),
            )
            n += 1
        conn.commit()
        return n
    finally:
        conn.close()


def load_dataset(path: str | None = None, limit: int = 5000) -> tuple[list[list[float]], list[int]]:
    conn = _fs_conn(path)
    try:
        rows = conn.execute(
            """
            SELECT payload, label FROM features
            WHERE label IS NOT NULL
            ORDER BY ts DESC LIMIT ?
            """,
            (limit,),
        ).fetchall()
        X, y = [], []
        for r in rows:
            feat = json.loads(r["payload"])
            X.append([float(feat.get(k, 0)) for k in FEATURE_KEYS])
            y.append(int(r["label"]))
        return X, y
    finally:
        conn.close()


def _model_paths() -> tuple[Path, Path]:
    d = Path(CONFIG.model_dir)
    d.mkdir(parents=True, exist_ok=True)
    return d / "model.txt", d / "model_meta.json"


# ---------- ঐতিহাসিক klines থেকে ট্রেনিং (অ্যাডভান্স) ----------
HIST_SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
    "ADAUSDT", "LINKUSDT", "AVAXUSDT", "LTCUSDT", "PEPEUSDT", "ZECUSDT",
]
HORIZON = 18          # 5m candle × 18 = 90 মিনিট সামনে দেখা
TP_PCT = 1.5          # paper TP-এর সমান
SL_PCT = 1.0          # paper SL-এর সমান


def _ema_series(values, period):
    if len(values) < period:
        return [values[-1]] * len(values) if values else []
    alpha = 2.0 / (period + 1)
    out = [sum(values[:period]) / period] * (period - 1)
    cur = sum(values[:period]) / period
    out.append(cur)
    for x in values[period:]:
        cur = alpha * x + (1 - alpha) * cur
        out.append(cur)
    return out


def _rsi_series(closes, period=14):
    out = [50.0] * len(closes)
    for i in range(period, len(closes)):
        gains = losses = 0.0
        for j in range(i - period + 1, i + 1):
            d = closes[j] - closes[j - 1]
            gains += max(d, 0.0)
            losses += max(-d, 0.0)
        ag, al = gains / period, losses / period
        out[i] = 100.0 if al == 0 and ag > 0 else (50.0 if al == 0 else 100 - 100 / (1 + ag / al))
    return out


def build_historical_samples(symbol: str, rows: list) -> list[tuple[int, dict, int]]:
    """এক কয়েনের 5m klines থেকে (সময়, feature, label) নমুনা।

    Label (triple-barrier): পরের HORIZON candle-এ +TP% আগে ছুঁলে 1 (BUY জিতত),
    -SL% আগে ছুঁলে 0; কোনোটাই না ছুঁলে নমুনা বাদ (অস্পষ্ট)।
    """
    now_ms = int(time.time() * 1000)
    closed = [r for r in rows if int(r[6]) < now_ms]
    if len(closed) < 200:
        return []
    opens = [float(r[1]) for r in closed]
    highs = [float(r[2]) for r in closed]
    lows = [float(r[3]) for r in closed]
    closes = [float(r[4]) for r in closed]
    vols = [float(r[5]) for r in closed]
    qvols = [float(r[7]) for r in closed]
    taker_buy = [float(r[10]) for r in closed]
    ts = [int(r[6]) for r in closed]

    ema3, ema7, ema9 = _ema_series(closes, 3), _ema_series(closes, 7), _ema_series(closes, 9)
    ema17, ema21, ema50 = _ema_series(closes, 17), _ema_series(closes, 21), _ema_series(closes, 50)
    ema27, ema63, ema150 = _ema_series(closes, 27), _ema_series(closes, 63), _ema_series(closes, 150)
    ema12, ema26 = _ema_series(closes, 12), _ema_series(closes, 26)
    macd_line = [a - b for a, b in zip(ema12, ema26)]
    macd_sig = _ema_series(macd_line, 9)
    rsi_s = _rsi_series(closes)

    def trend_at(i, fast, mid, slow):
        return 1.0 if fast[i] > mid[i] > slow[i] else (-1.0 if fast[i] < mid[i] < slow[i] else 0.0)

    samples = []
    for i in range(160, len(closed) - HORIZON, 2):
        entry = closes[i]
        if entry <= 0:
            continue
        tp = entry * (1 + TP_PCT / 100)
        sl = entry * (1 - SL_PCT / 100)
        label = None
        for j in range(i + 1, i + 1 + HORIZON):
            if highs[j] >= tp and lows[j] <= sl:
                label = None  # একই candle-এ দুটোই — ক্রম জানা যায় না, বাদ
                break
            if highs[j] >= tp:
                label = 1
                break
            if lows[j] <= sl:
                label = 0
                break
        if label is None:
            continue
        avg_vol = sum(vols[i - 20:i]) / 20 if i >= 20 else vols[i]
        vol_ratio = vols[i] / avg_vol if avg_vol else 0.0
        trs = [
            max(highs[k] - lows[k], abs(highs[k] - closes[k - 1]), abs(lows[k] - closes[k - 1]))
            for k in range(i - 13, i + 1)
        ]
        atr = (sum(trs) / len(trs)) / entry * 100
        # আসল ADX (live feature-এর সঙ্গে মিলিয়ে; আগে EMA-দূরত্বের আন্দাজ ছিল)
        from indicators import adx as _adx

        adx_like = _adx(highs[max(0, i - 99):i + 1], lows[max(0, i - 99):i + 1],
                        closes[max(0, i - 99):i + 1])
        typical = [(highs[k] + lows[k] + closes[k]) / 3 for k in range(i - 29, i + 1)]
        qsum = sum(qvols[i - 29:i + 1])
        vwap = sum(t * q for t, q in zip(typical, qvols[i - 29:i + 1])) / qsum if qsum else entry
        rng = max(highs[i] - lows[i], 1e-12)
        recent_high = max(highs[i - 20:i])
        recent_low = min(lows[i - 20:i])
        feat = {
            "rsi": rsi_s[i], "atr_pct": atr, "adx": adx_like,
            "volume_ratio": vol_ratio,
            "price_vs_vwap_pct": (entry - vwap) / vwap * 100 if vwap else 0.0,
            "trend_1m": trend_at(i, ema3, ema7, ema17),
            "trend_3m": trend_at(i, ema7, ema17, ema50),
            "trend_5m": trend_at(i, ema9, ema21, ema50),
            "trend_15m": trend_at(i, ema27, ema63, ema150),
            "ema9_dist_pct": (entry - ema9[i]) / entry * 100,
            "ema21_dist_pct": (entry - ema21[i]) / entry * 100,
            "ema50_dist_pct": (entry - ema50[i]) / entry * 100,
            "macd_hist_pct": (macd_line[i] - macd_sig[i]) / entry * 100,
            "return_1_pct": (entry / closes[i - 1] - 1) * 100 if closes[i - 1] else 0.0,
            "return_4_pct": (entry / closes[i - 4] - 1) * 100 if closes[i - 4] else 0.0,
            "return_12_pct": (entry / closes[i - 12] - 1) * 100 if closes[i - 12] else 0.0,
            "body_pct": abs(entry - opens[i]) / entry * 100,
            "upper_wick_ratio": (highs[i] - max(opens[i], entry)) / rng,
            "lower_wick_ratio": (min(opens[i], entry) - lows[i]) / rng,
            "range_pct": rng / entry * 100,
            "candle_dir": 1.0 if entry >= opens[i] else -1.0,
            "taker_buy_ratio": taker_buy[i] / qvols[i] if qvols[i] else 0.5,
            "breakout": 1.0 if entry > recent_high else (-1.0 if entry < recent_low else 0.0),
        }
        samples.append((ts[i], feat, label))
    return samples


def _metrics(y_true, y_pred) -> dict:
    n = len(y_true)
    if n == 0:
        return {"accuracy": None, "precision": None, "recall": None, "n": 0}
    tp = sum(1 for a, b in zip(y_true, y_pred) if a == 1 and b == 1)
    fp = sum(1 for a, b in zip(y_true, y_pred) if a == 0 and b == 1)
    fn = sum(1 for a, b in zip(y_true, y_pred) if a == 1 and b == 0)
    acc = sum(1 for a, b in zip(y_true, y_pred) if a == b) / n
    return {
        "accuracy": round(acc, 4),
        "precision": round(tp / (tp + fp), 4) if tp + fp else None,
        "recall": round(tp / (tp + fn), 4) if tp + fn else None,
        "n": n,
    }


def _fit(X, y):
    clf = GradientBoostingClassifier(
        n_estimators=140, max_depth=3, learning_rate=0.06,
        subsample=0.85, random_state=42,
    )
    clf.fit(X, y)
    return clf


def train_from_samples(samples: list[tuple[int, dict, int]], symbols: list[str]) -> dict[str, Any]:
    """Walk-forward (সময় অনুযায়ী) পরীক্ষা + পুরো ডেটায় final মডেল।"""
    if np is None or GradientBoostingClassifier is None:
        return {"ok": False, "error": "numpy/sklearn নেই"}
    samples = sorted(samples, key=lambda x: x[0])
    if len(samples) < 300:
        return {"ok": False, "error": f"ঐতিহাসিক নমুনা কম: {len(samples)} (অন্তত 300 লাগবে)",
                "samples": len(samples)}
    X = np.nan_to_num(
        np.array([[float(f.get(k, 0)) for k in FEATURE_KEYS] for _, f, _ in samples], dtype=float),
        nan=0.0, posinf=0.0, neginf=0.0,
    )
    y = np.array([label for _, _, label in samples], dtype=int)
    if len(set(y.tolist())) < 2:
        return {"ok": False, "error": "একদিকেরই label এসেছে, ট্রেনিং সম্ভব নয়", "samples": len(samples)}

    # Walk-forward: 3 ভাগ, প্রতিবার আগের অংশে train, পরের অংশে test (random নয়)
    folds = []
    n = len(samples)
    bounds = [(0, n // 2, 3 * n // 4), (0, 3 * n // 4, 7 * n // 8), (0, 7 * n // 8, n)]
    all_true, all_pred = [], []
    horizon_ms = HORIZON * 5 * 60_000
    ts_arr = [t for t, _, _ in samples]
    for tr_lo, tr_hi, te_hi in bounds:
        # Purge: train নমুনার label পরের ৯০ মিনিট দেখে তৈরি; test শুরুর
        # আগের ৯০ মিনিটের train নমুনা বাদ, নইলে label leakage হয়।
        test_start_ts = ts_arr[tr_hi] if tr_hi < n else ts_arr[-1]
        train_idx = [k for k in range(tr_lo, tr_hi)
                     if ts_arr[k] + horizon_ms < test_start_ts]
        if len(train_idx) < 200 or te_hi - tr_hi < 50:
            continue
        if len(set(y[train_idx].tolist())) < 2:
            continue
        clf = _fit(X[train_idx], y[train_idx])
        pred = clf.predict(X[tr_hi:te_hi])
        m = _metrics(y[tr_hi:te_hi].tolist(), pred.tolist())
        folds.append(m)
        all_true += y[tr_hi:te_hi].tolist()
        all_pred += pred.tolist()
    wf = _metrics(all_true, all_pred)
    wf["folds"] = folds
    base_rate = round(float(y.mean()), 4)  # সবসময় BUY বললে accuracy এত হতো

    final = _fit(X, y)
    model_path, meta_path = _model_paths()
    import joblib
    joblib.dump(final, str(model_path.with_suffix(".joblib")))
    meta = {
        "ok": True,
        "backend": "sklearn_gbdt_historical",
        "feature_keys": FEATURE_KEYS,
        "samples": int(n),
        "symbols": symbols,
        "interval": "5m",
        "horizon_candles": HORIZON,
        "horizon_minutes": HORIZON * 5,
        "label_rule": f"পরের {HORIZON*5} মিনিটে +{TP_PCT}% TP আগে ছুঁলে BUY জয়, -{SL_PCT}% SL আগে ছুঁলে হার; কোনোটাই না ছুঁলে বাদ",
        "positive_rate": base_rate,
        "walk_forward": wf,
        "accuracy_holdout": wf.get("accuracy"),
        "trained_at": int(time.time() * 1000),
        "model_file": str(model_path.with_suffix(".joblib")),
        "note": "Walk-forward accuracy অতীতের পরীক্ষা, লাভের নিশ্চয়তা নয়।",
    }
    meta_path.write_text(json.dumps(meta, indent=2))
    _model_cache.clear()
    return meta


async def train_historical(api, symbols: list[str] | None = None, limit: int = 1000,
                           batches: int = 3) -> dict[str, Any]:
    """বড় কয়েনগুলোর ঐতিহাসিক 5m klines এনে ট্রেনিং।

    Binance একবারে সর্বোচ্চ 1000 candle দেয় (~৩.৫ দিন); endTime দিয়ে
    পেছনে গিয়ে batches×1000 (~১০ দিন) আনা হয়, নইলে মডেল মাত্র
    সাড়ে তিন দিনের বাজার দেখে শিখত।
    """
    import asyncio

    symbols = symbols or HIST_SYMBOLS
    sem = asyncio.Semaphore(4)

    async def fetch(sym):
        async with sem:
            try:
                rows: list = []
                end_time = None
                for _ in range(max(1, batches)):
                    batch = await api.klines(sym, "5m", limit=limit, end_time=end_time)
                    if not batch:
                        break
                    rows = batch + rows
                    end_time = int(batch[0][0]) - 1
                    if len(batch) < limit:
                        break
                # duplicate open-time বাদ + ক্রম ঠিক
                seen: dict[int, Any] = {}
                for r in rows:
                    seen[int(r[0])] = r
                rows = [seen[k] for k in sorted(seen)]
                # CPU-র কাজ event loop আটকাবে না
                samples = await asyncio.to_thread(build_historical_samples, sym, rows)
                return sym, samples
            except Exception:
                return sym, []

    results = await asyncio.gather(*[fetch(s) for s in symbols])
    samples: list[tuple[int, dict, int]] = []
    used = []
    for sym, rows in results:
        if rows:
            used.append(sym)
            samples.extend(rows)
    if not samples:
        return {"ok": False, "error": "ঐতিহাসিক ডেটা আসেনি (Binance সাড়া দেয়নি)"}
    # সময় বেশি না লাগতে সর্বোচ্চ ~8000 নমুনা
    samples.sort(key=lambda x: x[0])
    if len(samples) > 8000:
        samples = samples[-8000:]
    out = await asyncio.to_thread(train_from_samples, samples, used)
    out["per_symbol"] = {sym: len(rows) for sym, rows in results}
    return out


def train_model(path: str | None = None) -> dict[str, Any]:
    """পুরোনো পথ (scan-এর জমানো নমুনা) — এখন মূল ট্রেনিং ঐতিহাসিক; এটা fallback।"""
    return {
        "ok": False,
        "error": "এখন ঐতিহাসিক ডেটা দিয়ে ট্রেনিং হয় — /ml/train ডাকলেই সেটা চলবে",
    }


_model_cache: dict[str, Any] = {}


def _load_model():
    model_path, meta_path = _model_paths()
    if not meta_path.exists():
        return None, None
    meta = json.loads(meta_path.read_text())
    joblib_path = model_path.with_suffix(".joblib")
    if not joblib_path.exists():
        return None, meta
    mtime = joblib_path.stat().st_mtime
    if _model_cache.get("mtime") != mtime:
        import joblib
        _model_cache["clf"] = joblib.load(joblib_path)
        _model_cache["mtime"] = mtime
    return _model_cache["clf"], meta


def predict_proba(result: dict[str, Any]) -> dict[str, Any]:
    """Scan result-এর জন্য P(BUY) — মডেল থাকলে।

    অসম্পূর্ণ/ভুল ডেটায় (data_status != COMPLETE) অনুমান দেওয়া হয় না —
    আগে ভুল symbol-এও default feature দিয়ে 0.644 probability আসত।
    """
    if result.get("data_status") not in (None, "COMPLETE"):
        return {"ok": False, "error": "ডেটা অসম্পূর্ণ, ML অনুমান দেওয়া হয়নি"}
    try:
        clf, meta = _load_model()
    except Exception as exc:
        return {"ok": False, "error": str(exc)}
    if clf is None:
        return {"ok": False, "error": "ML মডেল এখনো ট্রেন হয়নি — সার্ভার ট্যাবে ML Train চাপো"}
    feat = extract_feature_row(result)
    keys = (meta or {}).get("feature_keys") or FEATURE_KEYS
    vec = [[_f(feat.get(k), 0) for k in keys]]
    try:
        classes = list(getattr(clf, "classes_", [0, 1]))
        idx = classes.index(1) if 1 in classes else len(classes) - 1
        proba = float(clf.predict_proba(vec)[0][idx])
    except Exception as exc:
        return {"ok": False, "error": str(exc)}
    wf = (meta or {}).get("walk_forward") or {}
    return {
        "ok": True,
        "p_buy": round(proba, 4),
        # p_sell আসলে "BUY জিতবে না"-র সম্ভাবনা; SELL-এর জয় আলাদা করে
        # শেখানো হয়নি (label শুধু BUY দিকের triple-barrier)।
        "p_sell": round(1 - proba, 4),
        "p_not_buy_win": round(1 - proba, 4),
        "label_meaning": "পরের 90 মিনিটে +1.5% আগে ছুঁলে BUY জয়; p_sell = BUY না-জেতার সম্ভাবনা",
        "backend": (meta or {}).get("backend"),
        "model_samples": (meta or {}).get("samples"),
        "walk_forward_accuracy": wf.get("accuracy"),
        "model_accuracy_holdout": (meta or {}).get("accuracy_holdout"),
    }


def feature_stats(path: str | None = None) -> dict[str, Any]:
    init_feature_store(path)
    conn = _fs_conn(path)
    try:
        total = conn.execute("SELECT COUNT(*) FROM features").fetchone()[0]
        labeled = conn.execute(
            "SELECT COUNT(*) FROM features WHERE label IS NOT NULL"
        ).fetchone()[0]
    finally:
        conn.close()
    _, meta_path = _model_paths()
    model = {"trained": False}
    if meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text())
            model = {
                "trained": True,
                "samples": meta.get("samples"),
                "symbols": meta.get("symbols"),
                "interval": meta.get("interval"),
                "horizon_minutes": meta.get("horizon_minutes"),
                "label_rule": meta.get("label_rule"),
                "positive_rate": meta.get("positive_rate"),
                "walk_forward": meta.get("walk_forward"),
                "trained_at": meta.get("trained_at"),
                "backend": meta.get("backend"),
            }
        except Exception:
            model = {"trained": False}
    return {
        "total_rows": total,
        "labeled_rows": labeled,
        "feature_keys": FEATURE_KEYS,
        "model": model,
        "note": "ট্রেনিং ঐতিহাসিক klines থেকে; scan-এর জমানো নমুনা শুধু হিসাবের জন্য।",
    }
