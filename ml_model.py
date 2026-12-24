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


FEATURE_KEYS = [
    "rsi",
    "atr_pct",
    "adx",
    "volume_ratio",
    "order_book_imbalance",
    "open_interest_change_pct",
    "funding_rate",
    "long_short_ratio",
    "taker_buy_sell_ratio",
    "price_vs_vwap_pct",
    "score",
    "aligned_factors",
    "trend_1m",
    "trend_3m",
    "trend_5m",
    "trend_15m",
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


def extract_feature_row(result: dict[str, Any]) -> dict[str, float]:
    tf = result.get("timeframe_trend") or {}
    row = {
        "rsi": float(result.get("rsi") or 50),
        "atr_pct": float(result.get("atr_pct") or 0),
        "adx": float(result.get("adx") or 0),
        "volume_ratio": float(result.get("volume_ratio") or 1),
        "order_book_imbalance": float(result.get("order_book_imbalance") or 0),
        "open_interest_change_pct": float(result.get("open_interest_change_pct") or 0),
        "funding_rate": float(result.get("funding_rate") or 0),
        "long_short_ratio": float(result.get("long_short_ratio") or 1),
        "taker_buy_sell_ratio": float(result.get("taker_buy_sell_ratio") or 1),
        "price_vs_vwap_pct": float(result.get("price_vs_vwap_pct") or 0),
        "score": float(result.get("score") or 0),
        "aligned_factors": float(result.get("aligned_factors") or 0),
        "trend_1m": float(tf.get("1m") or 0),
        "trend_3m": float(tf.get("3m") or 0),
        "trend_5m": float(tf.get("5m") or 0),
        "trend_15m": float(tf.get("15m") or 0),
    }
    return row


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
            # provisional label from directional bias for supervised bootstrap
            bias = r.get("directional_bias") or r.get("signal")
            label = 1 if bias == "BUY" else (0 if bias == "SELL" else None)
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


def train_model(path: str | None = None) -> dict[str, Any]:
    X, y = load_dataset(path=path)
    if len(X) < CONFIG.ml_min_samples:
        return {
            "ok": False,
            "error": f"Need at least {CONFIG.ml_min_samples} labeled samples, have {len(X)}",
            "samples": len(X),
        }
    if np is None:
        return {"ok": False, "error": "numpy not installed"}

    X_arr = np.array(X, dtype=float)
    y_arr = np.array(y, dtype=int)

    meta: dict[str, Any] = {
        "feature_keys": FEATURE_KEYS,
        "samples": len(X),
        "trained_at": int(time.time() * 1000),
        "backend": None,
    }

    model_path, meta_path = _model_paths()

    if lgb is not None and train_test_split is not None:
        Xtr, Xte, ytr, yte = train_test_split(X_arr, y_arr, test_size=0.25, random_state=42, stratify=y_arr if len(set(y)) > 1 else None)
        dtrain = lgb.Dataset(Xtr, label=ytr)
        params = {
            "objective": "binary",
            "metric": "binary_logloss",
            "verbosity": -1,
            "num_leaves": 31,
            "learning_rate": 0.05,
            "feature_fraction": 0.9,
        }
        booster = lgb.train(params, dtrain, num_boost_round=80)
        pred = (booster.predict(Xte) >= 0.5).astype(int)
        acc = float(accuracy_score(yte, pred)) if accuracy_score else None
        booster.save_model(str(model_path))
        meta["backend"] = "lightgbm"
        meta["accuracy_holdout"] = acc
        meta["model_file"] = str(model_path)
        meta_path.write_text(json.dumps(meta, indent=2))
        return {"ok": True, **meta}

    if GradientBoostingClassifier is not None and train_test_split is not None:
        Xtr, Xte, ytr, yte = train_test_split(X_arr, y_arr, test_size=0.25, random_state=42, stratify=y_arr if len(set(y)) > 1 else None)
        clf = GradientBoostingClassifier(random_state=42)
        clf.fit(Xtr, ytr)
        pred = clf.predict(Xte)
        acc = float(accuracy_score(yte, pred)) if accuracy_score else None
        # save via joblib if available else skip binary
        try:
            import joblib
            joblib.dump(clf, str(model_path.with_suffix(".joblib")))
            meta["model_file"] = str(model_path.with_suffix(".joblib"))
        except ImportError:
            meta["model_file"] = None
        meta["backend"] = "sklearn_gbdt"
        meta["accuracy_holdout"] = acc
        meta_path.write_text(json.dumps(meta, indent=2))
        return {"ok": True, **meta}

    return {
        "ok": False,
        "error": "Neither lightgbm nor sklearn available. pip install lightgbm scikit-learn numpy",
        "samples": len(X),
    }


def predict_proba(result: dict[str, Any]) -> dict[str, Any]:
    """Predict P(BUY) for a scan result using saved model if present."""
    model_path, meta_path = _model_paths()
    if not meta_path.exists():
        return {"ok": False, "error": "No trained model. Call /ml/train after collecting features."}

    meta = json.loads(meta_path.read_text())
    feat = extract_feature_row(result)
    keys = meta.get("feature_keys") or FEATURE_KEYS
    vec = [float(feat.get(k, 0)) for k in keys]

    if meta.get("backend") == "lightgbm" and lgb is not None and model_path.exists():
        booster = lgb.Booster(model_file=str(model_path))
        proba = float(booster.predict([vec])[0])
        return {
            "ok": True,
            "p_buy": proba,
            "p_sell": 1 - proba,
            "backend": "lightgbm",
            "model_accuracy_holdout": meta.get("accuracy_holdout"),
        }

    joblib_path = model_path.with_suffix(".joblib")
    if meta.get("backend") == "sklearn_gbdt" and joblib_path.exists():
        try:
            import joblib
            clf = joblib.load(joblib_path)
            if hasattr(clf, "predict_proba"):
                proba = float(clf.predict_proba([vec])[0][1])
            else:
                proba = float(clf.predict([vec])[0])
            return {
                "ok": True,
                "p_buy": proba,
                "p_sell": 1 - proba,
                "backend": "sklearn_gbdt",
                "model_accuracy_holdout": meta.get("accuracy_holdout"),
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    return {"ok": False, "error": "Model backend unavailable or file missing"}


def feature_stats(path: str | None = None) -> dict[str, Any]:
    conn = _fs_conn(path)
    try:
        total = conn.execute("SELECT COUNT(*) FROM features").fetchone()[0]
        labeled = conn.execute(
            "SELECT COUNT(*) FROM features WHERE label IS NOT NULL"
        ).fetchone()[0]
        return {"total_rows": total, "labeled_rows": labeled, "feature_keys": FEATURE_KEYS}
    finally:
        conn.close()
