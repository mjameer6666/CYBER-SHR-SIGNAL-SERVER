"""Central configuration for CYBER SHR 1K Signal Engine V4."""
from __future__ import annotations
import os
from dataclasses import dataclass


@dataclass
class EngineConfig:
    # Scoring thresholds
    min_score: int = int(os.getenv("MIN_SCORE", "60"))
    strong_score: int = int(os.getenv("STRONG_SCORE", "70"))
    min_aligned: int = int(os.getenv("MIN_ALIGNED", "4"))
    require_mtf: bool = os.getenv("REQUIRE_MTF", "1") != "0"

    # Component weights
    weight_trend: int = 18
    weight_momentum: int = 14
    weight_volume: int = 14
    weight_order_book: int = 12
    weight_open_interest: int = 10
    weight_funding: int = 5
    weight_mtf: int = 12
    weight_breakout: int = 5
    weight_adx: int = 5
    weight_risk: int = 5

    # Filters
    min_atr_pct: float = 0.08
    max_atr_pct: float = 3.5
    volume_spike: float = 1.25
    taker_buy_bull: float = 0.53
    taker_buy_bear: float = 0.47
    book_imbalance: float = 0.12
    oi_change_pct: float = 0.5
    funding_extreme: float = 0.0005
    taker_ratio_bull: float = 1.15
    taker_ratio_bear: float = 0.87
    adx_trend_min: float = 20.0

    # API / scan
    default_interval: str = "5m"
    default_universe: int = 100
    default_concurrency: int = 5
    max_concurrency: int = 8
    kline_limit: int = 120
    universe_cache_sec: int = 60

    # Persistence
    db_path: str = os.getenv("SIGNAL_DB", "signals.db")
    keep_history_days: int = int(os.getenv("HISTORY_DAYS", "14"))

    # Backtest
    backtest_fee_bps: float = 4.0

    # Paper trading defaults
    paper_sl_pct: float = float(os.getenv("PAPER_SL_PCT", "1.0"))
    paper_tp_pct: float = float(os.getenv("PAPER_TP_PCT", "1.5"))
    paper_risk_pct: float = float(os.getenv("PAPER_RISK_PCT", "1.0"))
    paper_starting_balance: float = float(os.getenv("PAPER_BALANCE", "10000"))

    # WebSocket / stale data
    stale_data_sec: int = int(os.getenv("STALE_DATA_SEC", "90"))
    ws_reconnect_sec: float = 3.0

    # Notifications (webhook URL optional)
    notify_webhook: str = os.getenv("NOTIFY_WEBHOOK", "")
    notify_min_score: int = int(os.getenv("NOTIFY_MIN_SCORE", "70"))

    # ML
    model_dir: str = os.getenv("MODEL_DIR", "models")
    feature_store_path: str = os.getenv("FEATURE_STORE", "feature_store.db")
    ml_min_samples: int = 80


CONFIG = EngineConfig()
