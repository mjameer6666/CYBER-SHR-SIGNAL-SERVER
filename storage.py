"""SQLite persistence for scan history and CSV export."""
from __future__ import annotations
import csv
import io
import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from config import CONFIG


def _connect(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or CONFIG.db_path
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: str | None = None) -> None:
    conn = _connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS scan_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                generated_at INTEGER NOT NULL,
                interval TEXT NOT NULL,
                symbols_requested INTEGER,
                elapsed_seconds REAL,
                notice TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER,
                generated_at INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                interval TEXT,
                signal TEXT,
                directional_bias TEXT,
                score REAL,
                aligned_factors INTEGER,
                price REAL,
                rsi REAL,
                atr_pct REAL,
                volume_ratio REAL,
                order_book_imbalance REAL,
                open_interest_change_pct REAL,
                funding_rate REAL,
                long_short_ratio REAL,
                taker_buy_sell_ratio REAL,
                adx REAL,
                reason TEXT,
                data_status TEXT,
                payload TEXT,
                FOREIGN KEY(run_id) REFERENCES scan_runs(id)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_signals_symbol_time ON signals(symbol, generated_at DESC)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_signals_signal_time ON signals(signal, generated_at DESC)"
        )
        conn.commit()
    finally:
        conn.close()


def save_scan(
    generated_at: int,
    interval: str,
    symbols_requested: int,
    elapsed_seconds: float,
    results: list[dict[str, Any]],
    notice: str = "",
    db_path: str | None = None,
) -> int:
    conn = _connect(db_path)
    try:
        cur = conn.execute(
            """
            INSERT INTO scan_runs (generated_at, interval, symbols_requested, elapsed_seconds, notice)
            VALUES (?, ?, ?, ?, ?)
            """,
            (generated_at, interval, symbols_requested, elapsed_seconds, notice),
        )
        run_id = cur.lastrowid
        rows = []
        for r in results:
            payload = {k: v for k, v in r.items() if k not in ("opens", "highs", "lows", "closes")}
            rows.append(
                (
                    run_id,
                    generated_at,
                    r.get("symbol"),
                    interval,
                    r.get("signal"),
                    r.get("directional_bias"),
                    r.get("score"),
                    r.get("aligned_factors"),
                    r.get("price"),
                    r.get("rsi"),
                    r.get("atr_pct"),
                    r.get("volume_ratio"),
                    r.get("order_book_imbalance"),
                    r.get("open_interest_change_pct"),
                    r.get("funding_rate"),
                    r.get("long_short_ratio"),
                    r.get("taker_buy_sell_ratio"),
                    r.get("adx"),
                    r.get("reason"),
                    r.get("data_status"),
                    json.dumps(payload, default=str),
                )
            )
        conn.executemany(
            """
            INSERT INTO signals (
                run_id, generated_at, symbol, interval, signal, directional_bias, score,
                aligned_factors, price, rsi, atr_pct, volume_ratio, order_book_imbalance,
                open_interest_change_pct, funding_rate, long_short_ratio, taker_buy_sell_ratio,
                adx, reason, data_status, payload
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            rows,
        )
        conn.commit()
        return int(run_id)
    finally:
        conn.close()


def purge_old(days: int | None = None, db_path: str | None = None) -> int:
    days = days if days is not None else CONFIG.keep_history_days
    cutoff = int(time.time() * 1000) - days * 86_400_000
    conn = _connect(db_path)
    try:
        cur = conn.execute("DELETE FROM signals WHERE generated_at < ?", (cutoff,))
        deleted = cur.rowcount
        conn.execute(
            "DELETE FROM scan_runs WHERE id NOT IN (SELECT DISTINCT run_id FROM signals WHERE run_id IS NOT NULL)"
        )
        conn.commit()
        return deleted
    finally:
        conn.close()


def query_history(
    symbol: str | None = None,
    signal: str | None = None,
    limit: int = 100,
    since_ms: int | None = None,
    db_path: str | None = None,
) -> list[dict[str, Any]]:
    init_db(db_path)
    conn = _connect(db_path)
    try:
        clauses = ["1=1"]
        params: list[Any] = []
        if symbol:
            clauses.append("symbol = ?")
            params.append(symbol.upper())
        if signal:
            clauses.append("signal = ?")
            params.append(signal.upper())
        if since_ms:
            clauses.append("generated_at >= ?")
            params.append(since_ms)
        params.append(min(max(limit, 1), 5000))
        sql = f"""
            SELECT id, run_id, generated_at, symbol, interval, signal, directional_bias,
                   score, aligned_factors, price, rsi, atr_pct, volume_ratio,
                   order_book_imbalance, open_interest_change_pct, funding_rate,
                   long_short_ratio, taker_buy_sell_ratio, adx, reason, data_status
            FROM signals
            WHERE {' AND '.join(clauses)}
            ORDER BY generated_at DESC
            LIMIT ?
        """
        rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def export_csv(
    symbol: str | None = None,
    signal: str | None = None,
    limit: int = 500,
    db_path: str | None = None,
) -> str:
    rows = query_history(symbol=symbol, signal=signal, limit=limit, db_path=db_path)
    if not rows:
        return "symbol,signal,score,generated_at\n"
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def stats_summary(db_path: str | None = None) -> dict[str, Any]:
    init_db(db_path)
    conn = _connect(db_path)
    try:
        total = conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
        by_signal = {
            r["signal"]: r["c"]
            for r in conn.execute(
                "SELECT signal, COUNT(*) AS c FROM signals GROUP BY signal"
            ).fetchall()
        }
        last = conn.execute(
            "SELECT MAX(generated_at) FROM signals"
        ).fetchone()[0]
        runs = conn.execute("SELECT COUNT(*) FROM scan_runs").fetchone()[0]
        return {
            "total_signals": total,
            "by_signal": by_signal,
            "scan_runs": runs,
            "last_generated_at": last,
        }
    finally:
        conn.close()


def daily_report(db_path: str | None = None) -> dict[str, Any]:
    """আজকের (Asia/Dhaka) সিগন্যাল ও paper ফলাফল।"""
    from datetime import datetime, timedelta, timezone

    init_db(db_path)
    dhaka = timezone(timedelta(hours=6))
    now = datetime.now(dhaka)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start_ms = int(start.timestamp() * 1000)
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT signal, COUNT(*) c FROM signals WHERE generated_at>=? GROUP BY signal",
            (start_ms,),
        ).fetchall()
        by = {r["signal"]: r["c"] for r in rows}
        strong = conn.execute(
            "SELECT COUNT(*) FROM signals WHERE generated_at>=? AND signal IN ('BUY','SELL') AND score>=?",
            (start_ms, CONFIG.strong_score),
        ).fetchone()[0]
        trades = []
        try:
            trades = conn.execute(
                "SELECT pnl FROM paper_trades WHERE closed_at>=?", (start_ms,)
            ).fetchall()
        except Exception:
            trades = []
        pnls = [float(r[0] or 0) for r in trades]
        return {
            "date": now.strftime("%Y-%m-%d"),
            "timezone": "Asia/Dhaka",
            "signals": {
                "total": sum(by.values()),
                "buy": by.get("BUY", 0),
                "sell": by.get("SELL", 0),
                "wait": by.get("WAIT", 0),
                "strong": strong,
            },
            "paper_today": {
                "closed_today": len(pnls),
                "wins": sum(1 for x in pnls if x > 0),
                "losses": sum(1 for x in pnls if x < 0),
                "breakeven": sum(1 for x in pnls if x == 0),
                "pnl_today": round(sum(pnls), 2),
            },
            "note": "সার্ভার restart হলে হিসাব মুছে যেতে পারে (ফ্রি ডিস্ক নেই)। Paper ফল লাভের নিশ্চয়তা নয়।",
        }
    finally:
        conn.close()
