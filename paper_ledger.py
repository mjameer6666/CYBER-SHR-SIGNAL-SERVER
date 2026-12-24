"""Paper-trading ledger with SL/TP simulation (research only)."""
from __future__ import annotations
import json
import sqlite3
import time
import uuid
from typing import Any

from config import CONFIG


def _conn(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or CONFIG.db_path
    c = sqlite3.connect(path, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


def init_paper_tables(db_path: str | None = None) -> None:
    conn = _conn(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS paper_account (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                balance REAL NOT NULL,
                equity REAL NOT NULL,
                updated_at INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS paper_positions (
                id TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                entry_price REAL NOT NULL,
                qty REAL NOT NULL,
                sl_price REAL,
                tp_price REAL,
                opened_at INTEGER NOT NULL,
                status TEXT NOT NULL,
                exit_price REAL,
                closed_at INTEGER,
                pnl REAL,
                pnl_pct REAL,
                exit_reason TEXT,
                meta TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS paper_trades (
                id TEXT PRIMARY KEY,
                position_id TEXT,
                symbol TEXT,
                side TEXT,
                entry_price REAL,
                exit_price REAL,
                qty REAL,
                pnl REAL,
                pnl_pct REAL,
                opened_at INTEGER,
                closed_at INTEGER,
                exit_reason TEXT
            )
            """
        )
        row = conn.execute("SELECT id FROM paper_account WHERE id = 1").fetchone()
        if not row:
            now = int(time.time() * 1000)
            bal = CONFIG.paper_starting_balance
            conn.execute(
                "INSERT INTO paper_account (id, balance, equity, updated_at) VALUES (1, ?, ?, ?)",
                (bal, bal, now),
            )
        conn.commit()
    finally:
        conn.close()


def get_account(db_path: str | None = None) -> dict[str, Any]:
    conn = _conn(db_path)
    try:
        row = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
        open_pos = conn.execute(
            "SELECT COUNT(*) FROM paper_positions WHERE status = 'OPEN'"
        ).fetchone()[0]
        return {
            "balance": row["balance"],
            "equity": row["equity"],
            "updated_at": row["updated_at"],
            "open_positions": open_pos,
        }
    finally:
        conn.close()


def list_positions(status: str = "OPEN", db_path: str | None = None) -> list[dict]:
    conn = _conn(db_path)
    try:
        rows = conn.execute(
            "SELECT * FROM paper_positions WHERE status = ? ORDER BY opened_at DESC",
            (status,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def list_trades(limit: int = 50, db_path: str | None = None) -> list[dict]:
    conn = _conn(db_path)
    try:
        rows = conn.execute(
            "SELECT * FROM paper_trades ORDER BY closed_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def open_position(
    symbol: str,
    side: str,
    entry_price: float,
    sl_pct: float | None = None,
    tp_pct: float | None = None,
    risk_pct: float | None = None,
    meta: dict | None = None,
    db_path: str | None = None,
) -> dict[str, Any]:
    side = side.upper()
    if side not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    if entry_price <= 0:
        raise ValueError("invalid entry_price")

    sl_pct = sl_pct if sl_pct is not None else CONFIG.paper_sl_pct
    tp_pct = tp_pct if tp_pct is not None else CONFIG.paper_tp_pct
    risk_pct = risk_pct if risk_pct is not None else CONFIG.paper_risk_pct

    conn = _conn(db_path)
    try:
        # one position per symbol
        existing = conn.execute(
            "SELECT id FROM paper_positions WHERE symbol = ? AND status = 'OPEN'",
            (symbol.upper(),),
        ).fetchone()
        if existing:
            raise ValueError(f"Open position already exists for {symbol}")

        acct = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        balance = float(acct["balance"])
        risk_amount = balance * (risk_pct / 100.0)
        stop_dist = entry_price * (sl_pct / 100.0)
        if stop_dist <= 0:
            raise ValueError("SL distance invalid")
        qty = risk_amount / stop_dist

        if side == "BUY":
            sl_price = entry_price * (1 - sl_pct / 100.0)
            tp_price = entry_price * (1 + tp_pct / 100.0)
        else:
            sl_price = entry_price * (1 + sl_pct / 100.0)
            tp_price = entry_price * (1 - tp_pct / 100.0)

        pid = str(uuid.uuid4())
        now = int(time.time() * 1000)
        conn.execute(
            """
            INSERT INTO paper_positions (
                id, symbol, side, entry_price, qty, sl_price, tp_price,
                opened_at, status, meta
            ) VALUES (?,?,?,?,?,?,?,?, 'OPEN', ?)
            """,
            (
                pid,
                symbol.upper(),
                side,
                entry_price,
                qty,
                sl_price,
                tp_price,
                now,
                json.dumps(meta or {}),
            ),
        )
        conn.commit()
        return {
            "id": pid,
            "symbol": symbol.upper(),
            "side": side,
            "entry_price": entry_price,
            "qty": qty,
            "sl_price": sl_price,
            "tp_price": tp_price,
            "opened_at": now,
            "status": "OPEN",
        }
    finally:
        conn.close()


def _close_position_row(conn: sqlite3.Connection, row: sqlite3.Row, exit_price: float, reason: str) -> dict:
    side = row["side"]
    entry = row["entry_price"]
    qty = row["qty"]
    if side == "BUY":
        pnl = (exit_price - entry) * qty
        pnl_pct = (exit_price - entry) / entry * 100
    else:
        pnl = (entry - exit_price) * qty
        pnl_pct = (entry - exit_price) / entry * 100

    now = int(time.time() * 1000)
    conn.execute(
        """
        UPDATE paper_positions
        SET status='CLOSED', exit_price=?, closed_at=?, pnl=?, pnl_pct=?, exit_reason=?
        WHERE id=?
        """,
        (exit_price, now, pnl, pnl_pct, reason, row["id"]),
    )
    trade_id = str(uuid.uuid4())
    conn.execute(
        """
        INSERT INTO paper_trades (
            id, position_id, symbol, side, entry_price, exit_price, qty,
            pnl, pnl_pct, opened_at, closed_at, exit_reason
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            trade_id,
            row["id"],
            row["symbol"],
            side,
            entry,
            exit_price,
            qty,
            pnl,
            pnl_pct,
            row["opened_at"],
            now,
            reason,
        ),
    )
    acct = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
    new_bal = float(acct["balance"]) + pnl
    conn.execute(
        "UPDATE paper_account SET balance=?, equity=?, updated_at=? WHERE id=1",
        (new_bal, new_bal, now),
    )
    return {
        "id": row["id"],
        "symbol": row["symbol"],
        "side": side,
        "entry_price": entry,
        "exit_price": exit_price,
        "pnl": round(pnl, 4),
        "pnl_pct": round(pnl_pct, 4),
        "exit_reason": reason,
        "closed_at": now,
        "balance": new_bal,
    }


def close_position(position_id: str, exit_price: float, reason: str = "MANUAL", db_path: str | None = None) -> dict:
    conn = _conn(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM paper_positions WHERE id = ? AND status = 'OPEN'",
            (position_id,),
        ).fetchone()
        if not row:
            raise ValueError("Open position not found")
        result = _close_position_row(conn, row, exit_price, reason)
        conn.commit()
        return result
    finally:
        conn.close()


def mark_to_market(prices: dict[str, float], db_path: str | None = None) -> list[dict]:
    """
    Check open positions against latest prices.
    Close if SL or TP hit. prices = {symbol: last_price}
    """
    closed = []
    conn = _conn(db_path)
    try:
        rows = conn.execute(
            "SELECT * FROM paper_positions WHERE status = 'OPEN'"
        ).fetchall()
        for row in rows:
            price = prices.get(row["symbol"])
            if price is None:
                continue
            side = row["side"]
            sl, tp = row["sl_price"], row["tp_price"]
            hit = None
            if side == "BUY":
                if price <= sl:
                    hit = ("SL", sl)
                elif price >= tp:
                    hit = ("TP", tp)
            else:
                if price >= sl:
                    hit = ("SL", sl)
                elif price <= tp:
                    hit = ("TP", tp)
            if hit:
                reason, exit_px = hit
                closed.append(_close_position_row(conn, row, exit_px, reason))
        # update equity mark
        open_rows = conn.execute(
            "SELECT * FROM paper_positions WHERE status = 'OPEN'"
        ).fetchall()
        acct = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        equity = float(acct["balance"])
        for row in open_rows:
            p = prices.get(row["symbol"])
            if p is None:
                continue
            if row["side"] == "BUY":
                equity += (p - row["entry_price"]) * row["qty"]
            else:
                equity += (row["entry_price"] - p) * row["qty"]
        now = int(time.time() * 1000)
        conn.execute(
            "UPDATE paper_account SET equity=?, updated_at=? WHERE id=1",
            (equity, now),
        )
        conn.commit()
        return closed
    finally:
        conn.close()


def reset_account(balance: float | None = None, db_path: str | None = None) -> dict:
    bal = balance if balance is not None else CONFIG.paper_starting_balance
    conn = _conn(db_path)
    try:
        conn.execute("DELETE FROM paper_positions")
        conn.execute("DELETE FROM paper_trades")
        now = int(time.time() * 1000)
        conn.execute(
            "UPDATE paper_account SET balance=?, equity=?, updated_at=? WHERE id=1",
            (bal, bal, now),
        )
        conn.commit()
        return {"balance": bal, "equity": bal, "reset_at": now}
    finally:
        conn.close()


# ---------- paper auto-trade ----------
def _ensure_settings(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS paper_settings (key TEXT PRIMARY KEY, value TEXT)"
    )


def get_auto_enabled(db_path: str | None = None) -> bool:
    conn = _conn(db_path)
    try:
        _ensure_settings(conn)
        row = conn.execute(
            "SELECT value FROM paper_settings WHERE key='auto_enabled'"
        ).fetchone()
        conn.commit()
        # ডিফল্ট চালু: Jameer অটো paper চেয়েছেন, অ্যাপ থেকে বন্ধ করা যায়
        return True if row is None else row[0] == "1"
    finally:
        conn.close()


def set_auto_enabled(enabled: bool, db_path: str | None = None) -> bool:
    conn = _conn(db_path)
    try:
        _ensure_settings(conn)
        conn.execute(
            "INSERT INTO paper_settings(key,value) VALUES('auto_enabled',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("1" if enabled else "0",),
        )
        conn.commit()
        return enabled
    finally:
        conn.close()


def paper_stats(db_path: str | None = None) -> dict[str, Any]:
    conn = _conn(db_path)
    try:
        rows = conn.execute("SELECT pnl FROM paper_trades").fetchall()
        pnls = [float(r[0] or 0) for r in rows]
        wins = sum(1 for x in pnls if x > 0)
        losses = sum(1 for x in pnls if x <= 0)
        return {
            "closed": len(pnls),
            "wins": wins,
            "losses": losses,
            "win_rate": round(wins / len(pnls) * 100, 1) if pnls else 0.0,
            "pnl": round(sum(pnls), 2),
        }
    finally:
        conn.close()


def auto_trade_from_scan(results: list[dict], max_new: int = 5) -> dict[str, Any]:
    """scan ফলাফল থেকে paper অটো entry + SL/TP বন্ধ। আসল order কখনো নয়।"""
    if not get_auto_enabled():
        return {"enabled": False, "opened": [], "closed": []}
    prices = {
        r["symbol"]: float(r["price"])
        for r in results
        if r.get("symbol") and r.get("price")
    }
    closed = mark_to_market(prices) if prices else []
    opened = []
    for r in results:
        if len(opened) >= max_new:
            break
        if r.get("signal") not in ("BUY", "SELL") or not r.get("price"):
            continue
        try:
            pos = open_position(
                r["symbol"], r["signal"], float(r["price"]),
                meta={"score": r.get("score"), "strength": r.get("strength"),
                      "from": "auto-scan"},
            )
            opened.append(pos)
        except ValueError:
            continue  # ওই কয়েনে আগেই position খোলা
    return {"enabled": True, "opened": opened, "closed": closed}
