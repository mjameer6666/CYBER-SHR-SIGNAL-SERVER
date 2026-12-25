"""Paper-trading ledger with SL/TP simulation (research only)."""
from __future__ import annotations
import json
import math
import re
import sqlite3
import time
import uuid
from typing import Any

from config import CONFIG

_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,20}USDT$")
# notional সর্বোচ্চ balance-এর এত গুণ (ছোট SL দিয়ে অসীম leverage ঠেকাতে)
_MAX_NOTIONAL_MULT = 3.0


def _finite_positive(value, name: str) -> float:
    try:
        v = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"invalid {name}")
    if not math.isfinite(v) or v <= 0:
        raise ValueError(f"invalid {name}")
    return v


def _equity(conn: sqlite3.Connection, balance: float) -> float:
    """balance + খোলা position-এর unrealized PnL (শেষ জানা দামে)।"""
    equity = balance
    try:
        rows = conn.execute(
            "SELECT side, entry_price, qty, last_price FROM paper_positions WHERE status='OPEN'"
        ).fetchall()
    except sqlite3.OperationalError:
        return balance
    for r in rows:
        last = r["last_price"] or r["entry_price"]
        if r["side"] == "BUY":
            equity += (last - r["entry_price"]) * r["qty"]
        else:
            equity += (r["entry_price"] - last) * r["qty"]
    return equity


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
        cols = {r[1] for r in conn.execute("PRAGMA table_info(paper_positions)")}
        if "last_price" not in cols:
            conn.execute("ALTER TABLE paper_positions ADD COLUMN last_price REAL")
        try:
            # এক symbol-এ একটাই OPEN position — race condition-এও
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_paper_open_symbol "
                "ON paper_positions(symbol) WHERE status='OPEN'"
            )
        except sqlite3.IntegrityError:
            pass  # পুরোনো duplicate থাকলে index হবে না, কোডের check চলবে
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
    init_paper_tables(db_path)
    conn = _conn(db_path)
    try:
        row = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
        open_pos = conn.execute(
            "SELECT COUNT(*) FROM paper_positions WHERE status = 'OPEN'"
        ).fetchone()[0]
        balance = float(row["balance"])
        return {
            "balance": balance,
            # equity সবসময় balance + খোলা position-এর unrealized (শেষ জানা দামে);
            # আগে close-এর পর equity=balance হয়ে unrealized হারিয়ে যেত।
            "equity": _equity(conn, balance),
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
    symbol = str(symbol or "").upper()
    if not _SYMBOL_RE.match(symbol):
        raise ValueError("invalid symbol (e.g. BTCUSDT)")
    entry_price = _finite_positive(entry_price, "entry_price")

    sl_pct = sl_pct if sl_pct is not None else CONFIG.paper_sl_pct
    tp_pct = tp_pct if tp_pct is not None else CONFIG.paper_tp_pct
    risk_pct = risk_pct if risk_pct is not None else CONFIG.paper_risk_pct
    # ঋণাত্মক/অসীম মান PnL-এর চিহ্ন উল্টে দিত (risk_pct<0 হলে qty<0)
    sl_pct = _finite_positive(sl_pct, "sl_pct")
    tp_pct = _finite_positive(tp_pct, "tp_pct")
    risk_pct = _finite_positive(risk_pct, "risk_pct")
    if sl_pct > 50 or tp_pct > 100 or risk_pct > 10:
        raise ValueError("sl_pct/tp_pct/risk_pct out of range")
    init_paper_tables(db_path)

    conn = _conn(db_path)
    try:
        # one position per symbol
        existing = conn.execute(
            "SELECT id FROM paper_positions WHERE symbol = ? AND status = 'OPEN'",
            (symbol,),
        ).fetchone()
        if existing:
            raise ValueError(f"Open position already exists for {symbol}")

        acct = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        balance = float(acct["balance"])
        if balance <= 0:
            raise ValueError("paper balance exhausted")
        # v4.11.0 ঝুঁকি সীমা: সর্বোচ্চ position ও দৈনিক loss limit
        open_count = conn.execute(
            "SELECT COUNT(*) AS n FROM paper_positions WHERE status = 'OPEN'"
        ).fetchone()["n"]
        if open_count >= CONFIG.paper_max_open_positions:
            raise ValueError("max open paper positions reached")
        import datetime as _dt
        day_start = int(_dt.datetime.combine(
            _dt.date.today(), _dt.time.min).timestamp() * 1000)
        daily = conn.execute(
            "SELECT COALESCE(SUM(pnl),0) AS s FROM paper_trades WHERE closed_at >= ?",
            (day_start,),
        ).fetchone()["s"]
        if daily <= -max(50.0, balance * CONFIG.paper_daily_loss_pct / 100.0):
            raise ValueError("daily paper loss limit reached")
        risk_amount = balance * (risk_pct / 100.0)
        stop_dist = entry_price * (sl_pct / 100.0)
        qty = risk_amount / stop_dist
        # notional cap: খুব ছোট SL হলে qty অসীম বড় হয়ে যেত
        max_qty = balance * _MAX_NOTIONAL_MULT / entry_price
        qty = min(qty, max_qty)

        if side == "BUY":
            sl_price = entry_price * (1 - sl_pct / 100.0)
            tp_price = entry_price * (1 + tp_pct / 100.0)
        else:
            sl_price = entry_price * (1 + sl_pct / 100.0)
            tp_price = entry_price * (1 - tp_pct / 100.0)

        pid = str(uuid.uuid4())
        now = int(time.time() * 1000)
        try:
            conn.execute(
                """
                INSERT INTO paper_positions (
                    id, symbol, side, entry_price, qty, sl_price, tp_price,
                    opened_at, status, meta
                ) VALUES (?,?,?,?,?,?,?,?, 'OPEN', ?)
                """,
                (
                    pid,
                    symbol,
                    side,
                    entry_price,
                    qty,
                    sl_price,
                    tp_price,
                    now,
                    json.dumps(meta or {}),
                ),
            )
        except sqlite3.IntegrityError:
            raise ValueError(f"Open position already exists for {symbol}")
        conn.commit()
        return {
            "id": pid,
            "symbol": symbol,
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
    exit_price = _finite_positive(exit_price, "exit_price")
    if side == "BUY":
        gross_pnl = (exit_price - entry) * qty
    else:
        gross_pnl = (entry - exit_price) * qty
    # ফি: entry+exit দুই পাশে paper_fee_bps (আগে ফি ছিলই না, PnL বাড়িয়ে দেখাত)
    fee = (entry + exit_price) * qty * CONFIG.paper_fee_bps / 10000.0
    pnl = gross_pnl - fee
    pnl_pct = pnl / (entry * qty) * 100 if entry and qty else 0.0

    now = int(time.time() * 1000)
    cur = conn.execute(
        """
        UPDATE paper_positions
        SET status='CLOSED', exit_price=?, closed_at=?, pnl=?, pnl_pct=?, exit_reason=?
        WHERE id=? AND status='OPEN'
        """,
        (exit_price, now, pnl, pnl_pct, reason, row["id"]),
    )
    if cur.rowcount == 0:
        raise ValueError("Open position not found (already closed)")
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
    equity = _equity(conn, new_bal)
    conn.execute(
        "UPDATE paper_account SET balance=?, equity=?, updated_at=? WHERE id=1",
        (new_bal, equity, now),
    )
    return {
        "id": row["id"],
        "symbol": row["symbol"],
        "side": side,
        "entry_price": entry,
        "exit_price": exit_price,
        "pnl": round(pnl, 4),
        "gross_pnl": round(gross_pnl, 4),
        "fee": round(fee, 4),
        "pnl_pct": round(pnl_pct, 4),
        "exit_reason": reason,
        "closed_at": now,
        "balance": new_bal,
        "equity": equity,
    }


def close_position(position_id: str, exit_price: float, reason: str = "MANUAL", db_path: str | None = None) -> dict:
    exit_price = _finite_positive(exit_price, "exit_price")
    init_paper_tables(db_path)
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
    prices = {
        str(k).upper(): float(v)
        for k, v in (prices or {}).items()
        if isinstance(v, (int, float)) and math.isfinite(v) and v > 0
    }
    init_paper_tables(db_path)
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
            conn.execute(
                "UPDATE paper_positions SET last_price=? WHERE id=? AND status='OPEN'",
                (price, row["id"]),
            )
            side = row["side"]
            sl, tp = row["sl_price"], row["tp_price"]
            hit = None
            if side == "BUY":
                if price <= sl:
                    # gap-এ দাম SL-এর অনেক নিচে গেলে আসল দামেই exit (আশাবাদী নয়)
                    hit = ("SL", min(sl, price))
                elif price >= tp:
                    hit = ("TP", tp)
            else:
                if price >= sl:
                    hit = ("SL", max(sl, price))
                elif price <= tp:
                    hit = ("TP", tp)
            if hit:
                reason, exit_px = hit
                closed.append(_close_position_row(conn, row, exit_px, reason))
        acct = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        equity = _equity(conn, float(acct["balance"]))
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
    bal = _finite_positive(
        balance if balance is not None else CONFIG.paper_starting_balance, "balance"
    )
    if bal > 10_000_000:
        raise ValueError("balance out of range")
    init_paper_tables(db_path)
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


def auto_trade_from_scan(
    results: list[dict],
    max_new: int = 5,
    mark_prices: dict[str, float] | None = None,
) -> dict[str, Any]:
    """scan ফলাফল থেকে paper অটো entry + SL/TP বন্ধ। আসল order কখনো নয়।

    mark_prices: scan-এর বাইরের খোলা position-এর দাম (main.py এনে দেয়),
    নইলে universe-এর বাইরের position-এর SL/TP কখনোই যাচাই হতো না।
    """
    if not get_auto_enabled():
        return {"enabled": False, "opened": [], "closed": []}
    prices = {
        r["symbol"]: float(r["price"])
        for r in results
        if r.get("symbol") and r.get("price")
    }
    if mark_prices:
        prices.update(mark_prices)
    closed = mark_to_market(prices) if prices else []
    opened = []
    open_now = get_account()["open_positions"]
    for r in results:
        if len(opened) >= max_new or open_now + len(opened) >= CONFIG.paper_max_open_positions:
            break
        if r.get("signal") not in ("BUY", "SELL") or not r.get("price"):
            continue
        try:
            _atr = float(r.get("atr_pct") or 0)
            _sl = min(3.0, max(0.5, 1.2 * _atr)) if _atr > 0 else None
            pos = open_position(
                r["symbol"], r["signal"], float(r["price"]),
                sl_pct=_sl, tp_pct=(_sl * 1.5 if _sl else None),
                meta={"score": r.get("score"), "strength": r.get("strength"),
                      "from": "auto-scan"},
            )
            opened.append(pos)
        except ValueError:
            continue  # ওই কয়েনে আগেই position খোলা
    return {"enabled": True, "opened": opened, "closed": closed}
