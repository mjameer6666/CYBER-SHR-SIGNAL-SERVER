"""CYBER SHR 1K Signal Engine V4 — FastAPI entrypoint."""
from __future__ import annotations
import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Response, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field
import httpx

from config import CONFIG
from engine import BinancePublic, analyze_symbol, INTERVALS, get_data_source
from storage import init_db, save_scan, query_history, export_csv, purge_old, stats_summary
from backtest import run_backtest, run_multi_symbol_backtest, parameter_sweep
from paper_ledger import (
    init_paper_tables,
    get_account,
    list_positions,
    list_trades,
    open_position,
    close_position,
    mark_to_market,
    reset_account,
)
from notify import start_worker, stop_worker, enqueue_signal_alerts, get_history as notify_history, enqueue_custom
from ws_feed import FEED
from ml_model import (
    init_feature_store,
    store_features,
    train_model,
    predict_proba,
    feature_stats,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    init_paper_tables()
    init_feature_store()
    start_worker()
    app.state.http = httpx.AsyncClient(
        trust_env=False,
        headers={"User-Agent": "CYBER-SHR-1K-Signal-Engine/4.0"},
        limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
    )
    yield
    await FEED.stop()
    await stop_worker()
    await app.state.http.aclose()


app = FastAPI(
    title="CYBER SHR 1K Signal Engine",
    description=(
        "Public-market-data research scanner V4. "
        "History, backtest sweep, WebSocket live klines, paper ledger, "
        "notifications, and optional ML. No exchange keys, no real orders."
    ),
    version="4.0.0",
    lifespan=lifespan,
)


# ---------- core scan ----------
@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "CYBER SHR 1K",
        "version": "4.0.0",
        "data_source": get_data_source(),
        "history": stats_summary(),
        "paper": get_account(),
        "ml": feature_stats(),
        "ws": FEED.snapshot(),
        "config": {
            "min_score": CONFIG.min_score,
            "min_aligned": CONFIG.min_aligned,
            "require_mtf": CONFIG.require_mtf,
            "stale_data_sec": CONFIG.stale_data_sec,
        },
    }


@app.get("/scan")
async def scan(
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    universe_limit: int = Query(100, ge=0, le=500),
    concurrency: int = Query(5, ge=1, le=8),
    min_score: int = Query(0, ge=0, le=100),
    signal_filter: str = Query("ALL", pattern="^(ALL|BUY|SELL|WAIT)$"),
    persist: int = Query(1, ge=0, le=1),
    store_ml_features: int = Query(1, ge=0, le=1),
    notify: int = Query(1, ge=0, le=1),
):
    api = BinancePublic(app.state.http)
    started = time.time()
    try:
        symbols = await api.universe(universe_limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Binance universe failed: {type(exc).__name__}")

    sem = asyncio.Semaphore(concurrency)
    results = await asyncio.gather(
        *[analyze_symbol(api, s, interval, sem) for s in symbols]
    )

    if signal_filter != "ALL":
        results = [r for r in results if r.get("signal") == signal_filter]
    if min_score > 0:
        results = [r for r in results if (r.get("score") or 0) >= min_score]
    results.sort(key=lambda x: (x.get("signal") != "WAIT", x.get("score", 0)), reverse=True)

    generated_at = int(time.time() * 1000)
    elapsed = round(time.time() - started, 2)
    notice = "Score is heuristic, not win probability. Paper-trade and out-of-sample validate."

    run_id = None
    if persist:
        try:
            run_id = save_scan(generated_at, interval, len(symbols), elapsed, results, notice)
            purge_old()
        except Exception:
            run_id = None

    features_stored = 0
    if store_ml_features:
        try:
            features_stored = store_features(results, interval=interval)
        except Exception:
            features_stored = 0

    notified = 0
    if notify:
        try:
            notified = await enqueue_signal_alerts(
                results, {"interval": interval, "run_id": run_id}
            )
        except Exception:
            notified = 0

    return {
        "generated_at": generated_at,
        "interval": interval,
        "symbols_requested": len(symbols),
        "symbols_returned": len(results),
        "elapsed_seconds": elapsed,
        "run_id": run_id,
        "features_stored": features_stored,
        "notifications_queued": notified,
        "results": results,
        "notice": notice,
        "engine_version": "4.0.0",
        "data_source": api.data_source,
    }


@app.get("/signal/{symbol}")
async def signal(symbol: str, interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$")):
    symbol = symbol.upper()
    if not symbol.endswith("USDT") or not symbol.isalnum():
        raise HTTPException(status_code=400, detail="Use e.g. BTCUSDT")
    # stale-data guard if live feed running for this symbol
    if FEED._running and FEED.is_stale(symbol, interval):
        # still compute from REST, but flag
        pass
    api = BinancePublic(app.state.http)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    live = FEED.get(symbol, interval)
    if live:
        result["live_kline"] = live
        result["live_stale"] = FEED.is_stale(symbol, interval)
    ml = predict_proba(result)
    if ml.get("ok"):
        result["ml"] = ml
    return result


@app.get("/history")
async def history(
    symbol: str | None = None,
    signal: str | None = Query(None, pattern="^(BUY|SELL|WAIT)$"),
    limit: int = Query(100, ge=1, le=1000),
    since_ms: int | None = None,
):
    rows = query_history(symbol=symbol, signal=signal, limit=limit, since_ms=since_ms)
    return {"count": len(rows), "items": rows}


@app.get("/export.csv")
async def export(
    symbol: str | None = None,
    signal: str | None = Query(None, pattern="^(BUY|SELL|WAIT)$"),
    limit: int = Query(500, ge=1, le=5000),
):
    text = export_csv(symbol=symbol, signal=signal, limit=limit)
    return Response(
        content=text,
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=cyber_shr_signals.csv"},
    )


@app.get("/stats")
async def stats():
    return stats_summary()


@app.get("/config")
async def get_config():
    return {
        "min_score": CONFIG.min_score,
        "min_aligned": CONFIG.min_aligned,
        "require_mtf": CONFIG.require_mtf,
        "intervals": list(INTERVALS),
        "paper_sl_pct": CONFIG.paper_sl_pct,
        "paper_tp_pct": CONFIG.paper_tp_pct,
        "stale_data_sec": CONFIG.stale_data_sec,
        "engine_version": "4.0.0",
    }


# ---------- backtest ----------
@app.get("/backtest/multi")
async def backtest_multi(
    symbols: str = Query("BTCUSDT,ETHUSDT,SOLUSDT", description="Comma-separated"),
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    hold_bars: int = Query(6, ge=1, le=48),
    limit: int = Query(400, ge=100, le=800),
):
    syms = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    if not syms or len(syms) > 15:
        raise HTTPException(status_code=400, detail="Provide 1-15 symbols")
    api = BinancePublic(app.state.http)
    now_ms = int(time.time() * 1000)
    symbol_klines: dict[str, list] = {}
    for s in syms:
        try:
            kl = await api.klines(s, interval, limit=limit)
            symbol_klines[s] = [r for r in kl if int(r[6]) < now_ms]
        except Exception:
            continue
    if not symbol_klines:
        raise HTTPException(status_code=502, detail="No klines fetched")
    return run_multi_symbol_backtest(symbol_klines, hold_bars=hold_bars)



@app.get("/backtest/{symbol}")
async def backtest_symbol(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    hold_bars: int = Query(6, ge=1, le=48),
    limit: int = Query(500, ge=100, le=1000),
    min_score: int = Query(65, ge=40, le=95),
):
    symbol = symbol.upper()
    if not symbol.endswith("USDT") or not symbol.isalnum():
        raise HTTPException(status_code=400, detail="Invalid symbol")
    api = BinancePublic(app.state.http)
    try:
        klines = await api.klines(symbol, interval, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Klines failed: {type(exc).__name__}")
    now_ms = int(time.time() * 1000)
    closed = [r for r in klines if int(r[6]) < now_ms]
    summary = run_backtest(closed, hold_bars=hold_bars, min_score=min_score)
    summary["symbol"] = symbol
    summary["interval"] = interval
    summary["candles_used"] = len(closed)
    return summary


@app.get("/backtest/sweep/{symbol}")
async def backtest_sweep(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    limit: int = Query(500, ge=150, le=1000),
    top_n: int = Query(10, ge=1, le=30),
):
    symbol = symbol.upper()
    api = BinancePublic(app.state.http)
    try:
        klines = await api.klines(symbol, interval, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(type(exc).__name__))
    now_ms = int(time.time() * 1000)
    closed = [r for r in klines if int(r[6]) < now_ms]
    result = parameter_sweep(closed, top_n=top_n)
    result["symbol"] = symbol
    result["interval"] = interval
    result["candles_used"] = len(closed)
    return result


# ---------- paper trading ----------
class PaperOpenBody(BaseModel):
    symbol: str
    side: str = Field(pattern="^(BUY|SELL|buy|sell)$")
    entry_price: float
    sl_pct: float | None = None
    tp_pct: float | None = None
    risk_pct: float | None = None


class PaperCloseBody(BaseModel):
    exit_price: float
    reason: str = "MANUAL"


class PaperMarkBody(BaseModel):
    prices: dict[str, float]


@app.get("/paper/account")
async def paper_account():
    return get_account()


@app.get("/paper/positions")
async def paper_positions(status: str = Query("OPEN", pattern="^(OPEN|CLOSED)$")):
    return {"items": list_positions(status=status)}


@app.get("/paper/trades")
async def paper_trades(limit: int = Query(50, ge=1, le=200)):
    return {"items": list_trades(limit=limit)}


@app.post("/paper/open")
async def paper_open(body: PaperOpenBody):
    try:
        return open_position(
            body.symbol,
            body.side.upper(),
            body.entry_price,
            sl_pct=body.sl_pct,
            tp_pct=body.tp_pct,
            risk_pct=body.risk_pct,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/paper/close/{position_id}")
async def paper_close(position_id: str, body: PaperCloseBody):
    try:
        return close_position(position_id, body.exit_price, body.reason)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/paper/mark")
async def paper_mark(body: PaperMarkBody):
    closed = mark_to_market(body.prices)
    return {"closed": closed, "account": get_account()}


@app.post("/paper/reset")
async def paper_reset(balance: float | None = None):
    return reset_account(balance=balance)


@app.post("/paper/open-from-signal/{symbol}")
async def paper_open_from_signal(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
):
    """Analyze symbol; if BUY/SELL, open paper position at current price."""
    symbol = symbol.upper()
    api = BinancePublic(app.state.http)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    if result.get("signal") not in ("BUY", "SELL"):
        return {"opened": False, "reason": "signal is WAIT", "signal": result}
    try:
        pos = open_position(
            symbol,
            result["signal"],
            float(result["price"]),
            meta={"score": result.get("score"), "from": "signal"},
        )
        return {"opened": True, "position": pos, "signal": result}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


# ---------- notifications ----------
@app.get("/notifications")
async def notifications(limit: int = Query(50, ge=1, le=200)):
    return {"items": notify_history(limit)}


@app.post("/notifications/test")
async def notifications_test(message: str = "test alert from CYBER SHR"):
    await enqueue_custom(message)
    return {"queued": True}


# ---------- WebSocket live feed ----------
@app.post("/ws/start")
async def ws_start(
    symbols: str = Query("BTCUSDT,ETHUSDT", description="Comma-separated, max 30"),
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
):
    syms = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    if not syms:
        raise HTTPException(status_code=400, detail="No symbols")
    try:
        await FEED.start(syms, interval)
    except RuntimeError as e:
        raise HTTPException(status_code=500, detail=str(e))
    return {"started": True, "snapshot": FEED.snapshot()}


@app.post("/ws/stop")
async def ws_stop():
    await FEED.stop()
    return {"stopped": True}


@app.get("/ws/status")
async def ws_status():
    return FEED.snapshot()


@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket):
    """Client WebSocket: receives live kline events from the Binance feed."""
    await websocket.accept()
    queue: asyncio.Queue = asyncio.Queue()

    async def on_event(event: dict):
        await queue.put(event)

    FEED.subscribe(on_event)
    try:
        await websocket.send_json({"type": "hello", "snapshot": FEED.snapshot()})
        while True:
            # also allow client ping messages
            try:
                event = await asyncio.wait_for(queue.get(), timeout=15.0)
                await websocket.send_json({"type": "kline", "data": event})
            except asyncio.TimeoutError:
                await websocket.send_json(
                    {"type": "heartbeat", "feed": FEED.snapshot()}
                )
    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close()
        except Exception:
            pass


# ---------- ML ----------
@app.get("/ml/stats")
async def ml_stats():
    return feature_stats()


@app.post("/ml/train")
async def ml_train():
    return train_model()


@app.get("/ml/predict/{symbol}")
async def ml_predict(symbol: str, interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$")):
    symbol = symbol.upper()
    api = BinancePublic(app.state.http)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    pred = predict_proba(result)
    return {"symbol": symbol, "signal_engine": result, "ml": pred}
