"""CYBER SHR 1K Signal Engine V4 — FastAPI entrypoint."""
from __future__ import annotations
import asyncio
import hmac
import os
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field
import httpx

from config import CONFIG
from engine import (
    BinancePublic,
    analyze_symbol,
    INTERVALS,
    get_data_source,
    get_futures_status,
    ENGINE_VERSION,
    pump_sell_analysis,
)
from storage import init_db, save_scan, query_history, export_csv, purge_old, stats_summary, daily_report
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
    get_auto_enabled,
    set_auto_enabled,
    paper_stats,
    auto_trade_from_scan,
)
from notify import start_worker, stop_worker, enqueue_signal_alerts, get_history as notify_history, enqueue_custom
from ws_feed import FEED
from ml_model import (
    init_feature_store,
    store_features,
    train_model,
    train_historical,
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
        # আগে ২০টা connection-এ ১০০ কয়েনের request লাইনে দাঁড়াত
        limits=httpx.Limits(max_connections=60, max_keepalive_connections=40),
    )
    warm_task = asyncio.create_task(_warm_loop())
    yield
    warm_task.cancel()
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
    version=ENGINE_VERSION,
    lifespan=lifespan,
)


# ---------- নিরাপত্তা: ঐচ্ছিক admin token + rate limit ----------
async def require_admin(x_admin_token: str | None = Header(default=None)):
    """ADMIN_TOKEN env সেট থাকলে POST-এ X-Admin-Token লাগবে।

    সেট না থাকলে আগের মতো খোলা (অ্যাপে token পাঠানোর ব্যবস্থা না থাকলে
    ভাঙবে না)। Render-এ ADMIN_TOKEN বসিয়ে অ্যাপে header যোগ করলেই
    paper reset / ml train-এর মতো কাজ বাইরের কেউ করতে পারবে না।
    """
    token = CONFIG.admin_token
    if token and not hmac.compare_digest(x_admin_token or "", token):
        raise HTTPException(status_code=401, detail="Admin token required")


_rate_buckets: dict[str, deque] = defaultdict(deque)


def rate_limit(request: Request, bucket: str, max_calls: int, window_sec: float):
    """সাধারণ per-IP rate limit (ভারী endpoint-এর অপব্যবহার ঠেকাতে)।"""
    fwd = request.headers.get("x-forwarded-for", "")
    ip = fwd.split(",")[0].strip() or (request.client.host if request.client else "?")
    key = f"{bucket}:{ip}"
    now = time.time()
    q = _rate_buckets[key]
    while q and now - q[0] > window_sec:
        q.popleft()
    if len(q) >= max_calls:
        raise HTTPException(status_code=429, detail="Too many requests, wait a bit")
    q.append(now)
    if len(_rate_buckets) > 5000:
        _rate_buckets.clear()


# ---------- scan cache (stale-while-revalidate) + warm-up ----------
# একই scan বারবার চাইলে আগের ফল সঙ্গে সঙ্গে, ব্যাকগ্রাউন্ডে হালনাগাদ।
_SCAN_FRESH_SEC = 45.0
_SCAN_STALE_SEC = 600.0
_scan_cache: dict[tuple, tuple[float, dict]] = {}
_scan_tasks: dict[tuple, "asyncio.Task"] = {}


async def _warm_loop():
    """প্রতি ৩ মিনিটে Futures 15m/5m-এর candle/deep cache গরম রাখা,
    যাতে অ্যাপের প্রথম scan-ও দ্রুত আসে। WARM_SCAN=0 দিলে বন্ধ।
    (Render ঘুমিয়ে গেলে এটা চলবে না — বাইরের keep-alive ping লাগবে।)"""
    if os.getenv("WARM_SCAN", "1") == "0":
        return
    await asyncio.sleep(5)
    while True:
        try:
            api = BinancePublic(app.state.http, market="futures")
            symbols = await api.universe(100)
            for interval in ("15m", "5m"):
                sem = asyncio.Semaphore(12)
                await asyncio.gather(
                    *[analyze_symbol(api, sym, interval, sem) for sym in symbols],
                    return_exceptions=True,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(180)


# ---------- core scan ----------
@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "CYBER SHR 1K",
        "version": ENGINE_VERSION,
        "data_source": get_data_source(),
        "markets": ["spot", "futures"],
        "futures": get_futures_status(),
        "history": stats_summary(),
        "paper": get_account(),
        "ml": feature_stats(),
        "ws": FEED.snapshot(),
        "auth_enabled": bool(CONFIG.admin_token),
        "config": {
            "min_score": CONFIG.min_score,
            "strong_score": CONFIG.strong_score,
            "min_aligned": CONFIG.min_aligned,
            "require_mtf": CONFIG.require_mtf,
            "stale_data_sec": CONFIG.stale_data_sec,
        },
    }


@app.get("/scan")
async def scan(
    request: Request,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    universe_limit: int = Query(100, ge=0, le=200),
    concurrency: int = Query(12, ge=1, le=24),
    min_score: int = Query(0, ge=0, le=100),
    signal_filter: str = Query("ALL", pattern="^(ALL|BUY|SELL|WAIT)$"),
    persist: int = Query(1, ge=0, le=1),
    store_ml_features: int = Query(1, ge=0, le=1),
    notify: int = Query(1, ge=0, le=1),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    rate_limit(request, "scan", 60, 60)
    key = (market, interval, universe_limit, min_score, signal_filter)
    hit = _scan_cache.get(key)
    now = time.time()
    if hit and now - hit[0] < _SCAN_FRESH_SEC:
        return {**hit[1], "cached": True,
                "cache_age_sec": round(now - hit[0], 1), "refreshing": False}
    task = _scan_tasks.get(key)
    if task is None or task.done():
        task = asyncio.create_task(_run_scan(
            interval, universe_limit, concurrency, min_score,
            signal_filter, persist, store_ml_features, notify, market, key))
        _scan_tasks[key] = task
    if hit and now - hit[0] < _SCAN_STALE_SEC:
        # আগের ফল সঙ্গে সঙ্গে, নতুন হিসাব ব্যাকগ্রাউন্ডে চলছে
        return {**hit[1], "cached": True,
                "cache_age_sec": round(now - hit[0], 1), "refreshing": True}
    payload = await task
    return {**payload, "cached": False, "cache_age_sec": 0, "refreshing": False}


async def _run_scan(interval, universe_limit, concurrency, min_score,
                    signal_filter, persist, store_ml_features, notify,
                    market, cache_key):
    api = BinancePublic(app.state.http, market=market)
    started = time.time()
    try:
        symbols = await api.universe(universe_limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Universe failed ({market}): {type(exc).__name__}")

    sem = asyncio.Semaphore(concurrency)
    all_results = await asyncio.gather(
        *[analyze_symbol(api, s, interval, sem) for s in symbols]
    )
    results = list(all_results)

    if signal_filter != "ALL":
        results = [r for r in results if r.get("signal") == signal_filter]
    if min_score > 0:
        results = [r for r in results if (r.get("score") or 0) >= min_score]
    results.sort(key=lambda x: (x.get("signal") != "WAIT",
                                x.get("early_level") in ("PREPARE", "EARLY"),
                                x.get("score", 0)), reverse=True)

    generated_at = int(time.time() * 1000)
    elapsed = round(time.time() - started, 2)
    notice = "Score is heuristic, not win probability. Paper-trade and out-of-sample validate."

    # DB/ML-এর sync কাজ আলাদা thread-এ — event loop আটকে অন্য
    # request (health/signal) ধীর হবে না
    def _persist_and_ml():
        run_id = None
        if persist:
            try:
                run_id = save_scan(generated_at, interval, len(symbols),
                                   elapsed, results, notice)
                purge_old()
            except Exception:
                run_id = None
        features_stored = 0
        if store_ml_features:
            try:
                features_stored = store_features(results, interval=interval)
            except Exception:
                features_stored = 0
        # ML অনুমান প্রতিটা কার্ডে (মডেল থাকলে)
        for r in results:
            if r.get("data_status") == "COMPLETE":
                ml = predict_proba(r)
                r["ml_probability"] = ml.get("p_buy") if ml.get("ok") else None
        return run_id, features_stored

    run_id, features_stored = await asyncio.to_thread(_persist_and_ml)

    # Paper অটো-ট্রেড: BUY/SELL এলে নিজে paper entry, SL/TP-তে বন্ধ।
    # খোলা position universe/filter-এর বাইরে থাকলেও তার দাম এনে mark করা হয়,
    # নইলে ওই position-এর SL/TP কখনোই যাচাই হতো না।
    paper_auto = {"enabled": get_auto_enabled(), "opened": [], "closed": []}
    try:
        mark_prices = {
            r["symbol"]: float(r["price"])
            for r in all_results
            if r.get("symbol") and r.get("price")
        }
        try:
            open_syms = [pos["symbol"] for pos in list_positions(status="OPEN")]
        except Exception:
            open_syms = []
        missing = [sym for sym in open_syms if sym not in mark_prices][:20]
        if missing:
            async def _last_price(sym: str):
                for mkt in (market, "futures" if market == "spot" else "spot"):
                    try:
                        rows = await BinancePublic(app.state.http, market=mkt).klines(
                            sym, "1m", limit=2
                        )
                        if rows:
                            return sym, float(rows[-1][4])
                    except Exception:
                        continue
                return sym, None

            for sym, px in await asyncio.gather(*[_last_price(x) for x in missing]):
                if px:
                    mark_prices[sym] = px
        paper_auto = await asyncio.to_thread(
            lambda: auto_trade_from_scan(results, mark_prices=mark_prices))
    except Exception:
        pass

    notified = 0
    if notify:
        try:
            notified = await enqueue_signal_alerts(
                results, {"interval": interval, "run_id": run_id}
            )
        except Exception:
            notified = 0

    payload = {
        "generated_at": generated_at,
        "interval": interval,
        "market": market,
        "symbols_requested": len(symbols),
        "symbols_returned": len(results),
        "elapsed_seconds": elapsed,
        "run_id": run_id,
        "features_stored": features_stored,
        "notifications_queued": notified,
        "paper_auto": paper_auto,
        "results": results,
        "notice": notice,
        "engine_version": ENGINE_VERSION,
        "data_source": api.data_source,
    }
    _scan_cache[cache_key] = (time.time(), payload)
    return payload


@app.get("/signal/{symbol}")
async def signal(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    symbol = symbol.upper()
    if not symbol.endswith("USDT") or not symbol.isalnum():
        raise HTTPException(status_code=400, detail="Use e.g. BTCUSDT")
    # stale-data guard if live feed running for this symbol
    if FEED._running and FEED.is_stale(symbol, interval):
        # still compute from REST, but flag
        pass
    api = BinancePublic(app.state.http, market=market)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    live = FEED.get(symbol, interval)
    if live:
        result["live_kline"] = live
        result["live_stale"] = FEED.is_stale(symbol, interval)
    ml = predict_proba(result)
    if ml.get("ok"):
        result["ml"] = ml
        result["ml_probability"] = ml.get("p_buy")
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
            "strong_score": CONFIG.strong_score,
        "min_aligned": CONFIG.min_aligned,
        "require_mtf": CONFIG.require_mtf,
        "intervals": list(INTERVALS),
        "markets": ["spot", "futures"],
        "paper_sl_pct": CONFIG.paper_sl_pct,
        "paper_tp_pct": CONFIG.paper_tp_pct,
        "stale_data_sec": CONFIG.stale_data_sec,
        "engine_version": ENGINE_VERSION,
    }


# ---------- backtest ----------
@app.get("/backtest/multi")
async def backtest_multi(
    request: Request,
    symbols: str = Query("BTCUSDT,ETHUSDT,SOLUSDT", description="Comma-separated"),
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    hold_bars: int = Query(6, ge=1, le=48),
    limit: int = Query(400, ge=100, le=800),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    rate_limit(request, "backtest", 10, 60)
    syms = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    if not syms or len(syms) > 15 or any(
        not x.endswith("USDT") or not x.isalnum() for x in syms
    ):
        raise HTTPException(status_code=400, detail="Provide 1-15 symbols like BTCUSDT")
    api = BinancePublic(app.state.http, market=market)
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
    result = await asyncio.to_thread(
        run_multi_symbol_backtest, symbol_klines, hold_bars=hold_bars
    )
    result["market"] = market
    result["data_source"] = api.data_source
    return result



@app.get("/backtest/{symbol}")
async def backtest_symbol(
    request: Request,
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    hold_bars: int = Query(6, ge=1, le=48),
    limit: int = Query(500, ge=100, le=1000),
    min_score: int = Query(65, ge=40, le=95),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    rate_limit(request, "backtest", 10, 60)
    symbol = symbol.upper()
    if not symbol.endswith("USDT") or not symbol.isalnum():
        raise HTTPException(status_code=400, detail="Invalid symbol")
    api = BinancePublic(app.state.http, market=market)
    try:
        klines = await api.klines(symbol, interval, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Klines failed: {type(exc).__name__}")
    now_ms = int(time.time() * 1000)
    closed = [r for r in klines if int(r[6]) < now_ms]
    summary = await asyncio.to_thread(
        run_backtest, closed, hold_bars=hold_bars, min_score=min_score
    )
    summary["symbol"] = symbol
    summary["interval"] = interval
    summary["market"] = market
    summary["data_source"] = api.data_source_for(symbol)
    summary["candles_used"] = len(closed)
    return summary


@app.get("/backtest/sweep/{symbol}")
async def backtest_sweep(
    request: Request,
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    limit: int = Query(500, ge=150, le=1000),
    top_n: int = Query(10, ge=1, le=30),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    rate_limit(request, "sweep", 3, 60)
    symbol = symbol.upper()
    if not symbol.endswith("USDT") or not symbol.isalnum():
        raise HTTPException(status_code=400, detail="Invalid symbol")
    api = BinancePublic(app.state.http, market=market)
    try:
        klines = await api.klines(symbol, interval, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(type(exc).__name__))
    now_ms = int(time.time() * 1000)
    closed = [r for r in klines if int(r[6]) < now_ms]
    result = await asyncio.to_thread(parameter_sweep, closed, top_n=top_n)
    result["symbol"] = symbol
    result["interval"] = interval
    result["market"] = market
    result["data_source"] = api.data_source_for(symbol)
    result["candles_used"] = len(closed)
    return result


# ---------- paper trading ----------
class PaperOpenBody(BaseModel):
    symbol: str = Field(pattern="^[A-Za-z0-9]{2,20}USDT$")
    side: str = Field(pattern="^(BUY|SELL|buy|sell)$")
    entry_price: float = Field(gt=0)
    sl_pct: float | None = Field(default=None, gt=0, le=50)
    tp_pct: float | None = Field(default=None, gt=0, le=100)
    risk_pct: float | None = Field(default=None, gt=0, le=10)


class PaperCloseBody(BaseModel):
    exit_price: float = Field(gt=0)
    reason: str = Field(default="MANUAL", max_length=50)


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


@app.post("/paper/open", dependencies=[Depends(require_admin)])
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


@app.post("/paper/close/{position_id}", dependencies=[Depends(require_admin)])
async def paper_close(position_id: str, body: PaperCloseBody):
    try:
        return close_position(position_id, body.exit_price, body.reason)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/paper/mark", dependencies=[Depends(require_admin)])
async def paper_mark(body: PaperMarkBody):
    closed = mark_to_market(body.prices)
    return {"closed": closed, "account": get_account()}


@app.post("/paper/reset", dependencies=[Depends(require_admin)])
async def paper_reset(balance: float | None = Query(default=None, gt=0, le=10_000_000)):
    try:
        return reset_account(balance=balance)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/paper/open-from-signal/{symbol}", dependencies=[Depends(require_admin)])
async def paper_open_from_signal(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    """Analyze symbol; if BUY/SELL, open paper position at current price."""
    symbol = symbol.upper()
    api = BinancePublic(app.state.http, market=market)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    if result.get("signal") not in ("BUY", "SELL"):
        return {"opened": False, "reason": "signal is WAIT", "signal": result}
    try:
        pos = open_position(
            symbol,
            result["signal"],
            float(result["price"]),
            meta={"score": result.get("score"), "from": "signal", "market": market},
        )
        return {"opened": True, "position": pos, "signal": result}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


# ---------- notifications ----------
@app.get("/notifications")
async def notifications(limit: int = Query(50, ge=1, le=200)):
    return {"items": notify_history(limit)}


@app.post("/notifications/test", dependencies=[Depends(require_admin)])
async def notifications_test(message: str = Query("test alert from CYBER SHR", max_length=500)):
    await enqueue_custom(message)
    return {"queued": True}


# ---------- WebSocket live feed ----------
@app.post("/ws/start", dependencies=[Depends(require_admin)])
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


@app.post("/ws/stop", dependencies=[Depends(require_admin)])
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
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)

    async def on_event(event: dict):
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            pass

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
    finally:
        FEED.unsubscribe(on_event)


# ---------- ML ----------
@app.get("/ml/stats")
async def ml_stats():
    return feature_stats()


_train_lock = asyncio.Lock()
_train_last_at = 0.0


@app.post("/ml/train", dependencies=[Depends(require_admin)])
async def ml_train(request: Request):
    """ঐতিহাসিক klines থেকে হাজার হাজার নমুনা বানিয়ে walk-forward ট্রেনিং।"""
    global _train_last_at
    rate_limit(request, "ml_train", 3, 300)
    if _train_lock.locked():
        raise HTTPException(status_code=409, detail="ML training already running")
    async with _train_lock:
        _train_last_at = time.time()
        api = BinancePublic(app.state.http)
        return await train_historical(api)


@app.get("/ml/predict/{symbol}")
async def ml_predict(
    symbol: str,
    interval: str = Query("5m", pattern="^(1m|3m|5m|15m)$"),
    market: str = Query("spot", pattern="^(spot|futures)$"),
):
    symbol = symbol.upper()
    api = BinancePublic(app.state.http, market=market)
    result = await analyze_symbol(api, symbol, interval, asyncio.Semaphore(1))
    pred = predict_proba(result)
    return {
        "symbol": symbol,
        "market": market,
        "data_source": result.get("data_source"),
        "signal_engine": result,
        "ml": pred,
    }


# ---------- বাজার: gainers/losers/নতুন কয়েন ----------
_market_cache: dict[str, dict[str, Any]] = {
    "spot": {"ts": 0.0, "data": None},
    "futures": {"ts": 0.0, "data": None},
}
_market_locks = {"spot": asyncio.Lock(), "futures": asyncio.Lock()}


@app.get("/market/overview")
async def market_overview(market: str = Query("spot", pattern="^(spot|futures)$")):
    cache = _market_cache[market]
    if cache["data"] and time.time() - cache["ts"] < 600:
        return cache["data"]
    # একই সময়ে অনেক request এলে একটাই upstream fetch (stampede ঠেকানো)
    async with _market_locks[market]:
        if cache["data"] and time.time() - cache["ts"] < 600:
            return cache["data"]
        return await _market_overview_uncached(market)


async def _market_overview_uncached(market: str):
    """Top Gainers/Losers (২৪ঘণ্টা) + নতুন কয়েন (দৈনিক candle বয়স দিয়ে)।

    market=futures হলে Bitget USDT-Futures (ব্যর্থ হলে OKX) তালিকা থেকে।
    """
    now = time.time()
    cache = _market_cache[market]
    api = BinancePublic(app.state.http, market=market)
    try:
        tickers = (
            await api.futures_tickers() if market == "futures"
            else await api.spot_tickers()
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Ticker failed ({market}): {type(exc).__name__}")

    def row(t):
        return {
            "symbol": t.get("symbol"),
            "price": float(t.get("lastPrice") or 0),
            "change_pct": round(float(t.get("priceChangePercent") or 0), 2),
            "quote_volume": round(float(t.get("quoteVolume") or 0), 0),
        }

    # খুব কম volume-এর কয়েন বাদ (দাম নাড়ানো সহজ, ভুল ধারণা দেয়)
    liquid = [t for t in tickers if float(t.get("quoteVolume") or 0) >= 1_000_000]
    liquid.sort(key=lambda t: float(t.get("priceChangePercent") or 0), reverse=True)
    gainers = [row(t) for t in liquid[:15]]
    losers = [row(t) for t in liquid[-15:]][::-1]

    # নতুন কয়েন: বেশি volume-এর প্রথম কয়েকটার দৈনিক বয়স দেখা (cache ১০ মিনিট)।
    # Futures-এ Bitget-এর rate limit বাঁচাতে কম প্রার্থী ও কম concurrency।
    cand_limit, conc = (60, 5) if market == "futures" else (150, 10)
    candidates = sorted(tickers, key=lambda t: float(t.get("quoteVolume") or 0), reverse=True)[:cand_limit]
    sem = asyncio.Semaphore(conc)

    async def age_of(t):
        async with sem:
            age = await api.daily_age_days(t["symbol"], cap=31)
            return t, age

    aged = await asyncio.gather(*[age_of(t) for t in candidates])
    new_coins = []
    ages_known = 0
    for t, age in aged:
        if age is not None:
            ages_known += 1
            if age < 31:
                r = row(t)
                r["age_days"] = age
                new_coins.append(r)
    # সবচেয়ে বেশি উঠেছে আগে (পাম্প SELL-এর জন্য), বয়স পাশে থাকে
    new_coins.sort(key=lambda x: x["change_pct"], reverse=True)


    # ---- পাম্প SELL: সব কয়েনের মধ্যে ২৪ ঘণ্টায় সবচেয়ে বেশি হাই হওয়াগুলোর
    # পাম্প-শেষ SELL হিসাব (RSI/volume/funding/হাই থেকে নামা + SL/TP)।
    # নতুন কয়েন (৩১ দিনের কম) ওঠা থাকলে আগে, তারপর বাকি gainers —
    # নতুন কয়েন মাত্র ১টা থাকলেও তালিকা খালি হবে না। ----
    ticker_by_symbol = {t.get("symbol"): t for t in tickers}
    pump_candidates = []
    seen_symbols = set()
    for c in new_coins:  # change_pct অনুযায়ী সাজানো, ওঠাগুলো আগে
        if c["change_pct"] > 0 and c["symbol"] not in seen_symbols:
            pump_candidates.append({**c, "is_new": True})
            seen_symbols.add(c["symbol"])
    for c in gainers:  # সব Futures/Spot কয়েনের মধ্যে সবচেয়ে বেশি ওঠা আগে
        if c["change_pct"] > 0 and c["symbol"] not in seen_symbols:
            pump_candidates.append({**c, "is_new": False})
            seen_symbols.add(c["symbol"])
    pump_candidates = pump_candidates[:10]
    pump_sem = asyncio.Semaphore(4)

    async def pump_of(c):
        async with pump_sem:
            try:
                rows15, rows1d = await asyncio.gather(
                    api.klines(c["symbol"], "15m", limit=100),
                    api.klines(c["symbol"], "1d", limit=31),
                )
                funding = ticker_by_symbol.get(c["symbol"], {}).get("funding_rate")
                out = dict(c)
                out.update(pump_sell_analysis(
                    rows15, rows1d, c["change_pct"],
                    float(funding) if funding is not None else None))
                return out
            except Exception:
                out = dict(c)
                out.update({"sell_score": 0, "label_bn": "ডেটা আসেনি — SELL হিসাব হয়নি",
                            "signs_bn": [], "data_ok": False})
                return out

    pump_sell = await asyncio.gather(*[pump_of(c) for c in pump_candidates])
    pump_sell.sort(key=lambda x: (x.get("sell_score", 0), x["change_pct"]), reverse=True)
    pump_hot = [c for c in pump_sell if c["change_pct"] >= 20]
    if pump_hot:
        names = ", ".join(f"{c['symbol']} +{c['change_pct']:.0f}%" for c in pump_hot[:5])
        pump_alert = (f"🔻 এই কয়েনগুলোর দাম প্রচুর হাই হয়েছে ({names}) — "
                      "সেলিং-এর সম্ভাবনা প্রচুর বেশি। তবে পাম্প আরও বাড়তে পারে, "
                      "স্টপ লস ছাড়া SELL নয়, লাভের গ্যারান্টি নেই।")
    else:
        pump_alert = ("এখন সব কয়েনের মধ্যে প্রচুর হাই হওয়া কয়েন নেই — "
                      "তালিকায় সবচেয়ে বেশি ওঠা কয়েনগুলোর SELL score দেখে নজর রাখো। "
                      "স্টপ লস ছাড়া SELL নয়।")

    if market == "futures":
        note = (
            "Futures তালিকা Bitget USDT-Futures থেকে (ব্যর্থ হলে OKX); Binance Futures "
            "এই দেশ/Render থেকে আটকানো, দাম প্রায় একই কিন্তু হুবহু নয়। "
            f"নতুন কয়েন মানে Futures-এ দৈনিক candle ৩১ দিনের কম (বেশি volume-এর প্রথম {cand_limit}টা যাচাই, "
            "তাই একদম ছোট নতুন কয়েন বাদ পড়তে পারে)। "
            "Gainers/Losers-এ ২৪ঘণ্টায় অন্তত ১০ লাখ USDT volume-এর কয়েনই আছে। "
            "পাম্প SELL সব Futures কয়েনের মধ্যে ২৪ ঘণ্টায় সবচেয়ে বেশি ওঠা কয়েনগুলোতে হিসাব হয়, নতুন কয়েন থাকলে আগে।"
        )
        if ages_known == 0:
            note += " দৈনিক candle বয়স যাচাই করা যায়নি বলে নতুন কয়েনের তালিকা খালি।"
        data_source = api.data_source
    else:
        note = (
            "নতুন কয়েন মানে Binance Spot-এ দৈনিক candle ৩১ দিনের কম এমন কয়েন "
            "(বেশি volume-এর প্রথম ১৫০টা যাচাই করা হয়, তাই একদম ছোট নতুন কয়েন বাদ পড়তে পারে)। "
            "Gainers/Losers-এ ২৪ঘণ্টায় অন্তত ১০ লাখ USDT volume-এর কয়েনই আছে। "
            "পাম্প SELL সব Spot কয়েনের মধ্যে ২৪ ঘণ্টায় সবচেয়ে বেশি ওঠা কয়েনগুলোতে হিসাব হয়, নতুন কয়েন থাকলে আগে।"
        )
        data_source = "spot-mirror (funding/OI নেই)"

    data = {
        "market": market,
        "gainers": gainers,
        "losers": losers,
        "new_coins": new_coins[:20],
        "pump_sell": pump_sell,
        "pump_alert_bn": pump_alert,
        "data_source": data_source,
        "note": note,
        "generated_at": int(now * 1000),
    }
    cache["ts"] = now
    cache["data"] = data
    return data


# ---------- paper অটো + দৈনিক রিপোর্ট ----------
@app.get("/paper/auto")
async def paper_auto_status():
    return {
        "enabled": get_auto_enabled(),
        "account": get_account(),
        "stats": paper_stats(),
        "note": "Paper অটো-ট্রেড: scan-এ BUY/SELL এলে নিজে paper entry (ঝুঁকি 1%), SL/TP ছুঁলে বন্ধ। আসল order নয়।",
    }


@app.post("/paper/auto", dependencies=[Depends(require_admin)])
async def paper_auto_set(enabled: int = Query(..., ge=0, le=1)):
    set_auto_enabled(bool(enabled))
    return await paper_auto_status()


@app.get("/report/daily")
async def report_daily():
    rep = daily_report()
    rep["paper"] = {
        **rep.pop("paper_today"),
        "open_positions": get_account().get("open_positions"),
        "balance": get_account().get("balance"),
        "equity": get_account().get("equity"),
        "auto_enabled": get_auto_enabled(),
        "all_time": paper_stats(),
    }
    rep["ml"] = feature_stats().get("model")
    return rep
