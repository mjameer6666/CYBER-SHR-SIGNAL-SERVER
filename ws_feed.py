"""Binance live kline WebSocket feed + stale-data guard."""
from __future__ import annotations
import asyncio
import json
import time
from typing import Any, Callable, Awaitable

import httpx

from config import CONFIG

try:
    import websockets
except ImportError:
    websockets = None  # type: ignore


class LiveKlineFeed:
    """
    Maintains latest closed + forming kline per symbol/interval.
    Marks data stale if no update within CONFIG.stale_data_sec.
    """

    def __init__(self):
        self._latest: dict[str, dict[str, Any]] = {}  # key = symbol@interval
        self._task: asyncio.Task | None = None
        self._symbols: list[str] = []
        self._interval: str = "5m"
        self._running = False
        self._subscribers: list[Callable[[dict], Awaitable[None]]] = []
        self._last_msg_ts: float = 0.0

    def key(self, symbol: str, interval: str) -> str:
        return f"{symbol.upper()}@{interval}"

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        stale_sec = CONFIG.stale_data_sec
        items = {}
        for k, v in self._latest.items():
            age = now - v.get("recv_ts", 0)
            items[k] = {**v, "age_sec": round(age, 2), "stale": age > stale_sec}
        feed_age = now - self._last_msg_ts if self._last_msg_ts else None
        return {
            "running": self._running,
            "symbols": self._symbols,
            "interval": self._interval,
            "feed_age_sec": round(feed_age, 2) if feed_age is not None else None,
            "feed_stale": (feed_age is not None and feed_age > stale_sec),
            "stale_threshold_sec": stale_sec,
            "items": items,
        }

    def get(self, symbol: str, interval: str) -> dict[str, Any] | None:
        return self._latest.get(self.key(symbol, interval))

    def is_stale(self, symbol: str, interval: str) -> bool:
        item = self.get(symbol, interval)
        if not item:
            return True
        return (time.time() - item.get("recv_ts", 0)) > CONFIG.stale_data_sec

    def subscribe(self, callback: Callable[[dict], Awaitable[None]]) -> None:
        self._subscribers.append(callback)

    def unsubscribe(self, callback: Callable[[dict], Awaitable[None]]) -> None:
        # না সরালে disconnect হওয়া client-এর queue চিরকাল বাড়ত (memory leak)
        try:
            self._subscribers.remove(callback)
        except ValueError:
            pass

    async def _emit(self, event: dict) -> None:
        for cb in list(self._subscribers):
            try:
                await cb(event)
            except Exception:
                pass

    async def start(self, symbols: list[str], interval: str = "5m") -> None:
        if websockets is None:
            raise RuntimeError("websockets package not installed")
        import re

        self._symbols = [
            s.upper() for s in symbols[:30]
            if re.fullmatch(r"[A-Z0-9]{2,20}USDT", s.upper())
        ]  # hard cap streams + যাচাই
        if not self._symbols:
            raise RuntimeError("No valid symbols")
        self._interval = interval
        if self._task and not self._task.done():
            await self.stop()
        self._running = True
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _run_loop(self) -> None:
        streams = "/".join(
            f"{s.lower()}@kline_{self._interval}" for s in self._symbols
        )
        url = f"wss://fstream.binance.com/stream?streams={streams}"
        while self._running:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                    self._last_msg_ts = time.time()
                    async for raw in ws:
                        if not self._running:
                            break
                        self._last_msg_ts = time.time()
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        data = msg.get("data") or msg
                        k = data.get("k") if isinstance(data, dict) else None
                        if not k:
                            continue
                        symbol = k.get("s", "")
                        interval = k.get("i", self._interval)
                        closed = bool(k.get("x"))
                        event = {
                            "symbol": symbol,
                            "interval": interval,
                            "open": float(k["o"]),
                            "high": float(k["h"]),
                            "low": float(k["l"]),
                            "close": float(k["c"]),
                            "volume": float(k["v"]),
                            "closed": closed,
                            "event_time": data.get("E"),
                            "recv_ts": time.time(),
                        }
                        self._latest[self.key(symbol, interval)] = event
                        await self._emit(event)
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._running:
                    break
                await asyncio.sleep(CONFIG.ws_reconnect_sec)


# Global singleton used by main
FEED = LiveKlineFeed()
