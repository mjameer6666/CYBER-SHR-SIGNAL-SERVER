"""Push / webhook notification worker (research helper)."""
from __future__ import annotations
import asyncio
import json
import time
from collections import deque
from typing import Any

import httpx

from config import CONFIG

# In-memory ring buffer of recent notifications
_HISTORY: deque[dict[str, Any]] = deque(maxlen=200)
_QUEUE: asyncio.Queue | None = None
_WORKER_TASK: asyncio.Task | None = None


def get_history(limit: int = 50) -> list[dict[str, Any]]:
    items = list(_HISTORY)
    return items[-limit:]


async def _send_webhook(payload: dict[str, Any]) -> bool:
    url = CONFIG.notify_webhook
    if not url:
        return False
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.post(url, json=payload)
            return r.status_code < 400
    except Exception:
        return False


async def _worker():
    global _QUEUE
    assert _QUEUE is not None
    while True:
        item = await _QUEUE.get()
        try:
            item["delivered_webhook"] = await _send_webhook(item)
            item["processed_at"] = int(time.time() * 1000)
            _HISTORY.append(item)
        finally:
            _QUEUE.task_done()


def start_worker() -> None:
    global _QUEUE, _WORKER_TASK
    if _WORKER_TASK and not _WORKER_TASK.done():
        return
    _QUEUE = asyncio.Queue(maxsize=500)
    _WORKER_TASK = asyncio.create_task(_worker())


async def stop_worker() -> None:
    global _WORKER_TASK, _QUEUE
    if _WORKER_TASK:
        _WORKER_TASK.cancel()
        try:
            await _WORKER_TASK
        except asyncio.CancelledError:
            pass
    _WORKER_TASK = None
    _QUEUE = None


async def enqueue_signal_alerts(results: list[dict[str, Any]], scan_meta: dict | None = None) -> int:
    """Enqueue BUY/SELL signals above notify_min_score."""
    if _QUEUE is None:
        start_worker()
    count = 0
    now = int(time.time() * 1000)
    for r in results:
        if r.get("signal") not in ("BUY", "SELL"):
            continue
        if (r.get("score") or 0) < CONFIG.notify_min_score:
            continue
        payload = {
            "type": "signal",
            "ts": now,
            "symbol": r.get("symbol"),
            "signal": r.get("signal"),
            "score": r.get("score"),
            "price": r.get("price"),
            "reason": r.get("reason"),
            "scan": scan_meta or {},
        }
        try:
            _QUEUE.put_nowait(payload)
            count += 1
        except asyncio.QueueFull:
            pass  # queue ভরা থাকলে alert ফেলে দাও, scan আটকাবে না
    return count


async def enqueue_custom(message: str, data: dict | None = None) -> None:
    if _QUEUE is None:
        start_worker()
    try:
        _QUEUE.put_nowait(
            {
                "type": "custom",
                "ts": int(time.time() * 1000),
                "message": str(message)[:500],
                "data": data or {},
            }
        )
    except asyncio.QueueFull:
        pass
