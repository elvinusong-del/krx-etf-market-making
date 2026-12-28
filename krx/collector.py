"""KIS real-time collector: saves raw WebSocket messages for later backtests.

    uv run python -m krx.collector            # needs KIS_APP_KEY / KIS_APP_SECRET

Output (one folder per KST trading day):

    data/raw/krx/ws/<YYYYMMDD>/<tr_id>.txt   lines: "<recv_ns>\\t<conn>\\t<seq>\\t<raw message>"
    data/raw/krx/ws/<YYYYMMDD>/events.csv    connect / disconnect / subscribe results

- Raw messages are stored unchanged; parsing into Nautilus types happens later.
- recv_ns is this machine's UTC receive time in ns (KIS time fields are coarse and
  the NAV feed has none).
- conn is the connection number within the day (1, 2, ...; continues after a process
  restart). seq counts stored messages within one connection (1, 2, ...) across all tr_id
  files: it restores the arrival order between files, and a gap means a line was lost on
  our side. It cannot show messages that KIS never sent.
- Disconnected spans run from the last message of one conn to the "subscribed_all" event of
  the next one; backtests must skip them. (A killed process leaves no "disconnect" event.)
- Registrations that fail or get no answer are sent again every minute.
- If data stops for a minute during continuous trading, the collector reconnects
  ("disconnect" event with StaleFeed).
- The subscription list is rebuilt on every connection, so index futures roll to the next
  contract on the first connection after expiry (codes are in the "subscribe_ok" events).
- After a reconnect the order book is rebuilt from fresh messages only.
- Outside the collection window (weekdays 08:00-18:10 KST) the socket is closed.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import gzip
import json
import logging
import shutil
import threading
import time
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from typing import Callable

import websockets

from krx import kis, universe

log = logging.getLogger("krx.collector")

DEFAULT_ROOT = Path(__file__).resolve().parents[1] / "data" / "raw" / "krx" / "ws"
WINDOW_START = dtime(8, 0)  # pre-open auction starts 08:30
WINDOW_END = dtime(18, 10)  # after-hours single price ends 18:00
TRADING_START, TRADING_END = dtime(9, 0, 30), dtime(15, 20)  # continuous trading
RETRY_AFTER = 60.0  # seconds before failed or unanswered registrations are sent again
STALE_AFTER = 60.0  # seconds without any data during continuous trading
SUBSCRIBE_GAP = 0.06  # seconds between subscribe messages (official sample: 0.05 s)


def kst(ns: int) -> datetime:
    return datetime.fromtimestamp(ns / 1e9, kis.KST)


def in_window(now: datetime) -> bool:
    return now.weekday() < 5 and WINDOW_START <= now.time() < WINDOW_END


def in_trading(now: datetime) -> bool:
    return now.weekday() < 5 and TRADING_START <= now.time() < TRADING_END


def seconds_to_window(now: datetime) -> float:
    """Seconds until the next window opens (0 if inside)."""
    if in_window(now):
        return 0.0
    day = now.date()
    for _ in range(8):
        start = datetime.combine(day, WINDOW_START, kis.KST)
        if start > now and start.weekday() < 5:
            return (start - now).total_seconds()
        day += timedelta(days=1)
    raise RuntimeError("no window within a week")


def subscribe_message(approval_key: str, tr_id: str, tr_key: str, tr_type: str = "1") -> str:
    """tr_type "1" = register, "2" = unregister (official sample data_fetch())."""
    return json.dumps({
        "header": {"approval_key": approval_key, "custtype": "P", "tr_type": tr_type,
                   "content-type": "utf-8"},
        "body": {"input": {"tr_id": tr_id, "tr_key": tr_key}},
    })


class StaleFeed(RuntimeError):
    """The connection is open but data stopped arriving."""


class RawStore:
    """Appends raw lines per KST day and tr_id; gzips finished days."""

    def __init__(self, root: Path, compress: bool = True):
        self.root = root
        self.compress = compress
        self.day: str | None = None
        self.files: dict[str, object] = {}
        self.events_file = None
        self.events: csv.writer | None = None
        self._threads: list[threading.Thread] = []

    def _roll(self, ns: int) -> None:
        day = kst(ns).strftime("%Y%m%d")
        if day == self.day:
            return
        self.close()
        self.day = day
        d = self.root / day
        d.mkdir(parents=True, exist_ok=True)
        new = not (d / "events.csv").exists()
        self.events_file = open(d / "events.csv", "a", newline="", encoding="utf-8")
        self.events = csv.writer(self.events_file)
        if new:
            self.events.writerow(["recv_ns", "kst", "event", "detail"])
        if self.compress:  # also days left uncompressed by a restart between two days
            done = [p for p in self.root.iterdir() if p.is_dir() and p.name < day and any(p.glob("*.txt"))]
            t = threading.Thread(target=lambda: [gzip_day(p) for p in done], daemon=True)
            t.start()
            self._threads.append(t)

    def next_conn(self, ns: int) -> int:
        """Next connection number of the day, from the "connect" events already on disk."""
        self._roll(ns)
        self.events_file.flush()
        with open(self.root / self.day / "events.csv", newline="", encoding="utf-8") as f:
            return 1 + sum(row["event"] == "connect" for row in csv.DictReader(f))

    def write(self, tr_id: str, ns: int, conn: int, seq: int, raw: str) -> None:
        self._roll(ns)
        f = self.files.get(tr_id)
        if f is None:
            f = open(self.root / self.day / f"{tr_id}.txt", "a", encoding="utf-8")
            self.files[tr_id] = f
        f.write(f"{ns}\t{conn}\t{seq}\t{raw}\n")

    def event(self, ns: int, name: str, detail: str = "") -> None:
        self._roll(ns)
        self.events.writerow([ns, kst(ns).isoformat(timespec="milliseconds"), name, detail])
        self.events_file.flush()
        log.info("%s %s", name, detail)

    def flush(self) -> None:
        for f in self.files.values():
            f.flush()

    def close(self) -> None:
        for f in self.files.values():
            f.close()
        self.files = {}
        if self.events_file:
            self.events_file.close()
            self.events_file = None

    def join(self) -> None:
        for t in self._threads:
            t.join()


def gzip_day(folder: Path) -> None:
    """Compress <tr_id>.txt files of a finished day (events.csv stays plain)."""
    for f in folder.glob("*.txt"):
        gz = f.with_suffix(".txt.gz")
        with open(f, "rb") as src, gzip.open(gz, "ab") as dst:
            shutil.copyfileobj(src, dst)
        f.unlink()


def classify(raw: str) -> tuple[str, str]:
    """('data', tr_id) for '0|TR|count|body' / '1|...' (encrypted), else ('system', tr_id)."""
    if raw[:1] in ("0", "1"):
        parts = raw.split("|", 3)
        if len(parts) == 4:
            return "data", parts[1]
        return "bad", "UNKNOWN"
    try:
        return "system", json.loads(raw)["header"]["tr_id"]
    except (ValueError, KeyError, TypeError):
        return "bad", "UNKNOWN"


class Collector:
    def __init__(self, store: RawStore, get_subs: Callable[[], list[tuple[str, str]]],
                 get_key: Callable[[], str], ws_url: str = kis.WS_URL,
                 clock: Callable[[], datetime] = lambda: datetime.now(kis.KST),
                 window: Callable[[datetime], bool] = in_window,
                 max_backoff: float = 60.0, retry_after: float = RETRY_AFTER,
                 stale_after: float = STALE_AFTER):
        self.store = store
        self.get_subs = get_subs
        self.subs: list[tuple[str, str]] = []
        self.get_key = get_key
        self.ws_url = ws_url
        self.clock = clock
        self.window = window
        self.max_backoff = max_backoff
        self.retry_after = retry_after
        self.stale_after = stale_after
        self.last_data: float | None = None  # monotonic time of the last data message
        self.conn = 0  # connection number within the day
        self.seq = 0  # stored messages in this connection
        self.stop = asyncio.Event()
        self.pending: set[tuple[str, str]] = set()
        self.failed: dict[tuple[str, str], str] = {}

    async def run(self) -> None:
        backoff = 1.0
        while not self.stop.is_set():
            now = self.clock()
            if not self.window(now):
                await self._sleep(min(seconds_to_window(now), 60.0))
                continue
            started = time.monotonic()
            try:
                await self._session()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # network errors, server close, auth failure
                self.store.event(time.time_ns(), "disconnect", f"{type(e).__name__}: {e}"[:300])
            else:
                self.store.event(time.time_ns(), "disconnect", "closed")
            if self.stop.is_set():
                break
            if time.monotonic() - started > 120:  # it ran for a while: start over
                backoff = 1.0
            await self._sleep(backoff)
            backoff = min(backoff * 2, self.max_backoff)

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(seconds, 0.0))
        except TimeoutError:
            pass

    async def _session(self) -> None:
        self.subs = self.get_subs()
        key = await asyncio.to_thread(self.get_key)
        async with websockets.connect(self.ws_url, max_size=None, open_timeout=15) as ws:
            now_ns = time.time_ns()
            self.conn = self.store.next_conn(now_ns)
            self.seq = 0
            self.store.event(now_ns, "connect", f"conn={self.conn} {self.ws_url}")
            self.pending = set(self.subs)
            self.failed = {}
            self.last_data = None
            sub_task = asyncio.create_task(self._subscribe(ws, key, self.subs))
            last_flush = last_subscribe = time.monotonic()
            try:
                while not self.stop.is_set():
                    if not self.window(self.clock()):
                        self.store.event(time.time_ns(), "window_closed")
                        return
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except TimeoutError:
                        raw = None
                    if raw is not None:
                        await self._handle(ws, raw)
                    if time.monotonic() - last_flush >= 1.0:
                        self.store.flush()
                        last_flush = time.monotonic()
                    # Only after data was seen, so a holiday does not cause reconnects all day.
                    if self.last_data is None or not in_trading(self.clock()):
                        self.last_data = None
                    elif time.monotonic() - self.last_data > self.stale_after:
                        raise StaleFeed(f"no data for {self.stale_after:.0f}s")
                    missing = [s for s in self.subs if s in self.pending or s in self.failed]
                    if missing and time.monotonic() - last_subscribe > self.retry_after:
                        last_subscribe = time.monotonic()
                        self.store.event(time.time_ns(), "subscribe_retry", f"{len(missing)} registrations")
                        self.pending = set(missing)
                        self.failed = {}
                        sub_task = asyncio.create_task(self._subscribe(ws, key, missing))
            finally:
                sub_task.cancel()
                self.store.flush()

    async def _subscribe(self, ws, key: str, subs: list[tuple[str, str]]) -> None:
        for tr_id, tr_key in subs:
            await ws.send(subscribe_message(key, tr_id, tr_key))
            await asyncio.sleep(SUBSCRIBE_GAP)

    def _store(self, tr_id: str, ns: int, raw: str) -> None:
        self.last_data = time.monotonic()
        self.seq += 1
        self.store.write(tr_id, ns, self.conn, self.seq, raw)

    async def _handle(self, ws, raw: str | bytes) -> None:
        ns = time.time_ns()
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        kind, tr_id = classify(raw)
        if kind == "data":
            self._store(tr_id, ns, raw)
            return
        if kind == "bad":
            self._store("UNKNOWN", ns, raw)
            return
        msg = json.loads(raw)
        if tr_id == "PINGPONG":
            await ws.pong(raw.encode("utf-8"))  # as in the official sample
            return
        header, body = msg.get("header", {}), msg.get("body", {})
        sub = (tr_id, header.get("tr_key", ""))
        text = f"{sub[0]} {sub[1]} rt_cd={body.get('rt_cd')} {body.get('msg_cd', '')} {body.get('msg1', '')}"
        if sub in self.pending:
            self.pending.discard(sub)
            if body.get("rt_cd") == "0":
                self.store.event(ns, "subscribe_ok", text)
            else:
                self.failed[sub] = text
                self.store.event(ns, "subscribe_fail", text)
            if not self.pending:
                self.store.event(ns, "subscribed_all",
                                 f"ok={len(self.subs) - len(self.failed)} fail={len(self.failed)}")
        else:
            self.store.event(ns, "system", text)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    p.add_argument("--always", action="store_true", help="ignore the collection window (testing)")
    p.add_argument("--minutes", type=float, default=0, help="stop after N minutes (testing)")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    cred = kis.Credentials.from_env()
    get_subs = lambda: universe.subscriptions(datetime.now(kis.KST).date())
    store = RawStore(args.root)
    window = (lambda now: True) if args.always else in_window
    col = Collector(store, get_subs, lambda: kis.get_approval_key(cred), window=window)
    log.info("subscriptions: %d -> %s", len(get_subs()), args.root)

    async def runner():
        if args.minutes:
            asyncio.get_running_loop().call_later(args.minutes * 60, col.stop.set)
        await col.run()

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        pass
    finally:
        store.event(time.time_ns(), "stopped")
        store.close()
        store.join()


if __name__ == "__main__":
    main()
