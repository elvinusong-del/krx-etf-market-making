"""Convert one day of raw ETF messages (krx.collector) into Nautilus order books and trades.

    uv run python -m krx.convert 20261229            # -> catalog/krx/20261229/

Only continuous trading (09:00-15:20 exchange time) is converted: auction trades and books
without a normal bid and ask are dropped and counted.

ts_init is our receive time. ts_event is the exchange time, which KIS sends in whole seconds.

Order of books and trades: a trade arrives as a trade message and a book message, in either
order. If the book comes first, Nautilus reduces the queue ahead of our order twice (issue
#6000). Each trade message carries the book just before the trade, so a trade that arrived
after a newer book is moved to 1 ns before that book (see reorder). ts_init of a moved trade
is therefore EARLIER than its real receive time: strategies must not use trades of the traded
ETF as a signal.
"""

from __future__ import annotations

import argparse
import csv
import gzip
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Iterable, Iterator

from nautilus_trader.model import (
    AggressorSide, BookOrder, Currency, Equity, InstrumentId, OrderBookDepth, OrderSide, Price,
    Quantity, Symbol, TradeId, TradeTick,
)
from nautilus_trader.persistence import ParquetDataCatalog

from krx import kis, universe

ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = ROOT / "data" / "raw" / "krx" / "ws"
CATALOG_ROOT = ROOT / "catalog" / "krx"

SESSION_START, SESSION_END = "090000", "152000"
BOOK_FIELDS, TRADE_FIELDS = 63, 47  # checked on 2026-12-29
BUY, SELL = "1", "5"  # CCLD_DVSN: aggressor side; "3" = auction
LOOKBACK = 10  # received books searched for the book before a trade
MAX_MOVE_NS = 200_000_000  # real cases are under 0.2 s; longer ones matched an old book by chance
NS = 1_000_000_000

# Best ask, best bid, their sizes, total ask size, total bid size (raw strings)
State = tuple[str, str, str, str, str, str]


@dataclass(frozen=True, slots=True)
class Book:
    ts: int  # receive time
    seq: int
    conn: int
    time: str  # exchange time HHMMSS
    asks: tuple[tuple[int, int], ...]  # (price, size), best first
    bids: tuple[tuple[int, int], ...]
    state: State


@dataclass(frozen=True, slots=True)
class Trade:
    ts: int
    seq: int
    conn: int
    time: str
    price: int
    size: int
    side: str  # BUY or SELL (aggressor)
    acml_vol: int  # cumulative volume of the day, unique per trade
    before: State  # book just before the trade (checked on 2026-12-29, not documented by KIS)


# ---------- raw file -> Book / Trade ----------

def open_raw(folder: Path, tr_id: str):
    """<tr_id>.txt.gz (finished day) or <tr_id>.txt."""
    gz = folder / f"{tr_id}.txt.gz"
    return gzip.open(gz, "rt", encoding="utf-8") if gz.exists() else open(folder / f"{tr_id}.txt", encoding="utf-8")


def records(lines: Iterable[str], code: str, width: int) -> Iterator[tuple[int, int, int, list[str]]]:
    """(recv_ns, conn, seq, fields) of every record of one ETF; one message can hold several."""
    for line in lines:
        ns, conn, seq, raw = line.rstrip("\n").split("\t", 3)
        _, _, count, body = raw.split("|", 3)
        if not body.startswith(code + "^"):
            continue
        f = body.split("^")
        if len(f) != width * int(count):
            raise ValueError(f"seq {seq}: {len(f)} fields for {count} records of {width}")
        for i in range(0, len(f), width):
            yield int(ns), int(conn), int(seq), f[i:i + width]


def read_books(lines: Iterable[str], code: str, stats: Counter) -> list[Book]:
    out = []
    for ns, conn, seq, f in records(lines, code, BOOK_FIELDS):
        if not SESSION_START <= f[1] < SESSION_END:
            stats["book_outside_session"] += 1
            continue
        v = [int(x) for x in f[3:43]]
        asks = tuple((p, q) for p, q in zip(v[0:10], v[20:30]) if p > 0 and q > 0)
        bids = tuple((p, q) for p, q in zip(v[10:20], v[30:40]) if p > 0 and q > 0)
        if not asks or not bids or bids[0][0] >= asks[0][0]:
            stats["book_not_normal"] += 1
            continue
        out.append(Book(ns, seq, conn, f[1], asks, bids, (f[3], f[13], f[23], f[33], f[43], f[44])))
    stats["book"] = len(out)
    return out


def read_trades(lines: Iterable[str], code: str, stats: Counter) -> list[Trade]:
    out = []
    for ns, conn, seq, f in records(lines, code, TRADE_FIELDS):
        if not SESSION_START <= f[1] < SESSION_END:
            stats["trade_outside_session"] += 1
        elif f[21] not in (BUY, SELL):
            stats["trade_auction"] += 1
        else:
            out.append(Trade(ns, seq, conn, f[1], int(f[2]), int(f[12]), f[21], int(f[13]),
                             (f[10], f[11], *f[36:40])))
    stats["trade"] = len(out)
    return out


# ---------- order of books and trades ----------

def reorder(books: list[Book], trades: list[Trade], stats: Counter) -> list[Trade]:
    """Move trades that arrived after a book which already includes them to 1 ns before it.

    The latest received book equal to trade.before is the last one without the trade. If a
    newer book was received before the trade message, the first such book includes the trade.
    Without an equal book, or if the move would exceed MAX_MOVE_NS, the order is unknown and
    the trade stays (counted).
    """
    events = sorted([*books, *trades], key=lambda e: (e.conn, e.seq))  # stable
    recent: deque[Book] = deque(maxlen=LOOKBACK)  # newest first, of the current connection
    out = []
    for e in events:
        if recent and e.conn != recent[0].conn:
            recent.clear()
        if isinstance(e, Book):
            recent.appendleft(e)
            continue
        i = next((i for i, b in enumerate(recent) if b.state == e.before), None)
        if i is None or (i > 0 and e.ts - recent[i - 1].ts > MAX_MOVE_NS):
            stats["trade_no_match"] += 1
        elif i > 0:
            ts = recent[i - 1].ts - 1
            stats["trade_moved"] += 1
            stats["moved_ms_max"] = max(stats["moved_ms_max"], (e.ts - ts) // 1_000_000)
            e = replace(e, ts=ts)
        out.append(e)
    out.sort(key=lambda t: t.ts)
    return out


# ---------- Nautilus types ----------

def instrument(code: str) -> Equity:
    """ETF with a 5 KRW tick (all collected ETFs trade above 2,000 KRW)."""
    return Equity(
        instrument_id=InstrumentId.from_str(f"{code}.KRX"), raw_symbol=Symbol(code),
        currency=Currency.from_str("KRW"), price_precision=0, price_increment=Price(5, 0),
        lot_size=Quantity(1, 0), ts_event=0, ts_init=0,
    )


@lru_cache(maxsize=None)
def _price(p: int) -> Price:
    return Price(p, 0)


@lru_cache(maxsize=None)
def _qty(q: int) -> Quantity:
    return Quantity(q, 0)


def exchange_ns(day: str, hhmmss: str) -> int:
    return int(datetime.strptime(day + hhmmss, "%Y%m%d%H%M%S").replace(tzinfo=kis.KST).timestamp()) * NS


def to_depth(iid: InstrumentId, day: str, b: Book) -> OrderBookDepth:
    bids = [BookOrder(OrderSide.BUY, _price(p), _qty(q), 0) for p, q in b.bids]
    asks = [BookOrder(OrderSide.SELL, _price(p), _qty(q), 0) for p, q in b.asks]
    return OrderBookDepth(iid, bids, asks, [1] * len(bids), [1] * len(asks), 0, b.seq,
                          exchange_ns(day, b.time), b.ts)


def to_tick(iid: InstrumentId, day: str, t: Trade) -> TradeTick:
    side = AggressorSide.BUY if t.side == BUY else AggressorSide.SELL
    return TradeTick(iid, _price(t.price), _qty(t.size), side, TradeId(str(t.acml_vol)),
                     exchange_ns(day, t.time), t.ts)


def load(folder: Path, code: str) -> tuple[list[OrderBookDepth], list[TradeTick], Counter]:
    """Books and trades of one ETF for the day in folder.name, each in ts_init order."""
    stats: Counter = Counter()
    with open_raw(folder, universe.TR_BOOK) as f:
        books = read_books(f, code, stats)
    with open_raw(folder, universe.TR_TRADE) as f:
        trades = read_trades(f, code, stats)
    trades = reorder(books, trades, stats)
    iid, day = instrument(code).id, folder.name
    return [to_depth(iid, day, b) for b in books], [to_tick(iid, day, t) for t in trades], stats


def outages(folder: Path) -> list[tuple[int, int]]:
    """Spans without a full feed: from the end of one connection to "subscribed_all" of the next.

    The start is the last event before the reconnect, "disconnect" if there is one. A killed
    process leaves none, so the start is then the "connect" event: check the last message.
    """
    spans, start, connected = [], None, False
    with open(folder / "events.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ns, event = int(row["recv_ns"]), row["event"]
            if event == "disconnect" or (event == "connect" and connected and start is None):
                start = ns if start is None else start
            elif event == "subscribed_all":
                if start is not None:
                    spans.append((start, ns))
                start, connected = None, True
    return spans


def convert(folder: Path, code: str, out: Path) -> tuple[str, Counter]:
    depths, ticks, stats = load(folder, code)
    (out / code).mkdir(parents=True)
    catalog = ParquetDataCatalog(str(out / code))
    catalog.write_instruments([instrument(code)])
    catalog.write_order_book_depths(depths)
    catalog.write_trades(ticks)
    return code, stats


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("day", help="YYYYMMDD")
    p.add_argument("--raw", type=Path, default=RAW_ROOT)
    p.add_argument("--out", type=Path, default=CATALOG_ROOT)
    p.add_argument("--workers", type=int, default=4)
    args = p.parse_args()
    folder, out = args.raw / args.day, args.out / args.day
    if out.exists():
        p.error(f"{out} already exists; remove it to convert again")
    out.mkdir(parents=True)
    if (folder / "events.csv").exists():
        print("outages:", outages(folder))
    codes = list(universe.daily_etfs())
    with ProcessPoolExecutor(args.workers) as pool:
        for code, stats in pool.map(convert, [folder] * len(codes), codes, [out] * len(codes)):
            print(code, dict(stats), flush=True)


if __name__ == "__main__":
    main()
