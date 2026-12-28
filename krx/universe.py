"""Instruments to collect and the real-time subscription list.

KIS allows 41 real-time registrations per session (one session per app key),
counting every tr_id x tr_key pair. See SUBSCRIPTION_LIMIT.
"""

from __future__ import annotations

from datetime import date, timedelta

# Chosen from real quotes (spread_survey, 2026-12-28): mean spread, traded value of that day.
# Targets have a spread wider than the round-trip fee (2.9 bp) and a fair value that can be
# estimated from a reference.
TARGETS: dict[str, str] = {
    "226490": "KODEX 코스피",  # 8.4 ticks, 7.8 bp, 7.3bn KRW
    "277630": "TIGER 코스피",  # 10.4 ticks, 9.6 bp, 6.4bn KRW
    "105190": "ACE 200",  # 6.4 ticks, 4.0 bp, 26.0bn KRW
    "354500": "ACE 코스닥150",  # 3.5 ticks, 14.5 bp, 0.8bn KRW
    "270810": "RISE 코스닥150",  # 2.7 ticks, 11.4 bp, 2.8bn KRW
    "450910": "SOL 코스닥150",  # 2.8 ticks, 12.2 bp, 5.1bn KRW (0.1-0.3bn on most days)
}

# The most traded ETFs of each index: KODEX is the basis of fair value S, TIGER a comparison.
REFERENCES: dict[str, str] = {
    "069500": "KODEX 200",
    "229200": "KODEX 코스닥150",
    "102110": "TIGER 200",
    "232080": "TIGER 코스닥150",
}

# KIS index codes (idxcode.mst: market digit + 4-digit code; tr_key is the 4 digits).
INDICES: dict[str, str] = {
    "0001": "KOSPI",
    "2001": "KOSPI200",
    "3003": "KOSDAQ150",
}

# Index futures (front contract): compared with the lead ETF as the basis of fair value S.
# Short code = product prefix + last digit of the year + month, e.g. A01703 = KOSPI200
# 2027-03 (KIS master file fo_idx_code_mts.mst, checked 2026-12-26).
FUTURES: dict[str, str] = {
    "A01": "KOSPI200 선물",
    "A06": "코스닥150 선물",
}

# Real-time tr_ids (official sample code, examples_user/*_functions_ws.py)
TR_BOOK = "H0STASP0"  # stock/ETF order book, 10 levels, KRX; includes expected auction price
TR_TRADE = "H0STCNT0"  # stock/ETF trades, KRX
TR_NAV = "H0STNAV0"  # ETF NAV (iNAV), no time field
TR_FUT_BOOK = "H0IFASP0"  # index futures order book, 5 levels, 0.2 s filter; real account only
TR_FUT_TRADE = "H0IFCNT0"  # index futures trades (with best bid/ask and sizes); real account only
TR_INDEX = "H0UPCNT0"  # index ticks
TR_INDEX_EXP = "H0UPANC0"  # expected index during auctions

SUBSCRIPTION_LIMIT = 41
RESERVED = 1  # keep one for order fill notifications (H0STCNI0) in live trading


def front_month(today: date) -> tuple[int, int]:
    """(year, month) of the nearest quarterly contract that has not expired.

    Expiry is the second Thursday of Mar/Jun/Sep/Dec; the front contract is kept through
    that day. If it is a holiday the contract expires earlier, but then there is no
    trading on the Thursday itself, so the switch still happens on the next trading day.
    """
    year, month = today.year, (today.month + 2) // 3 * 3
    first = date(year, month, 1)
    second_thursday = first + timedelta(days=(3 - first.weekday()) % 7 + 7)
    if today > second_thursday:
        year, month = (year + 1, 3) if month == 12 else (year, month + 3)
    return year, month


def front_futures(today: date) -> dict[str, str]:
    """Front contract codes and names, e.g. {"A01703": "KOSPI200 선물 202703", ...}."""
    year, month = front_month(today)
    return {f"{prefix}{year % 10}{month:02d}": f"{name} {year}{month:02d}"
            for prefix, name in FUTURES.items()}


def subscriptions(today: date) -> list[tuple[str, str]]:
    """(tr_id, tr_key) pairs, in subscribe order. Fails if over the KIS limit.

    `today` (KST) selects the front futures contracts.
    """
    subs: list[tuple[str, str]] = []
    for code in daily_etfs():
        subs.append((TR_BOOK, code))
        subs.append((TR_TRADE, code))
    for code in front_futures(today):
        subs.append((TR_FUT_BOOK, code))
        subs.append((TR_FUT_TRADE, code))
    for code in daily_etfs():
        subs.append((TR_NAV, code))
    for code in INDICES:
        subs.append((TR_INDEX, code))
    for code in ("2001", "3003"):
        subs.append((TR_INDEX_EXP, code))

    if len(set(subs)) != len(subs):
        raise ValueError("duplicate subscription")
    if len(subs) > SUBSCRIPTION_LIMIT - RESERVED:
        raise ValueError(f"{len(subs)} subscriptions > {SUBSCRIPTION_LIMIT - RESERVED}")
    return subs


def daily_etfs() -> dict[str, str]:
    """All collected ETFs; their PDF / NAV history are also saved once a day."""
    return {**REFERENCES, **TARGETS}
