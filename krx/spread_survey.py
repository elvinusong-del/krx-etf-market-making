"""One-day survey of real ETF spreads: polls the REST order book once a minute.

    uv run python -m krx.spread_survey            # needs KIS_APP_KEY / KIS_APP_SECRET
    uv run python -m krx.spread_survey --report data/raw/krx/survey/<YYYYMMDD>

Waits for the next weekday 09:05 KST and stops at 15:19 (continuous trading ends 15:20).

Output: data/raw/krx/survey/<YYYYMMDD>/
  quotes.csv    one row per ETF and minute: best bid/ask and sizes
  volume.json   traded volume of the day per ETF
  summary.csv   spread in ticks and bp, best-level size, traded value (also printed)
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import statistics
import time
from datetime import datetime, time as dtime, timedelta
from pathlib import Path

from krx import kis

log = logging.getLogger("krx.survey")
DEFAULT_ROOT = Path(__file__).resolve().parents[1] / "data" / "raw" / "krx" / "survey"
START, END = dtime(9, 5), dtime(15, 19)
ROUND_TRIP_FEE_BP = 2 * 1.46527  # BanKIS ETF fee, both sides
MAX_FAILURES = 5  # consecutive failures before giving up on the current minute

BOOK = ("/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn", "FHKST01010200")
PRICE = ("/uapi/etfetn/v1/quotations/inquire-price", "FHPST02400000")

# Domestic equity ETFs only (no tax on gains). Groups are the prior guess, not a result.
LIQUID: dict[str, str] = {
    "069500": "KODEX 200", "102110": "TIGER 200", "148020": "RISE 200", "105190": "ACE 200",
    "278530": "KODEX 200TR", "229200": "KODEX 코스닥150", "232080": "TIGER 코스닥150",
    "277630": "TIGER 코스피", "226490": "KODEX 코스피",
    "396500": "TIGER 반도체TOP10", "091160": "KODEX 반도체", "395160": "KODEX AI반도체TOP2플러스",
    "139260": "TIGER 200 IT", "138540": "TIGER 현대차그룹플러스", "395270": "HANARO Fn K-반도체",
    "469150": "ACE AI반도체TOP3+", "455850": "SOL AI반도체소부장",
}
WIDE: dict[str, str] = {
    "354500": "ACE 코스닥150", "270810": "RISE 코스닥150", "316670": "KIWOOM 코스닥150",
    "304770": "HANARO 코스닥150", "450910": "SOL 코스닥150",
    "295040": "SOL 200TR", "294400": "KIWOOM 200TR", "361580": "RISE 200TR",
    "310960": "TIGER 200TR", "332500": "ACE 200TR", "152870": "파워 200",
    "302450": "RISE 코스피", "292190": "KODEX KRX300",
    "367760": "RISE 네트워크인프라", "433500": "ACE 원자력TOP10", "363580": "KODEX 200IT TR",
    "315960": "RISE 대형고배당10TR", "491820": "HANARO 전력설비투자", "457990": "PLUS 태양광&ESS",
    "421320": "PLUS 우주항공", "140700": "KODEX 보험", "484880": "SOL 금융지주플러스고배당",
    "0093A0": "RISE AI반도체TOP10",
}
ETFS = {**LIQUID, **WIDE}
FIELDS = ["kst", "code", "bid", "ask", "bid_qty", "ask_qty"]


def tick_size(price: float) -> int:
    return 1 if price < 2000 else 5


def next_start(now: datetime) -> datetime:
    """Now if inside the survey hours, else the next weekday 09:05."""
    if now.weekday() < 5 and START <= now.time() < END:
        return now
    day = now.date()
    while True:
        start = datetime.combine(day, START, now.tzinfo)
        if start > now and start.weekday() < 5:
            return start
        day += timedelta(days=1)


def params(code: str) -> dict:
    return {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code}


def poll(client, etfs: dict[str, str], clock=lambda: datetime.now(kis.KST)) -> list[dict]:
    """One pass over the ETFs. Failed requests are skipped."""
    rows, failures = [], 0
    for code in etfs:
        try:
            o = client.get(*BOOK, params(code))["output1"]
            rows.append({"kst": clock().isoformat(timespec="milliseconds"), "code": code,
                         "bid": int(o["bidp1"]), "ask": int(o["askp1"]),
                         "bid_qty": int(o["bidp_rsqn1"]), "ask_qty": int(o["askp_rsqn1"])})
            failures = 0
        except Exception as e:
            failures += 1
            log.warning("%s: %s", code, str(e)[:200])
            if failures >= MAX_FAILURES:
                log.error("%d failures in a row, skipping the rest of this minute", failures)
                break
    return rows


def summarize(rows: list[dict], volume: dict[str, int]) -> list[dict]:
    """Per ETF, widest mean spread first. One-sided or crossed books are ignored."""
    out = []
    for code, name in ETFS.items():
        q = [{k: int(r[k]) for k in FIELDS[2:]} for r in rows if r["code"] == code]
        q = [r for r in q if 0 < r["bid"] < r["ask"]]
        if not q:
            continue
        mids = [(r["bid"] + r["ask"]) / 2 for r in q]
        ticks = [(r["ask"] - r["bid"]) / tick_size(r["bid"]) for r in q]
        bps = [(r["ask"] - r["bid"]) / m * 1e4 for r, m in zip(q, mids)]
        mid = statistics.median(mids)
        best = [(r["bid_qty"] + r["ask_qty"]) / 2 * m / 1e6 for r, m in zip(q, mids)]
        out.append({
            "code": code, "name": name, "group": "liquid" if code in LIQUID else "wide",
            "samples": len(q), "price": round(mid), "tick_bp": round(tick_size(mid) / mid * 1e4, 2),
            "spread_ticks": round(statistics.mean(ticks), 2),
            "spread_bp": round(statistics.mean(bps), 2),
            "after_fee_bp": round(statistics.mean(bps) - ROUND_TRIP_FEE_BP, 2),
            "share_3ticks": round(sum(t >= 3 for t in ticks) / len(ticks), 2),
            "best_level_mkrw": round(statistics.median(best), 1),
            "traded_bkrw": round(volume[code] * mid / 1e9, 2) if code in volume else "",
        })
    return sorted(out, key=lambda r: -r["spread_bp"])


def report(folder: Path) -> list[dict]:
    with open(folder / "quotes.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    vol = folder / "volume.json"
    out = summarize(rows, json.loads(vol.read_text(encoding="utf-8")) if vol.exists() else {})
    if not out:
        print("no valid quotes")
        return out
    with open(folder / "summary.csv", "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, out[0].keys())
        w.writeheader()
        w.writerows(out)
    print("\t".join(out[0]))
    for r in out:
        print("\t".join(str(v) for v in r.values()))
    return out


def run(root: Path, interval: float) -> None:
    start = next_start(datetime.now(kis.KST))
    log.info("%d ETFs, starting at %s", len(ETFS), start.isoformat(timespec="minutes"))
    while (wait := (start - datetime.now(kis.KST)).total_seconds()) > 0:
        time.sleep(min(wait, 60))

    cred = kis.Credentials.from_env()
    client = kis.RestClient(cred, "", min_interval=interval)
    folder = root / start.strftime("%Y%m%d")
    folder.mkdir(parents=True, exist_ok=True)
    quotes = folder / "quotes.csv"
    new = not quotes.exists()
    with open(quotes, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, FIELDS)
        if new:
            w.writeheader()
        while datetime.now(kis.KST).time() < END:
            began = time.monotonic()
            try:
                client.token = kis.get_access_token(cred)  # cached on disk
                rows = poll(client, ETFS)
                w.writerows(rows)
                f.flush()
                log.info("%d/%d quotes", len(rows), len(ETFS))
            except Exception as e:  # e.g. KIS maintenance: try again next minute
                log.error("%s", str(e)[:200])
            time.sleep(max(0.0, 60 - (time.monotonic() - began)))

    volume = {}
    for code in ETFS:
        try:
            volume[code] = int(client.get(*PRICE, params(code))["output"]["acml_vol"])
        except Exception as e:
            log.warning("volume %s: %s", code, str(e)[:200])
    (folder / "volume.json").write_text(json.dumps(volume), encoding="utf-8")
    report(folder)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    p.add_argument("--interval", type=float, default=0.4, help="seconds between REST calls")
    p.add_argument("--report", type=Path, help="only summarize an existing survey folder")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.report:
        report(args.report)
    else:
        run(args.root, args.interval)


if __name__ == "__main__":
    main()
