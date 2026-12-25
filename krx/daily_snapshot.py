"""Once-a-day REST snapshot: ETF constituents (PDF-like), NAV history, current price.

    uv run python -m krx.daily_snapshot        # needs KIS_APP_KEY / KIS_APP_SECRET

Output: data/raw/krx/daily/<YYYYMMDD>/<kind>_<code>.json  (raw KIS response body)
  component_<code>.json  ETF 구성종목시세 (FHKST121600C0), all pages merged
  nav_daily_<code>.json  NAV 비교추이(일) (FHPST02440200), last 30 days
  price_<code>.json      ETF/ETN 현재가 (FHPST02400000)

Run before the open (constituents for the day) and after the close (final NAV).
A run writes to <YYYYMMDD>_<HHMM> files so both runs are kept.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

from krx import kis, universe

log = logging.getLogger("krx.daily")
DEFAULT_ROOT = Path(__file__).resolve().parents[1] / "data" / "raw" / "krx" / "daily"


def requests_for(code: str, today: datetime) -> list[tuple[str, str, str, dict]]:
    """(kind, path, tr_id, params) for one ETF."""
    start = (today - timedelta(days=30)).strftime("%Y%m%d")
    end = today.strftime("%Y%m%d")
    return [
        ("component", "/uapi/etfetn/v1/quotations/inquire-component-stock-price", "FHKST121600C0",
         {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code, "FID_COND_SCR_DIV_CODE": "11216"}),
        ("nav_daily", "/uapi/etfetn/v1/quotations/nav-comparison-daily-trend", "FHPST02440200",
         {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code,
          "FID_INPUT_DATE_1": start, "FID_INPUT_DATE_2": end}),
        ("price", "/uapi/etfetn/v1/quotations/inquire-price", "FHPST02400000",
         {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code}),
    ]


def merge_component_pages(pages: list[dict]) -> dict:
    """First page's body with output2 rows of every page (the API sends 30 rows per page)."""
    body = dict(pages[0])
    body["output2"] = [row for page in pages for row in (page.get("output2") or [])]
    body["pages"] = len(pages)
    return body


def check_component(code: str, name: str, body: dict, pages: int) -> None:
    expected = (body.get("output1") or {}).get("etf_cnfg_issu_cnt", "")
    got = len(body["output2"])
    if expected.isdigit() and int(expected) != got:
        log.warning("%s %s: %d constituents in %d page(s), output1 says %s", code, name, got, pages, expected)
    else:
        log.info("%s %s: %d constituents in %d page(s)", code, name, got, pages)


def snapshot(client, root: Path, etfs: dict[str, str], now: datetime) -> int:
    """Save every response; returns the number of failures."""
    folder = root / now.strftime("%Y%m%d")
    folder.mkdir(parents=True, exist_ok=True)
    stamp = now.strftime("%H%M")
    failures = 0
    for code, name in etfs.items():
        for kind, path, tr_id, params in requests_for(code, now):
            try:
                if kind == "component":
                    pages = client.get_pages(path, tr_id, params)
                    body = merge_component_pages(pages)
                    check_component(code, name, body, len(pages))
                else:
                    body = client.get(path, tr_id, params)
            except Exception as e:
                failures += 1
                log.error("%s %s %s: %s", code, name, kind, e)
                continue
            out = folder / f"{kind}_{code}_{stamp}.json"
            out.write_text(json.dumps({"fetched_at": now.isoformat(), "code": code, "name": name,
                                       "tr_id": tr_id, "params": params, "body": body},
                                      ensure_ascii=False), encoding="utf-8")
            log.info("saved %s", out.name)
    return failures


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    p.add_argument("--interval", type=float, default=0.4, help="seconds between REST calls")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    cred = kis.Credentials.from_env()
    client = kis.RestClient(cred, kis.get_access_token(cred), min_interval=args.interval)
    failures = snapshot(client, args.root, universe.daily_etfs(), datetime.now(kis.KST))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
