import asyncio
import gzip
import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
import websockets

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # krx/ lives at the repo root

from krx import collector, daily_snapshot, kis, universe
from krx.collector import Collector, RawStore, classify, in_window, seconds_to_window

KST = kis.KST


# ---------- universe ----------

def test_subscriptions_fit_kis_limit():
    subs = universe.subscriptions(date(2027, 1, 4))
    assert len(subs) == 32
    assert len(subs) <= universe.SUBSCRIPTION_LIMIT - universe.RESERVED
    assert len(set(subs)) == len(subs)
    assert not set(universe.TARGETS) & set(universe.REFERENCES)
    for code in universe.daily_etfs():  # every ETF has book + trades
        assert (universe.TR_BOOK, code) in subs and (universe.TR_TRADE, code) in subs


def test_subscriptions_include_front_futures():
    subs = universe.subscriptions(date(2027, 1, 4))
    for code in ("A01703", "A06703"):  # codes as listed in the KIS master file
        assert ("H0IFASP0", code) in subs and ("H0IFCNT0", code) in subs


@pytest.mark.parametrize("day, codes", [
    (date(2026, 12, 10), ["A01612", "A06612"]),  # expiry day (2nd Thursday): still front
    (date(2026, 12, 11), ["A01703", "A06703"]),  # next day, across the year end
    (date(2027, 3, 11), ["A01703", "A06703"]),
    (date(2027, 3, 12), ["A01706", "A06706"]),
    (date(2027, 4, 1), ["A01706", "A06706"]),
    (date(2027, 9, 10), ["A01712", "A06712"]),  # two-digit month
    (date(2028, 6, 8), ["A01806", "A06806"]),  # month starting on a Thursday
])
def test_front_futures_roll(day, codes):
    assert list(universe.front_futures(day)) == codes


# ---------- window ----------

def test_window_weekday_hours():
    fri = datetime(2026, 12, 25, 12, 0, tzinfo=KST)  # Friday
    assert in_window(fri)
    assert not in_window(fri.replace(hour=7, minute=59))
    assert in_window(fri.replace(hour=8, minute=0))
    assert not in_window(fri.replace(hour=18, minute=10))
    assert not in_window(datetime(2026, 12, 26, 12, 0, tzinfo=KST))  # Saturday


def test_seconds_to_window_skips_weekend():
    fri_night = datetime(2026, 12, 25, 19, 0, tzinfo=KST)
    mon_open = datetime(2026, 12, 28, 8, 0, tzinfo=KST)
    assert seconds_to_window(fri_night) == (mon_open - fri_night).total_seconds()
    assert seconds_to_window(datetime(2026, 12, 25, 9, 0, tzinfo=KST)) == 0


# ---------- messages ----------

def test_subscribe_message_format():
    m = json.loads(collector.subscribe_message("KEY", "H0STCNT0", "316670"))
    assert m == {"header": {"approval_key": "KEY", "custtype": "P", "tr_type": "1",
                            "content-type": "utf-8"},
                 "body": {"input": {"tr_id": "H0STCNT0", "tr_key": "316670"}}}


def test_classify():
    assert classify("0|H0STCNT0|001|316670^090001^5845") == ("data", "H0STCNT0")
    assert classify("1|H0STCNI0|001|ENCRYPTED") == ("data", "H0STCNI0")
    assert classify('{"header":{"tr_id":"PINGPONG","datetime":"20261228090000"}}') == ("system", "PINGPONG")
    assert classify("garbage") == ("bad", "UNKNOWN")


# ---------- storage ----------

def ns(dt: datetime) -> int:
    return int(dt.timestamp() * 1e9)


def test_raw_store_rolls_day_and_gzips(tmp_path):
    store = RawStore(tmp_path)
    d1 = datetime(2026, 12, 28, 15, 0, tzinfo=KST)
    store.write("H0STCNT0", ns(d1), 1, 1, "0|H0STCNT0|001|a")
    store.event(ns(d1), "connect", "x")
    d2 = d1 + timedelta(days=1)
    store.write("H0STCNT0", ns(d2), 1, 1, "0|H0STCNT0|001|b")
    store.close()
    store.join()

    day1 = tmp_path / "20261228"
    assert not (day1 / "H0STCNT0.txt").exists()
    with gzip.open(day1 / "H0STCNT0.txt.gz", "rt", encoding="utf-8") as f:
        assert f.read() == f"{ns(d1)}\t1\t1\t0|H0STCNT0|001|a\n"
    assert "connect" in (day1 / "events.csv").read_text(encoding="utf-8")
    assert (tmp_path / "20261229" / "H0STCNT0.txt").read_text(encoding="utf-8").endswith("|b\n")


def test_conn_number_continues_after_restart(tmp_path):
    t = ns(datetime(2026, 12, 28, 9, 0, tzinfo=KST))
    store = RawStore(tmp_path, compress=False)
    assert store.next_conn(t) == 1
    store.event(t, "connect", "conn=1")
    store.event(t, "disconnect", "closed")
    assert store.next_conn(t) == 2
    store.close()
    restarted = RawStore(tmp_path, compress=False)  # new process, same day
    assert restarted.next_conn(t) == 2
    assert restarted.next_conn(t + 24 * 3600 * 10**9) == 1  # next day starts over
    restarted.close()


# ---------- end to end against a fake KIS server ----------

class FakeKis:
    """Acks subscriptions (one fails), sends data + PINGPONG, drops the first connection."""

    def __init__(self, subs, fail):
        self.subs, self.fail = subs, fail
        self.connections = 0
        self.received = []

    async def handler(self, ws):
        self.connections += 1
        conn = self.connections
        for _ in self.subs:
            msg = json.loads(await ws.recv())
            self.received.append(msg)
            inp = msg["body"]["input"]
            bad = (inp["tr_id"], inp["tr_key"]) == self.fail
            await ws.send(json.dumps({
                "header": {"tr_id": inp["tr_id"], "tr_key": inp["tr_key"], "encrypt": "N"},
                "body": {"rt_cd": "1" if bad else "0", "msg_cd": "OPSP0000",
                         "msg1": "MAX SUBSCRIBE OVER" if bad else "SUBSCRIBE SUCCESS"}}))
        await ws.send(f"0|H0STCNT0|001|316670^0900{conn:02d}^5845")
        await ws.send(json.dumps({"header": {"tr_id": "PINGPONG", "datetime": "20261228090000"}}))
        await ws.send(f"0|H0STASP0|001|316670^0900{conn:02d}^5850")
        if conn == 1:
            await ws.close()
            return
        await asyncio.sleep(10)


def test_collector_end_to_end_with_reconnect(tmp_path):
    subs = [("H0STCNT0", "316670"), ("H0STASP0", "316670"), ("H0UPCNT0", "2001")]
    fake = FakeKis(subs, fail=("H0UPCNT0", "2001"))
    keys = []
    resolved = []

    def get_subs():
        resolved.append(1)
        return subs

    async def scenario():
        async with websockets.serve(fake.handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            store = RawStore(tmp_path, compress=False)
            col = Collector(store, get_subs, get_key=lambda: keys.append(1) or f"KEY{len(keys)}",
                            ws_url=f"ws://127.0.0.1:{port}", window=lambda now: True,
                            max_backoff=0.2)
            task = asyncio.create_task(col.run())
            for _ in range(100):  # wait for the second session's data
                await asyncio.sleep(0.1)
                if fake.connections >= 2 and len(fake.received) >= 2 * len(subs):
                    await asyncio.sleep(0.5)
                    break
            col.stop.set()
            await asyncio.wait_for(task, 5)
            store.close()
            return col

    col = asyncio.run(scenario())
    day = next(tmp_path.iterdir())
    trades = (day / "H0STCNT0.txt").read_text(encoding="utf-8").splitlines()
    assert [l.split("\t", 1)[1] for l in trades] == ["1\t1\t0|H0STCNT0|001|316670^090001^5845",
                                                    "2\t1\t0|H0STCNT0|001|316670^090002^5845"]
    books = (day / "H0STASP0.txt").read_text(encoding="utf-8").splitlines()
    # seq is shared across files; the first connection drops right away, so check the second
    assert books[-1].split("\t")[1:3] == ["2", "2"]
    assert all(int(l.split("\t")[0]) > 0 for l in trades)
    events = (day / "events.csv").read_text(encoding="utf-8")
    assert events.count(",connect,") == 2
    assert events.count(",subscribed_all,ok=2 fail=1") == 2
    assert ",subscribe_fail,H0UPCNT0 2001" in events
    assert ",disconnect," in events
    assert resolved == [1, 1]  # contract codes are resolved again per connection
    assert keys == [1, 1]  # a new approval key per connection
    assert fake.received[0]["header"]["approval_key"] == "KEY1"
    assert fake.received[len(subs)]["header"]["approval_key"] == "KEY2"
    assert ("H0UPCNT0", "2001") in col.failed


class ScriptedKis:
    """First connection: one registration fails once, then data stops. Second: normal."""

    def __init__(self):
        self.connections = 0
        self.failed_once = False
        self.received = []

    async def handler(self, ws):
        self.connections += 1
        async for text in ws:
            inp = json.loads(text)["body"]["input"]
            self.received.append((self.connections, inp["tr_id"]))
            bad = inp["tr_id"] == "H0IFCNT0" and not self.failed_once
            self.failed_once = self.failed_once or bad
            await ws.send(json.dumps({"header": {"tr_id": inp["tr_id"], "tr_key": inp["tr_key"]},
                                      "body": {"rt_cd": "1" if bad else "0", "msg_cd": "X", "msg1": "X"}}))
            await ws.send("0|H0STCNT0|001|354500^100000^11900")


def run_scripted(tmp_path, clock, seconds):
    fake = ScriptedKis()

    async def scenario():
        async with websockets.serve(fake.handler, "127.0.0.1", 0) as server:
            store = RawStore(tmp_path, compress=False)
            col = Collector(store, lambda: [("H0STCNT0", "354500"), ("H0IFCNT0", "A06703")],
                            get_key=lambda: "KEY", ws_url=f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}",
                            window=lambda now: True, clock=lambda: clock, max_backoff=0.2,
                            retry_after=0.5, stale_after=2.0)
            task = asyncio.create_task(col.run())
            await asyncio.sleep(seconds)
            col.stop.set()
            await asyncio.wait_for(task, 5)
            store.close()

    asyncio.run(scenario())
    return fake, (next(tmp_path.iterdir()) / "events.csv").read_text(encoding="utf-8")


def test_failed_registration_is_retried_and_silent_feed_reconnects(tmp_path):
    fake, events = run_scripted(tmp_path, datetime(2026, 12, 29, 10, 0, tzinfo=KST), 7.5)
    assert fake.received[:3] == [(1, "H0STCNT0"), (1, "H0IFCNT0"), (1, "H0IFCNT0")]  # only the failed one again
    assert "subscribed_all,ok=1 fail=1" in events and "subscribed_all,ok=2 fail=0" in events
    assert "StaleFeed" in events and fake.connections >= 2


def test_silence_outside_trading_does_not_reconnect(tmp_path):
    fake, events = run_scripted(tmp_path, datetime(2026, 12, 29, 16, 0, tzinfo=KST), 4.5)
    assert "StaleFeed" not in events and fake.connections == 1


def test_leftover_days_are_compressed_after_restart(tmp_path):
    old = tmp_path / "20261228"
    old.mkdir()
    (old / "H0STCNT0.txt").write_text("1\t1\t1\tx\n", encoding="utf-8")
    store = RawStore(tmp_path)
    store.event(ns(datetime(2026, 12, 29, 8, 0, tzinfo=KST)), "connect", "conn=1")
    store.close()
    store.join()
    assert [p.name for p in old.iterdir()] == ["H0STCNT0.txt.gz"]


# ---------- REST helpers ----------

def test_access_token_cached(tmp_path, monkeypatch):
    calls = []

    def fake_post(url, body, timeout=10):
        calls.append(url)
        exp = (datetime.now(KST) + timedelta(hours=23)).strftime("%Y-%m-%d %H:%M:%S")
        return {"access_token": "TOKEN", "access_token_token_expired": exp}

    monkeypatch.setattr(kis, "_post_json", fake_post)
    cred = kis.Credentials("k", "s")
    path = tmp_path / "token.json"
    assert kis.get_access_token(cred, path) == "TOKEN"
    assert kis.get_access_token(cred, path) == "TOKEN"
    assert len(calls) == 1
    assert "***" in repr(cred) and "k" not in repr(cred).replace("app_key", "")


def test_daily_snapshot_saves_all_and_counts_failures(tmp_path):
    class FakeClient:
        def get(self, path, tr_id, params):
            if tr_id == "FHPST02400000" and params["FID_INPUT_ISCD"] == "152870":
                raise kis.KisError("boom")
            return {"rt_cd": "0", "output": {"code": params["FID_INPUT_ISCD"]}}

        def get_pages(self, path, tr_id, params):
            code = params["FID_INPUT_ISCD"]
            head = {"rt_cd": "0", "output1": {"code": code, "etf_cnfg_issu_cnt": "35"}}
            return [{**head, "output2": [{"i": i} for i in range(30)]},
                    {**head, "output2": [{"i": i} for i in range(30, 35)]}]

    now = datetime(2026, 12, 28, 8, 10, tzinfo=KST)
    etfs = {"316670": "KIWOOM 코스닥150", "152870": "파워 200"}
    failures = daily_snapshot.snapshot(FakeClient(), tmp_path, etfs, now)
    files = sorted(p.name for p in (tmp_path / "20261228").iterdir())
    assert failures == 1
    assert len(files) == 5
    saved = json.loads((tmp_path / "20261228" / "component_316670_0810.json").read_text(encoding="utf-8"))
    assert saved["tr_id"] == "FHKST121600C0" and saved["body"]["output1"]["code"] == "316670"
    assert [r["i"] for r in saved["body"]["output2"]] == list(range(35)) and saved["body"]["pages"] == 2


def test_rest_get_pages_follows_tr_cont(monkeypatch):
    sent = []

    class Res:
        def __init__(self, cont, rows):
            self.status_code, self.headers = 200, {"content-type": "application/json", "tr_cont": cont}
            self._body = {"rt_cd": "0", "output2": rows}

        def json(self):
            return self._body

    replies = [Res("F", [1, 2]), Res("M", [3]), Res("D", [4])]

    def fake_get(url, headers, params, timeout):
        sent.append(headers["tr_cont"])
        return replies.pop(0)

    monkeypatch.setattr(kis.requests, "get", fake_get)
    client = kis.RestClient(kis.Credentials("k", "s"), "T", min_interval=0)
    pages = client.get_pages("/p", "TR", {})
    assert sent == ["", "N", "N"]
    assert [p["output2"] for p in pages] == [[1, 2], [3], [4]]
