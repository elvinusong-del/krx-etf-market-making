import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # krx/ lives at the repo root

from krx import kis, spread_survey as sv

KST = kis.KST


def test_universe_groups():
    assert len(sv.ETFS) == len(sv.LIQUID) + len(sv.WIDE) == 40


def test_next_start():
    sun = datetime(2026, 12, 27, 12, 0, tzinfo=KST)
    assert sv.next_start(sun) == datetime(2026, 12, 28, 9, 5, tzinfo=KST)
    mid = datetime(2026, 12, 28, 11, 0, tzinfo=KST)
    assert sv.next_start(mid) == mid
    late = datetime(2026, 12, 28, 15, 19, tzinfo=KST)
    assert sv.next_start(late) == datetime(2026, 12, 29, 9, 5, tzinfo=KST)


class FakeClient:
    def __init__(self, bad=()):
        self.bad, self.calls = bad, 0

    def get(self, path, tr_id, params):
        self.calls += 1
        if params["FID_INPUT_ISCD"] in self.bad:
            raise kis.KisError("boom")
        return {"output1": {"bidp1": "11995", "askp1": "12005", "bidp_rsqn1": "100", "askp_rsqn1": "300"}}


def test_poll_skips_failures_and_stops_when_all_fail():
    etfs = dict(list(sv.ETFS.items())[:10])
    assert len(sv.poll(FakeClient(bad={"069500"}), etfs)) == 9
    down = FakeClient(bad=set(etfs))
    assert sv.poll(down, etfs) == [] and down.calls == sv.MAX_FAILURES


def test_report(tmp_path):
    rows = ["kst,code,bid,ask,bid_qty,ask_qty",
            "t,354500,11995,12005,100,300",  # 2 ticks
            "t,354500,11990,12010,100,300",  # 4 ticks
            "t,354500,0,12005,0,300",  # one-sided: ignored
            "t,069500,81495,81500,10,10"]
    (tmp_path / "quotes.csv").write_text("\n".join(rows), encoding="utf-8")
    (tmp_path / "volume.json").write_text(json.dumps({"354500": 100_000}), encoding="utf-8")
    ace, kodex = sv.report(tmp_path)
    assert (ace["code"], ace["samples"], ace["spread_ticks"], ace["share_3ticks"]) == ("354500", 2, 3.0, 0.5)
    assert ace["spread_bp"] == 12.5 and ace["after_fee_bp"] == 9.57
    assert ace["best_level_mkrw"] == 2.4 and ace["traded_bkrw"] == 1.2
    assert kodex["after_fee_bp"] < 0 and kodex["traded_bkrw"] == ""
    assert (tmp_path / "summary.csv").exists()
