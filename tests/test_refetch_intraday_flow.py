"""tools/refetch_intraday_flow.py — 장 마감 전 저장 행 찾기·정정 (2026-12-16)."""
import importlib.util
from pathlib import Path

import pytest

import alpharadar as ar
import stockcard_common as sc
import stockcard_flow as flow

_spec = importlib.util.spec_from_file_location(
    "refetch_intraday_flow", Path(__file__).resolve().parent.parent / "tools" / "refetch_intraday_flow.py")
rf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rf)


def _raw(date, clpr, frgn="100"):
    r = {"stck_bsop_date": date, "stck_clpr": clpr, "prdy_vrss": "0", "prdy_vrss_sign": "3"}
    for pre in flow.INVESTORS:
        for f in flow.FIELDS:
            r[f"{pre}_{f}"] = frgn
    return r


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DB_PATH", tmp_path / "t.db")
    sc.ensure_schema()
    with ar._conn() as con:
        ins = flow._UPSERT_DAILY
        con.execute(ins, ("034230", "20261211", 9710, 9730, -100, "5", "2026-12-11 09:51:22", "pm"))  # 장중
        con.execute(ins, ("034230", "20261210", 9800, 9830, 0, "3", "2026-12-11 09:51:22", "pm"))     # 다음 날 저장 — 정상
        con.execute(ins, ("181710", "20261201", None, 63400, 0, "3", "2026-12-01 05:53:46", "pm"))   # 개장 전
        con.execute(ins, ("950260", "20260921", None, 18470, 0, "3", "2026-09-21 08:43:08", "am"))   # 범위 밖
        con.execute(ins, ("005930", "20261216", None, 1, 0, "3", "2026-12-16 09:00:00", "am"))       # 오늘 — 제외
        con.execute(ins, ("000660", "20261211", 1, 1, 0, "3", "2026-12-11 15:30:00", "pm"))         # 마감 정각 — 정상
    return ar.DB_PATH


def test_찾기는_그날_장마감_전_저장_행만(db):
    with ar._conn() as con:
        got = [(t[0], t[1]) for t in rf.find(con, "20261216")]
    assert got == [("950260", "20260921"), ("181710", "20261201"), ("034230", "20261211")]


def test_정정은_그_날짜만_덮고_run_type은_유지(db, monkeypatch):
    raws = {"034230": [_raw("20261216", "9000"), _raw("20261211", "9570"), _raw("20261210", "1")],
            "181710": [_raw("20261201", "64600")],
            "950260": [_raw("20261105", "1")]}
    monkeypatch.setattr(flow, "fetch_investor_rows", lambda t: raws[t])
    monkeypatch.setattr(flow, "fdr_closes", lambda t, d: {"20261211": 9560})
    with ar._conn() as con:
        targets = rf.find(con, "20261216")
    s = rf.apply(targets, "2026-12-16 10:00:00")
    assert s["fixed"] == 2 and s["out_of_range"] == [("950260", "20260921")]
    with ar._conn() as con:
        d = {(r[0], r[1]): r[2:] for r in con.execute(
            "SELECT ticker, date, close_krx, base_price, as_of, run_type FROM investor_flow_daily")}
        nflow = con.execute("SELECT COUNT(*) FROM investor_flow WHERE ticker='034230' AND date='20261211'").fetchone()[0]
        left = rf.find(con, "20261216")
    assert d[("034230", "20261211")] == (9560, 9570, "2026-12-16 10:00:00", "pm")
    assert d[("034230", "20261210")][1] == 9830, "다른 날짜는 건드리지 않는다"
    assert ("034230", "20261216") not in d, "재조회 응답의 오늘 행은 싣지 않는다"
    assert nflow == 3
    assert [(t[0], t[1]) for t in left] == [("950260", "20260921")]


def test_기본은_실전DB를_거부한다(monkeypatch):
    monkeypatch.delenv(sc.ENV_ALLOW_LIVE, raising=False)
    with pytest.raises(SystemExit):
        rf.main([])
