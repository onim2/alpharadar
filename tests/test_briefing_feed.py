"""briefing_feed — 창·경과일·수익(확정 봉만)·수급 일수(당일 제외)·스위치·실전 경로 보호."""
import json
import sqlite3

import pytest

import briefing_feed as bf

SD, RT = "20261208", "am"


@pytest.fixture
def db(tmp_path):
    p = tmp_path / "t.db"
    c = sqlite3.connect(p)
    c.execute("CREATE TABLE sent_history (ticker, send_date, grade, score, run_type)")
    c.execute("CREATE TABLE scan_results (scan_date, run_type, ticker, name, cap_tier, created_at)")
    c.execute("CREATE TABLE daily_ohlc_j (ticker, date, close, price_src, is_final)")
    c.execute("CREATE TABLE investor_flow (ticker, date, investor, ntby_qty, ntby_tr_pbmn)")
    days = ["20261127", "20261130", "20261201", "20261202", "20261203", "20261204", "20261207"]
    c.executemany("INSERT INTO daily_ohlc_j VALUES ('KOSPI',?,1,'kis_j',1)", [(d,) for d in days])
    sends = [("000001", "20261127", "pm"),                      # 창 밖(6거래일 전)
             ("000001", "20261203", "pm"), ("000001", "20261204", "am"), ("000001", "20261208", "am"),
             ("000002", "20261204", "pm"),                      # 오늘 목록에서 빠짐
             ("000003", "20261208", "am"),                      # 오늘 첫 발송
             ("000004", "20261208", "pm")]                      # 이번 회차(am) 뒤 — 넣지 않는다
    c.executemany("INSERT INTO sent_history VALUES (?,?,'참고',50,?)", sends)
    c.executemany("INSERT INTO scan_results VALUES (?,?,?,?,?,?)",
                  [("20261203", "pm", "000001", "옛이름", "small", "x"), (SD, RT, "000001", "새이름", "mid", "y"),
                   ("20261204", "pm", "000002", "둘", "large", "z")])
    c.executemany("INSERT INTO daily_ohlc_j VALUES (?,?,?,?,?)", [
        ("000001", "20261203", 1000, "kis_j", 1), ("000001", "20261204", 1100, "kis_j", 1),
        ("000001", "20261207", 1200, "kis_j", 1), ("000001", "20261208", 1300, "kis_j", 0),   # 미확정 최신 봉
        ("000002", "20261204", 500, "fdr", 0), ("000002", "20261207", 550, "fdr", 0)])        # FDR 은 안 쓴다
    flow = []
    def day(tk, d, o, f, use_pbmn=True):
        flow.extend([(tk, d, "orgn", o * 10, o if use_pbmn else None), (tk, d, "frgn", f * 10, f if use_pbmn else None),
                     (tk, d, "prsn", 0, 0)])
    day("000001", "20261201", 5, 5); day("000001", "20261202", -5, 1); day("000001", "20261203", 1, 1)
    day("000001", "20261204", 3, -1); day("000001", "20261207", -2, -2)
    day("000001", "20261208", 9, 9)                            # 당일 행 — 세지 않는다
    day("000002", "20261207", 1, 1, use_pbmn=False)            # 대금 없으면 수량
    c.executemany("INSERT INTO investor_flow VALUES (?,?,?,?,?)", flow)
    c.commit(); c.close()
    return p


def items(feed):
    return {i["ticker"]: i for i in feed["items"]}


def test_window_first_sent_days_since(db, tmp_path):
    feed = bf.run(db, tmp_path / "f.json", SD, RT, cfg={})
    it = items(feed)
    assert feed["as_of"] == "2026-12-08 am"
    assert feed["window"] == ["20261202", "20261203", "20261204", "20261207", "20261208"]
    assert set(it) == {"000001", "000002", "000003"}, "창 밖 발송·이번 회차 뒤 발송은 넣지 않는다"
    a = it["000001"]
    assert a["first_sent"] == "20261203" and a["days_since"] == 3
    assert a["sent_runs"] == ["1203pm", "1204am", "1208am"] and a["listed_today"] is True
    assert (a["name"], a["cap_tier"]) == ("새이름", "mid")
    assert it["000002"]["listed_today"] is False and it["000002"]["days_since"] == 2
    assert it["000003"]["days_since"] == 0


def test_ret_uses_final_kis_j_only(db, tmp_path):
    it = items(bf.run(db, tmp_path / "f.json", SD, RT, cfg={}))
    a = it["000001"]
    assert a["ret_since"] == 20.0 and a["ret_to"] == "20261207", "미확정 12/8 봉이 아니라 확정 12/7 봉"
    assert a["ret_final"] is False, "뒤에 미확정 봉이 있다"
    assert a["ret_src"] == "daily_ohlc_j"
    b = it["000002"]
    assert b["ret_since"] is None and b["ret_src"] is None and b["ret_final"] is None, "FDR 봉으로 대신하지 않는다"
    assert it["000003"]["ret_since"] is None, "첫 발송일 확정 봉이 없으면 null"


def test_flow_excludes_first_day_and_today(db, tmp_path):
    it = items(bf.run(db, tmp_path / "f.json", SD, RT, cfg={}))
    a = it["000001"]
    assert (a["flow_days_after"], a["flow_days_n"]) == (1, 2), "12/4(+2) 순매수, 12/7(−4) 아님, 12/8 당일 제외"
    assert a["net_buy_days_5"] == 3, "12/1~12/7 다섯 날 중 +10,−4(12/2),+2,+2,−4 → 3일"
    assert (it["000002"]["flow_days_after"], it["000002"]["flow_days_n"]) == (1, 1), "대금 없으면 수량"
    c = it["000003"]
    assert c["flow_days_after"] is None and c["flow_days_n"] is None and c["net_buy_days_5"] is None, "결측은 0 이 아니다"


def test_regime_and_tags_when_tables_exist(db, tmp_path):
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE market_regime (scan_date, run_type, regime)")
        c.execute("INSERT INTO market_regime VALUES (?,?,?)", (SD, RT, "요동"))
        c.execute("CREATE TABLE regime_tags (scan_date, run_type, ticker, tag)")
        c.execute("INSERT INTO regime_tags VALUES (?,?,?,?)", (SD, RT, "000001", "추격주의"))
    feed = bf.run(db, tmp_path / "f.json", SD, RT, cfg={})
    assert feed["regime"] == "요동" and items(feed)["000001"]["tags"] == ["추격주의"]
    assert items(feed)["000003"]["tags"] == []


def test_file_written_and_db_untouched(db, tmp_path):
    before = db.read_bytes()
    out = tmp_path / "sub" / "f.json"
    bf.run(db, out, SD, RT, cfg={})
    assert json.loads(out.read_text(encoding="utf-8"))["as_of"] == "2026-12-08 am"
    assert db.read_bytes() == before


def test_switch_off_writes_nothing(db, tmp_path):
    out = tmp_path / "f.json"
    assert bf.run(db, out, SD, RT, cfg={"briefing_feed": {"enabled": False}}) is None
    assert not out.exists()


def test_refuses_live_path_without_flag(db, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(bf.ENV_ALLOW_LIVE, raising=False)
    assert bf.main(["--db", str(db)]) == 0
    assert not (tmp_path / "data" / "briefing_feed.json").exists()


def test_slot_defaults_to_latest_sent_run(db, tmp_path):
    feed = bf.run(db, tmp_path / "f.json", cfg={})
    assert feed["as_of"] == "2026-12-08 pm" and "000004" in items(feed)
