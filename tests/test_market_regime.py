"""market_regime — 경계 판정, 유니버스 계산, 봉 기준 5일 평균, 요동 날만 꼬리표·순서, 그 외 날 메시지 불변."""
import math
import re
import sqlite3

import pytest

import alpharadar as ar
import market_regime as mr
from tests.test_flow_missing import _res, tmp_db  # noqa: F401  (픽스처 재사용)

CFG = {"regime": {}}          # 기본값 사용


@pytest.mark.parametrize("turb,want", [(0.5, "잔잔"), (1.79, "잔잔"), (1.7901, "보통"), (2.21, "보통"),
                                       (2.2101, "요동"), (6.0, "요동"), (None, None)])
def test_classify_boundaries(turb, want):
    assert mr.classify(turb, 1.79, 2.21) == want


def test_compute_uses_all_finite_change_pct():
    pre = {"a": {"change_pct": -3.0, "bar_date": "20261207"}, "b": {"change_pct": 1.0, "bar_date": "20261207"},
           "c": {"change_pct": 2.0, "bar_date": "20261207"}, "d": {"change_pct": float("nan")},
           "e": {"change_pct": None}, "f": {"change_pct": 5.0, "bar_date": "20261204"}}
    got = mr.compute(pre)
    assert got == {"turb": 2.5, "dirn": 1.5, "bar_date": "20261207", "n": 4}
    assert mr.compute({"x": {"change_pct": None}}) is None


def test_turb_5d_counts_bar_dates_not_runs(tmp_path):
    con = sqlite3.connect(tmp_path / "t.db")
    con.executescript(mr.SCHEMA)
    rows = [("20261201", "pm", 1.0, "20261201"), ("20261202", "am", 1.0, "20261201"),   # 같은 봉 두 런 → 하나
            ("20261202", "pm", 2.0, "20261202"), ("20261203", "pm", 3.0, "20261203"),
            ("20261204", "pm", 4.0, "20261204"), ("20261130", "pm", 9.0, "20261130")]
    for i, (sd, rt, t, bd) in enumerate(rows):
        con.execute("INSERT INTO market_regime (scan_date, run_type, turb, bar_date, created_at) VALUES (?,?,?,?,?)",
                    (sd, rt, t, bd, f"2026-12-0{i} 00:00:00"))
    avg, n = mr.turb_5d(con, "20261207", 5.0, "20261208", "am")
    assert n == 5 and avg == pytest.approx((5 + 4 + 3 + 2 + 1) / 5), "11/30 은 6번째라 빠진다"
    avg1, n1 = mr.turb_5d(con, "20261201", 7.0, "20261201", "am")
    assert n1 == 2 and avg1 == pytest.approx((7 + 9) / 2), "더 이른 봉만, 모자라면 있는 만큼"


def test_turb_5d_prefers_live_row_over_backfill_on_same_bar(tmp_path):
    """같은 봉에 실전 행과 backfill 행이 둘 다 있으면 실전 값 하나만 센다(backfill 이 더 늦게 써졌어도)."""
    con = sqlite3.connect(tmp_path / "t.db")
    con.executescript(mr.SCHEMA)
    rows = [("20261210", "pm", 1.2, "20261210", "2026-12-11 09:34:59"),
            ("20261210", "backfill", 1.197, "20261210", "2026-12-14 12:00:00"),   # 같은 봉, 나중에 씀
            ("20261209", "backfill", 1.406, "20261209", "2026-12-14 12:00:00")]   # backfill 만 있는 봉
    for sd, rt, t, bd, ca in rows:
        con.execute("INSERT INTO market_regime (scan_date, run_type, turb, bar_date, created_at) VALUES (?,?,?,?,?)",
                    (sd, rt, t, bd, ca))
    avg, n = mr.turb_5d(con, "20261211", 2.288, "20261211", "pm")
    assert n == 3, "20261210 은 한 번만 센다"
    assert avg == pytest.approx(round((2.288 + 1.2 + 1.406) / 3, 3))


def reg(regime, **kw):
    base = {"turb": 3.3, "dirn": -0.4, "bar_date": "20261207", "n": 900, "turb_5d": 2.9, "n_5d": 5,
            "regime": regime, "tag_enabled": True, "chase_change_pct": 5.0, "chase_disparity": 105.0}
    base.update(kw)
    return base


def run4(results, capsys, monkeypatch, regime):
    monkeypatch.setattr(ar, "get_watch_history", lambda tickers, d: {})
    cfg = {"grade": {"min_display_score": 45}, "scoring": {}}
    ar.run_step4([dict(r) for r in results], cfg, date="20261208", dry_run=True, run_type="am", regime=regime)
    out = capsys.readouterr().out
    return re.sub(r"📅 [0-9: -]+", "📅 T", out)          # 시각은 매 호출 다르다


RESULTS = [_res("111111", 60, 50, net_buy_days=5, change_pct=6.0),                 # 급등 → 추격주의
           _res("222222", 55, 50, net_buy_days=4, disparity=106.0),                # 이격 → 추격주의
           _res("333333", 50, 50, net_buy_days=3),
           _res("444444", 70, 50, net_buy_days=2, change_pct=4.99, disparity=105.0),  # 경계 미달 → 아님
           _res("555555", 40, 50, net_buy_days=5)]                                 # 하한 미달 → 발송 안 됨


def order(out):
    blk = out[out.index("관찰 종목"):]
    return re.findall(r"\((\d{6})\)</b>", blk)


def test_volatile_tags_and_moves_back_keeping_inner_order(tmp_db, capsys, monkeypatch):
    out = run4(RESULTS, capsys, monkeypatch, reg("요동"))
    assert order(out) == ["333333", "444444", "111111", "222222"]
    assert out.count("⚠추격주의") == 2 + 1, "종목 둘 + 정렬 안내 한 번"
    assert "(⚠추격주의는 뒤로)" in out
    assert "장세: 요동 (전 종목 등락폭 중앙 3.3%, 5일 평균 2.9%)" in out
    base = run4(RESULTS, capsys, monkeypatch, None)
    assert set(order(out)) == set(order(base)), "발송 집합 불변"


@pytest.mark.parametrize("regime", ["잔잔", "보통"])
def test_non_volatile_message_identical_except_header_line(tmp_db, capsys, monkeypatch, regime):
    base = run4(RESULTS, capsys, monkeypatch, None)
    got = run4(RESULTS, capsys, monkeypatch, reg(regime))
    line = f"장세: {regime} (전 종목 등락폭 중앙 3.3%, 5일 평균 2.9%)\n"
    assert line in got and "⚠추격주의" not in got
    assert got.replace(line, "") == base


def test_defaults_are_provisional_cuts_and_tags_record_only():
    assert (mr.DEFAULTS["cut_low"], mr.DEFAULTS["cut_high"], mr.DEFAULTS["tag_enabled"]) == (2.13, 2.73, False)
    import yaml
    rc = mr.cfg_of(yaml.safe_load(open("config.yaml", encoding="utf-8")))
    assert (rc["cut_low"], rc["cut_high"], rc["tag_enabled"]) == (2.13, 2.73, False)
    assert mr.classify(2.13, 2.13, 2.73) == "잔잔" and mr.classify(2.74, 2.13, 2.73) == "요동"


def test_tag_off_volatile_message_identical_except_header(tmp_db, capsys, monkeypatch):
    base = run4(RESULTS, capsys, monkeypatch, None)
    got = run4(RESULTS, capsys, monkeypatch, reg("요동", tag_enabled=False))
    line = "장세: 요동 (전 종목 등락폭 중앙 3.3%, 5일 평균 2.9%)\n"
    assert line in got and "⚠추격주의" not in got
    assert got.replace(line, "") == base, "표시·순서 변경 없음"


def test_tag_off_still_records_chase_tickers(tmp_db, monkeypatch):
    """실발송 경로(dry_run=False)에서 꼬리표는 표시 없이 regime_tags 에만 남는다."""
    monkeypatch.setattr(ar, "get_watch_history", lambda tickers, d: {})
    sent = []
    class TG:
        def send_many(self, msgs):
            sent.extend(msgs)
            return [True] * len(msgs)
    monkeypatch.setattr(ar, "TelegramClient", TG)
    cfg = {"grade": {"min_display_score": 45}, "scoring": {}}
    ar.run_step4([dict(r) for r in RESULTS], cfg, date="20261208", dry_run=False, run_type="am",
                 regime=reg("요동", tag_enabled=False))
    assert not any("⚠추격주의" in m for m in sent)
    with sqlite3.connect(tmp_db) as c:
        tags = sorted(r[0] for r in c.execute("SELECT ticker FROM regime_tags WHERE tag='추격주의'"))
        assert c.execute("SELECT regime FROM market_regime").fetchone()[0] == "요동"
    assert tags == ["111111", "222222"]


def test_regime_disabled_builds_nothing():
    pre = {"a": {"change_pct": 9.0}}
    assert mr.build(pre, {"regime": {"enabled": False}}) is None
    assert mr.build(pre, CFG)["regime"] == "요동"


def test_header_marks_short_history():
    assert mr.header_line(reg("보통", n_5d=2, turb_5d=2.0)).endswith("2일 평균 2.0%)")
    assert mr.header_line(None) == ""


def test_save_writes_regime_and_tags(tmp_path):
    con = sqlite3.connect(tmp_path / "t.db")
    mr.save(con, reg("요동"), "20261208", "am", ["111111", "222222"], "2026-12-08 07:00:00")
    mr.save(con, reg("요동"), "20261208", "am", ["111111"], "2026-12-08 07:05:00")      # 재실행은 덮어쓴다
    assert con.execute("SELECT regime, turb, bar_date FROM market_regime").fetchall() == [("요동", 3.3, "20261207")]
    assert con.execute("SELECT ticker, tag FROM regime_tags").fetchall() == [("111111", "추격주의")]
