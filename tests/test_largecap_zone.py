"""largecap_zone — 대형·disp_upper 전수 선정, 스위치, 신선도, 자기 대조, value 채움, 수집 대상·추적·피드 연결."""
import os
import pickle
import sqlite3
import time
from datetime import datetime

import pytest

import alpharadar as ar
import briefing_feed as bf
import daily_ohlc
import largecap_zone as lz
import track_outcomes

SD, RT = "20261208", "am"
CFG = {"filter": {"max_disparity_large": 110, "max_disparity_mid": 115, "max_disparity_small": 120,
                  "min_disparity": 93, "require_ma_trend": True, "max_rsi": 70,
                  "min_turnover_ratio": 0.01, "min_turnover_amount": 2_000_000_000,
                  "exclude_overheat": {"enabled": True}},
       "control_sample": {"enabled": True, "per_reason": 40}}


def stock(tier, disp, **kw):
    p = {"name": "N", "cap_tier": tier, "disparity": disp, "ma20": 100, "ma120": 90, "rsi": 60,
         "market_cap": 10e12, "vol_5d_avg": 1e6, "current_price": 10_000, "change_pct": 1.5,
         "net_buy_days": 3, "bar_date": "20261207", "ret_5d": 0.05, "ret_20d": 0.1, "w52_proximity": 0.9}
    p.update(kw)
    return p


@pytest.fixture
def env(tmp_path):
    pre = {f"L{i:05d}": stock("large", 112 + i * 0.1) for i in range(45)}        # 대형 disp_upper 45 — 표본 상한 40 초과
    pre.update({"M00001": stock("mid", 118), "S00001": stock("small", 125),      # 중·소형 disp_upper — 넣지 않는다
                "L90001": stock("large", 105),                                    # 대형 통과
                "L90002": stock("large", 115, ret_5d=0.30),                       # 대형이지만 과열 먼저 → 아님
                "L90003": stock("large", 111, net_buy_days=None),                 # 수급 결측은 None 그대로
                "X00001": stock("large", 130)})                                   # POOL_A 밖 — 판정 대상 아님
    pool_a = {t: {} for t in pre if t != "X00001"}
    cache = tmp_path / "cache"
    cache.mkdir()
    for name, obj in [(f"universe_{SD}.pkl", pre), (f"pool_a_{SD}.pkl", pool_a)]:
        with open(cache / name, "wb") as f:
            pickle.dump(obj, f)
    db = tmp_path / "t.db"
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE pool_history (scan_date, ticker, stage, reason, name, sector, cap_tier, change_pct, "
                  "vol_slope, hype_slope, rsi, disparity, net_buy_days, pool_total)")
    # 본 런이 했을 일을 그대로 재현해 pool_history 를 쓴다
    dec = lz.replay_step2(ar, pool_a, pre, CFG["filter"])
    upper = [t for t, (r, _) in dec.items() if r == "disp_upper"]
    rows = ar.sample_pool(upper, pre, SD, "filtered", "disp_upper", 40, len(upper))
    with sqlite3.connect(db) as c:
        c.executemany("INSERT INTO pool_history VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      [(SD, r["ticker"], r["stage"], r["reason"], r["name"], r["sector"], r["cap_tier"],
                        r["change_pct"], r["vol_slope"], r["hype_slope"], r["rsi"], r["disparity"],
                        r["net_buy_days"], r["pool_total"]) for r in rows])
    return db, cache, time.time() - 60


def lz_rows(db):
    with sqlite3.connect(db) as c:
        c.row_factory = sqlite3.Row
        return {r["ticker"]: dict(r) for r in c.execute("SELECT * FROM largecap_zone")}


def test_records_every_large_disp_upper_not_a_sample(env, capsys):
    db, cache, t0 = env
    res = lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    got = lz_rows(db)
    assert set(got) == {f"L{i:05d}" for i in range(45)} | {"L90003"}, "대형·disp_upper 전부(46), 표본 40 아님"
    assert got["L90003"]["net_buy_days"] is None, "결측은 0 이 아니다"
    assert all(r["value"] is None and r["bar_date"] == "20261207" for r in got.values())
    assert res["warns"] == [], "본 런과 같은 판정이면 자기 대조 일치"
    lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    assert len(lz_rows(db)) == 46, "재실행해도 같은 회차는 덮어쓴다"


def test_switch_off_leaves_db_untouched(env):
    db, cache, t0 = env
    before = db.read_bytes()
    assert lz.record(ar, db, SD, RT, {**CFG, "largecap_zone": {"enabled": False}}, cache, since=t0) is None
    assert db.read_bytes() == before


def test_stale_pkl_skips_and_warns(env, capsys):
    db, cache, t0 = env
    before = db.read_bytes()
    old = t0 - 3600
    os.utime(cache / f"pool_a_{SD}.pkl", (old, old))
    assert lz.record(ar, db, SD, RT, CFG, cache, since=t0) is None
    assert "::warning::" in capsys.readouterr().out and db.read_bytes() == before


def test_no_scan_outputs_is_quiet_skip(env, capsys, tmp_path):
    db, _, t0 = env
    empty = tmp_path / "empty"
    empty.mkdir()
    assert lz.record(ar, db, SD, RT, CFG, empty, since=t0) is None
    assert "::warning::" not in capsys.readouterr().out


def test_self_check_flags_pool_history_row_missing_from_replay(env, capsys):
    db, cache, t0 = env
    with sqlite3.connect(db) as c:
        total = c.execute("SELECT MAX(pool_total) FROM pool_history").fetchone()[0]
        c.execute("INSERT INTO pool_history (scan_date, ticker, stage, reason, cap_tier, pool_total) "
                  "VALUES (?,?,?,?,?,?)", (SD, "L77777", "filtered", "disp_upper", "large", total))   # 이번 런 행인데 재실행엔 없음
        c.execute("INSERT INTO pool_history (scan_date, ticker, stage, reason, cap_tier, pool_total) "
                  "VALUES (?,?,?,?,?,?)", (SD, "L88888", "filtered", "disp_upper", "large", 3))       # 아침 런 잔여 — 경고 아님
    res = lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    assert len(res["warns"]) == 1 and "L77777" in res["warns"][0] and "L88888" not in res["warns"][0]
    assert "자기 대조 불일치" in capsys.readouterr().out


def test_self_check_flags_population_mismatch(env):
    db, cache, t0 = env
    with sqlite3.connect(db) as c:
        c.execute("UPDATE pool_history SET pool_total = pool_total + 1")
    res = lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    assert any("pool_total 불일치" in w for w in res["warns"])


def ohlc(db, rows):
    with sqlite3.connect(db) as c:
        daily_ohlc.ensure_schema(c)
        c.executemany("INSERT INTO daily_ohlc_j (ticker, date, close, value, price_src, is_final, as_of) "
                      "VALUES (?,?,?,?,?,?,'x')",
                      rows)


def test_fill_uses_final_kis_j_only_and_warns_on_lost(env, capsys):
    db, cache, t0 = env
    lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    ohlc(db, [("L00000", "20261207", 1, 5e11, "kis_j", 1), ("L00001", "20261207", 1, 6e11, "kis_j", 0),
              ("L00002", "20261207", 1, 7e11, "fdr", 0)])
    with sqlite3.connect(db) as c:
        c.execute("UPDATE largecap_zone SET bar_date='20261101' WHERE ticker='L00003'")   # 창 밖
    st = lz.fill(db, {"daily_ohlc": {"fetch_days": 14}}, now=datetime(2026, 12, 8, 10))
    got = lz_rows(db)
    assert got["L00000"]["value"] == 5e11
    assert got["L00001"]["value"] is None and got["L00002"]["value"] is None, "미확정·FDR 은 쓰지 않는다"
    assert st["filled"] == 1 and st["lost"] == 1
    assert "영영" in capsys.readouterr().out


def test_daily_ohlc_targets_every_unfilled_row(env):
    db, cache, t0 = env
    lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    with sqlite3.connect(db) as c:
        daily_ohlc.ensure_schema(c)
        c.execute("UPDATE largecap_zone SET value=1 WHERE ticker='L00000'")
        now = datetime(2026, 12, 8, 10, tzinfo=ar.KST)
        sets = daily_ohlc.target_sets(c, {}, now)
        want = {r[0] for r in c.execute("SELECT ticker FROM largecap_zone WHERE value IS NULL")}
    assert sets["lc"] == want and len(want) == 45, "value 가 빈 행 종목은 하나도 빠지지 않는다"


def test_outcomes_track_lc_origin(env):
    db, cache, t0 = env
    lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE scan_results (scan_date, ticker)")
        lc = {t for t in track_outcomes._load_targets(c) if t[2] == "lc"}
    assert len(lc) == 46 and (SD, "L90003", "lc") in lc


def test_feed_sorts_by_value_else_disparity(env, tmp_path):
    db, cache, t0 = env
    lz.record(ar, db, SD, RT, CFG, cache, since=t0)
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE sent_history (ticker, send_date, grade, score, run_type)")
        c.execute("INSERT INTO sent_history VALUES ('L90001', ?, '참고', 50, ?)", (SD, RT))
        c.execute("CREATE TABLE scan_results (scan_date, run_type, ticker, name, cap_tier, created_at)")
        c.execute("UPDATE largecap_zone SET value = 1e12 WHERE ticker <> 'L00044'")
    feed = bf.run(db, tmp_path / "f.json", SD, RT, cfg={})
    lc = feed["largecap_zone"]
    assert feed["largecap_zone_sort"] == "disparity" and len(lc) == 46
    assert [r["disparity"] for r in lc] == sorted((r["disparity"] for r in lc), reverse=True), "하나라도 비면 이격 큰 순"
    with sqlite3.connect(db) as c:
        c.execute("UPDATE largecap_zone SET value = CAST(disparity * 1e10 AS REAL) * -1 + 2e12")   # 이격 작을수록 큼
    feed = bf.run(db, tmp_path / "f.json", SD, RT, cfg={})
    lc = feed["largecap_zone"]
    assert feed["largecap_zone_sort"] == "value"
    assert [r["value"] for r in lc] == sorted((r["value"] for r in lc), reverse=True)
    assert lc[0]["disparity"] < lc[-1]["disparity"], "value 순이면 이격 순과 달라진다"
