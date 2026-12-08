"""대형주 강세 구간 기록 — largecap_zone (handoff 20261208 4번). 기록만 한다.

대상: cap_tier == large 이고 Step 2 에서 disp_upper(이격 상한 초과)로 걸러진 종목 **전부**(표본 아님).
텔레그램·필터·점수·발송 목록·sent_history 는 건드리지 않는다.

alpharadar.py 를 고치지 않는다. 본 런이 data/cache 에 남긴 universe_{date}.pkl(precomputed)·
pool_a_{date}.pkl 을 읽어 Step 2 의 순수 판정 함수 _step2_decision 을 같은 입력으로 다시 돌린다.
재실행이라 두 가지를 스스로 검사한다.
  - 신선도: 두 pkl 이 이번 런에서 쓰인 것인지(수정 시각 ≥ RUN_T0). 아니면 기록을 건너뛰고 경고.
  - 자기 대조: 같은 런이 쓴 pool_history(filtered·disp_upper·large) 표본이 재실행 결과에 들어 있는지.
    pool_history 는 run_type 이 없고 PK 가 (scan_date, ticker, stage)라 저녁 런 때는 아침 런 행이
    남아 있다. 그래서 (1) 재실행 모집단으로 sample_pool 을 다시 뽑은 기대 표본이 실제 행에 있고
    pool_total 이 재실행 모집단 크기와 같은지, (2) 실제 행 중 이번 런 것(pool_total 일치)이 재실행
    결과에 들어 있는지 본다. 어긋나면 경고한다(기록은 한다 — 판정 함수는 같으므로).

value(거래대금)는 KIS J 확정 봉(daily_ohlc_j.value, is_final=1, kis_j)에서 나중에 채운다.
기록 시점에는 null — 아침 런의 전일 봉은 다음 달력일 09:00 전이면 아직 확정이 아니다(CLAUDE.md 함정 5).
daily_ohlc.py 가 value 가 빈 행의 종목을 수집 대상(lc)에 넣고, --step fill 이 확정값으로 채운다.

  python largecap_zone.py --step record --date 20261208 --run-type am   (본 런 직후)
  python largecap_zone.py --step fill                                    (Daily OHLC 뒤)
"""
from __future__ import annotations

import argparse
import os
import pickle
import sqlite3
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

ENV_ALLOW_LIVE = "LARGECAP_ZONE_ALLOW_LIVE_DB"
TABLE = "largecap_zone"
FALLBACK_MAX_AGE_MIN = 180        # RUN_T0 가 없을 때(로컬) 허용하는 pkl 나이

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    scan_date    TEXT NOT NULL,
    run_type     TEXT NOT NULL,
    ticker       TEXT NOT NULL,
    name         TEXT,
    disparity    REAL,
    change_pct   REAL,
    net_buy_days INTEGER,          -- None = KIS 수급 조회 실패(결측), 0 과 다르다
    value        REAL,             -- 거래대금(원), KIS J 확정 봉. 확정 전 null
    bar_date     TEXT,             -- 이 런이 쓴 봉(아침=전일, 저녁=당일). value 를 찾는 키
    created_at   TEXT,
    PRIMARY KEY (scan_date, run_type, ticker)
);
"""


def log(msg, level="info"):
    pre = {"warning": "::warning::", "error": "::error::"}.get(level, "")
    print(f"{pre}[largecap_zone] {msg}", flush=True)


def ensure_schema(con):
    con.executescript(SCHEMA)


def _cfg(cfg):
    return (cfg.get("largecap_zone", {}) or {})


# ── 선정 ─────────────────────────────────────────────────────────────────────

def replay_step2(ar, pool_a, precomputed, fcfg):
    """run_step2 와 같은 입력·같은 함수로 사유를 다시 낸다. {ticker: (reason, tier)}."""
    out = {}
    for ticker in pool_a:
        p = precomputed.get(ticker, {})          # run_step2 와 같은 기본값
        mktcap = p.get("market_cap", 0)
        reason, _ = ar._step2_decision({**p, "market_cap": mktcap}, fcfg)
        out[ticker] = (reason, p.get("cap_tier", "large"))
    return out


def select(decisions):
    """대형 + disp_upper 전부."""
    return sorted(t for t, (r, tier) in decisions.items() if r == "disp_upper" and tier == "large")


def self_check(ar, con, cfg, scan_date, decisions, chosen):
    """pool_history 와 대조. 경고 목록을 돌려준다(빈 목록 = 일치)."""
    cs = cfg.get("control_sample", {}) or {}
    if not cs.get("enabled", True):
        return []
    try:
        rows = con.execute("SELECT ticker, pool_total FROM pool_history WHERE scan_date=? AND stage='filtered' "
                           "AND reason='disp_upper' AND cap_tier='large'", (scan_date,)).fetchall()
    except sqlite3.OperationalError:
        return ["pool_history 없음 — 대조 생략"]
    all_upper = sorted(t for t, (r, _) in decisions.items() if r == "disp_upper")
    total = len(all_upper)
    picked = ar.sample_pool(all_upper, {}, scan_date, "filtered", "disp_upper", cs.get("per_reason", 40), total)
    exp_large = {r["ticker"] for r in picked if decisions[r["ticker"]][1] == "large"}
    actual = {str(t).zfill(6): pt for t, pt in rows}
    warns = []
    miss = sorted(exp_large - set(actual))
    if miss:
        warns.append(f"기대 표본이 pool_history 에 없다 {len(miss)}건: {miss[:10]}")
    bad_total = sorted(t for t in exp_large & set(actual) if actual[t] != total)
    if bad_total:
        warns.append(f"pool_total 불일치(재실행 disp_upper 모집단 {total}) {len(bad_total)}건: "
                     f"{[(t, actual[t]) for t in bad_total[:5]]}")
    this_run = {t for t, pt in actual.items() if pt == total}
    extra = sorted(this_run - set(chosen))
    if extra:
        warns.append(f"이번 런 pool_history(대형·disp_upper)가 재실행 결과에 없다 {len(extra)}건: {extra[:10]}")
    return warns


# ── 신선도 ───────────────────────────────────────────────────────────────────

def stale_files(paths, since=None, now=None):
    """이번 런에서 쓰이지 않은 파일 목록. since(epoch) 가 없으면 FALLBACK_MAX_AGE_MIN 으로 본다."""
    now = now or time.time()
    bad = []
    for p in paths:
        if not p.exists():
            bad.append(f"{p.name}(없음)")
            continue
        m = p.stat().st_mtime
        if (since is not None and m < since) or (since is None and now - m > FALLBACK_MAX_AGE_MIN * 60):
            bad.append(f"{p.name}(수정 {datetime.fromtimestamp(m):%m-%d %H:%M})")
    return bad


# ── 단계 ─────────────────────────────────────────────────────────────────────

def record(ar, db, scan_date, run_type, cfg, cache_dir, since=None):
    if not _cfg(cfg).get("enabled", True):
        log("largecap_zone.enabled=false — 기록하지 않는다")
        return None
    files = [Path(cache_dir) / f"universe_{scan_date}.pkl", Path(cache_dir) / f"pool_a_{scan_date}.pkl"]
    if not any(p.exists() for p in files):     # 휴장·회차 가드로 스캔이 돌지 않은 런 — 경고할 일 아님
        log(f"{scan_date} 스캔 산출물 없음(휴장·가드 추정) — 기록 생략")
        return None
    bad = stale_files(files, since)
    if bad:
        log(f"이번 런 파일이 아니다 — 기록 건너뜀: {', '.join(bad)}", "warning")
        return None
    with open(files[0], "rb") as f:
        precomputed = pickle.load(f)
    with open(files[1], "rb") as f:
        pool_a = pickle.load(f)
    decisions = replay_step2(ar, pool_a, precomputed, cfg["filter"])
    chosen = select(decisions)
    now = datetime.now(ar.KST).strftime("%Y-%m-%d %H:%M:%S")
    con = sqlite3.connect(db)
    try:
        ensure_schema(con)
        warns = self_check(ar, con, cfg, scan_date, decisions, chosen)
        con.execute(f"DELETE FROM {TABLE} WHERE scan_date=? AND run_type=?", (scan_date, run_type))
        for t in chosen:
            p = precomputed.get(t, {})
            con.execute(f"INSERT INTO {TABLE} VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (scan_date, run_type, t, p.get("name"), p.get("disparity"), p.get("change_pct"),
                         p.get("net_buy_days"), None, p.get("bar_date"), now))
        con.commit()
    finally:
        con.close()
    n_upper = sum(1 for r, _ in decisions.values() if r == "disp_upper")
    log(f"{scan_date} {run_type} · POOL_A {len(pool_a)} · disp_upper {n_upper} · 대형 기록 {len(chosen)}")
    for w in warns:
        log(f"자기 대조 불일치 — {w}", "warning")
    return {"chosen": chosen, "warns": warns}


def fill(db, cfg, now=None):
    """value 가 빈 행을 daily_ohlc_j 확정 봉으로 채운다. 수집 창 밖이라 영영 못 채울 행은 경고."""
    now = now or datetime.now()
    con = sqlite3.connect(db)
    try:
        ensure_schema(con)
        try:
            cur = con.execute(f"""
                UPDATE {TABLE} SET value = (
                    SELECT j.value FROM daily_ohlc_j j
                    WHERE j.ticker = {TABLE}.ticker AND j.date = {TABLE}.bar_date
                      AND j.is_final = 1 AND j.price_src = 'kis_j' AND j.value IS NOT NULL)
                WHERE value IS NULL AND EXISTS (
                    SELECT 1 FROM daily_ohlc_j j
                    WHERE j.ticker = {TABLE}.ticker AND j.date = {TABLE}.bar_date
                      AND j.is_final = 1 AND j.price_src = 'kis_j' AND j.value IS NOT NULL)""")
            filled = cur.rowcount
        except sqlite3.OperationalError as e:
            log(f"daily_ohlc_j 없음 — 채우기 생략 ({e})", "warning")
            return None
        days = int((cfg.get("daily_ohlc", {}) or {}).get("fetch_days", 14))
        lo = (now - timedelta(days=days)).strftime("%Y%m%d")
        pending = con.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE value IS NULL AND bar_date>=?", (lo,)).fetchone()[0]
        lost = con.execute(f"SELECT COUNT(*), GROUP_CONCAT(ticker||'@'||bar_date) FROM {TABLE} "
                           f"WHERE value IS NULL AND (bar_date<? OR bar_date IS NULL)", (lo,)).fetchone()
        con.commit()
    finally:
        con.close()
    log(f"value 채움 {filled}건 · 대기 {pending}건(확정 전)")
    if lost[0]:
        log(f"수집 창({days}일) 밖이라 value 를 영영 못 채우는 행 {lost[0]}건: {(lost[1] or '')[:200]}", "warning")
    return {"filled": filled, "pending": pending, "lost": lost[0]}


def main(argv=None):
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--step", choices=["record", "fill"], required=True)
    ap.add_argument("--db", default=None, help="쓸 DB. 로컬은 사본 필수.")
    ap.add_argument("--date", default=None)
    ap.add_argument("--run-type", default=None, choices=["am", "pm"])
    ap.add_argument("--cache-dir", default="data/cache")
    ap.add_argument("--since", type=float, default=None,
                    help="이 시각(epoch) 이후에 쓰인 pkl 만 이번 런으로 본다. 기본: 환경변수 RUN_T0")
    a = ap.parse_args(argv)
    try:
        import alpharadar as ar
        if a.db:
            db = Path(a.db)
        elif os.getenv(ENV_ALLOW_LIVE) == "1":
            db = ar.DB_PATH
        else:
            print(f"실전 DB 에 쓰지 않는다 — --db <사본> 을 주거나 {ENV_ALLOW_LIVE}=1(Actions)")
            return 0
        cfg = ar.load_config()
        if a.step == "record":
            since = a.since if a.since is not None else (float(os.environ["RUN_T0"]) if os.getenv("RUN_T0") else None)
            record(ar, db, (a.date or ar.today_kst()).replace("-", ""), a.run_type or ar.run_type_kst(),
                   cfg, a.cache_dir, since)
        else:
            fill(db, cfg)
    except Exception as e:                   # 기록 실패는 스캔·발송과 무관 — 남기고 0 으로 끝낸다
        log(f"실패 — 스캔·발송 영향 없음: {type(e).__name__}: {e}", "warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
