"""장세 표시와 추격 주의 꼬리표 (handoff 20261208 5번). 표시와 순서만 — 발송 집합·점수·게이트 불변.

장세 = 그 런의 Step 0 유효 유니버스 전 종목 등락률(그 런이 쓰는 마지막 봉: 아침=전일, 저녁=당일)로
  turb = median(|change_pct|), dirn = median(change_pct)
  turb ≤ cut_low 잔잔 / ≤ cut_high 보통 / 초과 요동   (config regime.cut_low·cut_high)

경계 2.13 / 2.73 은 **잠정값**(2026-12-08 결정): 유니버스 전체 turb(fdr_close_snapshot 연속 종가,
10/27~12/7 29일)의 3분위 경계다. 유니버스 자료가 60일 쌓이면 이 계열로 장세를 나눠 검정을 다시 하고 정한다.

꼬리표 근거는 **미확정**이다. 12/8 전달문 5번 근거 표(요동 장세에서 '당일 +5% 이상' −3.24%p,
'이격 105 초과' −1.90%p 열세)는 pool_history 표본으로 장세를 나눴는데, pool_history 는 run_type 이 없고
PK 가 (scan_date, ticker, stage)라 같은 날짜 안에 아침 런(전일 봉)과 저녁 런(당일 봉) 행이 섞인다
(12/8 실측: 당일 봉 59%·전일 봉 32%). 그래서 그 장세 구분은 이 모듈의 값(런이 쓴 봉 하나·전 종목)과
계열이 다르고(같은 구간 19/29일) 근거 표도 다시 내야 한다. 그때까지 꼬리표는 regime_tags 에 **기록만**
하고(요동 런마다), 메시지 표시·순서 변경은 regime.tag_enabled(기본 false)를 켤 때만 한다.
헤더의 장세 한 줄은 표시한다 — 사실 기술이고 순서를 바꾸지 않는다.

turb_5d 는 봉 날짜 기준 최근 5개(이번 포함) turb 평균이다. 아침 런과 전날 저녁 런은 같은 봉을 보므로
런이 아니라 봉 날짜로 센다. 5개가 안 되면 있는 만큼의 평균과 개수를 같이 둔다.

change_pct 는 스캐너가 쓰는 FDR 계열이다 — 9/14 이후 통합가(UN) 혼합(CLAUDE.md 함정 5).
"""
from __future__ import annotations

import math
import sqlite3
from collections import Counter
from statistics import median

DEFAULTS = {"enabled": True, "tag_enabled": False, "cut_low": 2.13, "cut_high": 2.73,
            "chase_change_pct": 5.0, "chase_disparity": 105.0}
TAG = "추격주의"

SCHEMA = """
CREATE TABLE IF NOT EXISTS market_regime (
    scan_date  TEXT NOT NULL,
    run_type   TEXT NOT NULL,
    turb       REAL,              -- 전 종목 |등락률| 중앙값(%)
    dirn       REAL,              -- 전 종목 등락률 중앙값(%)
    turb_5d    REAL,              -- 봉 날짜 기준 최근 5개 turb 평균
    regime     TEXT,              -- 잔잔 | 보통 | 요동
    created_at TEXT,
    bar_date   TEXT,              -- 이 런이 쓴 봉(최빈값)
    n_universe INTEGER,           -- 계산에 쓴 종목 수
    n_5d       INTEGER,           -- turb_5d 에 들어간 봉 수
    PRIMARY KEY (scan_date, run_type)
);
CREATE TABLE IF NOT EXISTS regime_tags (
    scan_date TEXT NOT NULL,
    run_type  TEXT NOT NULL,
    ticker    TEXT NOT NULL,
    tag       TEXT NOT NULL,
    PRIMARY KEY (scan_date, run_type, ticker, tag)
);
"""


def cfg_of(cfg: dict) -> dict:
    return {**DEFAULTS, **((cfg or {}).get("regime", {}) or {})}


def classify(turb, cut_low, cut_high):
    if turb is None:
        return None
    return "잔잔" if turb <= cut_low else "보통" if turb <= cut_high else "요동"


def _finite(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def compute(precomputed: dict) -> dict | None:
    """{turb, dirn, bar_date, n}. 유효 등락률이 하나도 없으면 None."""
    ch = [c for c in (_finite(p.get("change_pct")) for p in precomputed.values()) if c is not None]
    if not ch:
        return None
    bars = Counter(p.get("bar_date") for p in precomputed.values() if p.get("bar_date"))
    return {"turb": round(median(abs(c) for c in ch), 3), "dirn": round(median(ch), 3),
            "bar_date": bars.most_common(1)[0][0] if bars else None, "n": len(ch)}


def turb_5d(con, bar_date, turb, scan_date, run_type):
    """봉 날짜 기준 최근 5개 turb 평균(이번 포함). (평균, 개수).

    run_type='backfill' 행(tools/backfill_market_regime.py, fdr_close_snapshot 소급)도 봉 하나로 센다.
    같은 봉 날짜에 실전 행과 backfill 행이 둘 다 있으면 실전 행만 쓴다 — 한 봉을 두 번 세지 않는다."""
    prev = []
    try:
        rows = con.execute("SELECT bar_date, turb FROM market_regime WHERE bar_date < ? AND turb IS NOT NULL "
                           "AND NOT (scan_date=? AND run_type=?) "
                           "ORDER BY bar_date DESC, (run_type = 'backfill') ASC, created_at DESC",
                           (bar_date or "", scan_date, run_type)).fetchall()
    except sqlite3.OperationalError:
        rows = []
    seen = set()
    for d, t in rows:                       # 봉 날짜마다 가장 최근에 쓴 값 하나
        if d in seen:
            continue
        seen.add(d)
        prev.append(t)
        if len(prev) == 4:
            break
    vals = [turb, *prev]
    return round(sum(vals) / len(vals), 3), len(vals)


def build(precomputed, cfg, con=None, scan_date=None, run_type=None) -> dict | None:
    rc = cfg_of(cfg)
    if not rc["enabled"]:
        return None
    base = compute(precomputed)
    if base is None:
        return None
    t5, n5 = (turb_5d(con, base["bar_date"], base["turb"], scan_date, run_type) if con is not None
              else (base["turb"], 1))
    return {**base, "turb_5d": t5, "n_5d": n5,
            "regime": classify(base["turb"], rc["cut_low"], rc["cut_high"]),
            "tag_enabled": bool(rc["tag_enabled"]),
            "chase_change_pct": float(rc["chase_change_pct"]), "chase_disparity": float(rc["chase_disparity"])}


def is_chase(r, reg) -> bool:
    ch, dp = _finite(r.get("change_pct")), _finite(r.get("disparity"))
    return (ch is not None and ch >= reg["chase_change_pct"]) or (dp is not None and dp > reg["chase_disparity"])


def chase_list(to_send: list, reg: dict | None) -> list:
    """요동 판정 런의 추격주의 대상 종목 코드(기록용). 표시 여부와 무관하다."""
    if not reg or reg.get("regime") != "요동":
        return []
    return [r["ticker"] for r in to_send if is_chase(r, reg)]


def apply_tags(to_send: list, reg: dict | None) -> list:
    """tag_enabled 일 때만: 추격주의 종목에 표시하고 꼬리표 없는 종목 뒤로 보낸다.
    묶음 안의 순서는 들어온 순서(순매수 일수순) 그대로 — 안정 분할. 표시한 종목 코드 목록을 돌려준다."""
    if not reg or not reg.get("tag_enabled"):
        return []
    codes = set(chase_list(to_send, reg))
    if not codes:
        return []
    for r in to_send:
        if r["ticker"] in codes:
            r["chase_tag"] = True
    to_send[:] = [r for r in to_send if not r.get("chase_tag")] + [r for r in to_send if r.get("chase_tag")]
    return [r["ticker"] for r in to_send if r.get("chase_tag")]


def header_line(reg: dict | None) -> str:
    if not reg or reg.get("regime") is None:
        return ""
    avg = (f"5일 평균 {reg['turb_5d']:.1f}%" if reg.get("n_5d", 0) >= 5
           else f"{reg.get('n_5d', 1)}일 평균 {reg['turb_5d']:.1f}%")
    return f"장세: {reg['regime']} (전 종목 등락폭 중앙 {reg['turb']:.1f}%, {avg})"


def save(con, reg, scan_date, run_type, tagged, now):
    con.executescript(SCHEMA)
    con.execute("INSERT OR REPLACE INTO market_regime VALUES (?,?,?,?,?,?,?,?,?,?)",
                (scan_date, run_type, reg["turb"], reg["dirn"], reg["turb_5d"], reg["regime"], now,
                 reg["bar_date"], reg["n"], reg["n_5d"]))
    con.execute("DELETE FROM regime_tags WHERE scan_date=? AND run_type=?", (scan_date, run_type))
    con.executemany("INSERT INTO regime_tags VALUES (?,?,?,?)", [(scan_date, run_type, t, TAG) for t in tagged])
