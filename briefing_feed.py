"""장 전 브리핑용 3일 추적표 피드 — data/briefing_feed.json 을 쓴다(handoff 20261208 6번).

최근 5거래일 발송 종목마다 첫 발송 이후 경과·수익·수급을 한 줄로 묶는다. 텔레그램은 건드리지 않는다.
DB 는 읽기만 한다. 실전 DB 경로의 파일을 쓰는 것은 Actions(BRIEFING_FEED_ALLOW_LIVE=1) 뿐이고,
로컬은 --out 으로 다른 경로를 줘야 한다(추적 파일이 로컬 실행으로 바뀌어 새는 것을 막는다).

근거(12/8 검정, 발송분 11/5~, 표본 작음): 우위 대부분이 발송 후 첫 3일에 나고, D+3 시점에
'목록에서 빠짐 / 3일간 −5% 이하 / D+1~3 순매수 0일' 종목이 뒤처졌다. 그래서 listed_today·
ret_since·flow_days_after 를 싣는다.

필드 정의
  first_sent       창(최근 5거래일, 이번 회차 포함) 안의 첫 발송일
  days_since       first_sent 이후 이번 회차 날짜까지의 거래일 수(같은 날 = 0)
  listed_today     이번 회차(scan_date, run_type) 발송 목록에 있음
  sent_runs        창 안 발송 회차, "MMDDam"/"MMDDpm" 시간순
  ret_since        first_sent 정규장 종가(daily_ohlc_j kis_j·is_final=1) 대비 최근 확정 종가, %.
                   어느 한쪽이라도 확정 봉이 없으면 null(FDR·미확정 봉으로 대신하지 않는다)
  ret_to           ret_since 의 끝 봉 날짜
  ret_final        ret_since 가 그 종목의 가장 최근 봉까지 반영했는지(그 뒤에 미확정 봉이 있으면 false).
                   ret_since 가 null 이면 null
  flow_days_after  first_sent 다음 날부터 이번 회차 전날까지 외인+기관 합산 순매수 일수(investor_flow).
                   당일 행은 뺀다 — 스캐너 _get_investor_data 와 같은 규칙(두 런이 다른 창을 보지 않게)
  flow_days_n      위 구간에서 수급 자료가 있는 날 수. 자료가 하루도 없으면 둘 다 null
  net_buy_days_5   이번 회차 전날까지 최근 5거래일 중 외인+기관 합산 순매수 일수(비연속, 스캐너 정의)
  tags             regime_tags(5번) 의 꼬리표. 테이블이 없으면 []

largecap_zone(4번): 이번 회차 대형·disp_upper 전수. 정렬은 largecap_zone_sort 가 밝힌다 —
  "value"(거래대금 큰 순, 전부 확정됐을 때) 또는 "disparity"(하나라도 비면 이격 큰 순).
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import yaml

LIVE_DB = Path("data/scores_history.db")
LIVE_OUT = Path("data/briefing_feed.json")
ENV_ALLOW_LIVE = "BRIEFING_FEED_ALLOW_LIVE"
WINDOW = 5
INDEX_TICKERS = ("KOSPI", "KOSDAQ")


def load_config(path="config.yaml") -> dict:
    p = Path(path)
    if not p.exists():
        return {}
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def _has_table(con, name) -> bool:
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def resolve_slot(con, date=None, run_type=None):
    """이번 회차. 인자가 없으면 sent_history 의 최신 회차(am < pm)."""
    if date and run_type:
        return date.replace("-", ""), run_type
    r = con.execute("SELECT send_date, run_type FROM sent_history "
                    "ORDER BY send_date DESC, run_type DESC LIMIT 1").fetchone()
    return (r[0], r[1]) if r else (None, None)


def trading_days(con, upto: str) -> list[str]:
    """upto 까지의 거래일(오름차순). 지수 일봉 날짜 ∪ 발송일 ∪ upto.
    아침 런(장 전)은 당일 지수 봉이 아직 없으므로 upto 를 직접 넣는다."""
    days = {upto}
    if _has_table(con, "daily_ohlc_j"):
        q = ",".join("?" * len(INDEX_TICKERS))
        days |= {r[0] for r in con.execute(f"SELECT DISTINCT date FROM daily_ohlc_j WHERE ticker IN ({q}) "
                                           f"AND date<=?", (*INDEX_TICKERS, upto))}
    days |= {r[0] for r in con.execute("SELECT DISTINCT send_date FROM sent_history WHERE send_date<=?", (upto,))}
    return sorted(days)


def _final_closes(con, ticker):
    """[(date, close, is_final)] 오름차순, kis_j 만."""
    if not _has_table(con, "daily_ohlc_j"):
        return []
    return con.execute("SELECT date, close, is_final FROM daily_ohlc_j WHERE ticker=? AND price_src='kis_j' "
                       "ORDER BY date", (ticker,)).fetchall()


def ret_since(con, ticker, first_sent):
    bars = _final_closes(con, ticker)
    base = next((c for d, c, f in bars if d == first_sent and f == 1 and c), None)
    finals = [(d, c) for d, c, f in bars if f == 1 and d > first_sent and c]
    if base is None or not finals:
        return None, None, None
    d_end, c_end = finals[-1]
    latest = bars[-1][0]
    return round((c_end / base - 1) * 100, 2), d_end, d_end == latest


def _daily_net(con, ticker, lo_excl, hi_excl):
    """lo_excl < date < hi_excl 구간의 날짜별 외인+기관 순매수. 스캐너처럼 대금이 있으면 대금, 없으면 수량."""
    if not _has_table(con, "investor_flow"):
        return {}
    rows = con.execute("SELECT date, investor, ntby_tr_pbmn, ntby_qty FROM investor_flow "
                       "WHERE ticker=? AND investor IN ('orgn','frgn') AND date>? AND date<?",
                       (ticker, lo_excl, hi_excl)).fetchall()
    by = {}
    for d, inv, pbmn, qty in rows:
        by.setdefault(d, {})[inv] = (pbmn, qty)
    out = {}
    for d, v in by.items():
        if "orgn" not in v or "frgn" not in v:
            continue
        use_pbmn = v["orgn"][0] is not None and v["frgn"][0] is not None
        k = 0 if use_pbmn else 1
        a, b = v["orgn"][k], v["frgn"][k]
        if a is None or b is None:
            continue
        out[d] = a + b
    return out


def flow_after(con, ticker, first_sent, scan_date):
    net = _daily_net(con, ticker, first_sent, scan_date)
    if not net:
        return None, None
    return sum(1 for v in net.values() if v > 0), len(net)


def net_buy_days_5(con, ticker, scan_date):
    net = _daily_net(con, ticker, "00000000", scan_date)
    if not net:
        return None
    last = sorted(net)[-WINDOW:]
    return sum(1 for d in last if net[d] > 0)


def _latest_meta(con, ticker, upto):
    r = con.execute("SELECT name, cap_tier FROM scan_results WHERE ticker=? AND scan_date<=? "
                    "ORDER BY scan_date DESC, created_at DESC LIMIT 1", (ticker, upto)).fetchone()
    return (r[0], r[1]) if r else (None, None)


def build(con, scan_date, run_type) -> dict:
    days = trading_days(con, scan_date)
    window = days[-WINDOW:]
    lo = window[0]
    sends = con.execute("SELECT ticker, send_date, run_type FROM sent_history WHERE send_date>=? AND "
                        "(send_date<? OR (send_date=? AND run_type<=?)) ORDER BY send_date, run_type",
                        (lo, scan_date, scan_date, run_type)).fetchall()
    regime = None
    if _has_table(con, "market_regime"):
        r = con.execute("SELECT regime FROM market_regime WHERE scan_date=? AND run_type=?",
                        (scan_date, run_type)).fetchone()
        regime = r[0] if r else None
    tags_by = {}
    if _has_table(con, "regime_tags"):
        for tk, tag in con.execute("SELECT ticker, tag FROM regime_tags WHERE scan_date=? AND run_type=?",
                                   (scan_date, run_type)):
            tags_by.setdefault(tk, []).append(tag)
    runs_by = {}
    for tk, d, rt in sends:
        runs_by.setdefault(str(tk).zfill(6), []).append((d, rt))
    items = []
    for tk, runs in runs_by.items():
        first = runs[0][0]
        name, tier = _latest_meta(con, tk, scan_date)
        ret, ret_to, ret_final = ret_since(con, tk, first)
        fa, fn = flow_after(con, tk, first, scan_date)
        items.append({
            "ticker": tk, "name": name, "cap_tier": tier,
            "first_sent": first,
            "days_since": days.index(scan_date) - days.index(first) if first in days else None,
            "listed_today": (scan_date, run_type) in runs,
            "sent_runs": [f"{d[4:]}{rt}" for d, rt in runs],
            "ret_since": ret, "ret_to": ret_to,
            "ret_src": "daily_ohlc_j" if ret is not None else None,
            "ret_final": ret_final,
            "flow_days_after": fa, "flow_days_n": fn,
            "net_buy_days_5": net_buy_days_5(con, tk, scan_date),
            "tags": tags_by.get(tk, []),
        })
    items.sort(key=lambda x: (x["days_since"] if x["days_since"] is not None else 99, x["ticker"]))
    lc, lc_sort = largecap_zone(con, scan_date, run_type)
    return {"as_of": f"{scan_date[:4]}-{scan_date[4:6]}-{scan_date[6:]} {run_type}",
            "generated_at": datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S%z"),
            "window": window, "regime": regime, "items": items,
            "largecap_zone": lc, "largecap_zone_sort": lc_sort}


def largecap_zone(con, scan_date, run_type):
    """이번 회차 대형주 강세 구간(4번). 거래대금 큰 순 — 하나라도 value 가 비면(확정 봉 전) 전체를
    이격 큰 순으로 대신 정렬한다. 섞어 정렬하면 순서의 뜻이 두 가지가 되므로 한 기준으로만 세운다.
    반환: (행 목록, "value" | "disparity" | None)."""
    if not _has_table(con, "largecap_zone"):
        return [], None
    cols = ("ticker", "name", "disparity", "change_pct", "net_buy_days", "value", "bar_date")
    rows = [dict(zip(cols, r)) for r in con.execute(
        f"SELECT {', '.join(cols)} FROM largecap_zone WHERE scan_date=? AND run_type=?", (scan_date, run_type))]
    if not rows:
        return [], None
    if all(r["value"] is not None for r in rows):
        rows.sort(key=lambda r: (-r["value"], r["ticker"]))
        return rows, "value"
    rows.sort(key=lambda r: (-(r["disparity"] if r["disparity"] is not None else float("-inf")), r["ticker"]))
    return rows, "disparity"


def run(db, out, date=None, run_type=None, cfg=None) -> dict | None:
    cfg = cfg if cfg is not None else load_config()
    if not (cfg.get("briefing_feed", {}) or {}).get("enabled", True):
        print("briefing_feed.enabled=false — 쓰지 않는다")
        return None
    con = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True)
    try:
        sd, rt = resolve_slot(con, date, run_type)
        if not sd:
            print("sent_history 가 비었다 — 쓰지 않는다")
            return None
        feed = build(con, sd, rt)
    finally:
        con.close()
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    tmp.write_text(json.dumps(feed, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    tmp.replace(out)
    print(f"briefing feed {feed['as_of']} · {len(feed['items'])}종목 → {out}")
    return feed


def main(argv=None):
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--db", default=str(LIVE_DB), help="읽을 DB(읽기 전용으로 연다)")
    ap.add_argument("--out", default=None, help="쓸 JSON. 생략하면 data/briefing_feed.json(Actions 전용)")
    ap.add_argument("--date", default=None)
    ap.add_argument("--run-type", default=None, choices=["am", "pm"])
    a = ap.parse_args(argv)
    if a.out:
        out = Path(a.out)
    elif os.getenv(ENV_ALLOW_LIVE) == "1":
        out = LIVE_OUT
    else:
        print(f"{LIVE_OUT} 에 쓰지 않는다 — --out <경로> 를 주거나 {ENV_ALLOW_LIVE}=1(Actions)")
        return 0
    try:
        run(a.db, out, a.date, a.run_type)
    except Exception as e:          # 피드 실패는 스캔·발송과 무관 — 남기고 0 으로 끝낸다
        print(f"::warning::briefing feed 실패 — 스캔·발송 영향 없음: {type(e).__name__}: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
