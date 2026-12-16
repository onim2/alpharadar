"""장 마감 전에 저장돼 굳은 stockcard 수급 행을 찾아 KIS 재조회로 정정한다 (2026-12-16).

대상: investor_flow_daily · investor_flow 에서 as_of 가 그 행 날짜의 장 마감(15:30 KST)보다 이른 행.
그 시각의 KIS 응답 행은 현재가(base_price)·잠정 수급이다. 다음 런이 같은 종목을 다시 받으면
upsert 가 덮어쓰지만, 종목이 수급 대상에서 빠지면 장중 값이 그대로 남는다
(034230 12/11 09:51 행 — 12/11 저녁 회차 런이 12/11 09:23 에 시작했다).

정정은 그 (종목, 날짜) 행만 한다. 같은 종목의 다른 날짜 행은 건드리지 않는다.
  - 날짜행: KIS 재조회 행으로 덮어쓴다. close_krx 는 수집 경로와 같은 FDR 종가.
  - 투자자 행: 장중엔 값이 비어 행이 없었으므로 새로 들어간다(값이 있으면 덮어쓴다).
  - run_type 은 원래 행의 것을 그대로 둔다(어느 회차가 그 날짜를 처음 받았는지). as_of 는 지금.
KIS 투자자 응답은 최근 30영업일뿐이라 그보다 오래된 행은 재조회할 수 없다 — '범위 밖'으로 보고만 하고 두지 않는다.
오늘(KST) 날짜 행은 아직 마감 전이거나 확정 전이라 대상에서 뺀다.

    python tools/refetch_intraday_flow.py --db /tmp/t.db            # 목록만
    python tools/refetch_intraday_flow.py --db /tmp/t.db --apply    # 재조회·정정
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import alpharadar as ar            # noqa: E402
import stockcard_common as sc      # noqa: E402
import stockcard_flow as flow      # noqa: E402

CLOSE = "15:30:00"
_CLOSE_OF = (f"substr(date,1,4)||'-'||substr(date,5,2)||'-'||substr(date,7,2)||' {CLOSE}'")


def find(con, today: str) -> list[tuple]:
    """[(ticker, date, run_type, as_of, base_price, close_krx, 표)] — 날짜순."""
    out = {}
    for r in con.execute("SELECT ticker, date, run_type, as_of, base_price, close_krx "
                         f"FROM investor_flow_daily WHERE as_of < {_CLOSE_OF} AND date < ?", (today,)):
        out[(r[0], r[1])] = [*r, "daily"]
    for r in con.execute("SELECT ticker, date, MIN(run_type), MIN(as_of) "
                         f"FROM investor_flow WHERE as_of < {_CLOSE_OF} AND date < ? "
                         "GROUP BY ticker, date", (today,)):
        if (r[0], r[1]) in out:
            out[(r[0], r[1])][6] = "daily+flow"
        else:
            out[(r[0], r[1])] = [*r, None, None, "flow"]
    return sorted((tuple(v) for v in out.values()), key=lambda x: (x[1], x[0]))


def apply(targets, as_of: str) -> dict:
    stats = {"fixed": 0, "out_of_range": [], "fetch_failed": []}
    by_ticker = {}
    for t in targets:
        by_ticker.setdefault(t[0], []).append(t)
    with ar._conn() as con:
        for ticker, rows in by_ticker.items():
            raws = flow.fetch_investor_rows(ticker)
            if not raws:
                stats["fetch_failed"] += [(ticker, r[1]) for r in rows]
                continue
            by_date = {str(r.get("stck_bsop_date", "")).strip(): r for r in raws}
            for _, date, run_type, *_ in rows:
                raw = by_date.get(date)
                if raw is None:
                    stats["out_of_range"].append((ticker, date))
                    continue
                close = flow.fdr_closes(ticker, [date]).get(date)
                fl, daily = flow.unpivot(ticker, raw, as_of, run_type, close)
                for row in fl:
                    con.execute(flow._UPSERT_FLOW, row)
                if daily:
                    con.execute(flow._UPSERT_DAILY, daily)
                stats["fixed"] += 1
    return stats


def _print(targets):
    print(f"장 마감 전 저장 행: {len(targets)}건")
    print("ticker  date      run_type  as_of                base_price  close_krx  표")
    for t in targets:
        print(f"{t[0]}  {t[1]}  {t[2] or '':8}  {t[3]}  {t[4]!s:>10}  {t[5]!s:>9}  {t[6]}")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=None, help="쓸 DB 경로. 없으면 실전 DB에 쓰지 않는다")
    p.add_argument("--apply", action="store_true", help="재조회해 정정한다(기본은 목록만)")
    a = p.parse_args(argv)
    sc.resolve_db(a.db)
    sc.ensure_schema()
    today = ar.today_kst()
    with ar._conn() as con:
        targets = find(con, today)
    _print(targets)
    if not a.apply or not targets:
        return 0
    s = apply(targets, sc.now_kst())
    print(f"정정 {s['fixed']}건 · 범위 밖 {len(s['out_of_range'])}건 {s['out_of_range']} · "
          f"조회 실패 {len(s['fetch_failed'])}건 {s['fetch_failed']}")
    with ar._conn() as con:
        left = find(con, today)
    print(f"정정 후 남은 장 마감 전 저장 행: {len(left)}건")
    for t in left:
        print(f"  {t[0]} {t[1]} {t[3]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
