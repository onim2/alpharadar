"""market_regime 소급 적재 — fdr_close_snapshot 연속 종가로 장세를 계산해 run_type='backfill' 로 넣는다.

(handoff 20261208 3번, 12/8 결정) fdr_close_snapshot 을 14일로 줄이기 전에, 5번 머지(12/10) 전 구간의
장세 값을 market_regime 에 남긴다. 유니버스 자료 60일 재검정의 앞부분이 된다.

계산: 저녁 런 스냅숏(run_type='pm')을 봉 날짜순으로 놓고, 이웃한 두 스냅숏의 종가 비로 종목별 등락률을 낸다.
  turb = median(|등락률|), dirn = median(등락률), n = 두 날짜 모두 종가가 있는 종목 수.
  스냅숏이 빠진 날(예: 12/2 — 아침 런만 있었다)이 있으면 다음 봉의 등락률은 두 거래일치다. 출력에 표시한다.
  실전 행(alpharadar.py)은 스캐너의 FDR change_pct 를 쓰므로 같은 봉이라도 값이 조금 다르다(12/11: 2.277 vs 2.288).
  종가는 9/14 이후 FDR 통합가(UN) 계열이다(CLAUDE.md 함정 5) — 실전 행의 change_pct 와 같은 계열.

적재: scan_date = 봉 날짜, run_type = 'backfill', bar_date = 봉 날짜, created_at = 적재 시각(KST).
  turb_5d 는 market_regime.turb_5d 로 낸다(같은 봉에 실전 행이 있으면 실전 값이 우선).
  기본 범위는 실전 행이 처음 생긴 봉의 직전까지 — 실전 행이 있는 봉은 건드리지 않는다.

    python tools/backfill_market_regime.py --db /tmp/t.db                 # 계산만(dry-run)
    python tools/backfill_market_regime.py --db /tmp/t.db --apply
"""
from __future__ import annotations

import argparse
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import market_regime as mr  # noqa: E402

KST = timezone(timedelta(hours=9))
LIVE_DB = (ROOT / "data" / "scores_history.db").resolve()
BOUNDARY_FROM, BOUNDARY_TO = "20261027", "20261207"     # 12/8 경계 계산 구간(29일)


def load_cuts(cfg_path: Path) -> tuple[float, float]:
    import yaml
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) if cfg_path.exists() else {}
    rc = mr.cfg_of(cfg or {})
    return float(rc["cut_low"]), float(rc["cut_high"])


def series(con) -> list[dict]:
    """봉 날짜별 {bar, prev, turb, dirn, n}. 첫 스냅숏은 앞 봉이 없어 빠진다."""
    closes: dict[str, dict[str, float]] = {}
    for bar, tk, c in con.execute("SELECT bar_date, ticker, close FROM fdr_close_snapshot "
                                  "WHERE run_type='pm' AND close IS NOT NULL AND close > 0"):
        closes.setdefault(bar, {})[str(tk).zfill(6)] = float(c)
    bars = sorted(closes)
    out = []
    for prev, bar in zip(bars, bars[1:]):
        a, b = closes[prev], closes[bar]
        ch = [(b[t] / a[t] - 1) * 100 for t in b.keys() & a.keys()]
        if not ch:
            continue
        out.append({"bar": bar, "prev": prev, "turb": round(median(abs(c) for c in ch), 3),
                    "dirn": round(median(ch), 3), "n": len(ch)})
    return out


def first_live_bar(con) -> str | None:
    try:
        r = con.execute("SELECT MIN(bar_date) FROM market_regime WHERE run_type <> 'backfill'").fetchone()
    except sqlite3.OperationalError:
        return None
    return r[0] if r else None


def tertiles(vals: list[float]) -> tuple[float, float]:
    """순서통계 3분위(numpy method='inverted_cdf' 와 같다): k/3 지점을 넘는 첫 관측값."""
    v = sorted(vals)
    n = len(v)
    return v[math.ceil(n / 3) - 1], v[math.ceil(2 * n / 3) - 1]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True)
    ap.add_argument("--allow-live-db", action="store_true", help="data/scores_history.db 에 쓰려면 필요")
    ap.add_argument("--from", dest="date_from", default=BOUNDARY_FROM)
    ap.add_argument("--to", dest="date_to", default=None, help="기본: 실전 행이 처음 생긴 봉의 직전")
    ap.add_argument("--config", default=str(ROOT / "config.yaml"))
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)

    db = Path(a.db).resolve()
    if a.apply and db == LIVE_DB and not a.allow_live_db:
        print("실전 DB 에 쓰려면 --allow-live-db 가 필요하다 — 아무것도 하지 않음")
        return 2
    con = sqlite3.connect(db)
    con.executescript(mr.SCHEMA)
    cut_low, cut_high = load_cuts(Path(a.config))
    live0 = first_live_bar(con)
    to = a.date_to or ((datetime.strptime(live0, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")
                       if live0 else "99999999")
    all_rows = series(con)
    rows = [r for r in all_rows if a.date_from <= r["bar"] <= to]
    live_bars = {d for (d,) in con.execute("SELECT DISTINCT bar_date FROM market_regime WHERE run_type <> 'backfill'")}
    rows = [r for r in rows if r["bar"] not in live_bars]

    now = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"범위 {a.date_from}~{to} · 실전 행 첫 봉 {live0} · 경계 {cut_low}/{cut_high} · {'적재' if a.apply else 'dry-run'}")
    print("봉        앞봉      turb   dirn    n    turb_5d(n) 장세  비고")
    for r in rows:
        t5, n5 = mr.turb_5d(con, r["bar"], r["turb"], r["bar"], "backfill")
        reg = mr.classify(r["turb"], cut_low, cut_high)
        gap = "앞 스냅숏과 2거래일 이상" if _gap(r["prev"], r["bar"]) else ""
        print(f"{r['bar']}  {r['prev']}  {r['turb']:5.3f} {r['dirn']:6.3f}  {r['n']:4d}  {t5:5.3f}({n5})   {reg}  {gap}")
        # dry-run 도 다음 봉의 turb_5d 가 이 봉을 보도록 넣는다 — 끝에서 rollback 한다
        con.execute("INSERT OR REPLACE INTO market_regime VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (r["bar"], "backfill", r["turb"], r["dirn"], t5, reg, now, r["bar"], r["n"], n5))
    win = [r["turb"] for r in all_rows if BOUNDARY_FROM <= r["bar"] <= BOUNDARY_TO]
    lo, hi = tertiles(win) if win else (None, None)
    print(f"대상 {len(rows)}봉 · 장세 분포 " + ", ".join(
        f"{k} {sum(1 for r in rows if mr.classify(r['turb'], cut_low, cut_high) == k)}" for k in ("잔잔", "보통", "요동")))
    print(f"경계 재계산 {BOUNDARY_FROM}~{BOUNDARY_TO} {len(win)}일: {lo} / {hi} "
          f"(config {cut_low}/{cut_high} → 반올림 {'일치' if lo is not None and round(lo, 2) == cut_low and round(hi, 2) == cut_high else '불일치'})")
    if a.apply:
        con.commit()
        n = con.execute("SELECT COUNT(*) FROM market_regime WHERE run_type='backfill'").fetchone()[0]
        print(f"적재 완료 · market_regime backfill 행 {n}")
    else:
        con.rollback()
    con.close()
    return 0


def _gap(prev: str, bar: str) -> bool:
    """두 봉 사이에 평일이 하나라도 끼어 있으면 True(휴장일 여부는 모른다 — 표시만)."""
    d0, d1 = datetime.strptime(prev, "%Y%m%d"), datetime.strptime(bar, "%Y%m%d")
    d = d0 + timedelta(days=1)
    while d < d1:
        if d.weekday() < 5:
            return True
        d += timedelta(days=1)
    return False


if __name__ == "__main__":
    sys.exit(main())
