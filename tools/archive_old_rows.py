"""오래된 행 보관 후 삭제 — DB 크기 줄이기 (handoff 20261208 3번).

순서는 세 단계이고, 단계마다 사람이 결과를 본다.
  1) dry-run(기본): 테이블별 대상 행 수만 출력한다.
  2) --export --out DIR: 대상 행을 <table>_<YYYYMM>.csv.gz 로 내보내고, 파일을 다시 읽어 행 수가
     DB 대상 행 수와 같은지 대조한다. manifest.json(행 수·sha256·날짜 범위·cutoff)을 남긴다. 지우지 않는다.
     보관 파일은 git 에 넣지 않는다 — GitHub Release(archive-YYYYMM)에 올린다.
  3) --apply --out DIR: manifest 를 다시 검증한다(파일 sha256·파일 행 수·DB 대상 행 수가 모두 manifest 와 같음).
     하나라도 어긋나면 아무것도 지우지 않는다. 통과하면 한 트랜잭션으로 지우고 integrity_check 후 VACUUM.

CSV 형식: 헤더 1줄, 값은 sqlite 원값을 문자열로, NULL 은 \\N (빈 문자열과 구분 — 결측과 값이 다르다).
cutoff = 기준일(--today, 기본 오늘 KST) − 보관일수(달력일). scan_date < cutoff 인 행이 대상이다.

fdr_close_snapshot 은 market_regime 소급(tools/backfill_market_regime.py)이 먼저다 — 지울 저녁 스냅숏의
봉(10/27 이후)마다 market_regime 행이 없으면 --apply 를 거부한다.

    python tools/archive_old_rows.py --db /tmp/t.db
    python tools/archive_old_rows.py --db /tmp/t.db --export --out /tmp/arch
    python tools/archive_old_rows.py --db /tmp/t.db --apply  --out /tmp/arch
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KST = timezone(timedelta(hours=9))
LIVE_DB = (ROOT / "data" / "scores_history.db").resolve()
NULL = r"\N"

# 남길 기간(달력일). 다른 테이블은 건드리지 않는다(전달문 3번 표).
KEEP_DAYS = {"news_articles": 60, "price_shadow_j": 30, "fdr_close_snapshot": 14, "hype_shadow": 60}
REGIME_FROM = "20261027"     # market_regime 소급 시작 봉 — 이전 스냅숏(10/26)은 첫 기준값이라 장세가 없다


def cutoff_of(today: str, days: int) -> str:
    return (datetime.strptime(today, "%Y%m%d") - timedelta(days=days)).strftime("%Y%m%d")


def count(con, table, cutoff) -> int:
    return con.execute(f"SELECT COUNT(*) FROM {table} WHERE scan_date < ?", (cutoff,)).fetchone()[0]


def _sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _file_rows(p: Path) -> int:
    with gzip.open(p, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f)
        next(r)
        return sum(1 for _ in r)


def plan(con, today) -> list[dict]:
    out = []
    for t, days in KEEP_DAYS.items():
        c = cutoff_of(today, days)
        rng = con.execute(f"SELECT MIN(scan_date), MAX(scan_date) FROM {t} WHERE scan_date < ?", (c,)).fetchone()
        out.append({"table": t, "keep_days": days, "cutoff": c, "rows": count(con, t, c),
                    "total": con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0],
                    "min_scan_date": rng[0], "max_scan_date": rng[1]})
    return out


def export(con, today, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    ym = today[:6]
    items = []
    for p in plan(con, today):
        if p["rows"] == 0:
            items.append({**p, "file": None, "sha256": None, "file_rows": 0})
            continue
        path = out_dir / f"{p['table']}_{ym}.csv.gz"
        cur = con.execute(f"SELECT * FROM {p['table']} WHERE scan_date < ? ORDER BY rowid", (p["cutoff"],))
        cols = [d[0] for d in cur.description]
        with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(cols)
            for row in cur:
                w.writerow([NULL if v is None else v for v in row])
        items.append({**p, "file": path.name, "sha256": _sha256(path), "file_rows": _file_rows(path),
                      "columns": cols})
    man = {"today": today, "created_at": datetime.now(KST).isoformat(timespec="seconds"),
           "null": NULL, "tables": items}
    (out_dir / "manifest.json").write_text(json.dumps(man, ensure_ascii=False, indent=2), encoding="utf-8")
    return man


def verify(con, out_dir: Path) -> tuple[dict, list[str]]:
    """manifest 기준 검증. (manifest, 오류 목록) — 오류가 하나라도 있으면 지우지 않는다."""
    mp = out_dir / "manifest.json"
    if not mp.exists():
        return {}, [f"manifest 없음: {mp}"]
    man = json.loads(mp.read_text(encoding="utf-8"))
    errs = []
    for it in man["tables"]:
        t = it["table"]
        if t not in KEEP_DAYS:
            errs.append(f"{t}: 보관 대상 테이블이 아니다")
            continue
        if it["cutoff"] != cutoff_of(man["today"], KEEP_DAYS[t]):
            errs.append(f"{t}: cutoff 가 보관일수와 맞지 않는다")
        db_rows = count(con, t, it["cutoff"])
        if db_rows != it["rows"]:
            errs.append(f"{t}: DB 대상 {db_rows} ≠ manifest {it['rows']}")
        if it["rows"] == 0:
            continue
        p = out_dir / it["file"]
        if not p.exists():
            errs.append(f"{t}: 파일 없음 {p.name}")
            continue
        if _sha256(p) != it["sha256"]:
            errs.append(f"{t}: sha256 불일치")
            continue
        try:
            fr = _file_rows(p)
        except (OSError, EOFError, csv.Error) as e:
            errs.append(f"{t}: 파일 읽기 실패 {e}")
            continue
        if fr != it["rows"]:
            errs.append(f"{t}: 파일 {fr}행 ≠ manifest {it['rows']}")
    snap = next((it for it in man["tables"] if it["table"] == "fdr_close_snapshot"), None)
    if snap and snap["rows"]:
        missing = regime_missing(con, snap["cutoff"])
        if missing:
            errs.append(f"fdr_close_snapshot: market_regime 행 없는 봉 {len(missing)}개({missing[0]}~) — 소급 적재 먼저")
    return man, errs


def regime_missing(con, cutoff) -> list[str]:
    """지울 저녁 스냅숏 봉 중 market_regime 행이 없는 것. 가장 이른 스냅숏은 앞 봉이 없어 장세가 없으므로 뺀다."""
    first = con.execute("SELECT MIN(bar_date) FROM fdr_close_snapshot WHERE run_type='pm'").fetchone()[0]
    bars = [d for (d,) in con.execute("SELECT DISTINCT bar_date FROM fdr_close_snapshot WHERE run_type='pm' "
                                      "AND scan_date < ? AND bar_date >= ? AND bar_date > ? ORDER BY 1",
                                      (cutoff, REGIME_FROM, first or ""))]
    try:
        have = {d for (d,) in con.execute("SELECT DISTINCT bar_date FROM market_regime")}
    except sqlite3.OperationalError:
        have = set()
    return [b for b in bars if b not in have]


def apply(db: Path, out_dir: Path) -> int:
    con = sqlite3.connect(db)
    man, errs = verify(con, out_dir)
    if errs:
        print("검증 실패 — 아무것도 지우지 않는다:")
        for e in errs:
            print("  " + e)
        con.close()
        return 1
    before = db.stat().st_size
    try:
        con.execute("BEGIN")
        for it in man["tables"]:
            if it["rows"]:
                n = con.execute(f"DELETE FROM {it['table']} WHERE scan_date < ?", (it["cutoff"],)).rowcount
                if n != it["rows"]:
                    raise RuntimeError(f"{it['table']}: 삭제 {n} ≠ 보관 {it['rows']}")
                print(f"{it['table']}: {n}행 삭제 (scan_date < {it['cutoff']})")
        con.commit()
    except Exception as e:
        con.rollback()
        print(f"삭제 중단·롤백: {e}")
        con.close()
        return 1
    ok = con.execute("PRAGMA integrity_check").fetchone()[0]
    if ok != "ok":
        print(f"integrity_check: {ok} — VACUUM 하지 않음")
        con.close()
        return 1
    con.execute("VACUUM")
    con.close()
    print(f"integrity ok · VACUUM 완료 · {before/1e6:.1f}MB → {db.stat().st_size/1e6:.1f}MB")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True)
    ap.add_argument("--allow-live-db", action="store_true", help="data/scores_history.db 를 지우려면 필요")
    ap.add_argument("--today", default=datetime.now(KST).strftime("%Y%m%d"))
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--export", action="store_true")
    g.add_argument("--apply", action="store_true")
    ap.add_argument("--out")
    a = ap.parse_args(argv)

    db = Path(a.db).resolve()
    if (a.export or a.apply) and not a.out:
        ap.error("--export / --apply 에는 --out 이 필요하다")
    if a.apply:
        if db == LIVE_DB and not a.allow_live_db:
            print("실전 DB 를 지우려면 --allow-live-db 가 필요하다 — 아무것도 하지 않음")
            return 2
        return apply(db, Path(a.out))
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    if a.export:
        man = export(con, a.today, Path(a.out))
        bad = 0
        for it in man["tables"]:
            same = it["file_rows"] == it["rows"]
            bad += not same
            print(f"{it['table']:20s} 보관 {it['keep_days']:3d}일 · cutoff {it['cutoff']} · DB {it['rows']:6d}행 · "
                  f"파일 {it['file_rows']:6d}행 · {'일치' if same else '불일치'} · {it['file'] or '-'}")
        print(f"manifest: {Path(a.out) / 'manifest.json'} · {'전부 일치' if not bad else f'불일치 {bad}'}")
        return 0 if not bad else 1
    for p in plan(con, a.today):
        print(f"{p['table']:20s} 보관 {p['keep_days']:3d}일 · cutoff {p['cutoff']} · 대상 {p['rows']:6d}/{p['total']:6d}행 "
              f"({p['min_scan_date']}~{p['max_scan_date']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
