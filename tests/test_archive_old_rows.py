"""tools/archive_old_rows.py · tools/backfill_market_regime.py — 보관 대조 후에만 삭제, 소급 먼저."""
import csv
import gzip
import json
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
import archive_old_rows as ar  # noqa: E402
import backfill_market_regime as bf  # noqa: E402
import market_regime as mr  # noqa: E402

TODAY = "20261214"   # cutoff: news/hype 20261015, shadow 20261114, snapshot 20261130


def make_db(p: Path) -> Path:
    con = sqlite3.connect(p)
    con.executescript("""
        CREATE TABLE news_articles (scan_date TEXT, ticker TEXT, title TEXT, description TEXT, link TEXT,
                                    pub_date TEXT, collected_at TEXT, PRIMARY KEY (scan_date, ticker, link));
        CREATE TABLE price_shadow_j (scan_date TEXT, run_type TEXT, ticker TEXT, current_price REAL);
        CREATE TABLE hype_shadow (scan_date TEXT, run_type TEXT, ticker TEXT, hype_slope REAL);
        CREATE TABLE fdr_close_snapshot (scan_date TEXT, run_type TEXT, ticker TEXT, bar_date TEXT, close REAL,
                                         fetched_at TEXT, PRIMARY KEY (scan_date, run_type, ticker));
        CREATE TABLE outcomes (scan_date TEXT, ticker TEXT);
    """)
    con.executemany("INSERT INTO news_articles VALUES (?,?,?,?,?,?,?)", [
        ("20261001", "005930", "t1", "", "l1", None, "x"),          # pub_date NULL, description 빈 문자열
        ("20261014", "000660", "t2", "d", "l2", "p", "x"),
        ("20261015", "000660", "t3", "d", "l3", "p", "x")])          # cutoff 당일 → 남는다
    con.executemany("INSERT INTO price_shadow_j VALUES (?,?,?,?)",
                    [("20261113", "pm", "005930", 1.5), ("20261114", "pm", "005930", 2.0)])
    con.executemany("INSERT INTO hype_shadow VALUES (?,?,?,?)", [("20261210", "pm", "005930", 0.1)])
    snap = []
    for d, base in [("20261126", 100), ("20261127", 110), ("20261130", 99), ("20261201", 99)]:
        snap += [(d, "pm", "005930", d, base, "x"), (d, "pm", "000660", d, base * 2, "x")]
    con.executemany("INSERT INTO fdr_close_snapshot VALUES (?,?,?,?,?,?)", snap)
    con.execute("INSERT INTO outcomes VALUES ('20260101','005930')")
    con.commit()
    con.close()
    return p


def test_export_counts_match_and_null_is_distinct(tmp_path):
    db = make_db(tmp_path / "t.db")
    con = sqlite3.connect(db)
    man = ar.export(con, TODAY, tmp_path / "arch")
    got = {it["table"]: (it["rows"], it["file_rows"]) for it in man["tables"]}
    assert got == {"news_articles": (2, 2), "price_shadow_j": (1, 1), "fdr_close_snapshot": (4, 4),
                   "hype_shadow": (0, 0)}
    with gzip.open(tmp_path / "arch" / "news_articles_202612.csv.gz", "rt", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows[1][3] == "" and rows[1][5] == r"\N", "빈 문자열과 NULL 을 구분해 적는다"
    assert rows[1][1] == "005930", "종목코드 문자열 6자리 그대로"
    assert sqlite3.connect(db).execute("SELECT COUNT(*) FROM news_articles").fetchone()[0] == 3, "export 는 지우지 않는다"


def test_apply_refuses_without_regime_backfill_then_deletes_after(tmp_path):
    db = make_db(tmp_path / "t.db")
    ar.export(sqlite3.connect(db), TODAY, tmp_path / "arch")
    assert ar.apply(db, tmp_path / "arch") == 1, "지울 스냅숏 봉에 market_regime 이 없으면 거부"
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM news_articles").fetchone()[0] == 3
    # 소급 적재 (10/27 이전이라도 테스트에선 --from 으로 범위를 연다)
    assert bf.main(["--db", str(db), "--from", "20261101", "--to", "20261231", "--apply",
                    "--config", str(tmp_path / "none.yaml")]) == 0
    rows = con.execute("SELECT bar_date, run_type, turb FROM market_regime ORDER BY 1").fetchall()
    assert [(b, r) for b, r, _ in rows] == [("20261127", "backfill"), ("20261130", "backfill"),
                                            ("20261201", "backfill")]
    assert rows[0][2] == pytest.approx(10.0) and rows[2][2] == pytest.approx(0.0)
    con.close()
    assert ar.apply(db, tmp_path / "arch") == 0
    con = sqlite3.connect(db)
    left = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("news_articles", "price_shadow_j", "fdr_close_snapshot", "hype_shadow", "outcomes")}
    assert left == {"news_articles": 1, "price_shadow_j": 1, "fdr_close_snapshot": 4, "hype_shadow": 1, "outcomes": 1}


def test_apply_deletes_nothing_when_db_or_file_changed(tmp_path):
    db = make_db(tmp_path / "t.db")
    con = sqlite3.connect(db)
    con.executescript(mr.SCHEMA)
    con.executemany("INSERT INTO market_regime (scan_date, run_type, bar_date) VALUES (?,?,?)",
                    [(d, "backfill", d) for d in ("20261126", "20261127")])
    con.commit()
    ar.export(con, TODAY, tmp_path / "arch")
    con.execute("INSERT INTO news_articles VALUES ('20261002','035720','t','d','l9','p','x')")   # 보관 뒤 행 추가
    con.commit()
    assert ar.apply(db, tmp_path / "arch") == 1
    assert con.execute("SELECT COUNT(*) FROM price_shadow_j").fetchone()[0] == 2, "한 테이블이라도 어긋나면 전부 안 지운다"
    con.execute("DELETE FROM news_articles WHERE link='l9'")
    con.commit()
    man = json.loads((tmp_path / "arch" / "manifest.json").read_text())
    (tmp_path / "arch" / man["tables"][1]["file"]).write_bytes(b"broken")                         # 파일 훼손
    assert ar.apply(db, tmp_path / "arch") == 1
    assert con.execute("SELECT COUNT(*) FROM news_articles").fetchone()[0] == 3


def test_backfill_skips_bars_with_live_rows_and_refuses_live_db_without_flag(tmp_path):
    db = make_db(tmp_path / "t.db")
    con = sqlite3.connect(db)
    con.executescript(mr.SCHEMA)
    con.execute("INSERT INTO market_regime (scan_date, run_type, turb, bar_date, created_at) "
                "VALUES ('20261130','pm',5.0,'20261130','2026-12-01 00:00:00')")
    con.commit()
    bf.main(["--db", str(db), "--from", "20261101", "--to", "20261231", "--apply",
             "--config", str(tmp_path / "none.yaml")])
    got = con.execute("SELECT bar_date, run_type FROM market_regime ORDER BY 1, 2").fetchall()
    assert got == [("20261127", "backfill"), ("20261130", "pm"), ("20261201", "backfill")]
    assert bf.main(["--db", str(bf.LIVE_DB), "--apply"]) == 2
    assert ar.main(["--db", str(ar.LIVE_DB), "--apply", "--out", str(tmp_path)]) == 2
