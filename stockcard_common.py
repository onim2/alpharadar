"""stockcard 공통 — 대상 종목 해석 · 스키마 · 지연 로거.

기존 스캐너는 건드리지 않는다. alpharadar.py 에서 헬퍼만 가져다 쓰고
(_kis_get / _conn / today_kst / run_type_kst), 테이블 생성도 init_db() 가 아니라
여기 ensure_schema() 에서 한다. 점수·발송 경로에 회귀 위험을 0으로 두기 위해서다.

경로 상수가 전부 상대경로이므로 저장소 루트에서 실행해야 한다(CLAUDE.md).
"""

import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import yaml

import alpharadar as ar  # noqa: E402  — load_dotenv() 와 KIS/DB 헬퍼를 함께 얻는다

KST = ar.KST
LOG_DIR = Path("data/logs")

_LOGGER = None


def logger() -> logging.Logger:
    """지연 초기화 로거.

    모듈 import 시점에 핸들러를 붙이면 LOG_DIR 이 그때 고정돼, 실행 디렉터리나
    날짜가 바뀌어도 첫 경로를 계속 쓴다(8/24 이월 과제). 처음 쓰이는 순간에
    만들고, 파일 핸들러는 디렉터리가 있을 때만 붙인다.
    """
    global _LOGGER
    if _LOGGER is not None:
        return _LOGGER

    lg = logging.getLogger("stockcard")
    if not lg.handlers:
        lg.setLevel(logging.INFO)
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] stockcard — %(message)s")
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(fmt)
        lg.addHandler(sh)
        try:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            fh = logging.FileHandler(
                LOG_DIR / f"stockcard_{ar.today_kst()}.log", encoding="utf-8"
            )
            fh.setFormatter(fmt)
            lg.addHandler(fh)
        except OSError:
            # 로그 파일을 못 만드는 것이 수집을 막을 이유는 없다. 콘솔로 계속 간다.
            pass
        lg.propagate = False
    _LOGGER = lg
    return _LOGGER


def now_kst() -> str:
    """수집 시각(as_of). 초 단위 ISO, KST 고정."""
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


# ── DB 경로 안전장치 ─────────────────────────────────────────────────────────

LIVE_DB = Path("data/scores_history.db")
ENV_ALLOW_LIVE = "STOCKCARD_ALLOW_LIVE_DB"


class LiveDBRefused(SystemExit):
    """실전 DB 쓰기를 막았을 때. SystemExit 을 상속해 CLI에서 바로 종료된다."""


def resolve_db(explicit=None) -> Path:
    """쓸 DB 경로를 정하고 alpharadar.DB_PATH 에 박는다.

    실전 DB(data/scores_history.db)는 git 이 추적하고 Actions 가 매 런 커밋한다.
    로컬에서 무심코 CLI 를 돌리면 그 파일에 테이블이 생기고, 그게 브랜치 diff 로
    새어 나간다 — 2026-09-16 에 실제로 그랬다. 그래서 기본값을 '거부'로 둔다.

      --db PATH                  명시한 경로에 쓴다 (사본·임시 DB)
      STOCKCARD_ALLOW_LIVE_DB=1  실전 DB 허용 — Actions 스텝에서만 설정한다
      둘 다 없으면                아무것도 하지 않고 종료
    """
    if explicit:
        p = Path(explicit)
    elif os.getenv(ENV_ALLOW_LIVE, "").strip().lower() in ("1", "true", "yes", "y"):
        p = LIVE_DB
    else:
        raise LiveDBRefused(
            f"실전 DB({LIVE_DB})에 쓰지 않는다. 다음 중 하나를 지정할 것:\n"
            f"  --db <경로>                   사본이나 임시 DB에 쓴다\n"
            f"                                 (예: cp {LIVE_DB} /tmp/t.db && --db /tmp/t.db)\n"
            f"  {ENV_ALLOW_LIVE}=1   실전 DB 허용 — Actions 에서만 쓴다"
        )
    ar.DB_PATH = p
    return p


def load_config() -> dict:
    if not Path("config.yaml").exists():
        return {}
    with open("config.yaml", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def sc_config(cfg: dict | None = None) -> dict:
    """config.yaml 의 stockcard 절. 없으면 빈 dict — 호출부가 기본값을 정한다."""
    return (cfg if cfg is not None else load_config()).get("stockcard", {}) or {}


# ── 대상 종목 ────────────────────────────────────────────────────────────────

_TICKER_RE = re.compile(r"^\d{6}$")


def load_watchlist(path=None) -> list[str]:
    """수동 관심종목. 한 줄에 6자리 코드 하나, '#' 뒤는 주석.

    스캐너 유니버스는 시총 2,000억 하한이라 그 아래 종목은 어디에도 잡히지 않는다
    (우리넷 1,044억). 카드로 보고 싶은 풀 밖 종목이 여기 들어온다.
    형식이 어긋난 줄은 조용히 버리지 않고 경고로 남긴다 — 오타 한 글자로 종목이
    사라지는 것이 가장 알아채기 어렵다.
    """
    if path is None:
        path = sc_config().get("watchlist_path", "data/watchlist.txt")
    p = Path(path)
    if not p.exists():
        logger().warning(f"watchlist 없음: {p}")
        return []

    out, bad = [], []
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if _TICKER_RE.match(line):
            out.append(line)
        else:
            bad.append(raw.strip())
    if bad:
        logger().warning(f"watchlist 형식 오류 {len(bad)}줄 무시: {bad[:3]}")
    # 순서를 지키며 중복만 제거한다
    return list(dict.fromkeys(out))


def scan_targets(scan_date: str, run_type: str | None = None) -> list[str]:
    """그 날 스코어링까지 간 종목(= POOL_B). 발송분은 이 안에 포함된다.

    scan_results 는 run_step3 를 통과한 종목만 담으므로 POOL_B 와 같고,
    sent_history(하한 45 통과)는 그 부분집합이다. 둘을 따로 합칠 필요가 없다.
    """
    sql = "SELECT DISTINCT ticker FROM scan_results WHERE scan_date = ?"
    args = [scan_date]
    if run_type:
        sql += " AND run_type = ?"
        args.append(run_type)
    try:
        with ar._conn() as con:
            rows = con.execute(sql, args).fetchall()
    except Exception as e:  # DB가 없거나 스키마가 다를 때
        logger().warning(f"scan_results 조회 실패: {type(e).__name__}: {e}")
        return []
    return [str(r[0]).zfill(6) for r in rows]


def recent_sent_targets(scan_date: str, days: int = 5) -> list[str]:
    """최근 days 거래일(scan_date 포함) 발송 종목. 수급 적재 대상 보강용(handoff 20261208).

    briefing_feed 의 flow_days_after 는 발송 뒤 수급이 필요한데, 스캔 유니버스에서 빠진 종목은
    scan_targets 에 안 잡혀 수집이 끊긴다(12/8 am 글로벌텍스프리). 거래일은 발송이 있었던 날짜로
    센다 — 발송 없는 거래일이 끼면 창이 더 뒤로 늘어날 뿐이라 피드의 5거래일 창을 항상 덮는다.
    """
    if days <= 0:
        return []
    try:
        with ar._conn() as con:
            rows = con.execute(
                "SELECT DISTINCT ticker FROM sent_history WHERE send_date IN ("
                " SELECT DISTINCT send_date FROM sent_history WHERE send_date <= ?"
                " ORDER BY send_date DESC LIMIT ?)", (scan_date, int(days))).fetchall()
    except Exception as e:
        logger().warning(f"sent_history 조회 실패: {type(e).__name__}: {e}")
        return []
    return [str(r[0]).zfill(6) for r in rows]


def resolve_targets(scan_date: str, run_type: str | None = None,
                    watchlist_path=None) -> tuple[list[str], dict]:
    """카드 대상 = 스캔 통과 종목 ∪ watchlist.

    run_type 기본값이 None(그날 전체)인 것은 의도다. 런 구분은 KST 정오로 재는데,
    저녁 런이 5시간 넘게 밀려 자정을 넘기면 'am'으로 찍힌다(실측: 9/7 00:23 도착).
    여기서 런을 좁혀 잡으면 그런 날 대상이 0종목이 되고, 카드가 조용히 사라진다.
    같은 날 스캔된 종목은 어느 런이든 카드 대상이므로 좁힐 이유가 없다.
    행에 남기는 run_type 라벨은 별개다 — 그건 '누가 마지막으로 썼나'를 뜻한다.

    반환: (정렬된 종목 목록, 출처 요약). 출처는 로그·보고용이다.
    """
    scanned = scan_targets(scan_date, run_type)
    watch = load_watchlist(watchlist_path)
    merged = list(dict.fromkeys([*scanned, *watch]))
    origin = {
        "scan": len(scanned),
        "watchlist": len(watch),
        "watchlist_only": len([t for t in watch if t not in set(scanned)]),
        "total": len(merged),
    }
    return sorted(merged), origin



def flow_targets(scan_date: str, scfg: dict, run_type: str | None = None) -> tuple[list[str], dict]:
    """수급 적재 대상 = 카드 대상(resolve_targets) ∪ 최근 N거래일 발송 종목.

    두 진입점(stockcard.py --step flow · stockcard_flow.py main)이 이 함수 하나만 쓴다.
    12/9 pm 첫 실전 런에서 확장이 stockcard_flow.main() 에만 붙어 있어 워크플로 경로
    (stockcard.py)에 적용되지 않았다 — 대상 결정을 진입점마다 따로 두지 않는다.
    N 은 stockcard.flow.recent_sent_days(기본 5, 0 이면 끈다). 차트·카드 대상은 넓히지 않는다.
    """
    tickers, origin = resolve_targets(scan_date, run_type, scfg.get("watchlist_path"))
    n_days = int((scfg.get("flow", {}) or {}).get("recent_sent_days", 5))
    have = set(tickers)
    extra = [t for t in dict.fromkeys(recent_sent_targets(scan_date, n_days)) if t not in have]
    origin = {**origin, "recent_days": n_days, "recent_only": len(extra),
              "total": len(tickers) + len(extra)}
    return sorted([*tickers, *extra]), origin


def describe_flow_origin(origin: dict) -> str:
    return (f"대상 {origin['total']}종목 "
            f"(스캔 {origin['scan']} + watchlist 전용 {origin['watchlist_only']} "
            f"+ 최근 {origin['recent_days']}거래일 발송 전용 {origin['recent_only']})")


# ── 스키마 ───────────────────────────────────────────────────────────────────

_SCHEMA = """
-- 투자자별 일별 수급. KIS inquire-investor 응답(날짜당 1행 wide)을 언피벗한 정본이다.
-- 22컬럼 = 날짜단위 4 + 투자자 3 × 6 으로 정확히 나뉘므로 long 변환에 손실이 없다.
--
-- investor 는 prsn(개인) / frgn(외국인) / orgn(기관) 3종뿐이다. KIS가 기타법인·
-- 투신·연기금을 세분화하지 않으므로 자사주(기타법인) 매입은 이 테이블로 판별할 수
-- 없다 — 카드에는 '미확인(KIS 미제공)'으로 두고 채우지 않는다.
--
-- append 가 아니라 upsert 다. 응답이 매번 최근 30영업일을 통째로 돌려주므로
-- 아침·저녁·수동 재실행이 같은 날짜를 중복 적재한다. 같은 PK에 더 늦은 as_of 가
-- 오면 덮어쓴다 — 장중 잠정치가 마감 후 확정치로 갱신되는 과정이 그렇게 남는다.
CREATE TABLE IF NOT EXISTS investor_flow (
    ticker       TEXT NOT NULL,
    date         TEXT NOT NULL,   -- stck_bsop_date, YYYYMMDD (매매일)
    investor     TEXT NOT NULL,   -- prsn | frgn | orgn
    ntby_qty     INTEGER,         -- 순매수 수량
    ntby_tr_pbmn INTEGER,         -- 순매수 거래대금
    shnu_vol     INTEGER,         -- 매수 수량
    shnu_tr_pbmn INTEGER,         -- 매수 거래대금
    seln_vol     INTEGER,         -- 매도 수량
    seln_tr_pbmn INTEGER,         -- 매도 거래대금
    as_of        TEXT NOT NULL,   -- 수집 시각 KST
    run_type     TEXT,
    PRIMARY KEY (ticker, date, investor)
);

CREATE INDEX IF NOT EXISTS idx_investor_flow_ticker_date
    ON investor_flow (ticker, date);

-- 날짜 단위 값. investor_flow 세 행에 같은 값을 세 번 싣지 않으려고 분리했다.
--
-- 가격이 두 개인 것은 실제로 두 개이기 때문이다. 2026-09-14부터 KIS stck_clpr 과
-- FDR Close 가 갈린다(9/11 이전은 완전 일치). KIS 계열은 자기 prdy_vrss 와 닫혀
-- 있어 — 전일 stck_clpr 차분 = prdy_vrss 가 두 종목 6일 전부 성립 — 정규장 종가가
-- 아니라 시간외를 반영한 '익일 기준가'다.
--
--   close_krx   정규장 종가 (FDR). **정본.** 파이프라인의 등락률·RSI·이격도·MA가
--               전부 이 계열에서 나오므로 지표와 비교 가능한 값은 이쪽뿐이다.
--   base_price  익일 기준가 (KIS). 다음 날 등락률의 분모가 되는 값.
--   base_chg    KIS prdy_vrss — '기준가 대비'다. FDR 종가 대비 등락률과 다른 숫자이니
--               scan_results.change_pct 와 같은 줄에 놓고 비교하지 말 것.
--
-- 둘의 차이(base_price - close_krx)가 곧 시간외에서 움직인 폭이다. 카드에서는
-- 두 줄로 병기하고, 차이 자체를 시간외 수급 신호로 읽는다.
CREATE TABLE IF NOT EXISTS investor_flow_daily (
    ticker     TEXT NOT NULL,
    date       TEXT NOT NULL,
    close_krx  INTEGER,           -- 정규장 종가 (FDR) — 정본
    base_price INTEGER,           -- 익일 기준가 (KIS stck_clpr, 시간외 반영)
    base_chg   INTEGER,           -- KIS prdy_vrss — 기준가 대비
    base_sign  TEXT,              -- KIS prdy_vrss_sign
    as_of      TEXT NOT NULL,
    run_type   TEXT,
    PRIMARY KEY (ticker, date)
);
"""


def ensure_schema() -> None:
    """stockcard 테이블 생성. 멱등이고, 기존 테이블은 건드리지 않는다."""
    ar.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ar._conn() as con:
        con.executescript(_SCHEMA)


# ── 값 변환 ──────────────────────────────────────────────────────────────────

def to_int_or_none(v):
    """KIS 문자열 → int 또는 None.

    alpharadar._safe_int 는 실패를 0으로 채운다. 여기서는 그러면 안 된다 —
    '조회 실패'와 '순매수 0'은 다른 사실이고, 0으로 적으면 되돌릴 수 없다(9/15 이슈 ③).
    """
    if v is None:
        return None
    s = str(v).strip().replace(",", "")
    if s in ("", "-"):
        return None
    try:
        return int(float(s))
    except (ValueError, TypeError):
        return None
