"""
AlphaRadar v3.3.1 — 단일 파일 안정화 버전
정형:비정형 = 6:4 (S_text = 뉴스+공시 FinBERT)

변경사항:
  v3.3.1 (2026-05-26): Phase A.1 — 매핑 신뢰도 게이트
  [외부 보고서 6건 매핑 오염 사례 대응]
  - B7: _is_subject() — 종목명이 텍스트 주체인지 검증 (위치+횟수)
  - R5: score_with_confidence() — 감성 점수에 confidence 동시 산출
  - C1: run_step3 신뢰도 게이트 — confidence < 0.5 면 감성 폐기
  - C2: fmt() 경고 표시 — ⚠️ 매핑 신뢰도 낮음
  - hotfix v3: news_texts 캐시 어제 종목 → pool_b 가드 추가

  v3.3 (2026-05-25): Phase A — Tier 1·2 통합 패치
  [TelegramClient 강화]
  - R1: timeout=(3, 10) 분리 — DNS 막힘 빠른 컷
  - R2: 429 Retry-After 헤더 우선 처리 (상한 30초)
  - R3: token AND chat_id 둘 다 있어야 enabled, 하나만 있으면 콘솔 폴백
  - R4: 분할 발송 시 [k/N] 청크 헤더 — 사용자 끊김 인지 가능
  [뉴스-종목 매핑 정밀화]
  - B6: 네이버 search query 자동 따옴표 (3자↑)
  - B1: 짧은 종목명(<3자) 컨텍스트 토큰 동반 필수
  - B2: 종목명 직후 자회사/계열사 접미사 검사 (서비스/증권/홀딩스 등)
  - B4: 종목명 직후 우선주 접미사 검사 ('우', '우B' 등)
  - WB: 한국어 조사 화이트리스트 기반 단어 경계 (오리온자리 차단)
  - B3: 시황 토큰이 종목명보다 앞에 등장하면 reject
  - B5: _is_duplicate 사전 필터(길이비율·head/tail) — O(n²) 비용 감소
  [캐시 정책]
  - A2: step3 텍스트(뉴스·공시) 일자별 incremental 캐시
  - A3: DART 섹터 v1→v2 변환 시 mtime 승계
  - A4: DART corp_codes 30일 만료 + last-known-good 폴백

  v3.2 (2026-05-21):
  - 수급: pykrx → KIS API 교체
  - KIS: 멀티스레드 토큰 경합 방지 (threading.Lock 이중 체크)
  - 섹터: DART API로 KOSPI 업종명 보완 (30일 캐시)
  - config: 이격도 상한 하향(115/120/130), cap_tier 하드코딩 제거
  - 가중치: w_tech/w_text/w_cross 명시 (w1/w2/w3 하위호환 유지)

실행:
  python3 alpharadar.py                  # 전체 실행
  python3 alpharadar.py --dry-run        # 실제 데이터, 텔레그램 미발송
  python3 alpharadar.py --mock --dry-run # 목 데이터 테스트
  python3 alpharadar.py --limit 300      # 종목 수 제한
  python3 alpharadar.py --setup-dart     # 최초 1회 DART 법인코드 초기화

스코어 공식:
  S = T×0.30 + S_text×0.40 + D×0.30
"""

# ── 표준 라이브러리 ────────────────────────────────────────────────────────────
import argparse, atexit, hashlib, io, json, logging, os, pickle, random, re, sqlite3, sys, time, threading, zipfile
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path

# ── 외부 라이브러리 ────────────────────────────────────────────────────────────
import numpy as np
import pandas as pd
import requests
import yaml
from dotenv import load_dotenv
from tqdm import tqdm

load_dotenv()

# ── FinBERT 선택적 로드 ────────────────────────────────────────────────────────
try:
    from transformers import pipeline as hf_pipeline
    _FINBERT_AVAILABLE = True
except ImportError:
    _FINBERT_AVAILABLE = False

# ══════════════════════════════════════════════════════════════════════════════
# 설정
# ══════════════════════════════════════════════════════════════════════════════
CACHE_DIR = Path("data/cache")
DB_PATH   = Path("data/scores_history.db")

# ── 날짜 라벨은 항상 KST ───────────────────────────────────────────────────────
# GitHub Actions 러너는 UTC로 돈다. 아침 크론(22:40 UTC = 07:40 KST)에서 그냥
# datetime.now()를 쓰면 scan_date가 '전날'로 찍혀, 저녁 런과 아침 런이 같은
# 날짜에 뒤섞이고 대시보드에는 오늘 날짜가 저녁까지 나타나지 않는다.
KST = timezone(timedelta(hours=9))


def today_kst() -> str:
    """스캔 날짜 라벨(YYYYMMDD). 실행 환경의 TZ와 무관하게 KST 기준."""
    return datetime.now(KST).strftime("%Y%m%d")


def run_type_kst(now=None) -> str:
    """하루 두 런을 가르는 라벨 — KST 정오 이전 시작이면 'am', 이후면 'pm'.

    scan_date 만으로는 아침 런과 저녁 런이 구분되지 않는다. sent_history 는
    PK가 (ticker, send_date)라 두 발송이 아예 한 행으로 접혔고, scan_results 는
    created_at 으로 눈대중할 수는 있어도 질의로 가르기 어려웠다. 런 구분은
    여기 한 곳에서만 정한다.

    경계를 정오에 두는 근거: 아침 크론 22:43 UTC(07:43 KST), 저녁 크론 07:27 UTC(16:27 KST)
    (2026-10-26~, 그 전 21:10·09:40 UTC)에 Actions 큐 지연(아침 중앙 56분, 저녁 중앙 117분)이
    붙어도 정오를 넘나들지 않는다.

    한계 — 저녁 런이 5시간 넘게 밀려 KST 자정을 넘기면 'am'으로 찍힌다
    (실측: 2026-09-07 저녁 런이 00:23 KST 도착). 다만 그런 런은 scan_date 도
    다음 날로 밀리므로 그 날짜에서는 실제로 첫 런이 맞다.

    ALPHARADAR_RUN_TYPE 로 강제할 수 있다 — dry-run 재현과 소급 적재용.
    """
    forced = os.getenv("ALPHARADAR_RUN_TYPE", "").strip().lower()
    if forced in ("am", "pm"):
        return forced
    return "am" if (now or datetime.now(KST)).hour < 12 else "pm"
LOG_DIR   = Path("data/logs")

DEFAULT_CONFIG = {
    "universe": {
        "min_price": 500, "min_market_cap": 200_000_000_000,
        "min_listed_days": 126, "lookback_days": 125,
    },
    "engine_a": {
        "vol_base_days": 60, "vol_recent_days": 5,
        "vol_surge_pct": 0.50,
        "net_buy_recent_days": 5, "net_buy_min_days": 3,
    },
    "engine_b": {"hype_trend_days": 7, "max_negative_sentiment": 0.30,
                  "hype_top_n": 500},
    "cap_tier": {
        "large_threshold": 5_000_000_000_000,
        "mid_threshold":     500_000_000_000,
    },
    # config.yaml이 없을 때만 쓰인다 — load_config()는 병합하지 않고 YAML을
    # 통째로 반환한다. 그래서 여기 값이 낡으면 config.yaml을 지운 순간 조용히
    # 옛 기준으로 돌아간다. config.yaml의 filter 절과 같이 고칠 것.
    "filter": {
        "max_disparity_large": 110,
        "max_disparity_mid":   115,
        "max_disparity_small": 120,
        "min_disparity": 93,
        "require_ma_trend": True,
        "max_rsi": 70,
        "min_sector_peers": 2,
        "min_turnover_ratio":  0.01,
        "min_turnover_amount": 2_000_000_000,
    },
    "scoring": {
        "w_tech": 0.30, "w_text": 0.40, "w_cross": 0.30,
        "w1": 0.30, "w2": 0.40, "w3": 0.30,
        "finbert_model": "snunlp/KR-FinBert-SC",
        "news_count":   10,
        "news_weight":  0.60,
        "dart_weight":  0.40,
        "n_accel_window": 3, "v_surge_rank": 20,
        "strength_top_pct": 0.20,
        "dart_days": 90,
        "dart_positive": {},
    },
    "grade": {"high_interest": 75, "interest": 65, "min_display_score": 55},
    "negative_keywords": [
        "배임","횡령","유상증자","하한가","상장폐지","불성실공시",
        "감사의견거절","자본잠식","회계감리","검찰","구속",
    ],
}

def load_config() -> dict:
    if Path("config.yaml").exists():
        with open("config.yaml", encoding="utf-8") as f:
            return yaml.safe_load(f)
    return DEFAULT_CONFIG

def validate_config(cfg: dict):
    s = cfg["scoring"]
    w_tech  = s.get("w_tech",  s.get("w1", 0))
    w_cross = s.get("w_cross", s.get("w3", 0))
    # P1-4: w_news/w_dart 지정 시 이 둘이 S_text 가중을 대체 (합=w_text 자리)
    if "w_news" in s or "w_dart" in s:
        w_text_eff = s.get("w_news", 0) + s.get("w_dart", 0)
    else:
        w_text_eff = s.get("w_text", s.get("w2", 0))
    w = round(w_tech + w_text_eff + w_cross, 10)
    assert w == 1.0, f"가중치 합계 오류: {w} (w_tech+{'w_news+w_dart' if ('w_news' in s or 'w_dart' in s) else 'w_text'}+w_cross)"

# ══════════════════════════════════════════════════════════════════════════════
# KSIC (한국표준산업분류) 코드 → 한글 업종명 매핑
# ══════════════════════════════════════════════════════════════════════════════
KSIC_DIVISION_MAP = {
    "01": "농업",        "02": "임업",        "03": "어업",
    "05": "광업",        "06": "광업",        "07": "광업",
    "10": "식료품",      "11": "음료",        "12": "담배",
    "13": "섬유",        "14": "의복",        "15": "가죽·신발",
    "16": "목재",        "17": "제지",        "18": "인쇄",
    "19": "석유정제",    "20": "화학",        "21": "제약·바이오",
    "22": "고무·플라스틱","23": "비금속광물제품",
    "24": "철강",        "25": "금속가공",
    "26": "전자·통신장비","27": "정밀·광학기기",
    "28": "전기장비",    "29": "기계장비",
    "30": "자동차",      "31": "기타 운송장비",
    "32": "가구",        "33": "기타 제조",
    "35": "전기·가스",   "36": "수도",
    "37": "하수처리",    "38": "폐기물·재활용", "39": "환경복원",
    "41": "건설",        "42": "전문건설",
    "45": "자동차 판매", "46": "도매·중개",   "47": "소매",
    "49": "육상운송",    "50": "해상운송",    "51": "항공운송",
    "52": "물류·창고",
    "55": "숙박",        "56": "음식·주점",
    "58": "출판",        "59": "영상·음반",   "60": "방송",
    "61": "통신서비스",  "62": "소프트웨어",  "63": "정보서비스",
    "64": "금융",        "65": "보험",        "66": "금융보조서비스",
    "68": "부동산",      "70": "연구개발",
    "71": "전문서비스",  "72": "엔지니어링",  "73": "기타 전문서비스",
    "74": "사업지원",    "75": "임대업",      "76": "임대업",
    "84": "공공행정",    "85": "교육",        "86": "보건",
    "87": "사회복지",    "90": "창작·예술",   "91": "스포츠·오락",
    "94": "협회·단체",   "95": "수리업",      "96": "개인서비스",
}

def _ksic_to_sector(code) -> str:
    if code is None: return ""
    s = str(code).strip()
    if not s or not s[0].isdigit(): return s
    prefix = s[:2]
    return KSIC_DIVISION_MAP.get(prefix, f"기타({s})")

# ══════════════════════════════════════════════════════════════════════════════
# 로깅
# ══════════════════════════════════════════════════════════════════════════════
def setup_logging(date_str: str) -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    fmt = "%(asctime)s [%(levelname)s] %(name)s — %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt, handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(f"data/logs/scanner_{date_str}.log", encoding="utf-8"),
    ])
    return logging.getLogger("main")

logger = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════════════════════════════
# 유틸리티 — 기술적 지표
# ══════════════════════════════════════════════════════════════════════════════
def moving_average(series, days):
    if len(series) < days: return float("nan")
    return float(series.iloc[-days:].mean())

def bizday_slope(series, days=7):
    """엔진 B shadow — 토·일을 뺀 최근 days 개 점의 linear_slope. series=[(YYYY-MM-DD, ratio)].

    DataLab 검색량은 주말에 평일의 10~20% 로 떨어져(2026-10-23 실측), 일별 7점 기울기의 부호가
    창 속 주말 위치로 정해졌다 — 요일 모형과 엔진 B 수의 Spearman 0.82(99런). 공휴일은 빼지 않는다
    (평일 휴장의 검색량 하락은 남는다). 점이 2개 미만이면 0.0."""
    pts = [v for d, v in series
           if datetime.strptime(d, "%Y-%m-%d").weekday() < 5][-days:]
    return linear_slope(pts) if len(pts) >= 2 else 0.0


def linear_slope(values):
    arr = np.array(values, dtype=float)
    if len(arr) < 2 or np.nanmean(arr) == 0: return 0.0
    norm = arr / np.nanmean(arr)
    try: return float(np.polyfit(np.arange(len(norm)), norm, 1)[0])
    except (ValueError, np.linalg.LinAlgError): return 0.0

def disparity(price, ma20):
    if not ma20 or ma20 == 0: return 0.0
    return (price / ma20) * 100

def resistance_top(df):
    if df is None or len(df) < 10: return float("inf")
    threshold = df["거래량"].quantile(0.90)
    price_col = "고가" if "고가" in df.columns else "종가"
    high_vol = df[df["거래량"] >= threshold][price_col]
    return float(high_vol.max()) if not high_vol.empty else float("inf")

def is_top_percentile(value, all_values, pct=0.20):
    if not all_values or value is None: return False
    arr = sorted([v for v in all_values if v is not None], reverse=True)
    if not arr: return False
    cutoff = arr[max(1, int(len(arr)*pct)) - 1]
    return value >= cutoff

def percentile_rank(value, all_values) -> float:
    """value가 all_values 안에서 차지하는 분위(0.0~1.0). 상위일수록 1에 가깝다.

    is_top_percentile의 연속판. 이진 컷오프가 경계 한 칸 차이로 10점을 가르는 문제를
    피하려고 만들었다. 동률은 중간값으로 처리해(≤ 개수와 < 개수의 평균) 같은 값이
    몰려 있을 때 순위가 0이나 1로 쏠리지 않게 한다.
    """
    if value is None: return 0.0
    arr = [v for v in all_values if v is not None]
    if not arr: return 0.0
    below = sum(1 for v in arr if v < value)
    equal = sum(1 for v in arr if v == value)
    return (below + equal / 2.0) / len(arr)

def _subject_ok(text, name, position_threshold=0.3) -> bool:
    """종목명이 이 텍스트의 '주체'인지. 위치(앞 N%) + 횟수(1회면 15자 이내).

    같은 판정이 세 군데에 흩어져 있었다 — NaverClient._is_subject(수집),
    FinBertClient.score_with_confidence(집행), 그리고 아래 shadow. 한 곳으로
    모아 세 경로가 반드시 같은 규칙을 쓰게 한다. 규칙 자체는 그대로다.
    """
    if not text or not name:
        return False
    idx = text.find(name)
    if idx < 0:
        return False
    if idx / max(len(text), 1) >= position_threshold:
        return False
    if text.count(name) < 2 and idx > 15:
        return False
    return True

def calc_rsi(close_series, period=14) -> float:
    if len(close_series) < period+1: return 50.0
    delta = close_series.diff()
    gain  = delta.where(delta>0, 0.0)
    loss  = -delta.where(delta<0, 0.0)
    avg_g = gain.rolling(period).mean().iloc[-1]
    avg_l = loss.rolling(period).mean().iloc[-1]
    if avg_l == 0: return 100.0
    rs = avg_g / avg_l
    return round(float(100 - 100/(1+rs)), 1)

def calc_bb_position(close_series, period=20, std_mult=2) -> float:
    if len(close_series) < period: return 50.0
    ma    = close_series.rolling(period).mean().iloc[-1]
    std   = close_series.rolling(period).std().iloc[-1]
    upper = ma + std_mult*std
    lower = ma - std_mult*std
    width = upper - lower
    if width == 0: return 50.0
    pos = (float(close_series.iloc[-1]) - lower) / width * 100
    return round(max(0.0, min(100.0, pos)), 1)

# ══════════════════════════════════════════════════════════════════════════════
# FinBERT 감성 분석
# ══════════════════════════════════════════════════════════════════════════════
_POSITIVE_KW = ["신고가","급등","수주","호실적","흑자전환","매수추천","자사주",
                "배당","목표가상향","신규계약","FDA승인","실적호조","성장"]
_NEGATIVE_KW = ["급락","실적쇼크","소송","횡령","배임","상장폐지","영업손실",
                "적자전환","검찰","과징금","리콜","부도","구조조정"]

class FinBertClient:
    def __init__(self, model_name="snunlp/KR-FinBert-SC"):
        self.model_name = model_name
        self._pipe = None
        self.mode = "finbert" if _FINBERT_AVAILABLE else "keyword"
        if not _FINBERT_AVAILABLE:
            logger.warning("transformers 미설치 → 키워드 폴백 모드\n  설치: pip install transformers torch")

    def _load(self):
        if self._pipe is not None or not _FINBERT_AVAILABLE: return
        try:
            try:
                import torch
                device = 0 if torch.cuda.is_available() else -1
                device_label = f"GPU (cuda:{device})" if device==0 else "CPU"
            except ImportError:
                device, device_label = -1, "CPU"
            batch = 32 if device==0 else 8
            logger.info(f"FinBERT 로딩: {self.model_name} ({device_label}, batch={batch})")
            self._pipe = hf_pipeline(
                "text-classification", model=self.model_name,
                device=device, truncation=True, max_length=512,
                batch_size=batch,
                top_k=None,
            )
            self.device_label = device_label
            logger.info(f"FinBERT 로드 완료 ({device_label})")
        except Exception as e:
            logger.warning(f"FinBERT 로드 실패 → 키워드 폴백: {e}")
            self.mode = "keyword"

    def analyze(self, texts):
        cleaned = [t.strip() for t in texts if t and len(t.strip()) > 3]
        if not cleaned: return []
        if self.mode == "finbert" and self._pipe:
            try:
                raw = self._pipe(cleaned)
                results = []
                for result in raw:
                    prob = {}
                    for item in result:
                        lbl = item["label"].lower()
                        if lbl in ("positive", "pos", "label_2"):   lbl = "positive"
                        elif lbl in ("negative", "neg", "label_0"): lbl = "negative"
                        else:                                         lbl = "neutral"
                        prob[lbl] = round(item["score"], 4)
                    best_lbl = max(prob, key=prob.get)
                    results.append({
                        "label":    best_lbl,
                        "score":    prob[best_lbl],
                        "pos_prob": prob.get("positive", 0.0),
                        "neg_prob": prob.get("negative", 0.0),
                    })
                return results
            except Exception as e:
                logger.warning(f"FinBERT 분석 실패 → 폴백: {e}")
        results = []
        for text in cleaned:
            pos = sum(1 for kw in _POSITIVE_KW if kw in text)
            neg = sum(1 for kw in _NEGATIVE_KW if kw in text)
            if pos > neg:
                lbl = "positive"
                pos_prob = round(min(0.5 + pos * 0.1, 0.95), 4)
                neg_prob = 0.0
            elif neg > pos:
                lbl = "negative"
                pos_prob = 0.0
                neg_prob = round(min(0.5 + neg * 0.1, 0.95), 4)
            else:
                lbl = "neutral"
                pos_prob = neg_prob = 0.0
            results.append({
                "label":    lbl,
                "score":    pos_prob if lbl == "positive" else neg_prob if lbl == "negative" else 0.5,
                "pos_prob": pos_prob,
                "neg_prob": neg_prob,
            })
        return results

    def score(self, texts):
        s, _, _ = self.score_with_best(texts)
        return s

    def score_with_best(self, texts):
        results = self.analyze(texts)
        if not results: return 50.0, "", 0.0
        diffs = [r["pos_prob"] - r["neg_prob"] for r in results]
        overall = round(max(0.0, min(100.0, 50.0 + np.mean(diffs) * 50.0)), 1)
        cleaned_texts = [t.strip() for t in texts if t and len(t.strip()) > 3]
        best_text, best_pct = "", 0.0
        for text, result in zip(cleaned_texts, results):
            if result["pos_prob"] > best_pct:
                best_pct = result["pos_prob"]
                best_text = text
        return overall, best_text, round(best_pct * 100, 1)

    def score_with_confidence(self, texts, name=None, position_threshold=0.3):
        """
        Phase A.1 — 매핑 신뢰도(confidence) 동시 반환.

        반환: (score, best_headline, headline_pct, confidence)

        반환: (score, best_headline, headline_pct, confidence, raw_score)

        name 이 주어지면 각 텍스트가 _is_subject 통과 비율로 confidence 계산.
        confidence < 0.5 → score=50 (중립), 헤드라인 빈 문자열.

        raw_score는 게이트를 적용하기 '전' 점수다. 점수 자체에는 쓰지 않고 DB에만
        남긴다. 이 게이트는 뉴스 점수의 75%를 정확히 50으로 만들어 가중치 0.24가
        사실상 죽어 있는데(실측: 게이트 통과 기사 26%), 게이트를 열어야 하는지는
        raw와 confidence가 쌓여야 실측으로 판단할 수 있다. 지금은 판단을 보류하고
        근거만 모은다. 유효 기사가 없으면 None.
        """
        if not texts:
            return 50.0, "", 0.0, 0.0, None
        if name:
            valid = [t for t in texts if _subject_ok(t, name, position_threshold)]
            confidence = round(len(valid) / len(texts), 3) if texts else 0.0
            if not valid:
                return 50.0, "", 0.0, confidence, None
            # 게이트에 걸리더라도 raw는 계산해 남긴다 — 나중에 게이트 방식을
            # 바꿨을 때 과거 데이터로 전/후를 비교하려면 이 값이 필요하다.
            raw, headline, pct = self.score_with_best(valid)
            if confidence < 0.5:
                return 50.0, "", 0.0, confidence, raw
            return raw, headline, pct, confidence, raw
        score, headline, pct = self.score_with_best(texts)
        return score, headline, pct, 1.0, score

# ══════════════════════════════════════════════════════════════════════════════
# DB
# ══════════════════════════════════════════════════════════════════════════════
def init_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with _conn() as con:
        con.executescript("""
            CREATE TABLE IF NOT EXISTS scan_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                scan_date TEXT, ticker TEXT, name TEXT, sector TEXT,
                cap_tier TEXT,
                score_total REAL, score_t REAL, score_m REAL, score_d REAL,
                s_text REAL, news_score REAL, dart_score REAL,
                grade TEXT, source TEXT, n_accel INTEGER DEFAULT 0,
                v_surge INTEGER DEFAULT 0, finbert_mode TEXT,
                news_count INTEGER, dart_count INTEGER,
                inst_net INTEGER, foreign_net INTEGER,
                rsi REAL, bb_pos REAL, change_pct REAL,
                vol_slope REAL, net_buy_days INTEGER,
                hype_slope REAL, hype_rank INTEGER, disparity REAL,
                rating_bond TEXT, rating_cp TEXT, fg_sector TEXT,
                fg_industry TEXT, ksic TEXT, largest_holder TEXT,
                t_presurge REAL, score_presurge REAL,
                overheat_pen REAL,
                prev_change_pct REAL, prev_spike_flag INTEGER,
                run_type TEXT DEFAULT 'am',
                created_at TEXT DEFAULT (datetime('now','localtime'))
            );
            -- 엔진 B shadow(2026-10-23~): 현행 일별 7점 기울기 vs 영업일 7점 기울기.
            -- 판정·발송에는 쓰지 않는다. outcomes 일자내 검정 뒤 교체 여부를 정한다.
            CREATE TABLE IF NOT EXISTS hype_shadow (
                scan_date TEXT, run_type TEXT, ticker TEXT,
                hype_slope REAL, hype_slope_bizday REAL, neg_ratio REAL,
                b_live INTEGER, b_bizday INTEGER, last_period TEXT,
                created_at TEXT DEFAULT (datetime('now','localtime')),
                PRIMARY KEY (scan_date, run_type, ticker)
            );
            CREATE TABLE IF NOT EXISTS engine_b_history (
                scan_date TEXT, ticker TEXT, hype_slope REAL,
                PRIMARY KEY (scan_date, ticker)
            );
            -- 저녁 런이 쓴 FDR 종가 스냅숏(2026-10-26~ 측정). 다음 날 아침 런이 같은 날짜 봉을
            -- 다시 받아 대조한다(fdr_close_recheck). 점수·발송에는 쓰지 않는다.
            CREATE TABLE IF NOT EXISTS fdr_close_snapshot (
                scan_date TEXT, run_type TEXT, ticker TEXT, bar_date TEXT, close REAL,
                fetched_at TEXT,
                PRIMARY KEY (scan_date, run_type, ticker)
            );
            -- PK에 run_type 이 있어야 아침·저녁 발송이 갈린다. 없던 시절의 DB는
            -- _migrate_sent_history() 가 테이블을 갈아끼워 맞춘다.
            CREATE TABLE IF NOT EXISTS sent_history (
                ticker TEXT, send_date TEXT, grade TEXT, score REAL,
                run_type TEXT NOT NULL DEFAULT 'am',
                PRIMARY KEY (ticker, send_date, run_type)
            );
            CREATE TABLE IF NOT EXISTS gated_tickers (
                scan_date TEXT, ticker TEXT, reason TEXT,
                ret_5d REAL, ret_20d REAL, w52_proximity REAL,
                PRIMARY KEY (scan_date, ticker)
            );
            -- 대조군 표본. 스캔을 통과한 종목이 정말 나은지 재려면 통과 못 한 쪽이
            -- 있어야 한다. stage로 두 종류를 구분한다.
            --   no_signal : 유니버스는 통과했으나 신호 없음 (POOL_A 미진입)
            --   filtered  : 신호는 있었으나 하드필터 탈락 (reason에 사유)
            -- 전량이 아니라 사유별 표본이다. 비율을 되돌리려면 pool_total을 쓴다.
            CREATE TABLE IF NOT EXISTS pool_history (
                scan_date TEXT, ticker TEXT, stage TEXT, reason TEXT,
                name TEXT, sector TEXT, cap_tier TEXT,
                change_pct REAL, vol_slope REAL, hype_slope REAL,
                rsi REAL, disparity REAL, net_buy_days INTEGER,
                pool_total INTEGER,
                PRIMARY KEY (scan_date, ticker, stage)
            );
            CREATE TABLE IF NOT EXISTS news_articles (
                scan_date TEXT, ticker TEXT, title TEXT, description TEXT,
                link TEXT, pub_date TEXT,
                collected_at TEXT DEFAULT (datetime('now','localtime')),
                PRIMARY KEY (scan_date, ticker, link)
            );
            CREATE INDEX IF NOT EXISTS idx_news_ticker_date
                ON news_articles(ticker, scan_date DESC);
            CREATE TABLE IF NOT EXISTS dart_filings (
                scan_date TEXT, ticker TEXT, title TEXT,
                rcept_no TEXT, rcept_dt TEXT,
                collected_at TEXT DEFAULT (datetime('now','localtime')),
                PRIMARY KEY (scan_date, ticker, title)
            );
            -- 종목목록 스냅샷. FDR의 상장목록 소스가 죽으면 유니버스가 0이 되고
            -- 스캔이 통째로 중단된다(2026-09-08~09 3연속 실패). 마지막으로 성공한
            -- 목록을 여기 남겨 최후 폴백으로 쓴다. 이 DB는 매 런 커밋되므로
            -- CI 러너가 새로 떠도 살아남는다 — data/cache는 그렇지 않다.
            CREATE TABLE IF NOT EXISTS universe_listing (
                market TEXT, snap_date TEXT, payload TEXT,
                saved_at TEXT DEFAULT (datetime('now','localtime')),
                PRIMARY KEY (market)
            );
            CREATE INDEX IF NOT EXISTS idx_dart_ticker_date
                ON dart_filings(ticker, scan_date DESC);
            CREATE INDEX IF NOT EXISTS idx_scan_date_ticker
                ON scan_results(scan_date, ticker);
            CREATE INDEX IF NOT EXISTS idx_scan_ticker
                ON scan_results(ticker, scan_date DESC);
            CREATE INDEX IF NOT EXISTS idx_engine_b_ticker
                ON engine_b_history(ticker, scan_date DESC);
            CREATE INDEX IF NOT EXISTS idx_sent_ticker_date
                ON sent_history(ticker, send_date);
        """)
        # 하루 두 런을 가르는 라벨. scan_results 는 PK가 surrogate id 라 두 런이
        # 이미 공존하지만, 어느 쪽이 저녁 런인지 질의로 가르려면 컬럼이 필요하다.
        cols = [r[1] for r in con.execute("PRAGMA table_info(scan_results)").fetchall()]
        if "run_type" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN run_type TEXT DEFAULT 'am'")
            # ADD COLUMN 은 기존 행을 전부 DEFAULT 로 채운다. 그대로 두면 과거
            # 저녁 런까지 'am'이 되어 컬럼이 제 일을 못 한다. created_at 은 러너
            # (UTC)가 찍은 값이라 +9h가 KST이고, run_type_kst() 와 같은 정오
            # 기준을 그대로 적용하면 된다 — 이 컬럼의 정의 자체가 '정오 이전
            # 시작이냐'이므로 소급 적용은 추정이 아니라 정의대로 채우는 것이다.
            n = con.execute(
                "UPDATE scan_results SET run_type = "
                "  CASE WHEN CAST(strftime('%H', datetime(created_at,'+9 hours')) AS INT) < 12 "
                "       THEN 'am' ELSE 'pm' END "
                "WHERE created_at IS NOT NULL").rowcount
            logger.info(f"DB 마이그레이션: scan_results.run_type 컬럼 추가 완료 (기존 {n}행 소급 판정)")
            cols.append("run_type")
        _migrate_sent_history(con)
        if "cap_tier" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN cap_tier TEXT")
            logger.info("DB 마이그레이션: cap_tier 컬럼 추가 완료")
        # 뉴스 감성 게이트 진단용 — news_conf(매핑 신뢰도), news_raw(게이트 적용 전 점수).
        # 이 둘이 없으면 게이트를 열었을 때 점수가 어떻게 달라지는지 과거 데이터로
        # 재계산할 수 없다(news_score는 이미 게이트가 적용된 값이라 되돌릴 수 없음).
        # A-3 shadow — 수급축 재설계안 병행 계산 결과. 발송·등급에 미사용.
        for _c in ("d_flow", "score_flow"):
            if _c not in cols:
                con.execute(f"ALTER TABLE scan_results ADD COLUMN {_c} REAL")
                logger.info(f"DB 마이그레이션: {_c} 컬럼 추가 완료")
        for _c in ("news_conf", "news_raw"):
            if _c not in cols:
                con.execute(f"ALTER TABLE scan_results ADD COLUMN {_c} REAL")
                logger.info(f"DB 마이그레이션: {_c} 컬럼 추가 완료")
        # master universe 보강 메타 컬럼 (없으면 추가)
        for _c in ("rating_bond","rating_cp","fg_sector","fg_industry","ksic","largest_holder"):
            if _c not in cols:
                con.execute(f"ALTER TABLE scan_results ADD COLUMN {_c} TEXT")
                logger.info(f"DB 마이그레이션: {_c} 컬럼 추가 완료")
        # Task 4: shadow presurge 점수 컬럼 (REAL)
        for _c in ("t_presurge","score_presurge"):
            if _c not in cols:
                con.execute(f"ALTER TABLE scan_results ADD COLUMN {_c} REAL")
                logger.info(f"DB 마이그레이션: {_c} 컬럼 추가 완료")
        # V-Surge → 연속 과열 감점 교체. D점수에서 실제로 뺀 값을 남긴다.
        # 이게 없으면 나중에 감점을 걷어냈을 때의 점수를 과거 데이터로 복원할 수 없다
        # (score_d는 이미 감점이 반영된 값이라 되돌릴 수 없음).
        # D-2 shadow — 뉴스 주체 게이트를 필드별 검사로 바로잡았을 때의 값.
        # 집행은 news_conf 그대로 두고 여기에 병행 기록만 한다. 집행 전환 여부는
        # 이 컬럼이 수 주 쌓인 뒤 개편 ①(s_text 랭킹 제외)과 함께 판단한다.
        for _c in ("news_conf_fixed", "news_raw_fixed"):
            if _c not in cols:
                con.execute(f"ALTER TABLE scan_results ADD COLUMN {_c} REAL")
                logger.info(f"DB 마이그레이션: {_c} 컬럼 추가 완료")
        if "news_field_mix" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN news_field_mix TEXT")
            logger.info("DB 마이그레이션: news_field_mix 컬럼 추가 완료")
        if "overheat_pen" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN overheat_pen REAL")
            logger.info("DB 마이그레이션: overheat_pen 컬럼 추가 완료")
        # D-5 shadow — 전일 급등 → 당일 급락 진입. flag만으로는 나중에 '왜
        # 걸렸나/안 걸렸나'를 되짚을 수 없어 prev_change_pct를 같이 남긴다.
        # 임계를 바꿔 재판정하려면 원값이 있어야 한다.
        if "prev_change_pct" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN prev_change_pct REAL")
            logger.info("DB 마이그레이션: prev_change_pct 컬럼 추가 완료")
        if "prev_spike_flag" not in cols:
            con.execute("ALTER TABLE scan_results ADD COLUMN prev_spike_flag INTEGER")
            logger.info("DB 마이그레이션: prev_spike_flag 컬럼 추가 완료")

def _migrate_sent_history(con):
    """sent_history PK에 run_type 을 넣는다 — (ticker, send_date) → (ticker, send_date, run_type).

    왜: 하루 두 런이 같은 send_date 를 써서 아침 발송과 저녁 발송이 한 행으로
    접혔다. mark_sent 가 강등을 막아 '강한 쪽만' 남겼지만, 실제로 두 번 나간
    알림은 통계에서 한 번으로 세어졌다(실측 20260910: 아침 13 + 저녁 20인데
    기록은 24행 — 9건이 접혔고 그중 7건은 저녁 값으로 덮여 아침 기록이 사라졌다).

    SQLite는 PK를 바꿀 수 없어 새 테이블을 만들어 갈아끼운다. 기존 행은 어느
    런이었는지 복원할 수 없으므로 전부 'am'으로 둔다 — 접힌 행이 아침이든
    저녁이든 '그 날 최소 한 번은 나갔다'는 사실은 그대로 보존된다.
    """
    cols = [r[1] for r in con.execute("PRAGMA table_info(sent_history)").fetchall()]
    if "run_type" in cols:
        return
    before = con.execute("SELECT COUNT(*) FROM sent_history").fetchone()[0]
    # executescript 는 암묵적으로 먼저 COMMIT 해서 DROP/RENAME 이 트랜잭션 밖으로
    # 나간다. 도중에 죽으면 발송 이력이 통째로 날아갈 수 있으므로 한 트랜잭션
    # 안에서 한 문장씩 돈다 — 실패하면 _conn() 의 rollback 이 전부 되돌린다.
    con.execute("""
        CREATE TABLE sent_history_new (
            ticker TEXT, send_date TEXT, grade TEXT, score REAL,
            run_type TEXT NOT NULL DEFAULT 'am',
            PRIMARY KEY (ticker, send_date, run_type)
        )""")
    con.execute("""
        INSERT INTO sent_history_new (ticker, send_date, grade, score, run_type)
            SELECT ticker, send_date, grade, score, 'am' FROM sent_history""")
    con.execute("DROP TABLE sent_history")
    con.execute("ALTER TABLE sent_history_new RENAME TO sent_history")
    con.execute("CREATE INDEX IF NOT EXISTS idx_sent_ticker_date "
                "ON sent_history(ticker, send_date)")
    after = con.execute("SELECT COUNT(*) FROM sent_history").fetchone()[0]
    if after != before:
        raise RuntimeError(f"sent_history 마이그레이션에서 행이 유실됐다: {before} → {after}")
    logger.info(f"DB 마이그레이션: sent_history PK에 run_type 추가 완료 ({after}행 보존)")


@contextmanager
def _conn():
    con = sqlite3.connect(DB_PATH); con.row_factory = sqlite3.Row
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()

# dry-run 은 scan_results 에 쓰지 않는다. 쓰면 같은 회차의 본 런과 행이 섞이고,
# 회차 가드가 그 행을 '이미 돈 런'으로 읽는다. main() 이 --dry-run 일 때 켠다.
_SCAN_RESULTS_READONLY = False


def save_scan_results(results, scan_date, run_type=None):
    if _SCAN_RESULTS_READONLY:
        logger.info(f"dry-run — scan_results 기록 생략 ({len(results)}행)")
        return
    if run_type is None:
        run_type = run_type_kst()
    with _conn() as con:
        for r in results:
            con.execute("""INSERT OR REPLACE INTO scan_results
                (scan_date,ticker,name,sector,cap_tier,score_total,score_t,score_m,score_d,
                 s_text,news_score,dart_score,grade,source,n_accel,v_surge,
                 finbert_mode,news_count,dart_count,inst_net,foreign_net,
                 rsi,bb_pos,change_pct,vol_slope,net_buy_days,
                 hype_slope,hype_rank,disparity,
                 rating_bond,rating_cp,fg_sector,fg_industry,ksic,largest_holder,
                 t_presurge,score_presurge,news_conf,news_raw,d_flow,score_flow,
                 overheat_pen,news_conf_fixed,news_raw_fixed,news_field_mix,
                 prev_change_pct,prev_spike_flag,run_type)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (scan_date, r["ticker"], r.get("name"), r.get("sector"),
                 r.get("cap_tier"),
                 r.get("score"), r.get("t"), None, r.get("d"),
                 r.get("s_text"), r.get("news_score"), r.get("dart_score"),
                 r.get("grade"), r.get("source"),
                 int(r.get("n_accel",False)), int(r.get("v_surge",False)),
                 r.get("finbert_mode"), r.get("news_count",0), r.get("dart_count",0),
                 r.get("inst_net",0), r.get("foreign_net",0),
                 r.get("rsi",50), r.get("bb_pos",50), r.get("change_pct",0),
                 r.get("vol_slope"), r.get("net_buy_days"),
                 r.get("hype_slope"), r.get("hype_rank"), r.get("disparity"),
                 r.get("rating_bond"), r.get("rating_cp"), r.get("fg_sector"),
                 r.get("fg_industry"), r.get("ksic"), r.get("largest_holder"),
                 # t_presurge·score_presurge·d_flow·score_flow·news_*_fixed·news_field_mix·
                 # prev_change_pct·prev_spike_flag 는 shadow 실험 컬럼이다. 계산은
                 # 2026-10-02 정리에서 걷어냈고(archive/pre-cleanup-20261002), 기존 DB
                 # 호환을 위해 컬럼만 남겨 NULL 을 쓴다 — 0 이 아니라 '기록 안 함'이다.
                 None, None,
                 r.get("news_conf"), r.get("news_raw"),
                 None, None,
                 r.get("overheat_pen"),
                 None, None,
                 None,
                 None, None,
                 run_type))

def save_engine_b_history(tickers, precomputed, scan_date):
    with _conn() as con:
        for t in tickers:
            slope = precomputed.get(t,{}).get("hype_slope",0)
            con.execute("INSERT OR REPLACE INTO engine_b_history VALUES (?,?,?)", (scan_date,t,slope))

def save_hype_shadow(rows, scan_date, run_type):
    """엔진 B shadow 행 저장. dry-run 은 쓰지 않는다(scan_results 와 같은 규칙)."""
    if _SCAN_RESULTS_READONLY or not rows:
        return
    with _conn() as con:
        con.executemany("INSERT OR REPLACE INTO hype_shadow (scan_date, run_type, ticker, hype_slope, "
                        "hype_slope_bizday, neg_ratio, b_live, b_bizday, last_period) "
                        "VALUES (?,?,?,?,?,?,?,?,?)",
                        [(scan_date, run_type, *r) for r in rows])


def save_gated_tickers(rows, scan_date):
    """Task 3 반사실 기록 — 과열 필터로 제거된 종목을 결과 추적용으로 영속."""
    with _conn() as con:
        for r in rows:
            con.execute(
                "INSERT OR REPLACE INTO gated_tickers VALUES (?,?,?,?,?,?)",
                (scan_date, r["ticker"], r["reason"],
                 r.get("ret_5d"), r.get("ret_20d"), r.get("w52_proximity")))

def sample_pool(tickers, precomputed, scan_date, stage, reason, n, pool_total):
    """대조군 표본을 뽑아 pool_history 행으로 만든다.

    시드를 scan_date+stage+reason으로 고정한다. 같은 날 두 런이 같은 종목을 뽑게
    되는데, PK가 (scan_date,ticker,stage)라 중복은 자연히 합쳐져 행이 낭비되지
    않는다. 재현도 되므로 나중에 "그날 왜 이 종목이 뽑혔나"를 되짚을 수 있다.

    pool_total은 표본을 뽑기 전 모집단 크기다. 이게 없으면 나중에 표본 비율을
    복원할 수 없어 "몇 개 중 몇 개"를 못 따진다.
    """
    pool = sorted(tickers)          # set 순회 순서는 실행마다 달라 시드가 무의미해진다
    if not pool:
        return []
    rng = random.Random(f"{scan_date}:{stage}:{reason}")
    picked = rng.sample(pool, min(n, len(pool)))
    rows = []
    for t in picked:
        p = precomputed.get(t, {})
        rows.append({
            "ticker": t, "stage": stage, "reason": reason,
            "name": p.get("name", t), "sector": p.get("sector", "기타"),
            "cap_tier": p.get("cap_tier", "large"),
            "change_pct": p.get("change_pct", 0.0), "vol_slope": p.get("vol_slope", 0.0),
            "hype_slope": p.get("hype_slope", 0.0), "rsi": p.get("rsi", 50.0),
            "disparity": p.get("disparity", 0.0), "net_buy_days": p.get("net_buy_days", 0),
            "pool_total": pool_total,
        })
    return rows


def save_pool_history(rows, scan_date):
    """대조군 표본 영속. 스캔 통과군과 비교할 상대가 없으면 성과를 해석할 수 없다."""
    if not rows:
        return 0
    with _conn() as con:
        for r in rows:
            con.execute(
                "INSERT OR REPLACE INTO pool_history VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (scan_date, r["ticker"], r["stage"], r["reason"],
                 r.get("name"), r.get("sector"), r.get("cap_tier"),
                 r.get("change_pct"), r.get("vol_slope"), r.get("hype_slope"),
                 r.get("rsi"), r.get("disparity"), r.get("net_buy_days"),
                 r.get("pool_total")))
    return len(rows)


def save_news_articles(news_items: dict, scan_date: str) -> int:
    """스캔에 실제로 쓰인 기사를 보존한다.

    이걸 남기지 않으면 '그때 왜 잡혔는지'를 나중에 확인할 수 없다. NAVER 검색
    API에는 기간 필터가 없어 지나간 날짜의 기사는 소급 조회가 불가능하다.
    PK가 (scan_date, ticker, link)라 같은 날 두 번 돌아도 중복되지 않는다.

    엔티티(&quot; 등) 디코딩은 여기서만 한다. 점수용 문자열(item_to_text)을 건드리면
    FinBERT 입력이 달라져 과거 점수와 비교가 깨진다.
    """
    import html as _html
    n = 0
    with _conn() as con:
        for ticker, items in news_items.items():
            for it in items:
                link = (it.get("link") or "").strip()
                if not link:
                    continue   # PK 구성요소라 링크 없으면 보관 불가
                con.execute(
                    "INSERT OR REPLACE INTO news_articles "
                    "(scan_date, ticker, title, description, link, pub_date) "
                    "VALUES (?,?,?,?,?,?)",
                    (scan_date, ticker, _html.unescape(it.get("title", "")),
                     _html.unescape(it.get("desc", "")), link, it.get("pub", "")))
                n += 1
    return n


def save_dart_filings(dart_items: dict, scan_date: str) -> int:
    """스캔에 쓰인 공시 제목을 보존한다.

    공시 점수(dart_score)는 7건 남짓을 평균 내어 50 근처로 뭉개지는데(실측:
    70%가 40~60 구간), 산식을 바꿔 재계산하려면 제목 원본이 필요하다. 뉴스에서
    겪은 '되돌릴 수 없음'을 반복하지 않기 위한 것이다.

    PK는 (scan_date, ticker, title) — 채점도 제목 기준으로 중복을 제거하므로
    같은 기준을 쓴다. rcept_no는 조회용으로 함께 남긴다.
    """
    n = 0
    with _conn() as con:
        for ticker, items in dart_items.items():
            for it in items:
                title = (it.get("title") or "").strip()
                if not title:
                    continue
                con.execute(
                    "INSERT OR REPLACE INTO dart_filings "
                    "(scan_date, ticker, title, rcept_no, rcept_dt) VALUES (?,?,?,?,?)",
                    (scan_date, ticker, title,
                     it.get("rcept_no", ""), it.get("rcept_dt", "")))
                n += 1
    return n


def get_engine_b_history(ticker, scan_date=None, window_days=3):
    """기준일(scan_date) '이전' window_days*2 캘린더일 창의 엔진B 이력만 반환.
    버그 수정: 기존 LIMIT 방식은 수개월 전 이력이 N-Accel을 영구 발화시키고,
    당일 자기 기록까지 포함해 'both' 종목이 자동 +15되던 문제가 있었다.
    scan_date < 기준일 → 당일 자기기록 제외, scan_date >= 하한 → 과거 이력 제외."""
    if not scan_date:
        scan_date = today_kst()
    try:
        base = datetime.strptime(str(scan_date), "%Y%m%d")
    except (ValueError, TypeError):
        scan_date = today_kst(); base = datetime.strptime(scan_date, "%Y%m%d")
    lower = (base - timedelta(days=window_days*2)).strftime("%Y%m%d")
    with _conn() as con:
        rows = con.execute(
            "SELECT scan_date FROM engine_b_history "
            "WHERE ticker=? AND scan_date < ? AND scan_date >= ? "
            "ORDER BY scan_date DESC",
            (ticker, scan_date, lower)).fetchall()
    return [r["scan_date"] for r in rows]

def get_watch_history(tickers, scan_date):
    """종목별 누적 관찰 이력 — {ticker: (누적등장, 최초이후경과, 직전공백)}.

    ※ 아래 수치는 전부 pooled 이고 일자내로는 재현되지 않는다(2026-09-11 재검증,
    docs/watch_history_check_20260911.md). watch_n 이 달력 시간과 얽혀 있어 pooled
    비교가 국면 비교로 오염된다. 일자내로는 fwd1·fwd5·fwd10 무차이고, '공백0' 은
    이 함수의 gap(최솟값 1)과 정의가 다르다. 카드 표식·정렬 근거에서 뺐다 —
    숫자만 카드에 싣는다. 인용할 때는 이 두 가지를 같이 적을 것.

    등급을 대신할 지표로 도입했었다. 실측(3,024건/469종목/64일, D+1 시가 진입 후 10일 내
    구간 최고가)에서 점수보다 훨씬 강했다.

      누적 등장 Spearman +0.187 (20일 +0.152)   vs   종합점수 -0.068
      첫 등장   n=462  +10% 26.6%  평균 6.08  중앙 -0.14   ← 처음 뜬 종목은 무의미
      4~6회     n=727  +10% 42.0%  평균 13.52
      7회 이상 vs 1~2회: 평균 10.79 vs 6.91 (p=0.0000)

    최초 등장 후 경과도 같이 본다. 8~14일 구간이 +10% 54.0%, 평균 17.76으로 최고다.

    직전 공백(마지막 등장 이후 건너뛴 스캔일 수)은 별개 신호다. 매일 붙어 있는
    종목보다 쉬었다 다시 나온 쪽이 낫다 — 연속(공백0) 평균 11.09 vs 4~7일 공백 15.71.
    같은 누적 등장 안에서 연속 3회 이상은 오히려 성과가 낮았다(4~6회 구간에서
    15.84 → 11.94). 매일 뜨는 것은 이미 움직이는 종목이고, 쉬었다 나온 것은
    눌림 뒤 신호가 다시 붙은 것으로 보인다.

    공백은 달력일이 아니라 '스캔일 칸' 수로 센다(분석과 같은 기준). 하루 두 런은
    같은 scan_date라 DISTINCT로 하루 1칸으로 접는다.
    """
    if not tickers:
        return {}
    with _conn() as con:
        days = [r[0] for r in con.execute(
            "SELECT DISTINCT scan_date FROM scan_results WHERE scan_date < ? ORDER BY scan_date",
            (scan_date,))]
        idx = {d: i for i, d in enumerate(days)}
        cur = len(days)                      # 오늘은 마지막 칸 다음
        out = {}
        for t in tickers:
            rows = [r[0] for r in con.execute(
                "SELECT DISTINCT scan_date FROM scan_results "
                "WHERE ticker=? AND scan_date < ? ORDER BY scan_date", (t, scan_date))]
            if not rows:
                out[t] = (0, 0, None)
                continue
            out[t] = (len(rows), cur - idx[rows[0]], cur - idx[rows[-1]])
    return out


_GRADE_RANK = {"참고": 0, "주시": 1, "집중": 2}

def mark_sent(ticker, scan_date, grade, score, run_type=None):
    """그날 그 종목이 발송된 사실을 남긴다. 등급은 강등되지 않는다.

    PK는 (ticker, send_date, run_type)이다. 예전에는 run_type 이 없어 하루 두
    런이 한 행으로 접혔다. INSERT OR REPLACE 이던 시절에는 나중 런이 앞 런을
    통째로 갈아쳐서, 아침에 집중으로 상세 카드가 나간 종목이 저녁에 참고로
    떨어지면 기록이 참고로 바뀌고 실제로 받은 알림이 통계에서 사라졌다 —
    집중 5건·주시 26건이 그렇게 묻혔다(라온시큐어 집중 78.4 → 참고 64.9 등).
    강등 금지를 넣어 덮어쓰기는 막았지만, 그래도 두 발송이 한 행이라 20260910
    아침 13 + 저녁 20이 24행으로 접혔다. run_type 을 PK에 넣어 갈랐다.

    강등 금지·같은 등급이면 높은 점수 유지는 그대로 두되, 이제 같은
    (ticker, send_date, run_type) 안에서만 적용된다. 한 런이 같은 종목을 두 번
    보내는 일은 없으므로 사실상 그 런의 첫 기록이 남는다.
    """
    if run_type is None:
        run_type = run_type_kst()
    with _conn() as con:
        row = con.execute(
            "SELECT grade, score FROM sent_history "
            "WHERE ticker=? AND send_date=? AND run_type=?",
            (ticker, scan_date, run_type)).fetchone()
        if row is not None:
            old_rank = _GRADE_RANK.get(row["grade"], -1)
            new_rank = _GRADE_RANK.get(grade, -1)
            if new_rank < old_rank:
                return
            if new_rank == old_rank and (row["score"] or 0) >= (score or 0):
                return
        con.execute(
            "INSERT OR REPLACE INTO sent_history "
            "(ticker, send_date, grade, score, run_type) VALUES (?,?,?,?,?)",
            (ticker, scan_date, grade, score, run_type))

# ══════════════════════════════════════════════════════════════════════════════
# API 클라이언트
# ══════════════════════════════════════════════════════════════════════════════
class DartClient:
    def __init__(self):
        self.api_key = os.getenv("DART_API_KEY","")
        if not self.api_key: logger.warning("DART_API_KEY 없음")

    def _get(self, endpoint, params, retries=3):
        params["crtfc_key"] = self.api_key
        for attempt in range(retries):
            try:
                r = requests.get(f"https://opendart.fss.or.kr/api/{endpoint}",
                                 params=params, timeout=10)
                if r.status_code == 429:
                    wait = 2 ** (attempt + 1)
                    logger.warning(f"DART rate limit → {wait}초 대기")
                    time.sleep(wait)
                    continue
                if r.status_code == 403: return {}
                r.raise_for_status()
                data = r.json()
                if data.get("status") not in ("000", None): return {}
                return data
            except Exception as e:
                if attempt < retries - 1:
                    time.sleep(2 ** attempt)
                else:
                    logger.debug(f"DART API 최종 실패 ({endpoint}): {e}")
                    return {}
        return {}

    _DART_PUBLICATION_TYPES = ["A", "B", "C", "I"]

    def get_report_items(self, corp_code, days=90):
        """공시 목록 — 제목에 접수번호·접수일자를 함께 반환.

        점수 계산에 쓰이는 제목 목록의 순서·중복제거 방식은 예전과 동일하게 유지한다.
        """
        if not self.api_key or not corp_code: return []
        bgn = (datetime.now()-timedelta(days=days)).strftime("%Y%m%d")
        end = datetime.now().strftime("%Y%m%d")
        items = []
        for pty in self._DART_PUBLICATION_TYPES:
            data = self._get("list.json", {
                "corp_code":corp_code, "bgn_de":bgn, "end_de":end,
                "pblntf_ty":pty, "page_count":"20",
            })
            for r in data.get("list", []):
                nm = r.get("report_nm")
                if nm:
                    items.append({"title": nm,
                                  "rcept_no": r.get("rcept_no", ""),
                                  "rcept_dt": r.get("rcept_dt", "")})
            time.sleep(0.12)
        seen, unique = set(), []
        for it in items:
            if it["title"] not in seen:
                seen.add(it["title"]); unique.append(it)
        return unique


# ══════════════════════════════════════════════════════════════════════════════
# 공시 임팩트 분류 (Phase 2)
# ══════════════════════════════════════════════════════════════════════════════
DART_IMPACT_CATEGORIES = {
    "strong_positive": {
        "score": 75,
        "label": "🟢 강호재",
        "keywords": [
            "단일판매ㆍ공급계약", "단일판매·공급계약", "단일판매.공급계약",
            "공급계약체결",
            "영업양수", "영업양도",
            "자기주식취득결정", "자기주식 취득 결정",
            "자기주식취득 결과", "자기주식 취득 결과",
            "자기주식취득신탁계약체결", "자기주식취득 신탁계약",
            "무상증자", "주식분할",
            "현금배당", "현금ㆍ현물배당", "현금·현물배당", "특별배당",
            "타법인 주식 및 출자증권 취득", "타법인주식및출자증권취득",
            "흡수합병", "합병결정",
            "임상시험계획승인", "임상2상승인", "임상3상승인",
            "품목허가", "신약허가", "특허취득",
            "조건부지정승인",
            "주식소각결정", "주식소각",
            "이익소각", "자기주식소각",
            "이익소각결정", "자기주식소각결정",
        ],
    },
    "mild_positive": {
        "score": 60,
        "label": "🟡 중립",
        "keywords": [
            "사업보고서", "분기보고서", "반기보고서",
            "주식배당", "정관변경", "주주총회",
            "임원ㆍ주요주주특정증권등소유상황보고",
        ],
    },
    "negative": {
        "score": 25,
        "label": "⚫ 부정",
        "keywords": [
            "유상증자",
            "전환사채권발행결정", "신주인수권부사채권발행결정",
            "교환사채권발행결정",
            "주요사항보고서(전환사채권발행결정)",
            "주요사항보고서(신주인수권부사채권발행결정)",
            "주요사항보고서(유상증자결정)",
            "자기주식처분결정", "자기주식 처분 결정",
            "자기주식처분 결과", "자기주식 처분 결과",
            "불성실공시법인지정", "불성실공시",
            "관리종목지정",
            "투자주의환기종목지정", "투자위험종목지정", "투자경고종목지정",
            "회계감리", "감사의견거절", "감사범위제한", "감사의견한정",
            "자본잠식", "유보율감소",
            "횡령", "배임",
            "감자결정", "무상감자",
            "회생절차", "파산", "부도",
            "주식매매거래정지", "거래정지",
            "상장적격성실질심사", "상장폐지",
            "임상시험중단", "임상실패", "품목허가취소",
        ],
    },
}

def classify_dart_title(title: str) -> tuple[str, int]:
    if not title: return ("neutral", 50)
    t = title.replace(" ", "")
    for cat in ("negative", "strong_positive", "mild_positive"):
        for kw in DART_IMPACT_CATEGORIES[cat]["keywords"]:
            if kw.replace(" ", "") in t:
                return (cat, DART_IMPACT_CATEGORIES[cat]["score"])
    return ("neutral", 50)

def calc_dart_keyword_score(titles: list[str]) -> tuple[float, str]:
    if not titles: return (50.0, "")
    classified = [(t, *classify_dart_title(t)) for t in titles]
    weighted_sum, weight_total = 0.0, 0.0
    for _, cat, sc in classified:
        w = 2.0 if cat == "negative" else 1.0
        weighted_sum += sc * w
        weight_total += w
    avg_score = weighted_sum / weight_total if weight_total > 0 else 50.0

    non_neutral = [(t, cat, sc) for t, cat, sc in classified if cat != "neutral"]
    if non_neutral:
        best = min(non_neutral, key=lambda x: (-abs(x[2] - 50), x[2]))
        max_impact = best[2]
        best_title = best[0]
    else:
        max_impact = 50
        best_title = ""

    score = max_impact * 0.7 + avg_score * 0.3
    return (round(score, 1), best_title)


# 표시용 공시 제목은 점수용과 분리한다.
# calc_dart_keyword_score의 best_title은 '감성 영향도'로 뽑히고 그대로 max_impact가
# 되어 점수에 들어간다. 그 기준으로는 형식적 절차 공시가 실질 공시를 이긴다 —
# 20260813 금호타이어는 공시 5건 중 '주주총회소집결의'(mild_positive 60)가
# '연결재무제표기준영업(잠정)실적'(사전에 없어 neutral 50)을 눌렀다.
# 사전을 고치면 dart_score와 발송 구성까지 움직이므로, 표시 순위만 따로 매긴다.
_DART_PROCEDURAL: tuple[str, ...] = (
    "주주총회소집결의", "주주명부폐쇄", "기준일설정",
    "기업설명회", "IR개최", "결산실적공시예고",
    "정관변경", "특정증권등소유상황보고",
)


def pick_dart_display_title(titles: list[str]) -> str:
    """메시지에 띄울 공시 한 건. 실질 정보가 있는 쪽을 우선하고 절차성 공시는 뒤로 민다.
    점수에는 관여하지 않는다."""
    if not titles:
        return ""

    def _procedural(t: str) -> bool:
        s = t.replace(" ", "")
        return any(k.replace(" ", "") in s for k in _DART_PROCEDURAL)

    pool = [t for t in titles if not _procedural(t)] or titles
    # 같은 pool 안에서는 감성 영향도가 큰 것 → 동점이면 악재 우선.
    # 동점 처리를 빠뜨리면 거래정지가 가려진다: 데이타솔루션은 '주권매매거래정지'(25)와
    # '단일판매ㆍ공급계약체결'(75)이 |영향도|=25로 같아, 수집 순서만으로 호재가 이겼다.
    # 점수용 best_title도 같은 이유로 악재를 우선한다(min의 두 번째 키).
    best = max(pool,
               key=lambda t: (abs(classify_dart_title(t)[1] - 50),
                              -classify_dart_title(t)[1]))
    # DART 원문에는 제목 중간에 공백이 길게 들어간다
    # ("주권매매거래정지              (무상증자)"). 표시용이므로 여기서 정리한다.
    return " ".join(best.split())


# ══════════════════════════════════════════════════════════════════════════════
# 뉴스-종목 매핑 정밀화 — Phase A 모듈 상수 + 단어 경계 헬퍼
# ══════════════════════════════════════════════════════════════════════════════
# 자회사·계열사 접미사: 종목명 직후 이게 붙으면 별도 회사로 판단 (B2)
_SUBSIDIARY_SUFFIXES: tuple[str, ...] = (
    "서비스", "판매", "유통", "물류", "증권", "생명", "화재", "카드",
    "캐피탈", "건설", "에너지", "솔루션", "메디신", "헬스케어", "케미칼",
    "산업", "엔지니어링", "투자", "자산운용", "홀딩스", "지주",
)
# 우선주 접미사: 긴 패턴 우선 매칭(우B → 우) (B4)
_PREFERRED_SUFFIXES: tuple[str, ...] = ("우B", "우C", "우", "1우", "2우B", "3우C")
# 짧은 종목명에 강제할 컨텍스트 토큰 (B1)
_CTX_TOKENS: tuple[str, ...] = (
    "주식", "주가", "상장", "시총", "증권", "투자", "거래량", "공시",
    "실적", "매수", "매도", "수주", "공급계약", "배당", "신고가",
)
# 시황 기사 표지 토큰 (B3)
_MARKET_TOKENS: tuple[str, ...] = (
    "코스피", "코스닥", "KOSPI", "KOSDAQ", "지수", "시황", "마감", "개장",
)
# 한국어 조사 — 긴 것 우선 (greedy match) (WB)
_KO_PARTICLES: tuple[str, ...] = (
    "으로서", "으로써", "에서", "에게", "한테", "께서", "부터", "까지", "마저",
    "조차", "이라", "으로", "라고", "이다",
    "이", "가", "은", "는", "을", "를", "도", "만", "의", "에", "와", "과",
    "로", "께", "뿐", "야", "랑",
)

def _hangul(c: str) -> bool:
    return bool(c) and "\uac00" <= c <= "\ud7a3"

def _has_word_boundary(text: str, idx: int, name_len: int) -> bool:
    """
    종목명 직후가 단어 경계인지 검사 (WB).
      - 텍스트 끝             → True
      - 비한글(공백/구두점/숫자/영문) → True
      - 한글이지만 한국어 조사로 시작하고 그 조사 다음이 비한글 → True
      - 그 외(한글 합성어 가능성) → False (예: 오리온자리)
    """
    tail = text[idx + name_len:]
    if not tail:
        return True
    if not _hangul(tail[0]):
        return True
    for p in _KO_PARTICLES:
        if tail.startswith(p):
            rest = tail[len(p):]
            if not rest or not _hangul(rest[0]):
                return True
    return False


class NaverClient:
    """
    네이버 Open API 클라이언트 — N개 키 지원, API별 독립 회전.
    환경변수 (최대 9개 자동 감지):
      NAVER_CLIENT_ID  + NAVER_CLIENT_SECRET            (키 1)
      NAVER_CLIENT_ID_2 + NAVER_CLIENT_SECRET_2         (키 2)
      ... up to _9
    """
    def __init__(self):
        self.keys: list[tuple[str, str]] = []
        cid  = os.getenv("NAVER_CLIENT_ID", "").strip()
        csec = os.getenv("NAVER_CLIENT_SECRET", "").strip()
        if cid and csec:
            self.keys.append((cid, csec))
        for i in range(2, 10):
            cid  = os.getenv(f"NAVER_CLIENT_ID_{i}", "").strip()
            csec = os.getenv(f"NAVER_CLIENT_SECRET_{i}", "").strip()
            if cid and csec:
                self.keys.append((cid, csec))

        self.client_id     = self.keys[0][0] if self.keys else ""
        self.client_secret = self.keys[0][1] if self.keys else ""

        self._key_idx: dict[str, int] = {"datalab": 0, "search": 0}
        self._key_lock = threading.Lock()

        if not self.keys:
            logger.warning("NAVER_CLIENT_ID 없음 — mock 관심 지수 사용")
        elif len(self.keys) > 1:
            logger.info(f"NaverClient: {len(self.keys)}개 키 로드 (DataLab·검색 독립 회전)")

    def _current_headers(self, kind: str) -> dict:
        if not self.keys:
            return {}
        idx = self._key_idx.get(kind, 0)
        if idx >= len(self.keys):
            idx = len(self.keys) - 1
        cid, csec = self.keys[idx]
        return {"X-Naver-Client-Id": cid,
                "X-Naver-Client-Secret": csec,
                "Content-Type": "application/json"}

    def _rotate_key(self, kind: str, attempted_idx: int) -> bool:
        with self._key_lock:
            current = self._key_idx.get(kind, 0)
            if current > attempted_idx:
                return True
            if current + 1 >= len(self.keys):
                return False
            self._key_idx[kind] = current + 1
            logger.info(f"Naver {kind} 키{current+1} 한도/인증 오류 → 키{current+2} 전환")
            return True

    def _mock(self, days):
        base = random.uniform(30,70)
        return [max(0,base+i*random.uniform(0,3)+random.uniform(-5,5)) for i in range(days)]

    def get_trend(self, keyword, days=7):
        if not self.keys: return self._mock(days)
        return [r for _, r in self.get_trend_series(keyword, days)[-days:]]

    def get_trend_series(self, keyword, days=7):
        """DataLab 일별 검색량 [(YYYY-MM-DD, ratio), ...] — 요청 창(days+5일) 전체. 실패면 [].
        get_trend 는 이 끝 days 점의 ratio 만 쓴다(기존 동작 그대로)."""
        if not self.keys:
            today = datetime.now()
            return [((today - timedelta(days=days - i)).strftime("%Y-%m-%d"), v)
                    for i, v in enumerate(self._mock(days))]
        body = {"startDate":(datetime.now()-timedelta(days=days+5)).strftime("%Y-%m-%d"),
                "endDate":datetime.now().strftime("%Y-%m-%d"),
                "timeUnit":"date",
                "keywordGroups":[{"groupName":keyword,"keywords":[keyword]}]}
        MAX_NET = 2
        MAX_KEY_ROTATIONS = len(self.keys)
        MAX_BURST_RETRY = 3
        BURST_BACKOFF = [0.5, 1.0, 2.0]
        net_attempts = 0
        rotations = 0
        while True:
            attempted_idx = self._key_idx.get("datalab", 0)
            try:
                r = None
                for burst_try in range(MAX_BURST_RETRY):
                    r = requests.post("https://openapi.naver.com/v1/datalab/search",
                                      json=body, headers=self._current_headers("datalab"),
                                      timeout=(4, 8))
                    if r.status_code == 429 and burst_try < MAX_BURST_RETRY - 1:
                        time.sleep(BURST_BACKOFF[burst_try])
                        continue
                    break
                if r.status_code in (429, 401):
                    if rotations < MAX_KEY_ROTATIONS and self._rotate_key("datalab", attempted_idx):
                        rotations += 1
                        continue
                    logger.warning(f"DataLab 한도/인증 오류({r.status_code}) ({keyword}) — 모든 키 소진")
                    return []
                r.raise_for_status()
                results = r.json().get("results",[])
                if not results: return []
                return [(d["period"], d["ratio"]) for d in results[0].get("data",[])]
            except (requests.exceptions.Timeout,
                    requests.exceptions.ConnectionError) as e:
                net_attempts += 1
                if net_attempts < MAX_NET:
                    time.sleep(0.5 * net_attempts)
                    continue
                logger.warning(f"DataLab 타임아웃 ({keyword}): {e}")
                return []
            except requests.exceptions.HTTPError as e:
                logger.warning(f"DataLab 실패 ({keyword}): {e}")
                return []
            except Exception as e:
                logger.warning(f"DataLab 실패 ({keyword}): {e}")
                return []

    _AD_MARKERS = [
        "[광고]","[PR]","[협찬]","[이벤트]","보도자료","제공","후원",
        "무료체험","할인쿠폰","신청하세요","이벤트 참여","~하는 방법",
    ]

    # 봇 생성 주가 요약 — "OO 주가, 7월 21일 6,040원 7.86% 상승 마감" 류.
    # 정보 가치가 0인데 '7.86% 상승' 같은 문구가 감성 모델에 들어가면 가짜 양성을
    # 만든다. 더 나쁜 건 이 유형이 종목명으로 시작해 매핑 신뢰도 게이트를 항상
    # 통과한다는 점이다(실측: 데이타솔루션 8/5 수집 6건 중 게이트를 통과한 유일한
    # 기사가 이 봇 기사였다). 거르지 않으면 감성 점수가 봇 기사만 반영하게 된다.
    # 날짜 + 금액/퍼센트를 모두 요구해 일반 기사("주가, 7월 들어 30% 상승")는
    # 걸리지 않게 한다.
    _BOT_PRICE_SUMMARY_RE = re.compile(
        r"주가,\s*\d{1,2}\s*월\s*\d{1,2}\s*일.*?[\d,]+\s*(?:원|%)")

    def _is_ad(self, text: str) -> bool:
        return any(m in text for m in self._AD_MARKERS)

    def _is_bot_summary(self, title: str) -> bool:
        return bool(self._BOT_PRICE_SUMMARY_RE.search(title))

    def _is_subject(self, text: str, name: str, position_threshold: float = 0.3) -> bool:
        """
        Phase A.1 (B7) — 종목명이 텍스트의 '주체'인지 검증.

        외부 보고서 6건 매핑 오염 사례 대응:
          한솔홀딩스 ← 서한 / 키스트론 ← 산일전기 /
          예스티 ← 주성엔지니어링 / 삼영전자 ← 에스피지 /
          디케이티·성우 ← 성우전자

        규칙:
          - 위치 검증: 종목명이 첫 N% 안에 등장 (기본 30%)
          - 횟수 검증: 1회만 등장 시 매우 앞쪽(15자 이내)이어야 통과
        """
        return _subject_ok(text, name, position_threshold)

    def _is_relevant(self, text: str, company: str) -> bool:
        """
        v3.3 — 단어 경계·자회사·우선주·시황 5중 가드.
          B1: 종목명 < 3자면 컨텍스트 토큰 동반 필수
          B2: 종목명 직후 자회사 접미사 → reject
          B4: 종목명 직후 '우' 접미사 → reject
          WB: 한글이 이어지면 조사일 때만 통과 (오리온자리 차단)
          B3: 시황 토큰이 종목명보다 앞에 등장하면 reject
        """
        if not company or not text:
            return False

        # B1: 2자 이하 — 컨텍스트 토큰 강제
        if len(company) < 3:
            if company not in text:
                return False
            return any(c in text for c in _CTX_TOKENS)

        idx = text.find(company)
        if idx < 0:
            return False

        after = text[idx + len(company): idx + len(company) + 8]

        # B2: 자회사/계열사 접미사
        for sfx in _SUBSIDIARY_SUFFIXES:
            if after.startswith(sfx):
                return False
        # B4: 우선주 접미사 — 긴 패턴부터
        for sfx in _PREFERRED_SUFFIXES:
            if after.startswith(sfx):
                return False

        # WB: 단어 경계 — '오리온자리', '삼성전자세무사' 같은 미등록 합성어 차단
        if not _has_word_boundary(text, idx, len(company)):
            return False

        # B3: 시황 기사 — 지수 토큰이 종목명보다 앞에 등장 시 reject
        if text.count(company) == 1:
            for m in _MARKET_TOKENS:
                m_idx = text.find(m)
                if 0 <= m_idx < idx:
                    return False

        # B7 (Phase A.1): 주체 검증 — 본문 앞쪽 30% 안에 + 2회 이상
        if not self._is_subject(text, company):
            return False

        return True

    def _is_duplicate(self, text: str, seen: list[str], threshold: float = 0.7) -> bool:
        """
        B5 — SequenceMatcher 호출 전 사전 필터로 99% 후보를 즉시 컷.
          가드 1: 길이 비율 < 0.5 면 명백히 다른 기사 → 통과
          가드 2: 첫 5자도 마지막 5자도 다르면 → 통과
          그 외만 SequenceMatcher ratio 계산.
        """
        text_len = len(text)
        if text_len == 0:
            return False
        text_head = text[:5]
        text_tail = text[-5:]
        for s in seen:
            s_len = len(s)
            if s_len == 0:
                continue
            if min(text_len, s_len) / max(text_len, s_len) < 0.5:
                continue
            if text_head != s[:5] and text_tail != s[-5:]:
                continue
            if SequenceMatcher(None, text, s).ratio() > threshold:
                return True
        return False

    def get_news_items(self, query, target=10, fetch=30, max_age_days=None):
        """
        뉴스 수집 — 제목/요약/링크/발행일시를 함께 반환한다.

        get_news_headlines()는 이 결과를 FinBERT 입력용 문자열로 접어서 돌려주는
        래퍼다. 점수 계산에 쓰이는 문자열 포맷은 예전과 동일하게 유지한다.
        B6: 3자 이상 query 는 자동 따옴표(정확 매칭) — 자회사 흡수 1차 차단.
        max_age_days: 지정 시 pubDate 기준 기준일(오늘)로부터 그보다 오래된 기사 제외.
                      pubDate 파싱 실패 기사도 보수적으로 제외.
        """
        if not self.keys: return []

        # B6: 정확 매칭 query 변환
        api_query = f'"{query}"' if query and len(query) >= 3 else query

        MAX_KEY_ROTATIONS = len(self.keys)
        MAX_BURST_RETRY = 3
        BURST_BACKOFF = [0.5, 1.0, 2.0]
        rotations = 0
        raw_items = []
        while True:
            attempted_idx = self._key_idx.get("search", 0)
            got_response = False
            for burst_try in range(MAX_BURST_RETRY):
                try:
                    r = requests.get(
                        "https://openapi.naver.com/v1/search/news.json",
                        headers=self._current_headers("search"),
                        params={"query": api_query, "display": min(fetch,100), "sort":"date"},
                        timeout=10,
                    )
                except requests.exceptions.RequestException as e:
                    logger.warning(f"뉴스 검색 실패 ({query}): {e}")
                    return []

                if r.status_code == 429 and burst_try < MAX_BURST_RETRY - 1:
                    time.sleep(BURST_BACKOFF[burst_try])
                    continue
                got_response = True
                break

            if not got_response:
                return []

            if r.status_code in (429, 401):
                if rotations < MAX_KEY_ROTATIONS and self._rotate_key("search", attempted_idx):
                    rotations += 1
                    continue
                logger.warning(f"뉴스 검색 한도/인증 오류({r.status_code}) ({query}) — 모든 키 소진")
                return []
            try:
                r.raise_for_status()
                raw_items = r.json().get("items", [])
                break
            except requests.exceptions.HTTPError as e:
                logger.warning(f"뉴스 검색 실패 ({query}): {e}")
                return []
            except Exception as e:
                logger.warning(f"뉴스 검색 실패 ({query}): {e}")
                return []

        items_out, seen = [], []
        stats = {"ad":0, "bot":0, "irrelevant":0, "duplicate":0, "pass":0, "stale":0}

        for item in raw_items:
            title = re.sub(r"<[^>]+>", "", item.get("title", "")).strip()
            desc  = re.sub(r"<[^>]+>", "", item.get("description", "")).strip()

            if not title:
                continue

            # 시점 필터 (Task 1): max_age_days 초과 또는 pubDate 파싱 실패 → 제외
            if max_age_days is not None:
                pub = item.get("pubDate", "")
                try:
                    pub_dt = datetime.strptime(pub, "%a, %d %b %Y %H:%M:%S %z")
                    age = (datetime.now(pub_dt.tzinfo) - pub_dt).days
                    if age > max_age_days:
                        stats["stale"] += 1
                        continue
                except (ValueError, TypeError):
                    logger.debug(f"pubDate 파싱 실패 → 제외 [{query}]: {pub!r}")
                    stats["stale"] += 1
                    continue

            if self._is_ad(title):
                stats["ad"] += 1
                continue

            if self._is_bot_summary(title):
                stats["bot"] += 1
                continue

            if not self._is_relevant(title, query) and not self._is_relevant(desc, query):
                stats["irrelevant"] += 1
                continue

            if self._is_duplicate(title, seen):
                stats["duplicate"] += 1
                continue

            # 보관용 발행일시(ISO). 파싱 실패해도 기사 자체는 버리지 않는다.
            pub_iso = ""
            try:
                pub_iso = datetime.strptime(
                    item.get("pubDate", ""), "%a, %d %b %Y %H:%M:%S %z"
                ).astimezone(KST).strftime("%Y-%m-%d %H:%M")
            except (ValueError, TypeError):
                pass

            items_out.append({
                "title": title,
                "desc": desc,
                "link": item.get("originallink") or item.get("link", ""),
                "pub": pub_iso,
            })
            seen.append(title)
            stats["pass"] += 1

            if len(items_out) >= target:
                break

        logger.debug(
            f"뉴스 필터 [{query}]: 수집 {len(raw_items)}건 → "
            f"시점 -{stats['stale']} 광고 -{stats['ad']} 봇 -{stats['bot']} "
            f"무관 -{stats['irrelevant']} "
            f"중복 -{stats['duplicate']} → 최종 {len(items_out)}건"
        )
        if max_age_days is not None and stats["stale"]:
            logger.info(f"뉴스 시점 제외 [{query}]: {stats['stale']}건 (>{max_age_days}일/파싱실패)")
        # 봇 요약은 매핑 신뢰도 게이트를 항상 통과하는 유형이라 몇 건을 걸렀는지
        # 관측 가능해야 한다. 상세 내역은 위 debug 라인에 있고 여기는 발생 시에만.
        if stats["bot"]:
            logger.info(f"봇 주가요약 제외 [{query}]: {stats['bot']}건")
        time.sleep(0.10)
        return items_out

    @staticmethod
    def item_to_text(it: dict) -> str:
        """FinBERT 입력 문자열. 기존 포맷을 그대로 유지해야 점수가 안 바뀐다."""
        return f"{it['title']}. {it['desc'][:100]}" if it["desc"] else it["title"]

    def get_news_headlines(self, query, target=10, fetch=30, max_age_days=None):
        """기존 호출부 호환용 — 문자열 리스트만 필요할 때."""
        return [self.item_to_text(it) for it in
                self.get_news_items(query, target, fetch, max_age_days)]


# ══════════════════════════════════════════════════════════════════════════════
# TelegramClient — Phase A 강화 (R1·R2·R3·R4)
# ══════════════════════════════════════════════════════════════════════════════
class TelegramClient:
    """
    v3.3 텔레그램 발송 — 4중 강화.
      R1: timeout=(3, 10) 분리 — connect/read 분리, DNS 막힘 빠른 컷
      R2: 429 Retry-After 헤더 우선 처리 (상한 30초)
      R3: token AND chat_id 둘 다 있어야 enabled, 하나만 있으면 콘솔 폴백
      R4: 분할 발송 시 [k/N] 청크 헤더
    """
    MAX_LEN = 4096
    CIRCUIT_THRESHOLD = 3

    def __init__(self):
        self.token   = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        # R3: 둘 다 필수
        self.enabled = bool(self.token and self.chat_id)
        if not self.enabled:
            missing = []
            if not self.token:   missing.append("TELEGRAM_BOT_TOKEN")
            if not self.chat_id: missing.append("TELEGRAM_CHAT_ID")
            logger.warning(f"텔레그램 미설정 ({', '.join(missing)}) — 콘솔 출력 모드")

    def _send_raw(self, text, retries=3):
        if not self.enabled:
            print(text); return True
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        payload = {"chat_id": self.chat_id, "text": text,
                   "parse_mode": "HTML", "disable_web_page_preview": True}
        backoff = [1, 3, 5]
        for i in range(retries):
            try:
                # R1: (connect=3s, read=10s)
                r = requests.post(url, json=payload, timeout=(3, 10))
                # R2: 429 → Retry-After 우선
                if r.status_code == 429:
                    try:
                        wait = int(r.json().get("parameters", {}).get("retry_after", backoff[i]))
                    except Exception:
                        wait = backoff[i]
                    wait = min(max(wait, 1), 30)
                    logger.warning(f"텔레그램 429 → {wait}초 대기 (Retry-After)")
                    time.sleep(wait)
                    continue
                r.raise_for_status()
                # 도착 시각 — 텔레그램 서버가 메시지에 찍은 시각(result.date). 런 시각 측정용 로그.
                try:
                    m = r.json().get("result") or {}
                    logger.info(f"텔레그램 도착 {datetime.fromtimestamp(m['date'], KST):%Y-%m-%d %H:%M:%S} KST "
                                f"(message_id {m.get('message_id')})")
                except Exception:
                    pass
                return True
            except Exception as e:
                if i < retries - 1:
                    time.sleep(backoff[i] if i < len(backoff) else 5)
                else:
                    logger.error(f"텔레그램 발송 실패: {e}")
        return False

    def send(self, text):
        """R4: 분할 발송 시 [k/N] 청크 헤더 부착."""
        if len(text) <= self.MAX_LEN:
            return self._send_raw(text)

        lines, chunks, cur, length = text.split("\n"), [], [], 0
        header_reserve = 24
        for line in lines:
            if length + len(line) + 1 > self.MAX_LEN - header_reserve:
                chunks.append("\n".join(cur))
                cur, length = [], 0
            cur.append(line); length += len(line) + 1
        if cur:
            chunks.append("\n".join(cur))

        all_ok, n = True, len(chunks)
        for k, chunk in enumerate(chunks, 1):
            hdr = f"<b>[{k}/{n}]</b>\n" if n > 1 else ""
            if not self._send_raw(hdr + chunk):
                all_ok = False
            time.sleep(0.5)
        return all_ok

    def send_many(self, messages, delay=0.5):
        results, consecutive_fail, circuit_open = [], 0, False
        for idx, msg in enumerate(messages):
            if circuit_open:
                results.append(False); continue
            ok = self.send(msg)
            results.append(ok)
            if ok:
                consecutive_fail = 0
            else:
                consecutive_fail += 1
                if consecutive_fail >= self.CIRCUIT_THRESHOLD:
                    remaining = len(messages) - idx - 1
                    logger.error(
                        f"텔레그램 연속 {self.CIRCUIT_THRESHOLD}개 실패 → 중단 "
                        f"(남은 {remaining}개 skip)"
                    )
                    circuit_open = True
            time.sleep(delay)
        return results


# ══════════════════════════════════════════════════════════════════════════════
# DART 캐시 정책 — Phase A (A4)
# ══════════════════════════════════════════════════════════════════════════════
def load_dart_corp_codes(api_key: str, max_age_days: int = 30) -> dict:
    """
    A4 — corp_codes 30일 만료 정책 + last-known-good 폴백.
    """
    cache_path = CACHE_DIR / "dart_corp_codes.pkl"
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    need_refresh = not cache_path.exists()
    if not need_refresh:
        age_days = (datetime.now().timestamp() - cache_path.stat().st_mtime) / 86400
        if age_days > max_age_days:
            need_refresh = True
            logger.info(f"DART corp_code 캐시 {age_days:.0f}일 경과 → 재다운로드")

    if not need_refresh:
        with open(cache_path, "rb") as f:
            return pickle.load(f)

    if not api_key:
        logger.warning("DART_API_KEY 없음 — corp_code 매핑 비활성화")
        return {}

    try:
        r = requests.get(
            "https://opendart.fss.or.kr/api/corpCode.xml",
            params={"crtfc_key": api_key},
            timeout=30,
        )
        r.raise_for_status()
        z = zipfile.ZipFile(io.BytesIO(r.content))
        root = ET.fromstring(z.read("CORPCODE.xml").decode("utf-8"))
        corp_map = {
            item.findtext("stock_code", "").strip(): item.findtext("corp_code", "").strip()
            for item in root.findall("list")
            if len(item.findtext("stock_code", "").strip()) == 6
        }
        tmp = cache_path.with_suffix(".pkl.tmp")
        with open(tmp, "wb") as f: pickle.dump(corp_map, f)
        tmp.replace(cache_path)
        logger.info(f"DART corp_code 캐시 갱신 완료: {len(corp_map)}개")
        return corp_map
    except Exception as e:
        logger.warning(f"DART corp_code 다운로드 실패: {e}")
        # fail-soft: 옛 캐시라도 있으면 사용
        if cache_path.exists():
            with open(cache_path, "rb") as f:
                logger.warning("옛 corp_code 캐시 사용 (last-known-good)")
                return pickle.load(f)
        return {}


# ══════════════════════════════════════════════════════════════════════════════
# Step3 텍스트 수집 캐시 — Phase A (A2)
# ══════════════════════════════════════════════════════════════════════════════
def collect_texts_with_cache(pool_b, naver, dart, news_cnt, dart_days,
                              date: str, workers: int = 6, news_max_age=None):
    """
    A2 — 뉴스·공시 텍스트 일자별 incremental 캐시.
    같은 날 가중치 튜닝 재실행 시 외부 API 0건.
    캐시 파일명 _v2: Task 1(시점 필터) 이전 구버전 당일 캐시 재사용 차단.
    """
    news_cache = CACHE_DIR / f"news_titles_{date}_v2.pkl"
    dart_cache = CACHE_DIR / f"dart_titles_{date}_v2.pkl"
    # 링크·발행일시가 붙은 원본. 텍스트 캐시만으로는 기사를 복원할 수 없어
    # 캐시 적중 런에서 news_articles를 채울 수 없다.
    items_cache = CACHE_DIR / f"news_items_{date}_v2.pkl"
    dart_items_cache = CACHE_DIR / f"dart_items_{date}_v2.pkl"
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    def _load(path):
        if not path.exists():
            return {}
        try:
            with open(path, "rb") as f: return pickle.load(f)
        except Exception:
            return {}

    news_texts: dict = _load(news_cache)
    dart_texts: dict = _load(dart_cache)
    news_items: dict = _load(items_cache)
    dart_items: dict = _load(dart_items_cache)

    # 캐시에서 읽은 항목에는 수집 시점 필터가 적용돼 있지 않다. 필터를 나중에
    # 추가하면 그날 캐시에 남아 있던 옛 항목이 그대로 통과한다 — 실측으로 8/6 저녁
    # 런에서 봇 기사 1건이 캐시를 경유해 살아남았다. 로드 직후 한 번 더 거르고,
    # 점수용 문자열도 같은 기준으로 다시 만들어 캐시와 어긋나지 않게 한다.
    _dropped = 0
    for _t, _its in list(news_items.items()):
        _keep = [i for i in _its if not naver._is_bot_summary(i.get("title", ""))]
        if len(_keep) != len(_its):
            _dropped += len(_its) - len(_keep)
            news_items[_t] = _keep
            news_texts[_t] = [NaverClient.item_to_text(i) for i in _keep]
    if _dropped:
        logger.info(f"캐시 정제: 봇 주가요약 {_dropped}건 제외")

    def _persist_articles(items: dict, note: str):
        """기사 보존은 캐시 적중 여부와 무관하게 매 런 시도한다.
        아침 런의 저장이 실패해도 저녁 런이 같은 scan_date로 메워준다.
        PK가 (scan_date, ticker, link)라 중복 저장은 덮어쓰기로 끝난다."""
        if not items:
            return
        try:
            saved = save_news_articles(items, date)
            logger.info(f"기사 보존({note}): {saved}건 ({len(items)}종목) → news_articles")
        except Exception as e:
            logger.warning(f"기사 보존 실패(스캔은 계속): {e}")

    def _persist_filings(items: dict, note: str):
        if not items:
            return
        try:
            saved = save_dart_filings(items, date)
            logger.info(f"공시 보존({note}): {saved}건 ({len(items)}종목) → dart_filings")
        except Exception as e:
            logger.warning(f"공시 보존 실패(스캔은 계속): {e}")

    # 원본 캐시가 없는 종목은 텍스트가 있어도 다시 수집한다 —
    # 이 기능 이전에 만들어진 캐시를 물려받아도 기사가 비지 않게.
    missing = [(t, m) for t, m in pool_b.items()
               if t not in news_texts or t not in dart_texts
               or t not in news_items or t not in dart_items]

    if not missing:
        logger.info(f"텍스트 캐시 전체 적중: {len(pool_b)}종목 (외부 API 0건)")
        _persist_articles({t: news_items[t] for t in pool_b if t in news_items}, "캐시")
        _persist_filings({t: dart_items[t] for t in pool_b if t in dart_items}, "캐시")
        # news_items를 빠뜨리면 호출부(3-튜플 언팩)가 ValueError로 죽는다.
        # 이 경로는 같은 기준일 두 번째 런에서만 밟히는데 — 저녁 런이 캐시를
        # 데워두면 아침 런이 반드시 여기로 온다 — 그래서 9/1·9/7 아침이
        # 통째로 날아갔다. 캐시 적중은 정상 경로지 예외 경로가 아니다.
        return news_texts, dart_texts, news_items

    logger.info(
        f"텍스트 신규 수집: {len(missing)}종목 "
        f"(캐시 적중 {len(pool_b) - len(missing)}종목)"
    )

    def _collect(item):
        ticker, meta = item
        nm = meta.get("name", ticker)
        news_it = naver.get_news_items(nm, target=news_cnt, fetch=news_cnt * 3,
                                       max_age_days=news_max_age)
        dart_it = (dart.get_report_items(meta.get("corp_code", ""), dart_days)
                   if meta.get("corp_code") else [])
        return ticker, news_it, dart_it

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for ticker, news_it, dart_it in ex.map(_collect, missing):
            news_items[ticker] = news_it
            news_texts[ticker] = [NaverClient.item_to_text(it) for it in news_it]
            dart_items[ticker] = dart_it
            dart_texts[ticker] = [it["title"] for it in dart_it]

    # 이번 런에서 본 종목 전체(신규 + 캐시분)를 보존한다
    _persist_articles({t: news_items[t] for t in pool_b if t in news_items}, "수집")
    _persist_filings({t: dart_items[t] for t in pool_b if t in dart_items}, "수집")

    # 원자적 저장 — 도중 실패해도 옛 캐시 보존
    for path, obj in ((news_cache, news_texts), (dart_cache, dart_texts),
                      (items_cache, news_items), (dart_items_cache, dart_items)):
        tmp = path.with_suffix(".pkl.tmp")
        with open(tmp, "wb") as f: pickle.dump(obj, f)
        tmp.replace(path)

    logger.info(
        f"수집 완료: 뉴스 {sum(len(v) for v in news_texts.values())}건 | "
        f"공시 {sum(len(v) for v in dart_texts.values())}건"
    )
    # news_items(title·desc 원본)는 뉴스 게이트 shadow(D-2) 측정용으로 돌려줬다.
    # 측정은 2026-10-02 정리에서 걷어냈지만 호출부가 3-튜플로 언팩하므로 형태는 둔다.
    return news_texts, dart_texts, news_items


# ══════════════════════════════════════════════════════════════════════════════
# Mock 데이터
# ══════════════════════════════════════════════════════════════════════════════
MOCK_TICKERS = {
    "005930":("삼성전자","반도체",10_000_000_000_000),
    "000660":("SK하이닉스","반도체",8_000_000_000_000),
    "035420":("NAVER","IT서비스",4_000_000_000_000),
    "035720":("카카오","IT서비스",3_500_000_000_000),
    "051910":("LG화학","2차전지",3_000_000_000_000),
    "006400":("삼성SDI","2차전지",2_800_000_000_000),
    "373220":("LG에너지솔루션","2차전지",2_500_000_000_000),
    "207940":("삼성바이오로직스","바이오",2_000_000_000_000),
    "005380":("현대차","자동차",1_800_000_000_000),
    "000270":("기아","자동차",1_500_000_000_000),
    "247540":("에코프로비엠","2차전지",800_000_000_000),
    "003670":("포스코퓨처엠","2차전지",700_000_000_000),
    "068270":("셀트리온","바이오",600_000_000_000),
    "066570":("LG전자","가전",600_000_000_000),
    "086790":("하나금융지주","금융",550_000_000_000),
    "105560":("KB금융","금융",520_000_000_000),
    "017670":("SK텔레콤","통신",500_000_000_000),
    "030200":("KT","통신",480_000_000_000),
    "086520":("에코프로","2차전지",300_000_000_000),
    "091990":("셀트리온헬스케어","바이오",280_000_000_000),
    "293490":("카카오게임즈","게임",250_000_000_000),
    "112040":("위메이드","게임",200_000_000_000),
    "145020":("휴젤","바이오",180_000_000_000),
    "214150":("클래시스","의료기기",150_000_000_000),
    "950130":("엑세스바이오","바이오",120_000_000_000),
    "039030":("이오테크닉스","반도체장비",100_000_000_000),
    "095340":("ISC","반도체장비",90_000_000_000),
    "328130":("루닛","AI/의료",80_000_000_000),
    "348210":("넥스트칩","AI/반도체",70_000_000_000),
    "396270":("넥스틴","반도체장비",60_000_000_000),
}
MOCK_CORP = {
    "005930":"00126380","000660":"00164779","035420":"00266961","035720":"00918444",
    "051910":"00806577","006400":"00126659","247540":"01166931","373220":"01426674",
    "207940":"00877059","068270":"00104628","003670":"00104636","066570":"00401731",
    "005380":"00164742","000270":"00106641","086790":"00699638","105560":"00382199",
}

def generate_mock_precomputed():
    random.seed(42)
    tickers = list(MOCK_TICKERS.keys())
    scenarios = {
        "strong_both":   tickers[:4],    "engine_a_only": tickers[4:10],
        "engine_b_only": tickers[10:14], "retail_signal": tickers[14:20],
        "weak_signal":   tickers[20:26], "high_disparity":tickers[26:29],
        "no_signal":     tickers[29:],
    }
    precomputed = {}
    for scenario, tlist in scenarios.items():
        for ticker in tlist:
            if ticker not in MOCK_TICKERS: continue
            name, sector, market_cap = MOCK_TICKERS[ticker]
            cap_tier = "large" if market_cap>=5_000_000_000_000 else "mid" if market_cap>=500_000_000_000 else "small"
            base   = random.uniform(3000,80000)
            prices = [base]
            for _ in range(124):
                t = 0.003 if "strong" in scenario else 0.0
                prices.append(max(100, prices[-1]*(1+t+random.gauss(0,0.012))))
            vols = [int(random.randint(100000,5000000)*random.uniform(0.6,1.4)) for _ in range(125)]
            if "a_only" in scenario or "both" in scenario:
                for i in range(120,125): vols[i]=int(vols[i]*random.uniform(1.3,2.0))
            close_s=pd.Series(prices); vol_s=pd.Series(vols)
            ma20=float(close_s.iloc[-20:].mean()); ma60=float(close_s.iloc[-60:].mean())
            ma120=float(close_s.iloc[-120:].mean())
            vol_60ma=float(vol_s.iloc[-60:].mean()); vol_20ma=float(vol_s.iloc[-20:].mean())
            vol_5d=float(vol_s.iloc[-5:].mean())
            current=float(close_s.iloc[-1])
            if "high_disparity" in scenario: current=ma20*1.35
            net_pos = 4 if ("both" in scenario or "a_only" in scenario) else 2 if cap_tier=="small" else 1
            net_list=[random.randint(5_000_000_000,50_000_000_000) if i>=5-net_pos else random.randint(-20_000_000_000,20_000_000_000) for i in range(5)]
            retail_pos = 4 if "retail" in scenario else 2 if cap_tier=="small" else 1
            retail_list=[random.randint(1_000_000_000,5_000_000_000) if i>=5-retail_pos else random.randint(-2_000_000_000,2_000_000_000) for i in range(5)]
            rising="b_only" in scenario or "both" in scenario or "retail" in scenario
            base_h=random.uniform(5,30) if not rising else random.uniform(20,60)
            hype=[max(0,min(100,base_h+(i*random.uniform(0,3) if rising else -i*random.uniform(0,2))+random.gauss(0,2))) for i in range(7)]
            precomputed[ticker]={
                "ticker":ticker,"name":name,"sector":sector,
                "market":"KOSPI" if market_cap>500_000_000_000 else "KOSDAQ",
                "market_cap":market_cap,"cap_tier":cap_tier,"current_price":current,
                "ma20":ma20,"ma60":ma60,"ma120":ma120,"disparity":(current/ma20)*100,
                "vol_60ma":vol_60ma,"vol_20ma":vol_20ma,"vol_5d_avg":vol_5d,
                "vol_slope":float(np.polyfit(range(5),vol_s.iloc[-5:].tolist(),1)[0]/vol_20ma) if vol_20ma else 0,
                "net_buy_days":sum(1 for v in net_list if v>0),
                "net_buy_total":sum(v for v in net_list),"net_buy_list":net_list,
                "retail_buy_days":sum(1 for v in retail_list if v>0),"retail_buy_total":0,
                "inst_net":int(sum(v for v in net_list)*0.6),
                "foreign_net":int(sum(v for v in net_list)*0.4),
                "flow_missing":False,
                "rsi":round(random.uniform(35,75),1),
                "bb_pos":round(random.uniform(20,90),1),
                "change_pct":round(random.uniform(-3,5),2),
                "w52_high":float(close_s.max()),
                "res_top":float(close_s.iloc[-60:].max()*random.uniform(0.95,1.05)),
                "hype_latest":hype[-1],"hype_7d_ago":hype[0],
                "hype_slope":float(np.polyfit(range(7),hype,1)[0]),
                "hype_rank":0,"neg_ratio":0.05 if "strong" in scenario else random.uniform(0,0.15),
                "corp_code":MOCK_CORP.get(ticker,""),
            }
    items=sorted(precomputed.items(),key=lambda x:x[1]["hype_latest"],reverse=True)
    for rank,(t,_) in enumerate(items,1): precomputed[t]["hype_rank"]=rank
    return precomputed

# ══════════════════════════════════════════════════════════════════════════════
# Step 0 — 유니버스 필터링
# ══════════════════════════════════════════════════════════════════════════════
def _get_last_weekday(date):
    dt=datetime.strptime(date,"%Y%m%d")
    while dt.weekday()>=5: dt-=timedelta(days=1)
    return dt.strftime("%Y%m%d")

def _workdays_before(date,n):
    return (datetime.strptime(date,"%Y%m%d")-timedelta(days=int(n*1.5))).strftime("%Y%m%d")

def _price_features(df) -> dict:
    """_precompute_ticker 의 가격 파생 지표 — 순수 계산(조회·필터·DB 없음).

    price_shadow.py(KIS J shadow)도 이 함수를 그대로 쓴다. 두 경로가 같은 식을
    쓰도록 한 곳에 둔다. df 는 Close·Volume 필수, High·Change 는 있으면 쓴다.
    """
    close_s=df["Close"].astype(float); volume_s=df["Volume"].astype(float)
    current=float(close_s.iloc[-1])
    ma20=moving_average(close_s,20)
    ma60=moving_average(close_s,60); ma120=moving_average(close_s,120)
    vol_60ma=moving_average(volume_s,60); vol_20ma=moving_average(volume_s,20)
    vol_5d=moving_average(volume_s,5)
    rsi    = calc_rsi(close_s)
    bb_pos = calc_bb_position(close_s)
    change_pct = float(df["Change"].iloc[-1]*100) if "Change" in df.columns else 0.0
    # Task 3: 과열 배제용 피처 (누적수익률·신고가 근접도)
    w52_high = float(close_s.max())
    ret_5d  = (current/float(close_s.iloc[-6])-1)  if len(close_s) >= 6  else 0.0
    ret_20d = (current/float(close_s.iloc[-21])-1) if len(close_s) >= 21 else 0.0
    w52_proximity = (current/w52_high) if w52_high > 0 else 0.0
    high_s = df["High"].astype(float) if "High" in df.columns else close_s
    hist_df = pd.DataFrame({"종가": close_s, "고가": high_s, "거래량": volume_s})
    return {
        "current_price":current,
        "ma20":ma20,"ma60":ma60,"ma120":ma120,"disparity":disparity(current,ma20),
        "vol_60ma":vol_60ma,"vol_20ma":vol_20ma,"vol_5d_avg":vol_5d,
        "vol_slope":linear_slope(volume_s.iloc[-5:].tolist()),
        "rsi":rsi,"bb_pos":bb_pos,"change_pct":change_pct,
        "ret_5d":ret_5d,"ret_20d":ret_20d,"w52_proximity":w52_proximity,
        "w52_high":w52_high,"res_top":resistance_top(hist_df.iloc[-60:]),
    }


def _precompute_ticker(ticker, start_date, end_date, info, ucfg, cap_fallback=False, bar_before=None):
    """cap_fallback=True 는 run_step0 가 '이번 런 목록의 시총이 비었다'고 판정했을 때만
    켠다. 그때만 시총을 상장주식수(Stocks) × 최근 바 종가로 계산한다.

    bar_before(YYYYMMDD)를 주면 그 날짜 '미만'의 바만 쓴다 — 아침 회차용(run_bar_cutoff)."""
    import FinanceDataReader as fdr
    try:
        if bar_before:
            prev = (datetime.strptime(bar_before, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")
            df=fdr.DataReader(ticker,start_date,min(end_date,prev))
            # 소스가 종료일을 무시하고 당일 바를 붙여 줘도 여기서 자른다.
            if df is not None and len(df):
                df=df[df.index < pd.Timestamp(datetime.strptime(bar_before, "%Y%m%d"))]
        else:
            df=fdr.DataReader(ticker,start_date,end_date)
        if df is None or len(df)<20: return None
        pf=_price_features(df)
        current=pf["current_price"]
        if current<ucfg["min_price"]: return None
        ma20=pf["ma20"]
        if np.isnan(ma20) or ma20==0: return None
        mkt=info.get("market","KOSPI")

        marcap = _pos_num(info.get("market_cap"))
        cap_src = "listing"
        if marcap is None and cap_fallback:
            # 최근 바 종가(장중이면 현재가). 게이트·cap_tier 판정용이라 그 오차는
            # 경계 종목에서만 결과를 바꾼다(2026-10-06 결정 ①).
            stocks = _pos_num(info.get("Stocks"))
            if stocks is None:
                _precomp_count("cap_unknown")
                return None
            marcap = stocks * current
            cap_src = "stocks_x_close"
            _precomp_count("cap_computed")
        elif marcap is None:
            _precomp_count("cap_missing")
        marcap_real = int(marcap or 0)

        # 시총을 확인할 수 없으면 통과시키지 않는다. 예전 조건은
        # `marcap_real > 0 and marcap_real < 컷` 이라, 조회에 실패한 종목이
        # 컷을 그대로 우회했다 — 극소형주를 걸러내려는 필터인데 정작 검증이
        # 안 되는 종목만 무사통과하는 구조였다.
        # 정상 운영에서는 발동하지 않는다(실측: KOSPI 943 + KOSDAQ 1820 종목
        # 모두 시총 조회 100% 성공). 소스가 망가진 경우의 안전장치다.
        if marcap_real < ucfg.get("min_market_cap", 200_000_000_000):
            if marcap is not None:
                _precomp_count("cap_below")
            return None
        cap = marcap_real

        _ct       = ucfg.get("cap_tier", {})
        _large_th = _ct.get("large_threshold", 5_000_000_000_000)
        _mid_th   = _ct.get("mid_threshold",     500_000_000_000)
        cap_tier  = ("large" if cap >= _large_th
                     else "mid" if cap >= _mid_th
                     else "small")
        net_days,net_total,retail_days,inst_net,foreign_net=_get_investor_data(
            ticker,start_date,end_date,
            exclude_today=ucfg.get("investor_exclude_today", True))
        sector=str(info.get("sector") or "기타").strip()
        if sector in ("nan","None",""): sector="기타"
        return {
            "ticker":ticker,"name":info.get("name") or ticker,"sector":sector,
            # master universe 보강 메타(보조필드) — DB 영속·표시용, 스코어링 미사용
            "rating_bond":info.get("rating_bond"),"rating_cp":info.get("rating_cp"),
            "fg_sector":info.get("fg_sector"),"fg_industry":info.get("fg_industry"),
            "ksic":info.get("ksic"),"largest_holder":info.get("largest_holder"),
            "market":mkt,"market_cap":cap,"market_cap_src":cap_src,
            "cap_tier":cap_tier,
            **pf,
            "bar_date":df.index[-1].strftime("%Y%m%d"),   # current_price 가 어느 날 봉인가
            # 수급 결측(None)은 그대로 둔다 — 0으로 바꾸지 않는다. flow_missing 이 그 표식이다.
            "net_buy_days":net_days,"net_buy_total":net_total,"net_buy_list":[],
            "retail_buy_days":retail_days,"retail_buy_total":0,
            "inst_net":inst_net,"foreign_net":foreign_net,
            "flow_missing":net_days is None,
            "corp_code":"","hype_latest":0.0,"hype_7d_ago":0.0,
            "hype_slope":0.0,"hype_rank":9999,"neg_ratio":0.0,
        }
    except Exception as e:
        logger.debug(f"_precompute_ticker 실패 ({ticker}): {e}")
        _precomp_count("exception", f"{ticker}: {type(e).__name__}: {e}")
        return None

# ── KIS API 수급 클라이언트 ───────────────────────────────────────────────────
_KIS_TOKEN_CACHE: dict = {}
_KIS_LAST_CALL   = 0.0
# 호출 간격은 여기 한 곳에서만 정한다 — price_shadow·stockcard_flow 도 이 _kis_get 을 쓴다.
# 0.06s(≈16/s)에서 10/21 저녁·10/22 아침 Actions 런이 첫 시도의 15~20% 를 EGW00201 로 받았다
# (재시도로 대부분 복구, 10/22 최종 결측 5). 로컬 프로브(10/22, 10스레드 200콜):
# 0.060s 1.5% · 0.0667s(15/s) 0.5% · 0.100s 0% — 공칭 20/s 보다 빡빡하게 걸린다. 10/s 로 둔다.
_KIS_INTERVAL    = 0.10
_KIS_WARNED      = False
_KIS_TB_LOGGED   = 0
_KIS_TOKEN_LOCK  = threading.Lock()
_KIS_RATE_LOCK   = threading.Lock()
_KIS_FAIL_COUNT  = 0
_KIS_DISABLED    = False
_KIS_FAIL_LIMIT  = 3
# _kis_get 은 어떤 실패든 {} 하나로 돌려준다. 호출 쪽이 사유를 로그에 남길 수 있게
# 마지막 실패 사유를 스레드별로 둔다(수급 조회는 스레드 풀에서 돈다).
# 2026-10-19 아침 런의 휴장일조회 실패가 'rt_cd=None msg=' 로만 남아 원인을 몰랐다.
_KIS_ERR = threading.local()


def _kis_last_error() -> str:
    """이 스레드에서 마지막 _kis_get 호출이 실패한 사유. 성공했거나 모르면 '사유 미상'."""
    return getattr(_KIS_ERR, "reason", None) or "사유 미상"


def _kis_last_msg() -> str:
    """이 스레드에서 마지막 _kis_get 오류 응답의 msg1 원문. 없으면 ''.
    사유 라벨(집계용)은 msg_cd 까지만 쓴다 — 10/20 아침 휴장일조회 EGW02004 는 뜻을 몰랐다."""
    return getattr(_KIS_ERR, "msg", None) or ""


# 알림은 Actions 본 런에서만 텔레그램으로 보낸다. 로컬·dry-run 은 콘솔로만 —
# 10/21 로컬 dry-run 의 KIS 오류 알림이 실제 채널로 나갔다. main() 이 --dry-run 일 때 켠다.
_DRY_RUN = False


def _alert_live() -> bool:
    return os.getenv("GITHUB_ACTIONS") == "true" and not _DRY_RUN


def _kis_err_label(e) -> str:
    """예외를 집계용 짧은 라벨로. HTTP 오류는 상태 코드와 KIS msg_cd(본문에 있으면)."""
    if isinstance(e, requests.Timeout):
        return "timeout"
    if isinstance(e, requests.HTTPError) and e.response is not None:
        try:
            msg_cd = (e.response.json() or {}).get("msg_cd", "")
        except ValueError:
            msg_cd = ""
        return f"HTTP {e.response.status_code}" + (f" {msg_cd}" if msg_cd else "")
    if isinstance(e, requests.ConnectionError):
        return "연결 실패"
    return type(e).__name__

# ── KIS 호출 집계·토큰 오류 재발급 (2026-09-18) ──────────────────────────────
# 토큰 만료는 공식 샘플상 msg_cd EGW00123(open-trading-api legacy/rest). EGW00121
# ('유효하지 않은 token')은 공식 근거를 못 찾았다 [미확인] — 같이 토큰 오류로 본다.
# 토큰 오류면 캐시를 무시하고 1회 재발급해 한 번만 다시 부른다(프로세스 전체 1회). 재발급은 1분 1회
# 제한이고 발급마다 알림톡이 가므로 절대 반복하지 않는다.
# 프로세스 종료 시 호출 수·오류 코드를 한 줄 남기고, 유량 초과·토큰 오류가 있었으면
# 텔레그램으로 알린다(atexit — 스캔 본체 흐름을 건드리지 않는다).
_KIS_TOKEN_ERR   = {"EGW00123", "EGW00121"}
_KIS_RATE_ERR    = "EGW00201"
_KIS_STATS       = {"calls": 0, "reissue": 0, "codes": {}, "final_fail": {}}
_KIS_REPORT_ON   = False


def _kis_note_final_fail(params: dict, tr_id: str) -> None:
    """재시도까지 끝내고 {} 를 돌려주는 호출을 종목(없으면 tr_id) 단위로 남긴다.
    오류코드 집계(codes)는 시도마다 세므로 재시도로 복구된 것까지 들어간다 — 그것만으로는
    데이터가 실제로 빠졌는지 알 수 없다(10/22 아침 EGW00201×201 중 최종 결측 5)."""
    key = str((params or {}).get("FID_INPUT_ISCD") or tr_id)
    _KIS_STATS.setdefault("final_fail", {})[key] = getattr(_KIS_ERR, "reason", None) or "사유 미상"


_KIS_FAIL_LIST_MAX = 30


def _kis_key_fp() -> str:
    """앱키 sha256 앞 8자리 — 어느 키로 돌았는지 로그로 대조하려는 것(키 값은 남기지 않는다).
    10/22 Actions Secrets 에 모의 키(96481ab4)가 들어 있어 휴장일조회 EGW02004·EGW00201 다발이
    났는데, 키가 다르다는 사실을 프로브를 따로 돌려서야 알았다. 실전 키는 eb9d0251(10/22 교체)."""
    key = os.getenv("KIS_APP_KEY", "")
    return hashlib.sha256(key.encode()).hexdigest()[:8] if key else "없음"


def _kis_report():
    st = _KIS_STATS
    codes = ", ".join(f"{k}×{v}" for k, v in sorted(st["codes"].items())) or "없음"
    fails = st.get("final_fail", {})
    line = (f"KIS 호출 {st['calls']}회 · 토큰 재발급 {st['reissue']}회 · 오류코드 {codes}"
            f" (시도 기준) · 재시도 후 최종 실패 {len(fails)}건 · 키 지문 {_kis_key_fp()}")
    if fails:
        items = sorted(fails.items())
        shown = ", ".join(f"{k}({v})" for k, v in items[:_KIS_FAIL_LIST_MAX])
        more = f" 외 {len(items) - _KIS_FAIL_LIST_MAX}건" if len(items) > _KIS_FAIL_LIST_MAX else ""
        line += f"\nKIS 데이터 누락(폴백 전): {shown}{more}"
    try:
        logger.info(line)
    except Exception:
        print(line)
    bad = {k: v for k, v in st["codes"].items() if k == _KIS_RATE_ERR or k in _KIS_TOKEN_ERR}
    if bad or st["reissue"] or fails:
        text = f"⚠️ KIS 오류 감지 ({Path(sys.argv[0]).name})\n{line}"
        if not _alert_live():
            print(f"[알림 미발송 — 로컬/dry-run] {text}")
            return
        try:
            TelegramClient().send(text)
        except Exception:
            pass

def _kis_is_real() -> bool:
    raw = os.getenv("KIS_IS_REAL", "0").strip().lower()
    return raw in ("1", "true", "yes", "y", "real")

def _kis_base_url() -> str:
    return ("https://openapi.koreainvestment.com:9443" if _kis_is_real()
            else "https://openapivts.koreainvestment.com:29443")

def _kis_note_token_failure() -> None:
    """토큰 발급 실패 누적. 연속 _KIS_FAIL_LIMIT회면 이번 런 KIS 조회를 봉인한다.

    KIS(특히 VTS)가 죽은 날, 종목마다 재발급을 재시도하면 connect timeout 10초가
    수백 회 쌓여 workflow timeout으로 런 전체가 죽는다. 래치가 서면 수급 데이터만
    빠진 채(_kis_get이 {} 반환 — 기존 실패 경로) 런은 완주한다.
    """
    global _KIS_FAIL_COUNT, _KIS_DISABLED
    _KIS_FAIL_COUNT += 1
    if _KIS_FAIL_COUNT >= _KIS_FAIL_LIMIT and not _KIS_DISABLED:
        _KIS_DISABLED = True
        logger.warning(
            f"KIS 토큰 연속 {_KIS_FAIL_COUNT}회 실패 → 이번 런 KIS 조회 전체 스킵"
        )

def _kis_token(force: bool = False) -> str:
    """force=True 면 메모리·파일 캐시를 건너뛰고 발급한다(토큰 오류 뒤 1회용)."""
    global _KIS_TOKEN_CACHE, _KIS_FAIL_COUNT
    if _KIS_DISABLED:
        return ""
    now = datetime.now()

    if not force and _KIS_TOKEN_CACHE.get("token") and _KIS_TOKEN_CACHE.get("expires"):
        if now < _KIS_TOKEN_CACHE["expires"] - timedelta(minutes=5):
            return _KIS_TOKEN_CACHE["token"]

    with _KIS_TOKEN_LOCK:
        now = datetime.now()

        if not force and _KIS_TOKEN_CACHE.get("token") and _KIS_TOKEN_CACHE.get("expires"):
            if now < _KIS_TOKEN_CACHE["expires"] - timedelta(minutes=5):
                return _KIS_TOKEN_CACHE["token"]

        token_file = Path(".kis_token")
        if not force and token_file.exists():
            try:
                data = yaml.safe_load(token_file.read_text())
                exp  = datetime.fromisoformat(data["expires"])
                if now < exp - timedelta(minutes=5):
                    _KIS_TOKEN_CACHE = {"token": data["token"], "expires": exp}
                    return data["token"]
            except Exception:
                pass

        app_key    = os.getenv("KIS_APP_KEY", "")
        app_secret = os.getenv("KIS_APP_SECRET", "")
        if not app_key or app_key == "your_kis_app_key":
            _kis_note_token_failure()
            return ""

        try:
            r = requests.post(
                f"{_kis_base_url()}/oauth2/tokenP",
                json={"grant_type": "client_credentials",
                      "appkey": app_key, "appsecret": app_secret},
                timeout=10,
            )
            r.raise_for_status()
            data    = r.json()
            token   = data["access_token"]
            exp_sec = _safe_int(data.get("expires_in", 86400), default=86400)
            if exp_sec <= 0:
                exp_sec = 86400
            expires = datetime.now() + timedelta(seconds=exp_sec)
            _KIS_TOKEN_CACHE = {"token": token, "expires": expires}
            token_file.write_text(yaml.dump({"token": token, "expires": expires.isoformat()}))
            _KIS_FAIL_COUNT = 0
            logger.info("KIS 토큰 발급 완료")
            return token
        except Exception as e:
            logger.warning(f"KIS 토큰 발급 실패: {e}")
            _kis_note_token_failure()
            return ""

def _kis_pace():
    """KIS 호출 간격(_KIS_INTERVAL)을 스레드 전체에 걸쳐 지킨다."""
    global _KIS_LAST_CALL
    with _KIS_RATE_LOCK:
        elapsed = time.time() - _KIS_LAST_CALL
        if elapsed < _KIS_INTERVAL:
            time.sleep(_KIS_INTERVAL - elapsed)
        _KIS_LAST_CALL = time.time()


def _kis_get(path: str, params: dict, tr_id: str, retries: int = 3,
             _reauth: bool = True) -> dict:
    global _KIS_LAST_CALL, _KIS_REPORT_ON
    _KIS_ERR.reason = None
    _KIS_ERR.msg = None
    if not _KIS_REPORT_ON:
        atexit.register(_kis_report)
        _KIS_REPORT_ON = True
    if _KIS_DISABLED:
        _KIS_ERR.reason = "KIS 비활성(토큰 연속 실패)"
        _kis_note_final_fail(params, tr_id)
        return {}
    token = _kis_token()
    if not token:
        _KIS_ERR.reason = "토큰 없음"
        _kis_note_final_fail(params, tr_id)
        return {}

    app_key    = os.getenv("KIS_APP_KEY", "")
    app_secret = os.getenv("KIS_APP_SECRET", "")

    headers = {
        "authorization": f"Bearer {token}",
        "appkey":        app_key,
        "appsecret":     app_secret,
        "tr_id":         tr_id,
        "custtype":      "P",
    }

    for attempt in range(retries):
        _kis_pace()          # 재시도도 간격을 지킨다 — 예전엔 첫 호출만 간격을 두고 재시도는 바로 쐈다
        try:
            r = requests.get(
                f"{_kis_base_url()}{path}",
                headers=headers, params=params, timeout=10,
            )
            _KIS_STATS["calls"] += 1
            # 오류 본문을 raise_for_status 전에 읽는다 — KIS 는 토큰 오류를 HTTP 오류
            # 상태로 보내기도 해서, 먼저 raise 하면 msg_cd 를 못 본다.
            try:
                body = r.json()
            except ValueError:
                body = {}
            code = str(body.get("msg_cd", "") or "")
            if code and body.get("rt_cd") not in (None, "0"):
                _KIS_STATS["codes"][code] = _KIS_STATS["codes"].get(code, 0) + 1
                _KIS_ERR.msg = str(body.get("msg1", "") or "").strip()
            if code in _KIS_TOKEN_ERR or r.status_code in (401, 403):
                # 재발급은 프로세스 전체에서 1회뿐이다 — 호출마다 허용하면 토큰이 계속 나쁠 때
                # 종목 수만큼 발급을 시도한다(1분 1회 제한·발급마다 알림톡).
                if not _reauth or _KIS_STATS["reissue"] >= 1:
                    logger.warning(f"KIS 토큰 오류 재발급 후에도 지속 ({code or r.status_code}) — 포기")
                    _KIS_ERR.reason = f"토큰 오류 지속({code or r.status_code})"
                    _kis_note_final_fail(params, tr_id)
                    return {}
                logger.warning(f"KIS 토큰 오류 ({code or r.status_code}) → 1회 재발급 후 재시도")
                _KIS_STATS["reissue"] += 1
                if not _kis_token(force=True):
                    _KIS_ERR.reason = "토큰 재발급 실패"
                    _kis_note_final_fail(params, tr_id)
                    return {}
                return _kis_get(path, params, tr_id, retries, _reauth=False)
            # 속도 제한은 raise_for_status 보다 먼저 본다. KIS 는 EGW00201 을 HTTP 500 으로 보내서,
            # 예전 순서에선 이 분기에 한 번도 닿지 못하고 일반 예외로 1·2초만 쉬고 끝났다.
            # 실측: 10/19 저녁 26건·10/20 아침 5건 결측이 전부 'HTTP 500 EGW00201'(#25 사유 집계).
            if code == "EGW00201":
                wait = 2 ** (attempt + 1)
                logger.warning(f"KIS 속도 제한 → {wait}초 대기 ({attempt + 1}/{retries})")
                _KIS_ERR.reason = "속도 제한(EGW00201)"
                _KIS_STATS["rate_limited"] = _KIS_STATS.get("rate_limited", 0) + 1
                if attempt < retries - 1:
                    time.sleep(wait)
                continue
            r.raise_for_status()
            data = body
            return data
        except Exception as e:
            _KIS_ERR.reason = _kis_err_label(e)
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
            else:
                logger.debug(f"KIS API 최종 실패 ({path}): {e}")
    _kis_note_final_fail(params, tr_id)
    return {}

def _safe_int(v, default=0):
    if v is None:
        return default
    s = str(v).strip().replace(",", "")
    if s == "" or s == "-":
        return default
    try:
        return int(float(s))
    except (ValueError, TypeError):
        return default

# 수급 조회 실패 표식 — (net_days, net_total, retail_days, inst_net, foreign_net) 전부 None
_FLOW_MISSING = (None, None, None, None, None)
# 결측 종목별 실패 사유 — 런 끝 요약('수급 결측 N = 사유별 집계')에 쓴다.
# 같은 KIS 장애인지(휴장일조회 실패와 겹치는지) 로그로 가르려는 것이다(2026-10-19).
_FLOW_FAIL_REASON: dict = {}


def _flow_missing(ticker, reason):
    _FLOW_FAIL_REASON[ticker] = reason
    return _FLOW_MISSING


def _flow_fail_summary(tickers) -> str:
    """결측 종목들의 사유별 집계 — 'timeout 12 · rt_cd=1 EGW00201 5 · 빈 응답 3'."""
    c = Counter(_FLOW_FAIL_REASON.get(t, "사유 미상") for t in tickers)
    return " · ".join(f"{k} {v}" for k, v in c.most_common())

def _get_investor_data(ticker, start_date, end_date, exclude_today=True):
    """최근 5거래일 (기관+외인) 순매수 일수·합계, 개인 순매수 일수, 기관 합계, 외인 합계.

    조회가 안 되면 0이 아니라 None 다섯 개(_FLOW_MISSING)를 돌려준다. 예전에는 실패 4경로
    (앱키 없음·응답 비정상·유효 행 없음·예외)가 전부 0을 돌려줘서 "순매수 0일"로 저장됐고,
    Engine A(net_buy_days>=3)가 조회 실패 하루에 꺼졌다. 0과 결측은 다른 사실이다
    (CLAUDE.md 데이터 원칙, 9/15 미코 표본·9/22 0/0 행 확인, 2026-10-17 수리).
    """
    global _KIS_WARNED
    ex_today = exclude_today
    app_key = os.getenv("KIS_APP_KEY", "")
    if not app_key or app_key == "your_kis_app_key":
        if not _KIS_WARNED:
            logger.warning(
                "KIS_APP_KEY 미설정 → 수급 데이터를 가져올 수 없습니다.\n"
                "  .env에 KIS_APP_KEY / KIS_APP_SECRET / KIS_IS_REAL 설정 필요"
            )
            _KIS_WARNED = True
        return _flow_missing(ticker, "앱키 없음")

    try:
        tr_id = "FHKST01010900"
        data  = _kis_get(
            "/uapi/domestic-stock/v1/quotations/inquire-investor",
            params={
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD":         ticker,
            },
            tr_id=tr_id,
        )

        if os.getenv("KIS_DEBUG_TICKER") == ticker:
            import json
            _out = data.get("output", data.get("output1", data.get("output2", [])))
            logger.info(
                f"[KIS RAW {ticker}] rt_cd={data.get('rt_cd')} "
                f"msg_cd={data.get('msg_cd')} msg1={data.get('msg1')} "
                f"top_keys={list(data.keys())} "
                f"output_type={type(_out).__name__} "
                f"row_count={len(_out) if isinstance(_out, list) else 'N/A'}"
            )
            if isinstance(_out, list) and _out:
                logger.info(
                    f"[KIS ROW0 {ticker}]\n"
                    + json.dumps(_out[0], ensure_ascii=False, indent=2)
                )
            else:
                logger.info(
                    f"[KIS FULL {ticker}]\n"
                    + json.dumps(data, ensure_ascii=False, indent=2)
                )

        output2 = data.get("output", data.get("output2", []))
        if not isinstance(output2, list) or not output2:
            logger.debug(f"KIS 수급 빈/비정상 응답 ({ticker}): type={type(output2).__name__}")
            if not data:
                return _flow_missing(ticker, _kis_last_error())
            if str(data.get("rt_cd", "0")) != "0":
                return _flow_missing(ticker, f"rt_cd={data.get('rt_cd')} {data.get('msg_cd', '')}".strip())
            return _flow_missing(ticker, "빈 응답")

        _FIELDS = ("orgn_ntby_tr_pbmn", "frgn_ntby_tr_pbmn", "prsn_ntby_tr_pbmn",
                   "orgn_ntby_qty",     "frgn_ntby_qty",     "prsn_ntby_qty")
        def _settled(r):
            if not isinstance(r, dict):
                return False
            return any(str(r.get(k, "")).strip() not in ("", "-") for k in _FIELDS)

        # 당일 행은 창에서 뺀다. 응답은 stck_bsop_date 내림차순이라 행 0이 오늘이다.
        #
        # 빼는 이유: 같은 scan_date의 두 런이 서로 다른 5일 창을 보게 되기 때문이다.
        # 아침 런(06:10)은 당일 행이 아직 없어 D-1..D-5를 보는데, 저녁 런(18:40)은
        # 당일이 집계돼 D..D-4를 본다. 창이 하루 밀리면서 net_buy_days가 뒤집히고,
        # 그게 engine_a(net_buy_days>=3)를 껐다 켰다 한다. source가 both→engine_b로
        # 바뀌면 _calc_d의 base가 50→20으로 30점 움직이고, w_cross 0.30을 곱해도
        # 총점이 9점 흔들린다. 실측: 다중 런 1,500 종목일 중 576건에서 순매수일이
        # 변했고, 엔진이 바뀐 231건의 총점 변동은 평균 10.64(최대 25.5)로
        # 엔진이 그대로인 1,269건의 1.56보다 7배 컸다.
        # (예: 큐에스아이 20260527 — 06:07 both/순매수3일/62.2점 → 13:06 engine_b/0일/45.7점)
        #
        # 장중에는 미확정이라 빼는 게 맞고, 장 마감 후에는 값이 차 있지만 그래도 뺀다.
        # 한쪽 런만 최신 데이터를 보면 같은 날짜의 두 관측이 계속 어긋나기 때문이다.
        # 당일 수급은 버려지지 않고 다음 런(D+1 아침)에서 D-1로 들어온다.
        today = today_kst()
        if ex_today:
            valid = [r for r in output2
                     if _settled(r) and str(r.get("stck_bsop_date", "")).strip() != today]
        else:
            valid = [r for r in output2 if _settled(r)]
        rows  = valid[:5]
        if not rows:
            logger.debug(f"KIS 수급 미집계 ({ticker})")
            return _flow_missing(ticker, "미집계(유효 행 없음)")

        use_pbmn = any(
            str(r.get("orgn_ntby_tr_pbmn", "")).strip() not in ("", "-") for r in rows
        )
        if use_pbmn:
            f_inst, f_for, f_ret = "orgn_ntby_tr_pbmn", "frgn_ntby_tr_pbmn", "prsn_ntby_tr_pbmn"
        else:
            f_inst, f_for, f_ret = "orgn_ntby_qty", "frgn_ntby_qty", "prsn_ntby_qty"

        inst_list    = [_safe_int(r.get(f_inst)) for r in rows]
        foreign_list = [_safe_int(r.get(f_for))  for r in rows]
        retail_list  = [_safe_int(r.get(f_ret))  for r in rows]

        combined = [i + f for i, f in zip(inst_list, foreign_list)]

        _FLOW_FAIL_REASON.pop(ticker, None)
        return (
            sum(1 for v in combined  if v > 0),
            sum(combined),
            sum(1 for v in retail_list if v > 0),
            sum(inst_list),
            sum(foreign_list),
        )

    except Exception as e:
        global _KIS_TB_LOGGED
        if _KIS_TB_LOGGED < 3:
            import traceback
            logger.warning(
                f"_get_investor_data 실패 ({ticker}): {type(e).__name__}: {e}\n"
                f"{traceback.format_exc()}"
            )
            _KIS_TB_LOGGED += 1
        else:
            logger.warning(f"_get_investor_data 실패 ({ticker}): {type(e).__name__}: {e}")
        return _flow_missing(ticker, f"예외 {type(e).__name__}")

def _load_dart_sector_map() -> dict:
    """
    DART API로 KOSPI 종목 업종명 조회 — 캐시 파일 사용 (v2: KSIC 한글명 변환 적용)
    v3.3 (A3): v1→v2 변환 시 mtime 승계 — 30일 만료 정책 정합성 보장.
    """
    cache_path    = CACHE_DIR / "dart_sector_map_v2.pkl"
    cache_path_v1 = CACHE_DIR / "dart_sector_map.pkl"
    CACHE_DIR.mkdir(parents=True, exist_ok=True)

    if cache_path.exists():
        mtime = datetime.fromtimestamp(cache_path.stat().st_mtime)
        if datetime.now() - mtime < timedelta(days=30):
            try:
                with open(cache_path, "rb") as f:
                    return pickle.load(f)
            except Exception:
                pass

    if cache_path_v1.exists():
        mtime = datetime.fromtimestamp(cache_path_v1.stat().st_mtime)
        if datetime.now() - mtime < timedelta(days=30):
            try:
                with open(cache_path_v1, "rb") as f:
                    v1_map = pickle.load(f)
                v2_map = {tk: _ksic_to_sector(code) for tk, code in v1_map.items()}
                with open(cache_path, "wb") as f:
                    pickle.dump(v2_map, f)
                # A3: v1 mtime 을 v2 에 승계 — 30일 정책 정합성
                try:
                    v1_mtime = cache_path_v1.stat().st_mtime
                    os.utime(cache_path, (v1_mtime, v1_mtime))
                except Exception as e:
                    logger.debug(f"sector mtime 승계 실패: {e}")
                logger.info(f"DART 섹터맵 v1→v2 변환 완료: {len(v2_map)}개 (KSIC 코드 → 한글 업종명)")
                return v2_map
            except Exception as e:
                logger.warning(f"v1 → v2 변환 실패: {e}")

    api_key = os.getenv("DART_API_KEY", "")
    if not api_key:
        return {}

    logger.info("DART API로 KOSPI 업종 정보 수집 중...")
    sector_map = {}
    try:
        r = requests.get(
            "https://opendart.fss.or.kr/api/corpCode.xml",
            params={"crtfc_key": api_key},
            timeout=30,
        )
        r.raise_for_status()
        z = zipfile.ZipFile(io.BytesIO(r.content))
        root = ET.fromstring(z.read("CORPCODE.xml").decode("utf-8"))

        try:
            import FinanceDataReader as fdr
            kospi_tickers = set(fdr.StockListing("KOSPI")["Code"].astype(str).tolist())
        except Exception:
            kospi_tickers = set()

        corp_list = [
            (item.findtext("corp_code","").strip(),
             item.findtext("stock_code","").strip())
            for item in root.findall("list")
            if len(item.findtext("stock_code","").strip()) == 6
            and (not kospi_tickers or item.findtext("stock_code","").strip() in kospi_tickers)
        ]
        logger.info(f"DART 업종 조회 대상: {len(corp_list)}개 KOSPI 종목 (약 {len(corp_list)//20}초 소요)")

        for corp_code, stock_code in tqdm(corp_list, desc="DART 업종", unit="종목"):
            try:
                res = requests.get(
                    "https://opendart.fss.or.kr/api/company.json",
                    params={"crtfc_key": api_key, "corp_code": corp_code},
                    timeout=5,
                )
                data = res.json()
                if data.get("status") == "000":
                    induty_code = str(data.get("induty_code", "")).strip()
                    induty = _ksic_to_sector(induty_code) if induty_code else ""
                    if not induty:
                        cls_map = {"Y": "유가증권", "K": "코스닥", "N": "코넥스", "E": "기타"}
                        induty = cls_map.get(data.get("corp_cls",""), "기타")
                    if induty:
                        sector_map[stock_code] = induty
                time.sleep(0.05)
            except Exception:
                continue

        logger.info(f"DART 업종 수집 완료: {len(sector_map)}개")
        with open(cache_path, "wb") as f:
            pickle.dump(sector_map, f)

    except Exception as e:
        logger.warning(f"DART 업종 수집 실패: {e}")

    return sector_map

def _load_master_universe_meta() -> dict:
    """중앙 datastore(master.db) universe 최신 연도(PIT)에서 종목 메타 로드.
    반환: {'005930': {fg_sector, fg_industry, ksic, rating_bond, rating_cp, largest_holder}}.
    티커는 master 'A005930' → '005930' 매핑. master 없으면 {} (보강 생략)."""
    try:
        import sqlite3
        db = "/Users/summer123/Project_2/data_store/master.db"
        if not os.path.exists(db):
            # 러너에는 master.db가 없다. 그때는 리포에 커밋된 캐시를 쓴다
            # (export_sector_map.py가 만들었다. 스크립트는 archive/pre-cleanup-20261002 태그에 보존). 이게 없으면 Actions 런에서
            # FnGuide 섹터·KSIC·등급 보강이 통째로 빠지고, sector가 소속부나
            # 기타로 남아 동조화 보너스가 엉뚱하게 발화한다 — 실제로
            # scores_history.db의 fg_sector 컬럼이 100% 비어 있었다.
            cache = Path("data/cache/sector_map_v1.pkl")
            if cache.exists():
                with open(cache, "rb") as f:
                    blob = pickle.load(f)
                meta = blob.get("meta", {})
                logger.info(f"master universe 메타: 캐시 사용 {len(meta)}개 "
                            f"(year={blob.get('year')})")
                return meta
            return {}
        with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as c:
            yr = c.execute("SELECT MAX(year) FROM universe").fetchone()[0]
            rows = c.execute(
                "SELECT ticker, fg_sector, fg_industry, ksic, rating_bond, rating_cp, "
                "largest_holder FROM universe WHERE year=?", (yr,)).fetchall()
        def _s(x):  # xlsx 패딩 제거
            return x.strip() if isinstance(x, str) else x
        meta = {}
        for tk, fgs, fgi, ksic, rb, rcp, lh in rows:
            code = tk[1:] if isinstance(tk, str) and tk.startswith("A") and tk[1:].isdigit() else tk
            meta[code] = {"fg_sector": _s(fgs), "fg_industry": _s(fgi), "ksic": _s(ksic),
                          "rating_bond": _s(rb), "rating_cp": _s(rcp), "largest_holder": _s(lh)}
        logger.info(f"master universe 메타 로드: {len(meta)}개 (year={yr})")
        return meta
    except Exception as e:
        logger.info(f"master universe 메타 미사용: {e}")
        return {}


# ══════════════════════════════════════════════════════════════════════════════
# 종목목록 소스 이중화
# ══════════════════════════════════════════════════════════════════════════════
# fdr.StockListing은 KRX에 최종거래일(max_work_dt)을 물은 뒤, FinanceData가
# 운영하는 GitHub CSV 캐시에서 그 날짜 파일을 읽는다. 두 축이 다 흔들린다 —
#   · 2026-09-02 저녁: KRX 쪽(bldAttendant)이 죽어 ValueError
#   · 2026-09-08~09: CSV 캐시 갱신이 09-07에서 멈춰 그 뒤 날짜가 전부 404
# 유니버스가 비면 스캔을 중단하므로(아래 sys.exit) 소스 장애가 곧 하루 유실이다.
# 통제할 수 없는 외부 소스 하나에 파이프라인 전체를 걸어두지 않는다.
#
# 3단으로 받는다:
#   1) fdr.StockListing — 정상 경로
#   2) CSV 캐시를 날짜 되짚어 직접 읽기 — KRX 조회를 건너뛰므로 KRX가 죽어도
#      동작하고, 오늘 파일이 아직 없으면 어제·그제로 물러선다
#   3) DB 스냅샷 — 마지막으로 성공한 목록. DB는 매 런 커밋되므로 CI 러너가
#      새로 떠도 살아남는다(data/cache는 그렇지 않다)
# 상장목록은 하루 이틀 묵어도 거의 같다. 빠지는 건 신규상장뿐인데 그건 어차피
# min_listed_days에 걸려 탈락한다 — 스캔을 통째로 접는 것보다 훨씬 싸다.
# ── 시총 결측 대응 (2026-10-06) ───────────────────────────────────────────────
# 10/6 아침 런(장중 10:44)에 fdr.StockListing 이 행은 2,766개를 주면서 Marcap·Close 를
# 전부 비워 줬다(Stocks 는 정상, 같은 날 18:31 재조회는 정상). 시총 게이트가 그걸
# int(nan) 예외로 받아 전 종목을 로그 없이 탈락시켜 유니버스 0 으로 런이 죽었고,
# 그 깨진 목록이 DB 스냅샷(마지막 폴백)까지 덮어썼다.
# 대응: 목록의 시총 유효율이 _CAP_VALID_MIN 미만이면 ① 스냅샷에 저장하지 않고
# ② 그 런에서만 시총을 '상장주식수 × 최근 바 종가'로 계산한다. 정상인 날(유효율
# 100%)에는 계산 경로를 타지 않는다 — 원래 시총이 비어 탈락하던 종목은 그대로 탈락.
_CAP_VALID_MIN = 0.5
_PRECOMP_STATS: Counter = Counter()   # run_step0 가 런마다 비운다
_PRECOMP_LOCK = threading.Lock()
_PRECOMP_ERR_SAMPLE: list = []        # 첫 예외 메시지 하나만 남긴다


def _pos_num(v):
    """양의 유한수면 float, 아니면 None. NaN·None·'-'·0 을 한 번에 걸러낸다."""
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if np.isfinite(x) and x > 0 else None


def _marcap_valid_ratio(df, col="Marcap"):
    """목록에서 시총이 양수로 들어온 비율. 컬럼이 없으면 0."""
    if df is None or not len(df) or col not in df.columns:
        return 0.0
    return float(pd.to_numeric(df[col], errors="coerce").fillna(0).gt(0).mean())


def _precomp_count(key, err=None):
    with _PRECOMP_LOCK:
        _PRECOMP_STATS[key] += 1
        if err is not None and not _PRECOMP_ERR_SAMPLE:
            _PRECOMP_ERR_SAMPLE.append(err)


_LISTING_CSV_URL = ("https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/"
                    "refs/heads/master/data/listing/krx/{d}.csv")
_LISTING_MKT_ID = {"KOSPI": "STK", "KOSDAQ": "KSQ", "KONEX": "KNX"}
_LISTING_STR_COLS = {"Code": str, "Dept": str, "ChangeCode": str, "MarketId": str}
_LISTING_MAX_BACK_DAYS = 10          # 이보다 묵은 목록은 신뢰하지 않는다
_LISTING_CSV_MEMO: dict = {}         # 날짜별 1회만 받는다(KOSPI·KOSDAQ이 같은 파일)


def _listing_csv_for(day: str):
    """CSV 캐시에서 하루치 전체 시장 목록을 받는다. 없으면 None."""
    if day not in _LISTING_CSV_MEMO:
        try:
            _LISTING_CSV_MEMO[day] = pd.read_csv(
                _LISTING_CSV_URL.format(d=day), index_col=0, dtype=_LISTING_STR_COLS)
        except Exception:
            _LISTING_CSV_MEMO[day] = None
    return _LISTING_CSV_MEMO[day]


def _listing_from_csv_cache(mkt, end_date, back_days=_LISTING_MAX_BACK_DAYS):
    """CSV 캐시를 end_date부터 하루씩 되짚으며 최초로 잡히는 날을 쓴다.

    (목록, 그 목록의 실제 기준일)을 돌려준다. 스냅샷에 남길 날짜는 받아온
    날이 아니라 데이터가 만들어진 날이어야 한다 — 나중에 스냅샷이 얼마나
    묵었는지 세는 것이 이 값이라, 오늘 날짜로 적어두면 영영 새것처럼 보인다.
    """
    if mkt not in _LISTING_MKT_ID:
        return None, None
    d0 = datetime.strptime(end_date, "%Y%m%d")
    for back in range(back_days + 1):
        day = (d0 - timedelta(days=back)).strftime("%Y-%m-%d")
        df = _listing_csv_for(day)
        if df is None:
            continue
        df = df[df["MarketId"] == _LISTING_MKT_ID[mkt]].reset_index(drop=True)
        if df.empty:
            continue
        logger.warning(f"목록 CSV 캐시 폴백 ({mkt}): {day} 자 {len(df)}개")
        return df, day.replace("-", "")
    return None, None


def _save_listing_snapshot(mkt, df, snap_date):
    """성공한 목록을 DB에 남긴다. 시장당 최신 1건만 유지한다."""
    try:
        with _conn() as con:
            con.execute(
                "INSERT OR REPLACE INTO universe_listing(market, snap_date, payload) "
                "VALUES (?,?,?)",
                (mkt, snap_date, df.to_json(orient="records", force_ascii=False)))
    except Exception as e:
        logger.warning(f"목록 스냅샷 저장 실패 ({mkt}): {e}")


def _listing_from_snapshot(mkt):
    """최후 폴백 — DB에 남은 마지막 성공 목록."""
    try:
        with _conn() as con:
            row = con.execute(
                "SELECT snap_date, payload FROM universe_listing WHERE market=?",
                (mkt,)).fetchone()
        if not row:
            return None
        df = pd.read_json(io.StringIO(row["payload"]), dtype=_LISTING_STR_COLS)
        if df.empty:
            return None
        # to_json이 "000660"을 문자열로 쓰긴 하지만, 소스가 바뀌어 숫자로 들어온
        # 스냅샷을 물려받아도 코드가 6자리를 잃지 않게 한 번 더 세운다.
        df["Code"] = df["Code"].astype(str).str.zfill(6)
        logger.warning(f"목록 DB 스냅샷 폴백 ({mkt}): {row['snap_date']} 자 {len(df)}개")
        return df
    except Exception as e:
        logger.warning(f"목록 스냅샷 조회 실패 ({mkt}): {e}")
        return None


def _stock_listing(mkt, end_date, fdr):
    """1)정상 → 2)CSV 캐시 → 3)DB 스냅샷. 셋 다 실패하면 None."""
    try:
        df = fdr.StockListing(mkt)
        if df is not None and len(df):
            ratio = _marcap_valid_ratio(df)
            if ratio < _CAP_VALID_MIN:
                # 목록(코드·상장주식수)은 쓸 수 있으므로 그대로 쓴다. 다만 마지막
                # 성공 목록을 깨진 것으로 덮지 않도록 스냅샷 저장은 건너뛴다.
                logger.warning(f"목록 시총 결측 ({mkt}): 유효 {ratio:.0%} < "
                               f"{_CAP_VALID_MIN:.0%} — 스냅샷 저장 안 함, 시총은 계산으로 대체")
            else:
                _save_listing_snapshot(mkt, df, end_date)
            return df
        logger.warning(f"목록 조회 결과 없음 ({mkt}) — 폴백")
    except Exception as e:
        logger.warning(f"목록 조회 실패 ({mkt}): {e} — 폴백")

    df, day = _listing_from_csv_cache(mkt, end_date)
    if df is not None:
        if _marcap_valid_ratio(df) >= _CAP_VALID_MIN:
            _save_listing_snapshot(mkt, df, day)
        return df
    return _listing_from_snapshot(mkt)


def run_bar_cutoff(date, run_type=None):
    """시세 바 컷 — 아침(am) 회차는 회차 날짜 '미만'의 바만 쓴다. 저녁은 None(제한 없음).

    아침 런의 설계 의도는 장 시작 전(06:10 KST)에 직전 거래일 종가까지로 점수를 내는 것이다.
    수급은 이미 당일을 뺀다(investor_exclude_today). 시세는 FDR 이 주는 마지막 바를 그대로
    써서, 크론이 밀려 장중에 돌면 당일 미완성 바가 들어갔다 — 2026-10-08 아침 런(10:07)이
    10/8 장중 바로 등락률·RSI·BB·이격도를 계산했다(041190 등락률 −1.17%, 10/7 실제 −5.36%).
    실행 시각과 무관하게 회차 날짜로 자른다.
    """
    run_type = run_type or run_type_kst()
    return date if run_type == "am" else None


def run_step0(date,cfg,market="ALL",limit=None):
    dart_sector_map = _load_dart_sector_map()
    import FinanceDataReader as fdr
    ucfg=cfg["universe"]
    # config 최상위 cap_tier를 universe 설정으로 넘기는 줄. config 위치를 옮기면 이 줄이 빈 값으로 덮어쓴다.
    ucfg["cap_tier"]=cfg.get("cap_tier",{})
    end_date=_get_last_weekday(date)
    start_date=_workdays_before(end_date,ucfg["lookback_days"])
    if end_date!=date: logger.info(f"날짜 조정: {date} → {end_date}")
    bar_before = run_bar_cutoff(date)
    logger.info(f"FDR 데이터 수집: {start_date} ~ {end_date}"
                + (f" (아침 회차 — 시세는 {bar_before} 미만 바만 사용)" if bar_before else ""))

    markets=["KOSPI","KOSDAQ"] if market=="ALL" else [market]
    frames=[]
    for mkt in markets:
        try:
            df=_stock_listing(mkt,end_date,fdr)
            if df is None or not len(df):
                logger.warning(f"목록 확보 실패 ({mkt}) — 정상·CSV캐시·스냅샷 모두 실패")
                continue
            logger.debug(f"{mkt} StockListing 컬럼: {list(df.columns)}")
            cols={}
            for c in df.columns:
                cl=c.lower()
                if "symbol" in cl or cl in ("code","티커"):        cols[c]="ticker"
                elif cl in ("name","종목명","회사명"):              cols[c]="name"
                # "dept"는 넣지 않는다. FDR 종목목록에는 업종 컬럼이 없고
                # Dept(소속부)만 있는데, KOSDAQ은 이게 100% 채워져 있어 sector가
                # 우량기업부/중견기업부/벤처기업부/기술성장기업부 4종으로 뭉갠다.
                # 그러면 min_sector_peers=2가 항상 충족돼 POOL_B의 모든 KOSDAQ
                # 종목이 섹터 동조화 보너스(+5)를 무조건 받는다 — 정보가 없는
                # 상수 가산이다. KOSPI는 Dept가 비어 DART 섹터맵이 채워지므로,
                # 같은 필드에 두 taxonomy가 섞이기까지 했다.
                elif any(x in cl for x in ("sector","industry","업종")):
                                                                    cols[c]="sector"
                elif "listing" in cl or ("date" in cl and "update" not in cl):
                                                                    cols[c]="listing_date"
                elif any(x in cl for x in ("marcap","시가총액","mktcap","market_cap")):
                                                                    cols[c]="market_cap"
            df=df.rename(columns=cols); df["market"]=mkt; frames.append(df)
        except Exception as e: logger.warning(f"목록 처리 실패 ({mkt}): {e}")

    if not frames: return {}
    stock_df=pd.concat(frames,ignore_index=True)
    if "listing_date" in stock_df.columns:
        min_l=datetime.strptime(end_date,"%Y%m%d")-timedelta(days=ucfg["min_listed_days"])
        stock_df["listing_date"]=pd.to_datetime(stock_df["listing_date"],errors="coerce")
        stock_df=stock_df[stock_df["listing_date"].isna()|(stock_df["listing_date"]<=min_l)]
    if "ticker" not in stock_df.columns: return {}
    stock_df=stock_df.dropna(subset=["ticker"])
    all_tickers=stock_df["ticker"].astype(str).tolist()
    ticker_info=stock_df.set_index("ticker").to_dict("index")

    patched = 0
    if dart_sector_map:
        for ticker, info in ticker_info.items():
            sector = str(info.get("sector") or "").strip()
            if sector in ("", "nan", "None", "기타") and ticker in dart_sector_map:
                ticker_info[ticker]["sector"] = dart_sector_map[ticker]
                patched += 1

    # 중앙 datastore(master.db) universe 보강: 신용등급·FnGuide·KSIC·최대주주
    # + 스코어링용 sector를 fg_industry로 덮어쓴다(2026-08-21부터). 예전엔 비어
    # 있을 때만 채웠는데, KOSDAQ은 Dept(소속부)가 sector를 선점해 영영 안 채워졌다.
    master_meta = _load_master_universe_meta()
    m_rating = m_fg = m_sec = 0
    if master_meta:
        for ticker, info in ticker_info.items():
            mm = master_meta.get(str(ticker))
            if not mm:
                continue
            if mm.get("rating_bond") or mm.get("rating_cp"):
                info["rating_bond"] = mm.get("rating_bond")
                info["rating_cp"]   = mm.get("rating_cp")
                m_rating += 1
            if mm.get("fg_sector"):
                info["fg_sector"]      = mm.get("fg_sector")
                info["fg_industry"]    = mm.get("fg_industry")
                info["ksic"]           = mm.get("ksic")
                info["largest_holder"] = mm.get("largest_holder")
                m_fg += 1
                # 스코어링용 sector는 fg_industry를 우선한다(gap-fill이 아니라 덮어쓰기).
                # 동조화 보너스가 물어야 할 것은 "같은 업종이 POOL_B에 겹쳤는가"인데,
                # fg_sector 대분류 10종으로는 POOL_B(런당 15~20개)에서 83% 발화해
                # 변별력이 없다. fg_industry 62종이면 56%로 갈린다(실측).
                # DART 섹터맵은 KOSPI 88%·KOSDAQ 0%라 단독으로는 절반이 빈다.
                if mm.get("fg_industry"):
                    info["sector"] = mm["fg_industry"]
                    m_sec += 1
        logger.info(f"master 보강: 등급 {m_rating}개 | FnGuide/KSIC {m_fg}개 | 섹터(fg_industry) {m_sec}개")

    # 신용등급 하드 필터 (config filter.exclude_ratings) — 기본 빈 목록이면 무동작
    excl = {str(x).strip() for x in (cfg.get("filter", {}).get("exclude_ratings") or [])}
    if excl:
        def _rating_excluded(t):
            info = ticker_info.get(t, {})
            rb = str(info.get("rating_bond") or "").strip()
            rcp = str(info.get("rating_cp") or "").strip()
            return (rb in excl) or (rcp in excl)
        before = len(all_tickers)
        all_tickers = [t for t in all_tickers if not _rating_excluded(t)]
        logger.info(f"등급 필터: {before - len(all_tickers)}개 제외 "
                    f"(exclude_ratings={sorted(excl)})")

    for mkt in (["KOSPI","KOSDAQ"] if market=="ALL" else [market]):
        mkt_tickers = [t for t,i in ticker_info.items() if i.get("market")==mkt]
        sector_filled = sum(1 for t in mkt_tickers
                           if str(ticker_info[t].get("sector") or "").strip()
                           not in ("","nan","None","기타"))
        logger.info(f"{mkt}: {len(mkt_tickers)}개 | 섹터정보 {sector_filled}개"
                    + (f" (DART +{patched}개 보완)" if mkt=="KOSPI" and dart_sector_map else ""))

    logger.info(f"전체: {len(all_tickers)}개")
    if limit: all_tickers=all_tickers[:limit]; logger.info(f"제한: {limit}개")

    # 이번 런 목록의 시총 유효율. 절반도 안 차 있으면 소스가 시총을 비워 준 날이다.
    cap_ok = sum(1 for t in all_tickers if _pos_num(ticker_info.get(t, {}).get("market_cap")))
    cap_ratio = cap_ok / max(len(all_tickers), 1)
    cap_fallback = bool(all_tickers) and cap_ratio < _CAP_VALID_MIN
    if cap_fallback:
        logger.warning(f"시총 결측 런: 목록 시총 유효 {cap_ok}/{len(all_tickers)} "
                       f"({cap_ratio:.0%}) — 상장주식수 × 최근 바 종가로 계산한다")

    with _PRECOMP_LOCK:
        _PRECOMP_STATS.clear(); _PRECOMP_ERR_SAMPLE.clear()
    precomputed,failed={},[]
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures={executor.submit(_precompute_ticker,t,start_date,end_date,ticker_info.get(t,{}),ucfg,cap_fallback,bar_before):t for t in all_tickers}
        for future in tqdm(as_completed(futures),total=len(futures),desc="사전 계산",unit="종목"):
            t=futures[future]
            try:
                r=future.result()
                if r: precomputed[t]=r
            except Exception as e:
                logger.debug(f"future 결과 실패 ({t}): {e}")
                failed.append(t)
    if failed: logger.warning(f"실패: {len(failed)}개")
    _st = dict(_PRECOMP_STATS)
    logger.info(f"사전 계산 탈락·대체: 시총 계산 {_st.get('cap_computed',0)} · "
                f"계산 불가 탈락 {_st.get('cap_unknown',0)} · 시총 결측 탈락 {_st.get('cap_missing',0)} · "
                f"시총 미달 {_st.get('cap_below',0)} · 예외 {_st.get('exception',0)}"
                + (f" (첫 예외: {_PRECOMP_ERR_SAMPLE[0]})" if _PRECOMP_ERR_SAMPLE else ""))
    for p in precomputed.values():
        for k,v in [("hype_latest",0.0),("hype_7d_ago",0.0),("hype_slope",0.0),("hype_rank",9999),("neg_ratio",0.0)]:
            p.setdefault(k,v)

    # A4: corp_codes 30일 만료 + last-known-good 폴백 (Phase A)
    corp_map = load_dart_corp_codes(os.getenv("DART_API_KEY", ""))

    mapped = 0
    for t, p in precomputed.items():
        cc = corp_map.get(t, "")
        p["corp_code"] = cc
        if cc: mapped += 1
    if corp_map:
        logger.info(f"DART corp_code 매핑: {mapped}/{len(precomputed)}개 ({mapped*100//max(len(precomputed),1)}%)")
    logger.info(f"유효 유니버스: {len(precomputed)}개")
    CACHE_DIR.mkdir(parents=True,exist_ok=True)
    with open(CACHE_DIR/f"universe_{date}.pkl","wb") as f: pickle.dump(precomputed,f)
    return precomputed

# ══════════════════════════════════════════════════════════════════════════════
# Step 1 — 신호 탐지
# ══════════════════════════════════════════════════════════════════════════════
def run_step1(precomputed,cfg,date=None):
    ea_cfg=cfg["engine_a"]; eb_cfg=cfg["engine_b"]
    neg_kws=cfg["negative_keywords"]
    naver=NaverClient()
    scan_date = date or today_kst()
    max_neg = eb_cfg["max_negative_sentiment"]
    news_max_age = cfg.get("scoring", {}).get("news_max_age_days", 14)
    logger.info("관심 지수 및 부정 뉴스 비율 조회 중...")

    top_n = eb_cfg.get("hype_top_n", 100)
    max_workers = eb_cfg.get("hype_workers", 6)
    targets = sorted(precomputed.items(),
                     key=lambda x:x[1].get("vol_5d_avg",0), reverse=True)[:top_n]
    enriched = {t for t,_ in targets}   # neg_ratio 산출을 시도한 종목 집합

    def _enrich(item):
        ticker, p = item
        name = p.get("name", ticker)

        series = naver.get_trend_series(name, eb_cfg["hype_trend_days"])
        trend = [v for _, v in series[-eb_cfg["hype_trend_days"]:]]
        if len(trend) >= 2:
            p["hype_latest"] = float(trend[-1])
            p["hype_7d_ago"] = float(trend[0])
            p["hype_slope"]  = linear_slope(trend)
        if series:
            p["hype_slope_bizday"] = bizday_slope(series, eb_cfg["hype_trend_days"])
            p["hype_last_period"]  = series[-1][0]

        headlines = naver.get_news_headlines(name, target=5, fetch=15, max_age_days=news_max_age)
        if headlines:
            neg_count = sum(1 for h in headlines if any(kw in h for kw in neg_kws))
            p["neg_ratio"] = round(neg_count / len(headlines), 3)
        return p.get("neg_ratio", 0.0) > 0

    neg_detected = 0
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for hit in ex.map(_enrich, targets):
            if hit:
                neg_detected += 1

    logger.info(f"부정 키워드 감지: {neg_detected}개 종목 (neg_ratio > 0)")

    # 엔진 B shadow — 조회 대상 전부를 기록한다(풀에 못 든 종목도 비교해야 하므로).
    shadow = []
    for t, p in targets:
        if "hype_slope_bizday" not in p:
            continue
        ok_neg = p.get("neg_ratio", 0) < max_neg
        shadow.append((t, p.get("hype_slope", 0.0), p["hype_slope_bizday"], p.get("neg_ratio", 0.0),
                       int(p.get("hype_slope", 0) > 0 and ok_neg), int(p["hype_slope_bizday"] > 0 and ok_neg),
                       p.get("hype_last_period")))
    if shadow:
        b_live = {r[0] for r in shadow if r[4]}; b_biz = {r[0] for r in shadow if r[5]}
        lp = Counter(r[6] for r in shadow).most_common(1)[0][0]
        logger.info(f"엔진B shadow: 조회 {len(shadow)} · 현행 B {len(b_live)} · 영업일 B {len(b_biz)} · "
                    f"겹침 {len(b_live & b_biz)} · DataLab 마지막 점 {lp}")
    save_hype_shadow(shadow, scan_date, run_type_kst())
    # 버그 수정: V-Surge 순위는 hype_slope 기준 (hype_latest는 DataLab 자기정규화라 100 동률 다수 → 난수 순위)
    items=sorted(precomputed.items(),key=lambda x:x[1].get("hype_slope",0),reverse=True)
    for rank,(t,_) in enumerate(items,1): precomputed[t]["hype_rank"]=rank

    surge_pct=ea_cfg.get("vol_surge_pct",0.50)
    require_pos=ea_cfg.get("require_positive_total", True)  # Task 2: 수급 부호 가드
    sign_guarded=0
    flow_missing=[]
    # 1차: 신호 후보 판정 (a=수급/거래량, b=관심상승+부정낮음)
    candidates=[]
    for ticker,p in precomputed.items():
        vol_base=p.get("vol_60ma",p.get("vol_20ma",1))
        vol_rising=(vol_base>0 and p.get("vol_5d_avg",0)>=vol_base*(1+surge_pct))
        # 수급 부호 가드: 일수 충족이어도 순매수 합계가 음수면 매집 아님 → inst_buy 불인정
        # 수급 결측(None)은 통과시키지 않되 '0일 탈락'과 구분해 센다. 결측을 0으로 읽으면
        # KIS 조회 실패 하루가 Engine A 를 끈다(2026-10-17 수리). 선택 집합은 수리 전과 같다.
        _nbd=p.get("net_buy_days")
        if _nbd is None:
            flow_missing.append(ticker)
        days_ok=(_nbd is not None) and _nbd>=ea_cfg["net_buy_min_days"]
        inst_buy=days_ok and ((not require_pos) or (p.get("net_buy_total") or 0) > 0)
        if require_pos and days_ok and not inst_buy:
            sign_guarded += 1
        a=vol_rising or inst_buy
        b=(p.get("hype_slope", 0) > 0 and p.get("neg_ratio", 0) < max_neg)
        if a or b:
            candidates.append((ticker, a, b, vol_rising))
    logger.info(f"수급일수충족·합계음수 제외: {sign_guarded}개")
    # 결측 수가 수십 건이면 KIS 쪽 장애다 — 그날 Engine A 판정은 참고로만 읽을 것.
    # 사유별 집계를 같은 줄에 붙인다 — 줄 앞부분은 기존 형식 그대로(로그 grep 호환).
    logger.info(f"수급 결측(KIS 조회 실패, Engine A 미판정): {len(flow_missing)}개"
                + (f" = {_flow_fail_summary(flow_missing)}" if flow_missing else ""))

    # 버그 수정: top_n 밖의 POOL_A 후보는 neg_ratio 미조회 상태 → 부정뉴스 게이트가 무조건 통과됨.
    # 후보 중 미조회 종목만 뉴스 2차 조회해 neg_ratio 채운 뒤 게이트 적용.
    need = [t for (t,a,b,_) in candidates if t not in enriched]
    if need:
        def _neg_only(t):
            name = precomputed[t].get("name", t)
            hl = naver.get_news_headlines(name, target=5, fetch=15, max_age_days=news_max_age)
            if hl:
                nc = sum(1 for h in hl if any(kw in h for kw in neg_kws))
                precomputed[t]["neg_ratio"] = round(nc/len(hl), 3)
            else:
                precomputed[t]["neg_ratio"] = 0.0
            return t
        with ThreadPoolExecutor(max_workers=max_workers) as ex:
            list(ex.map(_neg_only, need))
        logger.info(f"POOL_A 후보 부정뉴스 2차 조회: {len(need)}개")

    # 2차: 부정뉴스 게이트 + POOL_A 구성
    pool_a={}; ea_hit=eb_hit=both_hit=0; tier_counts={}; neg_gated=0
    for ticker,a,b,vol_rising in candidates:
        p=precomputed[ticker]
        b=(p.get("hype_slope", 0) > 0 and p.get("neg_ratio", 0) < max_neg)  # neg_ratio 갱신 반영
        if not (a or b):
            continue
        # Phase A.2: neg_ratio gate (POOL_A 전체 게이트)
        if p.get("neg_ratio", 0) >= max_neg:
            neg_gated += 1
            continue
        source="both" if (a and b) else ("engine_a" if a else "engine_b")
        if a and b: both_hit+=1
        elif a: ea_hit+=1
        else: eb_hit+=1
        tier=p.get("cap_tier","large"); tier_counts[tier]=tier_counts.get(tier,0)+1
        pool_a[ticker]={
            "source":source,"engine_a":a,"engine_b":b,
            "name":p.get("name",ticker),"sector":p.get("sector","기타"),
            "cap_tier":tier,"market_cap":p.get("market_cap",0),
            "vol_slope":p.get("vol_slope",0),"net_buy_days":p.get("net_buy_days",0),
            "vol_5d_avg":p.get("vol_5d_avg",0),"vol_60ma":p.get("vol_60ma",0),
            "vol_20ma":p.get("vol_20ma",0),"vol_rising":vol_rising,
            "net_buy_total":p.get("net_buy_total",0),"retail_buy_days":p.get("retail_buy_days",0),
            "inst_net":p.get("inst_net",0),"foreign_net":p.get("foreign_net",0),
            "flow_missing":bool(p.get("flow_missing",False)),
            "current_price":p.get("current_price",0),"change_pct":p.get("change_pct",0.0),
            "rsi":p.get("rsi",50.0),"bb_pos":p.get("bb_pos",50.0),
            "hype_slope":p.get("hype_slope",0),"hype_rank":p.get("hype_rank",9999),
        }
    logger.info(f"POOL_A: {len(pool_a)}개 (A:{ea_hit} B:{eb_hit} 동시:{both_hit}) | 부정게이트 제외:{neg_gated}\n"
                f"  대형:{tier_counts.get('large',0)} 중형:{tier_counts.get('mid',0)} 소형:{tier_counts.get('small',0)}")
    save_engine_b_history([t for t,m in pool_a.items() if m["engine_b"]], precomputed, scan_date)

    # 대조군 ①: 유니버스는 통과했으나 어느 엔진도 켜지지 않은 종목.
    # 신호 탐지 자체가 값을 만드는지 재려면 이 집단이 있어야 한다.
    cs_cfg = cfg.get("control_sample", {}) or {}
    if cs_cfg.get("enabled", True):
        no_sig = set(precomputed) - set(pool_a)
        rows = sample_pool(no_sig, precomputed, scan_date, "no_signal", "no_signal",
                           cs_cfg.get("no_signal", 40), len(no_sig))
        n = save_pool_history(rows, scan_date)
        logger.info(f"대조군 표본(무신호): {n}개 / 모집단 {len(no_sig)}개 → pool_history")
    return pool_a

# ══════════════════════════════════════════════════════════════════════════════
# Step 2 — 하드 필터링
# ══════════════════════════════════════════════════════════════════════════════
def _step2_decision(p, fcfg):
    """run_step2 의 종목별 판정 — 순수 함수(DB·로그 없음). (탈락 사유 | None, 과열 세부).

    사유는 기존 순서대로 처음 걸린 것 하나다: overheat → disp_upper → disp_lower →
    ma_trend → rsi → turnover. price_shadow.py 도 이 함수를 쓴다. market_cap 이 None 이면
    (shadow 처럼 시총을 모르는 경우) 거래대금 판정을 건너뛴다 — 실전은 항상 값이 있다.
    """
    upper = {
        "large": fcfg.get("max_disparity_large", 110),
        "mid":   fcfg.get("max_disparity_mid",   115),
        "small": fcfg.get("max_disparity_small",  120),
    }
    min_disp        = fcfg.get("min_disparity",      93)
    require_trend   = fcfg.get("require_ma_trend",   True)
    max_rsi         = fcfg.get("max_rsi",            70)
    min_turnover    = fcfg.get("min_turnover_ratio",  0.01)
    min_amount      = fcfg.get("min_turnover_amount", 2_000_000_000)
    oh_cfg   = fcfg.get("exclude_overheat", {}) or {}

    disp   = p.get("disparity", 0)
    tier   = p.get("cap_tier", "large")
    ma20   = p.get("ma20",  0)
    ma120  = p.get("ma120", 0)
    mktcap = p.get("market_cap", 0)

    if oh_cfg.get("enabled", True):
        oh_reason = []
        if p.get("ret_5d", 0.0)        > oh_cfg.get("max_ret_5d",       0.20): oh_reason.append("ret5d")
        if p.get("ret_20d", 0.0)       > oh_cfg.get("max_ret_20d",      0.40): oh_reason.append("ret20d")
        if p.get("w52_proximity", 0.0) > oh_cfg.get("max_w52_proximity", 0.97): oh_reason.append("w52prox")
        if oh_reason:
            return "overheat", oh_reason
    if disp >= upper[tier]:
        return "disp_upper", []
    if disp < min_disp:
        return "disp_lower", []
    if require_trend and ma20 > 0 and ma120 > 0 and ma20 <= ma120:
        return "ma_trend", []
    if p.get("rsi", 50) > max_rsi:
        return "rsi", []
    if mktcap is not None:
        daily_amount = p.get("vol_5d_avg", 0) * p.get("current_price", 0)
        turnover_ratio = daily_amount / mktcap if mktcap > 0 else 0
        if turnover_ratio < min_turnover or daily_amount < min_amount:
            return "turnover", []
    return None, []


def run_step2(pool_a, precomputed, cfg, date=None):
    fcfg = cfg["filter"]
    scan_date = date or today_kst()
    # 임계값(이격도·MA추세·RSI·거래대금·과열 배제, config filter.*)은 _step2_decision 이 읽는다.

    pool_b = {}
    removed = {"overheat": [], "disp_upper": [], "disp_lower": [], "ma_trend": [], "rsi": [], "turnover": []}
    gated_rows = []

    for ticker, meta in pool_a.items():
        p      = precomputed.get(ticker, {})
        disp   = p.get("disparity", 0)
        tier   = p.get("cap_tier", "large")
        rsi    = p.get("rsi", 50)
        ma20   = p.get("ma20",  0)
        ma60   = p.get("ma60",  0)
        ma120  = p.get("ma120", 0)
        mktcap = p.get("market_cap", 0)

        # 판정은 _step2_decision 한 곳에서 한다(price_shadow 와 같은 식).
        # 과열 배제: 이미 급등(누적수익률)·고점 근접 → 물밑 목적과 반대이므로 제외 + 반사실 기록
        reason, oh_reason = _step2_decision({**p, "market_cap": mktcap}, fcfg)
        if reason == "overheat":
            removed["overheat"].append(ticker)
            gated_rows.append({"ticker": ticker, "reason": "overheat:" + "+".join(oh_reason),
                               "ret_5d": p.get("ret_5d", 0.0), "ret_20d": p.get("ret_20d", 0.0),
                               "w52_proximity": p.get("w52_proximity", 0.0)})
            continue
        if reason:
            removed[reason].append(ticker)
            continue

        pool_b[ticker] = {
            **meta,
            "disparity":      disp,
            "cap_tier":       tier,
            "current_price":  p.get("current_price", 0),
            "vol_slope":      p.get("vol_slope", 0),
            "net_buy_days":   p.get("net_buy_days", 0),
            "net_buy_total":  p.get("net_buy_total", 0),
            "retail_buy_days":p.get("retail_buy_days", 0),
            "hype_slope":     p.get("hype_slope", 0),
            "hype_rank":      p.get("hype_rank", 9999),
            "ma20":  ma20, "ma60": ma60, "ma120": p.get("ma120", 0),
            "w52_high": p.get("w52_high", 0),
            "res_top":  p.get("res_top", float("inf")),
            "corp_code":  p.get("corp_code", ""),
            "market_cap": p.get("market_cap", 0),
            "sector":     p.get("sector", "기타"),
            "rsi":        rsi,
            "bb_pos":     p.get("bb_pos", 50),
        }

    total_removed = sum(len(v) for v in removed.values())
    logger.info(
        f"하드 필터 제거: {total_removed}개 | "
        f"과열배제 {len(removed['overheat'])} | "
        f"이격도상한 {len(removed['disp_upper'])} | "
        f"이격도하한 {len(removed['disp_lower'])} | "
        f"MA추세 {len(removed['ma_trend'])} | "
        f"RSI과열 {len(removed['rsi'])} | "
        f"거래대금 {len(removed['turnover'])}"
    )
    if gated_rows:
        save_gated_tickers(gated_rows, scan_date)
        logger.info(f"과열 gated 기록: {len(gated_rows)}개 → gated_tickers")

    # 대조군 ②: 신호는 켜졌지만 하드필터에서 탈락한 종목을 사유별로 표본 추출.
    # 과열(overheat)도 함께 넣는다 — gated_tickers에 전수가 있긴 하지만, 전수와
    # 표본을 한 분석에서 섞으면 비율이 왜곡된다. pool_history 안에서는 모든 사유가
    # 같은 방식으로 뽑혀 있어야 서로 비교할 수 있다.
    cs_cfg = cfg.get("control_sample", {}) or {}
    if cs_cfg.get("enabled", True):
        per = cs_cfg.get("per_reason", 40)
        sampled = []
        for reason, tickers in removed.items():
            sampled += sample_pool(tickers, precomputed, scan_date, "filtered",
                                   reason, per, len(tickers))
        n = save_pool_history(sampled, scan_date)
        logger.info(f"대조군 표본(필터탈락): {n}개 / 모집단 {sum(len(v) for v in removed.values())}개 "
                    f"→ pool_history")

    tier_s = Counter(m["cap_tier"] for m in pool_b.values())
    logger.info(
        f"POOL_B: {len(pool_b)}개 | "
        f"대형:{tier_s.get('large',0)} 중형:{tier_s.get('mid',0)} 소형:{tier_s.get('small',0)}"
    )
    return pool_b

# ══════════════════════════════════════════════════════════════════════════════
# Step 3 — 스코어링 (FinBERT)
# ══════════════════════════════════════════════════════════════════════════════
def _calc_t(meta):
    score = 0
    ma20, ma60, ma120 = meta.get("ma20",0), meta.get("ma60",0), meta.get("ma120",0)
    price = meta.get("current_price", 0)

    if ma20 > ma60 > 0:          score += 25
    if ma60 > ma120 > 0:         score += 25
    if ma20 > ma60 > ma120 > 0:  score += 10

    h = meta.get("w52_high", 0)
    if h > 0 and price >= h * 0.95:
        score += 20

    if price > meta.get("res_top", float("inf")):
        score += 20

    return min(score, 100)

def _overheat_penalty(meta, all_vol, all_hype, ocfg):
    """과열(관심·거래량 급증) 연속 감점. 0 이상의 실수를 돌려주며 D점수에서 뺀다.

    기존 V-Surge(검색량 순위 20위 이내 → cross +10)를 대체한다. 교체 근거는
    outcomes 2,715건 / 39일(20260523~20260710 진입, KOSDAQ 초과수익 fwd20).

    측정 기준: 감점은 같은 날 후보들 사이의 상대 순위로 매긴다. 그래서 근거도
    일자평균을 뺀 "같은 날 동료 대비"로 측정해야 한다. pooled 통계를 그대로 쓰면
    일자 효과를 종목 선별력으로 착각한다 — 실제로 hype_slope의 pooled IC -0.062는
    전부 일자 효과였다(날짜평균 hype vs 날짜평균 ex20 = -0.393, p=0.013).

      ① V-Surge 플래그는 예측력이 없다.
         Spearman IC ex5 -0.015(p=0.44) / ex10 -0.002(p=0.92) / ex20 +0.010(p=0.62).
         발화군(n=74) 초과 -5.03%p vs 미발화군(n=2,641) -4.53%p — 사실상 무차별.
         그런데 발화하면 +10을 준다. 근거 없는 가점이라 제거한다.

      ② 세 신호 모두 '일자 내 상위 20% 꼬리'에서만 작동한다. 전 구간에 걸친
         단조 관계가 아니라서 Spearman으로는 안 잡히고 꼬리 검정으로만 보인다.
         (일자평균 차감 후, 해당군 vs 나머지 — 셋 다 p<0.0001)
             V: vol_slope  일자내 상위20%  -3.81%p (t=-4.58)
                           60~80% 구간은 +0.16%p로 무효과 → knee를 0.6에 두면 헛발질
             H: hype_slope 상위20% & slope>0  -4.08%p (t=-4.39)
                           부호 조건을 빼면 -2.22로 약해진다. 관심이 '오를 때'만 과열
             C: change_pct >=+7%  -3.75%p (t=-4.17) | >=+5% -2.96 | >=+10% -4.41

      ③ 효과크기가 셋이 거의 같고(-3.8/-4.1/-3.8), 발화 개수에 따라 단조로 누적된다.
             0개 n=1730 +1.39%p | 1개 n=566 -1.07 | 2개 n=362 -3.74 | 3개 n=57 -7.73
         → 가중치를 균등(5/5/5)하게 두고 합산 상한을 15로 잡으면 이 계단을 그대로 재현한다.

      ④ 관계의 모양은 '기울기'가 아니라 경계에서의 '계단'이다. 처음엔 knee 0.60에서
         1.00까지 완만한 램프를 걸었는데, 무효과 구간(60~80%)까지 깎느라 신호가
         희석돼 리플레이에서 IC 개선이 +0.003에 그쳤다. knee~full 폭을 좁혀
         계단에 가깝게 만들되, 경계 한 칸 차이로 5점이 갈리지는 않게 남겨둔다.

      ⑤ change_pct는 변동성 정규화하지 않는다. 종목 20일 일간표준편차로 나눈
         z임계를 같이 재봤더니 오히려 약했다 — 고정 >=7% 는 t=-4.17(p<0.0001)인데
         z>=1.5 는 t=-2.34(p=0.020), z>=2.0 은 t=-1.91(p=0.058)로 무너진다.
         '평소 대비 큰 움직임'보다 '절대적으로 큰 하루 상승'이 더 정보가 많다.
         고정 임계가 고변동 종목만 때리지도 않는다(발화율 저변동 12.4% ~ 고변동 15.8%).
         다만 변별력은 저변동 종목에서 가장 크다(발화 vs 미발화 차 -5.07%p) —
         고변동 종목은 애초에 안 걸려도 부진해서 한계 신호가 작다(-1.80%p).

      ⑥ 시장 변동성 국면에 따라 강도가 달라지지만 부호는 유지된다(발화 개수별 dm):
             저변동장  0개 +1.59 | 1개 -1.44 | 2개 -4.48 | 3개 -9.84
             고변동장  0개 +1.15 | 1개 -0.74 | 2개 -2.93 | 3개 -5.83
         고변동 국면에서 폭이 약 40% 줄지만 뒤집히지 않는다. 표본의 시장 변동성이
         이미 일간 2.4~4.5%로 높은 구간이었다는 점은 감안할 것.

    주의: 표본이 전 구간 평균 -22%인 하락장 한 국면이다. '관심 급증이 나쁘다'는
    하락장에서 특히 강하게 나타나는 성질이라 상승장에서 약해지거나 뒤집힐 수 있다.
    config의 overheat_penalty.enabled를 false로 두면 기존 V-Surge +10으로 즉시 되돌아간다.
    """
    def _ramp(x, knee, cap):
        """knee 이하면 0, cap 이상이면 1, 사이는 선형."""
        if cap <= knee: return 1.0 if x >= cap else 0.0
        return max(0.0, min(1.0, (x - knee) / (cap - knee)))

    knee = ocfg.get("pct_knee", 0.80)          # 분위 몇 부터 감점을 시작할지
    full = ocfg.get("pct_full", 0.85)          # 어디서 만점 감점에 도달할지
    pen  = 0.0

    # 거래량 기울기 — 일자 내 상위 20%에서만 유효. 좁은 램프 = 완만한 계단.
    pen += ocfg.get("w_vol", 5.0) * _ramp(
        percentile_rank(meta.get("vol_slope", 0), all_vol), knee, full)

    # 검색량 기울기 — V-Surge가 이진으로 잡던 차원. 관심이 오를 때만 과열로 본다
    # (hype_slope<=0인데 순위만 높은 건 그냥 원래 관심 많은 종목이다).
    if meta.get("hype_slope", 0) > 0:
        pen += ocfg.get("w_hype", 5.0) * _ramp(
            percentile_rank(meta.get("hype_slope", 0), all_hype), knee, full)

    # 당일 등락률 — 편측(상단) 램프. 여기는 진짜 완만하다(>=5% -2.96 → >=10% -4.41).
    pen += ocfg.get("w_chg", 5.0) * _ramp(
        meta.get("change_pct", 0.0) or 0.0,
        ocfg.get("chg_knee", 5.0), ocfg.get("chg_cap", 10.0))

    return round(min(pen, ocfg.get("max_total", 15.0)), 2)

def _calc_d(ticker, meta, all_vol, all_hype, top_pct, scfg, scan_date=None):
    source = meta.get("source", "engine_a")
    base   = 50 if source == "both" else 30 if source == "engine_a" else 20

    strength = 0
    if is_top_percentile(meta.get("vol_slope", 0), all_vol, top_pct):
        strength += 10

    nbd = meta.get("net_buy_days") or 0      # 결측(None)은 가점 없음
    if nbd >= 5:        strength += 10
    elif nbd >= 4:      strength += 5

    if is_top_percentile(meta.get("hype_slope", 0), all_hype, top_pct):
        strength += 10

    if meta.get("has_sector_bonus", False):
        strength += 5

    cross = 0; n_accel = False

    if meta.get("engine_a", False):
        if get_engine_b_history(ticker, scan_date, scfg.get("n_accel_window", 3)):
            cross += 15; n_accel = True

    # V-Surge 발화 조건. 점수에는 더 이상 쓰지 않고 진단 플래그로만 남긴다 —
    # 과거 스캔과 정의가 같아야 outcomes로 교체 전후를 비교할 수 있다.
    # (hype_slope>0 조건은 기존 버그 수정분: 순위만 보면 관심 하락 종목도 발화했다)
    v_surge = (meta.get("hype_slope", 0) > 0
               and meta.get("hype_rank", 9999) <= scfg.get("v_surge_rank", 20))

    ocfg = scfg.get("overheat_penalty", {}) or {}
    if ocfg.get("enabled", True):
        # 연속 과열 감점으로 교체 (근거는 _overheat_penalty docstring)
        overheat_pen = _overheat_penalty(meta, all_vol, all_hype, ocfg)
    else:
        # 되돌리기 스위치 — 기존 V-Surge 이진 가점 그대로
        overheat_pen = 0.0
        if v_surge:
            cross += 10

    score = min(base + strength + cross, 100) - overheat_pen
    return round(max(0.0, score), 1), n_accel, v_surge, overheat_pen

def run_step3(pool_b,precomputed,cfg,date):
    scfg=cfg["scoring"]
    w_tech =scfg.get("w_tech",  scfg.get("w1",  0.35))
    w_text =scfg.get("w_text",  scfg.get("w2",  0.30))
    w_cross=scfg.get("w_cross", scfg.get("w3",  0.35))
    dart=DartClient(); naver=NaverClient()
    finbert=FinBertClient(scfg.get("finbert_model","snunlp/KR-FinBert-SC"))
    news_w=scfg.get("news_weight",0.60); dart_w=scfg.get("dart_weight",0.40)
    # P1-4: news/dart를 최종 score에서 독립 가중. config에 w_news/w_dart가 있으면 활성,
    #       없으면 기존값(w_text×news_w, w_text×dart_w)으로 폴백 → 기존 동작과 완전 동일.
    split_text = ("w_news" in scfg) or ("w_dart" in scfg)
    w_news = scfg.get("w_news", round(w_text * news_w, 6))
    w_dart = scfg.get("w_dart", round(w_text * dart_w, 6))
    if split_text:
        logger.info(f"[P1-4] news/dart 독립 가중 활성 — w_news={w_news}, w_dart={w_dart} (w_text 대체)")
    news_cnt=scfg.get("news_count",10); dart_days=scfg.get("dart_days",30)
    news_max_age=scfg.get("news_max_age_days",14)
    all_vol=[m.get("vol_slope",0) for m in pool_b.values()]
    all_hype=[m.get("hype_slope",0) for m in pool_b.values()]
    top_pct=scfg.get("strength_top_pct",0.20)

    min_peers = cfg.get("filter", {}).get("min_sector_peers", 2)
    sector_counts = Counter(
        m.get("sector","기타") for m in pool_b.values()
        if m.get("sector","기타") != "기타"
    )
    for ticker in pool_b:
        sec = pool_b[ticker].get("sector","기타")
        pool_b[ticker]["has_sector_bonus"] = (
            sec != "기타" and sector_counts.get(sec, 0) >= min_peers
        )

    # A2: 일자별 incremental 캐시 — 같은 날 재실행 시 외부 API 0건 (Phase A)
    news_texts, dart_texts, news_items = collect_texts_with_cache(
        pool_b, naver, dart, news_cnt, dart_days, date,
        workers=scfg.get("text_workers", 6), news_max_age=news_max_age,
    )

    logger.info(f"FinBERT 감성 분석 ({finbert.mode} 모드)...")
    finbert._load()
    # Phase A.1 — 매핑 신뢰도 동시 산출 (외부 보고서 6건 사례 대응)
    # v3 hotfix: news_texts 가 일별 캐시라 어제 종목이 남아있을 수 있음 → pool_b 가드
    news_data = {}
    for t, texts in news_texts.items():
        if t not in pool_b:
            continue
        nm = pool_b[t].get("name", t)
        news_data[t] = finbert.score_with_confidence(texts, name=nm)
    dart_scores = {}
    dart_best_titles = {}
    for ticker, texts in dart_texts.items():
        finbert_sc = finbert.score(texts)
        kw_sc, _ = calc_dart_keyword_score(texts)   # best_title은 표시에 쓰지 않는다
        if abs(kw_sc - 50) < 1:
            dart_scores[ticker] = finbert_sc
        else:
            dart_scores[ticker] = round(finbert_sc * 0.5 + kw_sc * 0.5, 1)
        # 표시용 제목은 점수와 분리해서 따로 뽑는다(pick_dart_display_title 주석 참조).
        # dart_scores는 위에서 확정됐고 여기서 건드리지 않는다.
        dart_best_titles[ticker] = pick_dart_display_title(texts)

    results=[]
    skipped_low_confidence = 0
    for ticker,meta in pool_b.items():
        t_score=_calc_t(meta)
        n_sc, n_headline, n_pct, n_conf, n_raw = news_data.get(
            ticker, (50.0,"",0.0,0.0,None))
        d_sc=dart_scores.get(ticker,50.0)
        # Phase A.1 (C1): 신뢰도 < 0.5 면 뉴스 감성 폐기 (중립 50 처리)
        news_skipped = n_conf < 0.5
        news_eff = 50.0 if news_skipped else n_sc
        if news_skipped:
            skipped_low_confidence += 1
        # s_text: 표시·DB용 결합 감성 (0~100 스케일 유지 위해 news_w/dart_w 사용)
        s_text = round(news_eff*news_w + d_sc*dart_w, 1)
        # P1-4: S_text의 최종점수 기여 — split_text=False면 기존식(s_text×w_text)과 동일
        if split_text:
            text_contrib = news_eff*w_news + d_sc*w_dart
        else:
            text_contrib = s_text * w_text
        d_score,n_accel,v_surge,overheat_pen=_calc_d(ticker,meta,all_vol,all_hype,top_pct,scfg,date)
        score=round(t_score*w_tech + text_contrib + d_score*w_cross, 2)
        results.append({
            "ticker":ticker,"name":meta.get("name",ticker),"sector":meta.get("sector","기타"),
            "rating_bond":meta.get("rating_bond"),"rating_cp":meta.get("rating_cp"),
            "fg_sector":meta.get("fg_sector"),"fg_industry":meta.get("fg_industry"),
            "ksic":meta.get("ksic"),"largest_holder":meta.get("largest_holder"),
            "cap_tier":meta.get("cap_tier","large"),"score":score,
            "t":t_score,
            "s_text":s_text,"news_score":n_sc,"dart_score":d_sc,"d":d_score,
            "news_conf":n_conf,"news_raw":n_raw,
            "source":meta.get("source","?"),"n_accel":n_accel,"v_surge":v_surge,
            "overheat_pen":overheat_pen,
            "finbert_mode":finbert.mode,
            "best_headline":n_headline,"best_headline_pct":n_pct,
            "news_confidence":n_conf,"news_skipped":news_skipped,
            "best_dart_title":dart_best_titles.get(ticker,""),
            "news_count":len(news_texts.get(ticker,[])),
            "dart_count":len(dart_texts.get(ticker,[])),
            "vol_slope":meta.get("vol_slope",0),"net_buy_days":meta.get("net_buy_days",0),
            "vol_5d_avg":meta.get("vol_5d_avg",0),"vol_60ma":meta.get("vol_60ma",0),
            "vol_20ma":meta.get("vol_20ma",0),"vol_rising":meta.get("vol_rising",False),
            "net_buy_total":meta.get("net_buy_total",0),"retail_buy_days":meta.get("retail_buy_days",0),
            "current_price":meta.get("current_price",0),"inst_net":meta.get("inst_net",0),"foreign_net":meta.get("foreign_net",0),
            "flow_missing":bool(meta.get("flow_missing",False)),
            "rsi":meta.get("rsi",50.0),"bb_pos":meta.get("bb_pos",50.0),
            "change_pct":meta.get("change_pct",0.0),
            "hype_slope":meta.get("hype_slope",0),"hype_rank":meta.get("hype_rank",9999),
            "disparity":meta.get("disparity",0),
        })
    results.sort(key=lambda x:x["score"],reverse=True)
    hi=cfg["grade"]["high_interest"]; mi=cfg["grade"]["interest"]
    for r in results:
        r["grade"]="집중" if r["score"]>=hi else "주시" if r["score"]>=mi else "참고"
    if skipped_low_confidence:
        logger.info(f"Phase A.1: 매핑 신뢰도 < 0.5 → 감성 점수 폐기 {skipped_low_confidence}건")
    logger.info(f"스코어링: {len(results)}개 | 집중:{sum(1 for r in results if r['grade']=='집중')} | FinBERT:{finbert.mode}")
    save_scan_results(results,date)
    CACHE_DIR.mkdir(parents=True,exist_ok=True)
    with open(CACHE_DIR/f"results_{date}.pkl","wb") as f: pickle.dump(results,f)
    return results

# ══════════════════════════════════════════════════════════════════════════════
# Step 4 — 텔레그램 발송
# ══════════════════════════════════════════════════════════════════════════════
def _esc(text: str) -> str:
    return str(text).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

def send_sort_key(r):
    """발송 목록 정렬 키(reverse=True 로 쓴다). 순매수 일수 → 총점 → 관찰 횟수, 수급 결측은 맨 뒤."""
    nbd = r.get("net_buy_days")
    return (-1 if nbd is None else nbd, r["score"], r["watch_n"])


def send_order_line(to_send) -> str:
    """발송 순서 한 줄(로그용). 종목명(순매수 일수), 결측은 '결측'. 메시지·집합에 관여하지 않는다."""
    parts = [f"{i}.{r.get('name') or r.get('ticker')}"
             f"({'결측' if r.get('net_buy_days') is None else r.get('net_buy_days')})"
             for i, r in enumerate(to_send, 1)]
    return f"발송 순서({len(to_send)}): " + (" ".join(parts) if parts else "없음")


def run_step4(results,cfg,date=None,dry_run=False,run_type=None,regime=None):
    # 발송 날짜는 스캔이 쓴 날짜와 같아야 한다. 예전에는 여기서 today_kst()를 따로
    # 계산해, 런이 KST 자정을 넘기면 save_scan_results가 쓴 scan_date와 하루 어긋났다.
    # 실측: 발송 점수가 그날 스캔에 존재하지 않는 기록 128건, 그중 51건은 정확히
    # 하루씩 밀려 있었다(예: 티씨머티리얼즈 6/9 60.9 발송 → 6/10에 기록, 6/10 실제 45.9).
    # 크론을 앞당겨 최근에는 안 보이지만 구조는 그대로였다.
    scan_date = date or today_kst()
    today = scan_date
    run_type = run_type or run_type_kst()
    tg=TelegramClient()
    min_score=cfg.get("grade",{}).get("min_display_score",0)
    # 필터 전 개수를 따로 잡는다. 예전에는 results를 필터 결과로 덮어쓴 뒤 그걸로
    # '탐지' 수를 세서, 헤더가 구조적으로 항상 "탐지 N종목 → 발송 N종목"이었다.
    detected = len(results)
    results=[r for r in results if r["score"]>=min_score]
    to_send = list(results)
    # 등급으로 나누지 않는다. 점수는 성과 순위를 만들지 못했고(일자내 IC -0.068,
    # 70점 이상 구간이 평균 최고상승 6.80으로 꼴찌), 🔴집중이라는 표시는 읽는 쪽에서
    # 매수 신호로 받아들여진다. 관찰 이력은 숫자로만 붙인다 — 한때 근거로 삼은
    # IC +0.187 은 pooled 착시였다(일자내 무차, get_watch_history 주석 참조).
    watch = get_watch_history([r["ticker"] for r in to_send], scan_date)
    for r in to_send:
        n, since, gap = watch.get(r["ticker"], (0, 0, None))
        r["watch_n"], r["watch_since"], r["watch_gap"] = n, since, gap
    # 순매수 일수 → 총점 → 관찰 횟수. 2026-12-08 재검정(발송분 11/5~11/30, 정규장 종가
    # daily_ohlc_j, 런 단위 단면 36개, 5일 보유)에서 정렬 키별 5일 수익 순위상관 평균은
    # D점수 +0.001(양 17/36), 순매수 일수 +0.071(양 23/36), 종합점수 +0.060(양 23/36).
    # 상위 절반 − 하위 절반: D +0.51%p(16/36), 순매수 일수 +3.44%p(25/34), 종합 +1.92%p(25/36).
    # 같은 단면 짝 비교로 순매수 일수 정렬이 D 정렬보다 +2.49%p, 34회 중 21회 우세.
    # 단면이 서로 겹치므로(아침·저녁, 5일 창) 방향 확인 수준 — 1월 초 재검정에서 다시 본다.
    # 수급 결측(None = KIS 조회 실패)은 −1 로 맨 뒤에 둔다. 0일(실제로 순매수 없음)과 구분한다.
    # 표시 순서만 바뀐다 — 발송 집합·점수·게이트 불변.
    #
    # [12/8 재검정으로 교체] 이전 근거(10/17): D점수 → 총점 → 관찰 횟수. outcomes 8/13~9/29
    # 일자내에서 D만 양의 IC 였다(fwd10 +0.21, 날짜·종목 최신행 기준 재계산 +0.11·양 16/30 — 약하다).
    # 9/11 진입 후보 규칙(이격 92~103·순매수 3일+·RSI≤45)은 후보 vs 비후보 fwd10 −11.0%p
    # (재계산 −8.3%p, 승 2/17)로 역방향이라 정렬에서 뺐다(함수도 삭제, git 이력 참조).
    # 예전 (watch_n, watch_gap) 정렬은 일자내 IC 가 단타 0 · 장기 음(−)이었다.
    to_send.sort(key=send_sort_key, reverse=True)
    # 장세 꼬리표(handoff 20261208 5번). 요동 판정 런의 '당일 +5% 이상 또는 이격 105 초과' 종목을
    # regime_tags 에 기록한다. 근거 표가 pool_history 봉 혼재로 미확정이라(market_regime docstring)
    # 메시지 표시·순서 변경은 regime.tag_enabled(기본 false)일 때만 — 켜면 ⚠추격주의를 붙이고 뒤로 보낸다.
    # 발송 집합 불변. 실패해도 발송은 그대로 나간다.
    chase_record, chase_tagged = [], []
    try:
        import market_regime
        chase_record = market_regime.chase_list(to_send, regime)
        chase_tagged = market_regime.apply_tags(to_send, regime)
    except Exception as e:
        logger.warning(f"장세 꼬리표 생략 ({type(e).__name__}: {e})")
    # 텔레그램 헤더·순서를 로그만으로 대조할 수 있게 남긴다(12/10 런확인 — 로그로 정렬 확인 불가였다).
    # 장세 꼬리표 뒤에 둔다 — tag_enabled 이면 순서가 바뀌므로 실제 발송 순서를 찍는다.
    logger.info(send_order_line(to_send))

    def fmt(i,r):
        tier_icon={"large":"[대형]","mid":"[중형]","small":"[소형]"}.get(r.get("cap_tier","large"),"[?]")
        # V-Surge는 가점이 아니라 감점 근거가 됐다(연속 과열 감점으로 교체). 성과 배지로
        # 계속 띄우면 읽는 쪽이 정반대로 받아들이므로, 실제로 깎인 점수를 경고로 보여준다.
        _pen = r.get("overheat_pen") or 0
        cross=("  ✦ N-Accel" if r.get("n_accel") else "")+(f"  ⚠ 과열 -{_pen:.1f}" if _pen >= 1.0 else "")

        price      = r.get("current_price",0)
        change_pct = r.get("change_pct",0)
        change_str = (f"+{change_pct:.1f}%" if change_pct>=0 else f"{change_pct:.1f}%")
        change_icon= "▲" if change_pct>0 else ("▼" if change_pct<0 else "─")
        price_str  = f"{price:,.0f}원 {change_icon}{change_str}" if price>0 else "─"
        # master 보강 신용등급 — 값 있을 때만 표시 (채권/CP)
        _rb=str(r.get("rating_bond") or "").strip(); _rcp=str(r.get("rating_cp") or "").strip()
        rating_str=(f"  |  🏷 {_esc(_rb)}"+(f"/{_esc(_rcp)}" if _rcp else "")) if _rb else ""

        # 수급 결측은 flow_missing 플래그로 판단한다. 예전의 "셋 다 0이면 정보없음" 추정은
        # 진짜 0 과 조회 실패를 구분하지 못했다(2026-10-17).
        no_data   = bool(r.get("flow_missing")) or r.get("net_buy_days") is None
        inst_v    = r.get("inst_net")    or 0
        foreign_v = r.get("foreign_net") or 0
        nbd_v     = r.get("net_buy_days")

        if no_data:
            inst_str    = "조회 실패"
            foreign_str = "조회 실패"
            nbd_str     = "결측"
        else:
            inst_str    = (f"+{inst_v:,}백만" if inst_v > 0 else f"{inst_v:,}백만" if inst_v < 0 else "0")
            foreign_str = (f"+{foreign_v:,}백만" if foreign_v > 0 else f"{foreign_v:,}백만" if foreign_v < 0 else "0")
            nbd_str     = f"{nbd_v}일"
        retail_tag = ("  ✦ 개인주도" if (r.get("retail_buy_days") or 0)>=3
                      and not no_data and (nbd_v or 0)<3 else "")

        bb  = r.get("bb_pos",50)
        bb_label = ("상단돌파" if bb>=95 else "상단근접" if bb>=80
                    else "중립"   if bb>=40 else "하단근접" if bb>=20 else "하단돌파")

        rsi = r.get("rsi",50)
        rsi_label = ("과매수" if rsi>=70 else "과매도" if rsi<=30 else "중립")

        vol_5d  = r.get("vol_5d_avg", 0)
        vol_60  = r.get("vol_60ma", 0) or r.get("vol_20ma", 0)
        if vol_5d > 0 and vol_60 > 0:
            vol_ratio = vol_5d / vol_60
            vol_pct = vol_ratio * 100
            vol_icon = "🔥" if vol_ratio >= 2.0 else "📈" if vol_ratio >= 1.5 else "📊"
            vol_line = f"  |  {vol_icon} 거래량 {vol_pct:.0f}%"
        else:
            vol_line = ""

        headline=r.get("best_headline",""); h_pct=r.get("best_headline_pct",0)
        n_conf=r.get("news_confidence", 1.0)
        news_skipped=r.get("news_skipped", False)

        # Phase A.1 (C2): 매핑 신뢰도 낮음 경고
        if news_skipped:
            headline_line=f"\n   ⚠️ 뉴스 매핑 신뢰도 낮음 ({n_conf*100:.0f}%) — 감성 점수 폐기"
        elif headline and h_pct>=70:
            h_short=_esc(headline[:45])+("..." if len(headline)>45 else "")
            headline_line=f"\n   📝 [호재] {h_short} ({h_pct:.0f}%)"
        else:
            headline_line=""

        # 공시는 수집만 하고 버려지고 있었다(best_dart_title을 읽는 곳이 없었다).
        # 뉴스보다 단단한 재료인 경우가 많아 헤드라인과 같은 자리에 붙인다.
        dart_title=str(r.get("best_dart_title") or "").strip()
        dart_line=(f"\n   📄 [공시] {_esc(dart_title[:45])}"
                   + ("..." if len(dart_title)>45 else "")) if dart_title else ""

        return (
            f"\n\n<b>{i}. {_esc(r['name'])} ({r['ticker']})</b>{'  ⚠추격주의' if r.get('chase_tag') else ''}\n"
            f"   {_esc(r['sector'])}  {tier_icon}{rating_str}  |  💵 {price_str}\n"
            f"   🏦 기관 {inst_str}  |  🌏 외인 {foreign_str}  ({nbd_str}){retail_tag}\n"
            f"   📊 BB {bb:.0f}% {bb_label}  |  RSI {rsi:.0f} {rsi_label}{vol_line}\n"
            f"   📐 이격도 {r['disparity']:.1f}%  (20일 평균 대비 현재가 위치)\n"
            f"   🏆 <b>총점 {r['score']:.1f}</b>  기술 {r['t']:.0f}  수급 {r['d']:.0f}  감성 {r['s_text']:.0f}{cross}"
            f"{headline_line}{dart_line}"
        )

    now=datetime.now(KST).strftime("%Y-%m-%d %H:%M")

    def watch_tag(r):
        """관찰 이력 한 줄. 숫자만 싣는다 — 데이터이지 주장이 아니다.
        ⟨주목⟩⟨적기⟩⟨눌림후⟩ 표식은 뺐다. 일자내로 재면 fwd1·fwd5·fwd10 전부 무차였고
        ⟨눌림후⟩ 는 fwd20 부호가 표시 방향과 반대였다(docs/watch_history_check_20260911.md)."""
        n, since, gap = r.get("watch_n",0), r.get("watch_since",0), r.get("watch_gap")
        if n == 0:
            return "신규"
        s = f"{n+1}회째 · {since}일 관찰"
        if gap is not None and gap >= 2:
            s += f" · {gap}일 만에 재등장"
        return s

    try:
        import market_regime
        regime_line = market_regime.header_line(regime)
    except Exception:
        regime_line = ""
    msg_items = []
    msg_items.append(("header",
        f"📡 <b>AlphaRadar 관망 리스트</b>\n📅 {now}\n━━━━━━━━━━━━━━━━━━━━\n"
        f"탐지 {detected}종목 → 발송 {len(to_send)}종목  (기준 {min_score}점 이상)\n"
        + (f"{_esc(regime_line)}\n" if regime_line else "")
        + f"<i>매수 신호 아님. 차트·수급 확인 후 판단하세요.</i>"))
    if to_send:
        # 정렬 기준을 밝혀둔다. 번호가 총점순이 아니므로 적어두지 않으면 순서를 오해한다.
        order = "순매수 일수순 → 총점순" + (" (⚠추격주의는 뒤로)" if chase_tagged else "")
        lines = [f"<b>관찰 종목</b>  <i>— {order}</i>",
                 "━━━━━━━━━━━━━━━━━━━━"]
        # 등급을 없애면서 상세 블록까지 같이 떨어져 나갔었다. 상세는 등급에 딸린 것이
        # 아니라 종목 판단에 필요한 정보였으므로, 옛 집중/주시가 받던 fmt() 블록을
        # 등급 구분 없이 전 종목에 붙인다. 관찰 이력 줄은 그 아래 유지.
        for i, r in enumerate(to_send, 1):
            lines.append(fmt(i, r) + f"\n   👁 {watch_tag(r)}")
        lines.append("\n━━━━━━━━━━━━━━━━━━━━")
        lines.append("차트·수급·관찰 이력 전체는 대시보드에서")
        msg_items.append(("list", "\n".join(lines)))

    # 섹터 요약도 등급 대신 관찰 이력으로. 재등장이 몰린 섹터를 보이게 한다.
    sg = defaultdict(lambda: {"n": 0, "watched": 0})
    for r in to_send:
        sg[r["sector"]]["n"] += 1
        if r.get("watch_n", 0) >= 3:
            sg[r["sector"]]["watched"] += 1
    sl=["🗂 <b>섹터별 현황</b>","━━━━━━━━━━━━━━━━━━━━"]
    for sec,cnt in sorted(sg.items(),key=lambda x:x[1]["n"],reverse=True)[:10]:
        det=f"  (누적 4회+ {cnt['watched']})" if cnt["watched"] else ""
        sl.append(f"🔷 {_esc(sec)} ({cnt['n']}종목){det}")
    w=cfg["scoring"]
    sl+=["━━━━━━━━━━━━━━━━━━━━",
         f"⚙️ T×{w.get('w_tech',w.get('w1',0.35))} · ST×{w.get('w_text',w.get('w2',0.30))} · D×{w.get('w_cross',w.get('w3',0.35))}",
         "💾 scores_history.db 저장 완료"]
    msg_items.append(("sector", "\n".join(sl)))

    msgs = [m for _, m in msg_items]

    # 장세·꼬리표 기록(5번). dry-run 은 쓰지 않는다(scan_results 와 같은 규칙).
    if regime and not dry_run:
        try:
            import market_regime
            with _conn() as con:
                market_regime.save(con, regime, scan_date, run_type, chase_record,
                                   datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"))
        except Exception as e:
            logger.warning(f"장세 기록 실패 ({type(e).__name__}: {e}) — 발송 영향 없음")

    if dry_run:
        logger.info("▶ [DRY RUN] 콘솔 출력")
        for msg in msgs: print("\n"+"─"*60+"\n"+msg)
    else:
        send_results = tg.send_many(msgs)
        kind_ok = {kind: ok for (kind, _), ok in zip(msg_items, send_results)}
        # 등급마다 실려 나가는 메시지가 다르다. 집중은 "high", 주시는 "mid",
        # 참고는 "low"(이름·섹터 한 줄) 블록이다. 예전에는 집중이 아니면 전부 "mid"로
        # 판정해서, 참고의 발송 성공 여부를 주시 메시지로 물었다. 주시가 하나도 없는
        # 날은 "mid" 메시지 자체가 만들어지지 않아 kind_ok에 키가 없고, ⚪참고 목록은
        # 정상 발송됐는데도 전부 skip으로 빠졌다(20260812·0805·0804·0727 등).
        # 그러면서 실패한 것이 없는데도 아래 경고가 남았다(8/4·8/7 로그 실측).
        # 등급별 블록을 없애 전부 "list" 하나로 나간다. 예전에는 참고를 "mid"(주시)
        # 메시지로 판정해, 주시가 없는 날 ⚪참고가 정상 발송됐는데도 전부 skip으로
        # 빠지고 허위 경고까지 남았다(20260812·0805·0804·0727 등, 8/4·8/7 로그 실측).
        sent_count = 0
        skipped_count = 0
        for r in to_send:
            group = "list"
            if kind_ok.get(group, False):
                mark_sent(r["ticker"], scan_date, r["grade"], r["score"], run_type)
                sent_count += 1
            else:
                skipped_count += 1
        if skipped_count:
            logger.warning(
                f"텔레그램 발송 실패 그룹 → mark_sent skip {skipped_count}개 "
                f"(다음 실행 시 재발송 대상)"
            )
        logger.info(f"DB 기록: {sent_count}개 / 전체 to_send {len(to_send)}개")
    _new = sum(1 for r in to_send if r.get("watch_n", 0) == 0)
    _miss = sum(1 for r in to_send if r.get("flow_missing"))
    logger.info(f"발송: {len(to_send)}종목 | 신규 {_new} | 수급 결측 {_miss}")

# ══════════════════════════════════════════════════════════════════════════════
# DART 법인코드 초기화
# ══════════════════════════════════════════════════════════════════════════════
def setup_dart():
    api_key=os.getenv("DART_API_KEY","")
    if not api_key: print("DART_API_KEY가 .env에 없습니다."); return
    print("OpenDART 법인코드 다운로드 중...")
    r=requests.get("https://opendart.fss.or.kr/api/corpCode.xml",
                   params={"crtfc_key":api_key},timeout=30)
    r.raise_for_status()
    z=zipfile.ZipFile(io.BytesIO(r.content))
    root=ET.fromstring(z.read("CORPCODE.xml").decode("utf-8"))
    corp_map={item.findtext("stock_code","").strip():item.findtext("corp_code","").strip()
              for item in root.findall("list") if len(item.findtext("stock_code","").strip())==6}
    CACHE_DIR.mkdir(parents=True,exist_ok=True)
    with open(CACHE_DIR/"dart_corp_codes.pkl","wb") as f: pickle.dump(corp_map,f)
    print(f"완료: {len(corp_map)}개")

# ══════════════════════════════════════════════════════════════════════════════
# 런 가드 — 휴장일 · 같은 회차 키
# ══════════════════════════════════════════════════════════════════════════════
_KIS_DAILY_PATH = "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
_KIS_DAILY_TR   = "FHKST03010100"


def latest_trading_day(asof, probe="005930"):
    """asof(YYYYMMDD) 이하에서 시세 바가 있는 가장 최근 거래일. 알 수 없으면 None.

    달력 대신 데이터로 판정한다 — 대체공휴일·임시휴장을 달력이 놓쳐도 바는 거짓말을
    하지 않는다. 정본인 KIS 일봉(J)을 먼저 보고, 막히면 FDR 로 본다.
    둘 다 실패하면 None — 호출 쪽은 '모름'을 휴장으로 읽지 않는다.
    """
    start = (datetime.strptime(asof, "%Y%m%d") - timedelta(days=14)).strftime("%Y%m%d")
    try:
        d = _kis_get(_KIS_DAILY_PATH, {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": probe,
                                       "FID_INPUT_DATE_1": start, "FID_INPUT_DATE_2": asof,
                                       "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "0"},
                     _KIS_DAILY_TR)
        dates = [str(r.get("stck_bsop_date") or "").strip() for r in (d.get("output2") or [])]
        dates = [x for x in dates if len(x) == 8 and x <= asof]
        if dates:
            return max(dates)
        logger.warning("최근 거래일: KIS 일봉 응답이 비었다 — FDR 로 본다")
    except Exception as e:
        logger.warning(f"최근 거래일: KIS 조회 실패 ({type(e).__name__}: {e}) — FDR 로 본다")
    try:
        import FinanceDataReader as fdr
        df = fdr.DataReader(probe, start, asof)
        if df is not None and len(df):
            return df.index[-1].strftime("%Y%m%d")
    except Exception as e:
        logger.warning(f"최근 거래일: FDR 조회 실패 ({type(e).__name__}: {e})")
    return None


_KIS_HOLIDAY_PATH  = "/uapi/domestic-stock/v1/quotations/chk-holiday"
_KIS_HOLIDAY_TR    = "CTCA0903R"
_HOLIDAY_CACHE     = CACHE_DIR / "kis_holiday.json"


def market_open_kis(date):
    """KIS 국내휴장일조회(chk-holiday)로 그날 개장 여부. True/False, 알 수 없으면 None.

    경로·TR 은 KIS 공식 예제(open-trading-api chk_holiday.py)로 확인했고, 응답은 실측
    (2026-10-08): 기준일부터 24일치 output 행, 행마다 bass_dt·opnd_yn(개장일 여부) 등.
    20261005·20261009 → opnd_yn=N.
    KIS 는 "단시간 다수 호출 시 서비스 영향, 1일 1회 호출"을 요청한다 — 조회한 날(KST)과
    응답 행을 data/cache/kis_holiday.json 에 두고, 같은 날 그 날짜가 들어 있으면 재사용한다.
    Actions 에서는 일별 캐시(actions/cache)에 실려 다음 런으로 넘어간다.
    """
    today = today_kst()
    try:
        cached = json.loads(_HOLIDAY_CACHE.read_text(encoding="utf-8"))
        if cached.get("fetched") == today and date in cached.get("days", {}):
            return cached["days"][date] == "Y"
    except (OSError, ValueError, AttributeError):
        pass
    try:
        d = _kis_get(_KIS_HOLIDAY_PATH, {"BASS_DT": date, "CTX_AREA_NK": "", "CTX_AREA_FK": ""},
                     _KIS_HOLIDAY_TR)
        days = {str(r.get("bass_dt") or "").strip(): str(r.get("opnd_yn") or "").strip().upper()
                for r in (d.get("output") or [])}
        days = {k: v for k, v in days.items() if len(k) == 8 and v in ("Y", "N")}
    except Exception as e:
        logger.warning(f"KIS 휴장일조회 실패 ({type(e).__name__}: {e})")
        return None
    if date not in days:
        if not d:   # _kis_get 이 재시도 끝에 {} — 사유는 _kis_get 이 남긴 것
            msg = _kis_last_msg()
            logger.warning(f"KIS 휴장일조회 실패 — 응답 없음 ({_kis_last_error()})"
                           + (f" msg1={msg!r}" if msg else ""))
        else:
            logger.warning(f"KIS 휴장일조회 응답에 {date} 가 없다 (rt_cd={d.get('rt_cd')} "
                           f"msg_cd={d.get('msg_cd', '')} msg={d.get('msg1', '').strip()})")
        return None
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        _HOLIDAY_CACHE.write_text(json.dumps({"fetched": today, "days": days}), encoding="utf-8")
    except OSError:
        pass
    return days[date] == "Y"


def slot_rows(scan_date, run_type):
    """같은 (날짜, 회차) 키로 이미 기록된 행 수 — (scan_results, sent_history)."""
    with _conn() as con:
        n_scan = con.execute("SELECT COUNT(*) FROM scan_results WHERE scan_date=? AND run_type=?",
                             (scan_date, run_type)).fetchone()[0]
        n_sent = con.execute("SELECT COUNT(*) FROM sent_history WHERE send_date=? AND run_type=?",
                             (scan_date, run_type)).fetchone()[0]
    return n_scan, n_sent


def fdr_close_recheck(precomputed, date_str, run_type):
    """저녁 런: 유니버스의 FDR 종가(당일 봉)를 fdr_close_snapshot 에 남긴다(dry-run 제외).
    아침 런: 직전 저녁 스냅숏과 같은 날짜의 봉을 이번 Step 0 결과(추가 조회 없음)에서 찾아 대조하고
    불일치 종목 수를 로그로 남긴다 — tools/run_timing_report.py 가 이 줄을 읽는다.

    16:27 저녁 런은 KRX 애프터마켓(16:00~20:00) 도중이라 FDR Close(9/14~ UN 계열)가 확정 전일 수
    있다. 그 크기를 재려는 측정이다. 실패해도 런을 막지 않는다."""
    try:
        if run_type == "pm":
            if _SCAN_RESULTS_READONLY:
                return
            now = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
            rows = [(date_str, "pm", t, p.get("bar_date"), p.get("current_price"), now)
                    for t, p in precomputed.items() if p.get("bar_date") == date_str]
            with _conn() as con:
                con.executemany("INSERT OR REPLACE INTO fdr_close_snapshot VALUES (?,?,?,?,?,?)", rows)
            logger.info(f"FDR 종가 스냅숏: {date_str} pm {len(rows)}종목 저장({now} KST)")
            return
        with _conn() as con:
            prev = con.execute("SELECT MAX(scan_date) FROM fdr_close_snapshot "
                               "WHERE run_type='pm' AND scan_date<?", (date_str,)).fetchone()[0]
            if not prev:
                logger.info("FDR 종가 재조회: 대조할 저녁 스냅숏 없음")
                return
            snap = dict(con.execute("SELECT ticker, close FROM fdr_close_snapshot "
                                    "WHERE scan_date=? AND run_type='pm'", (prev,)).fetchall())
        diffs = []
        for t, c0 in snap.items():
            p = precomputed.get(t)
            if not p or p.get("bar_date") != prev or not c0:
                continue
            diffs.append((t, (float(p["current_price"]) / float(c0) - 1) * 100))
        bad = [(t, d) for t, d in diffs if abs(d) > 1e-9]
        line = (f"FDR 종가 재조회: {prev} pm 저장 {len(snap)} · 대조 {len(diffs)} · 불일치 {len(bad)}"
                + (f" ({len(bad) / len(diffs):.1%})" if diffs else ""))
        if bad:
            ds = sorted(d for _, d in bad)
            worst = max(bad, key=lambda x: abs(x[1]))
            line += (f" · 차 중앙 {ds[len(ds) // 2]:+.2f}% · 최대 {worst[0]} {worst[1]:+.2f}%")
        logger.info(line)
    except Exception as e:
        logger.warning(f"FDR 종가 재조회 실패 ({type(e).__name__}: {e}) — 런은 계속한다")


FDR_BAR_WAITS    = 3
FDR_BAR_WAIT_SEC = 600


def wait_fdr_today_bar(date_str, probe="005930", waits=FDR_BAR_WAITS, interval=FDR_BAR_WAIT_SEC,
                       _sleep=time.sleep):
    """저녁 회차 — FDR 에 회차 날짜의 봉이 올라왔는지 확인하고, 없으면 interval 초씩 waits 번 기다린다.
    찾으면 True, 끝내 없으면 False. 봉이 처음 잡힌 시각과 대기 횟수(가드 발동)를 로그로 남긴다.

    저녁 런을 16:27 크론으로 당기면서 넣었다(2026-10-26~). Step 0 은 저녁 회차에 시세를
    자르지 않으므로(run_bar_cutoff), 당일 봉이 아직 없으면 전일 봉으로 점수를 내고 당일 라벨을
    붙인다. 휴장 판정(latest_trading_day)은 KIS J 를 먼저 보므로 FDR 지연과 무관하다.
    '처음 잡힌 시각'은 첫 확인에서 이미 있으면 그 시각이 상한일 뿐이다(더 일찍 올라왔을 수 있다).
    """
    import FinanceDataReader as fdr
    start = (datetime.strptime(date_str, "%Y%m%d") - timedelta(days=10)).strftime("%Y%m%d")
    for attempt in range(waits + 1):
        last = None
        try:
            df = fdr.DataReader(probe, start, date_str)
            if df is not None and len(df):
                last = df.index[-1].strftime("%Y%m%d")
        except Exception as e:
            logger.warning(f"FDR 당일 봉 확인 실패 ({type(e).__name__}: {e})")
        if last == date_str:
            logger.info(f"FDR 당일 봉 첫 감지 {datetime.now(KST):%H:%M:%S} KST — 회차 {date_str} · {probe} · "
                        f"대기 {attempt}회" + (" (가드 발동)" if attempt else " (가드 미발동)"))
            return True
        if attempt < waits:
            logger.warning(f"FDR 당일 봉 없음(최근 봉 {last}) — {interval // 60}분 대기 ({attempt + 1}/{waits})")
            _sleep(interval)
    logger.error(f"FDR 당일 봉 {waits}회 대기 후에도 없음(최근 봉 {last}) — 전일 봉으로 당일 점수를 "
                 f"내지 않도록 스캔을 중단한다(가드 발동). 백업 크론이 다시 시도한다.")
    return False


def run_guard(date_str, run_type, dry_run=False):
    """전체 런을 시작해도 되는지. (계속 여부, 종료 코드)를 돌려준다.

    휴장일 — 날짜는 실행 시각이 아니라 회차 날짜다(자정을 넘겨 도착한 저녁 런의
    '오늘'은 다음 날이다). 판정할 수 없으면 휴장으로 보지 않고 진행한다.
      pm: 장이 끝난 뒤라 거래일이면 그날 바가 반드시 있다 — 최근 거래일과 비교.
      am: 장 시작 전이라 그날 바가 없다 — KIS 휴장일조회(opnd_yn)로 판정.
    2026-10-05(대체공휴일) 아침·저녁 런이 10/2 바로 재스캔·발송한 사고가 계기.

    같은 회차 키 — 기준은 발송 기록(sent_history)이다.
      발송 기록이 있으면 경고 후 중단(exit 1). 같은 회차를 두 번 보내지 않는다.
      발송 기록이 없으면(발송 실패·스캔 도중 실패 뒤 재실행) 그 키의 scan_results 를
      지우고 다시 쓴다. 10/7 저녁·10/8 아침이 '20261008 am' 에 겹쳐 쓴 사고가 계기.
      dry-run 은 scan_results 를 쓰지 않으므로 아무것도 지우지 않고, 발송 기록이
      있어도 막지 않는다(보내지도 쓰지도 않는다).
    """
    if run_type == "pm":
        latest = latest_trading_day(date_str)
        if latest is None:
            logger.warning(f"휴장일 판정 불가(시세 조회 실패) — 그대로 진행한다: 회차 {date_str}")
        elif latest != date_str:
            logger.info(f"휴장일 스킵: 오늘 {date_str}, 최근 거래일 {latest}")
            return False, 0
    else:
        is_open = market_open_kis(date_str)
        if is_open is None:
            logger.warning(f"휴장일 판정 불가(KIS 휴장일조회 실패) — 그대로 진행한다: 회차 {date_str}")
        elif not is_open:
            logger.info(f"휴장일 스킵: 오늘 {date_str}, KIS 개장일 아님(opnd_yn=N)")
            return False, 0

    if dry_run:
        return True, 0
    n_scan, n_sent = slot_rows(date_str, run_type)
    if n_sent:
        logger.warning(f"같은 회차에 발송 기록이 이미 있다: {date_str} {run_type} "
                       f"(sent_history {n_sent}행, scan_results {n_scan}행) — 중단한다")
        return False, 1
    if n_scan:
        with _conn() as con:
            con.execute("DELETE FROM scan_results WHERE scan_date=? AND run_type=?",
                        (date_str, run_type))
        logger.warning(f"발송 기록 없는 회차 재실행: {date_str} {run_type} "
                       f"scan_results {n_scan}행을 지우고 다시 쓴다")
    return True, 0


# ══════════════════════════════════════════════════════════════════════════════
# 스캔 완료 표식 — 워크플로가 DB 커밋 여부를 정한다
# ══════════════════════════════════════════════════════════════════════════════
def mark_scan_done():
    """스캔 결과(scan_results)가 DB 에 다 들어간 시점을 워크플로에 알린다.

    daily.yml 의 커밋 단계는 Run 단계가 실패했을 때 이 표식(SCAN_DONE=1)이 있어야만
    DB 를 커밋한다. 스캔 전·도중 실패는 대조군·엔진B 이력만 반쯤 써 둔 DB 라 커밋하지
    않는다 — 8/28·9/1·9/8 실패한 아침 런이 그렇게 대조군만 남겨 outcomes 추적 대상이 됐다.
    발송(step4) 중 실패는 스캔이 이미 완결이라 커밋한다. 로그는 언제나 커밋한다.
    """
    env = os.getenv("GITHUB_ENV")
    if env:
        with open(env, "a", encoding="utf-8") as f:
            f.write("SCAN_DONE=1\n")
    logger.info("스캔 완료 — 이후 실패해도 DB 는 커밋된다")


def fail_at(point):
    """검증용 강제 실패 지점. ALPHARADAR_FAIL_AT 이 그 이름일 때만 예외를 던진다.
    지점: scan_before(가드 뒤·Step 0 전) · scan_mid(Step 2 뒤·Step 3 전) · send(Step 4 전)
    · send_after(Step 4 뒤). 수동 실행(workflow_dispatch fail_at)으로만 켠다."""
    if os.getenv("ALPHARADAR_FAIL_AT", "").strip() == point:
        raise RuntimeError(f"[검증용] {point} 에서 강제 실패 (ALPHARADAR_FAIL_AT)")


# ══════════════════════════════════════════════════════════════════════════════
# 진입점
# ══════════════════════════════════════════════════════════════════════════════
def main():
    parser=argparse.ArgumentParser(description="AlphaRadar v3.3.1")
    parser.add_argument("--step",    type=int,   default=None,  choices=[0,1,2,3,4])
    parser.add_argument("--date",    type=str,   default=None)
    parser.add_argument("--market",  type=str,   default="ALL", choices=["KOSPI","KOSDAQ","ALL"])
    parser.add_argument("--limit",   type=int,   default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--run-type", choices=["am","pm"], default=None,
                        help="런 구분 강제 (기본: KST 정오 기준 자동). dry-run 재현용")
    parser.add_argument("--mock",    action="store_true")
    parser.add_argument("--setup-dart", action="store_true")
    args=parser.parse_args()

    date_str=args.date or today_kst()
    # 런 구분은 여기서 한 번만 정하고 프로세스 내내 고정한다. 매번 now()로
    # 다시 재면 정오를 걸친 런에서 save_scan_results 와 mark_sent 가 갈릴 수 있다.
    _forced = os.getenv("ALPHARADAR_RUN_TYPE", "").strip().lower() in ("am", "pm")
    run_type_fallback = args.run_type is None and not _forced
    run_type = args.run_type or run_type_kst()
    os.environ["ALPHARADAR_RUN_TYPE"] = run_type
    setup_logging(date_str); init_db()

    if args.setup_dart: setup_dart(); return

    # 회차는 예약 슬롯(daily.yml → run_slot.py → --run-type/--date)으로 정한다.
    # 지정이 없으면 예전처럼 실행 시각으로 판정하되 그 사실을 남긴다.
    if run_type_fallback:
        logger.warning(f"회차 폴백: 슬롯 미지정 — 실행 시각(KST 정오 기준)으로 run_type={run_type} 판정")

    if args.dry_run:
        global _SCAN_RESULTS_READONLY, _DRY_RUN
        _SCAN_RESULTS_READONLY = True
        _DRY_RUN = True

    if args.step is None and not args.mock:
        ok, code = run_guard(date_str, run_type, dry_run=args.dry_run)
        if not ok:
            if code: sys.exit(code)
            return
        if run_type == "pm" and not wait_fdr_today_bar(date_str):
            sys.exit(1)

    try: cfg=load_config(); validate_config(cfg); logger.info("config 검증 완료 ✓")
    except AssertionError as e: logger.error(f"설정 오류: {e}"); sys.exit(1)

    logger.info(f"KIS 조회 도메인: {'실전' if _kis_is_real() else 'VTS'} ({_kis_base_url()})")

    start=time.time()
    logger.info("="*60)
    logger.info(f"AlphaRadar v3.3.1  |  기준일: {date_str}  |  런: {run_type}")
    logger.info(f"S = T×{cfg['scoring'].get('w_tech',cfg['scoring'].get('w1',0.35))} + S_text×{cfg['scoring'].get('w_text',cfg['scoring'].get('w2',0.30))} + D×{cfg['scoring'].get('w_cross',cfg['scoring'].get('w3',0.35))}")
    logger.info("="*60)

    cache_path=CACHE_DIR/f"universe_{date_str}.pkl"

    fail_at("scan_before")
    if args.step in (None,0):
        logger.info("▶ Step 0: 유니버스 필터링")
        if args.mock:
            precomputed=generate_mock_precomputed()
            CACHE_DIR.mkdir(parents=True,exist_ok=True)
            with open(cache_path,"wb") as f: pickle.dump(precomputed,f)
            logger.info(f"  → [MOCK] {len(precomputed)}개")
        else:
            precomputed=run_step0(date_str,cfg,market=args.market,limit=args.limit)
            if args.step is None:
                fdr_close_recheck(precomputed, date_str, run_type)
        logger.info(f"  → {len(precomputed)}개")
        # 유니버스가 비면 이후 단계가 전부 0으로 흘러 '발송 0건'으로 조용히 끝난다.
        # 2026-08-07 아침 런이 그랬다 — fdr.StockListing()이 KOSPI·KOSDAQ 모두
        # HTTP 404를 반환했는데 목록 조회 실패가 warning으로 처리돼 워크플로는
        # success로 끝났다. 로그를 열어보기 전에는 알 방법이 없었다.
        # 데이터 소스 장애는 통제할 수 없어도, 그것이 성공으로 보고되는 것은 막는다.
        if not precomputed:
            _st = dict(_PRECOMP_STATS)
            logger.error("유니버스가 비었다 — 종목 목록 조회 실패로 보인다. "
                         "위 '목록 조회 실패'·'시총 결측' 경고를 확인할 것. 스캔을 중단한다. "
                         f"(시총 결측 탈락 {_st.get('cap_missing',0)} · 계산 불가 {_st.get('cap_unknown',0)} · "
                         f"예외 {_st.get('exception',0)})")
            sys.exit(1)
        if args.step==0: return
    else:
        if not cache_path.exists(): logger.error("캐시 없음. --step 0 먼저 실행"); sys.exit(1)
        with open(cache_path,"rb") as f: precomputed=pickle.load(f)
        logger.info(f"캐시 로드: {len(precomputed)}개")

    if args.step in (None,1):
        logger.info("▶ Step 1: 신호 탐지")
        pool_a=run_step1(precomputed,cfg,date_str)
        CACHE_DIR.mkdir(parents=True,exist_ok=True)
        with open(CACHE_DIR/f"pool_a_{date_str}.pkl","wb") as f: pickle.dump(pool_a,f)
        logger.info(f"  → POOL_A: {len(pool_a)}개")
        if args.step==1:
            for t,m in list(pool_a.items())[:20]: print(f"  {t} {m['name']:<14} [{m['source']}]")
            return
    else:
        pool_a_path=CACHE_DIR/f"pool_a_{date_str}.pkl"
        if pool_a_path.exists():
            with open(pool_a_path,"rb") as f: pool_a=pickle.load(f)
        else: pool_a={}

    if args.step in (None,2):
        logger.info("▶ Step 2: 하드 필터링")
        pool_b=run_step2(pool_a,precomputed,cfg,date_str)
        logger.info(f"  → POOL_B: {len(pool_b)}개")
        if args.step==2: return
    else: pool_b=pool_a

    if args.step in (None,3):
        fail_at("scan_mid")
        logger.info("▶ Step 3: 스코어링 (FinBERT 감성 분석)")
        results=run_step3(pool_b,precomputed,cfg,date_str)
        logger.info(f"  → {len(results)}개")
        mark_scan_done()
        if args.step==3:
            print(f"\n{'종목':<14} {'S':>6} {'T':>5} {'ST':>6} {'D':>5} {'등급'}")
            print("-"*50)
            for r in results:
                print(f"  {r['name']:<14} {r['score']:>6.1f} {r['t']:>5.0f} {r['s_text']:>6.1f} {r['d']:>5.0f} {r['grade']}")
            return
    else: results=[]

    if args.step in (None,4):
        logger.info("▶ Step 4: 발송")
        fail_at("send")
        # 장세(5번) — Step 0 유효 유니버스 전 종목 등락률. 실패하면 None 이고 메시지는 장세 줄 없이 나간다.
        regime = None
        try:
            import market_regime
            with _conn() as con:
                regime = market_regime.build(precomputed, cfg, con, date_str, run_type)
            if regime:
                logger.info(f"장세 {regime['regime']} · turb {regime['turb']} · dirn {regime['dirn']} · "
                            f"turb_5d {regime['turb_5d']}({regime['n_5d']}) · 봉 {regime['bar_date']} · n {regime['n']}")
        except Exception as e:
            logger.warning(f"장세 계산 생략 ({type(e).__name__}: {e})")
        run_step4(results,cfg,date=date_str,dry_run=args.dry_run,run_type=run_type,regime=regime)
        fail_at("send_after")

    logger.info(f"완료  |  소요: {time.time()-start:.1f}초")

if __name__=="__main__":
    main()
