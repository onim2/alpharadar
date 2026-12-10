"""수급 결측 처리와 카드 정렬 (2026-10-17 수리).

- KIS 수급 조회가 실패하면 0 이 아니라 None 이어야 한다. 0 은 "순매수 0일"이라는
  사실이고, 조회 실패는 사실을 모른다는 뜻이다(CLAUDE.md 데이터 원칙).
- 카드 정렬은 D점수 → 총점 → 관찰 횟수. 9/11 진입 후보 규칙은 8/13~9/29
  일자내 재검정에서 fwd10 −11.0%p(승 2/17)라 뺐다.
"""

import pytest

import alpharadar as ar


@pytest.fixture
def tmp_db(tmp_path, monkeypatch):
    monkeypatch.setattr(ar, "DB_PATH", tmp_path / "t.db")
    ar.init_db()
    return tmp_path / "t.db"


# ── _get_investor_data 실패 경로 4종 ─────────────────────────────────────────

def test_missing_app_key_returns_none(monkeypatch):
    monkeypatch.delenv("KIS_APP_KEY", raising=False)
    monkeypatch.setattr(ar, "_KIS_WARNED", False)
    assert ar._get_investor_data("005930", "20260901", "20260930") == ar._FLOW_MISSING


def test_abnormal_output_returns_none(monkeypatch):
    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setattr(ar, "_kis_get", lambda *a, **k: {"rt_cd": "0", "output": None})
    assert ar._get_investor_data("005930", "20260901", "20260930") == ar._FLOW_MISSING


def test_no_settled_rows_returns_none(monkeypatch):
    monkeypatch.setenv("KIS_APP_KEY", "k")
    rows = [{"stck_bsop_date": "20260930", "orgn_ntby_qty": "", "frgn_ntby_qty": "-"}]
    monkeypatch.setattr(ar, "_kis_get", lambda *a, **k: {"rt_cd": "0", "output": rows})
    assert ar._get_investor_data("005930", "20260901", "20260930") == ar._FLOW_MISSING


def test_exception_returns_none(monkeypatch):
    monkeypatch.setenv("KIS_APP_KEY", "k")
    def boom(*a, **k): raise RuntimeError("timeout")
    monkeypatch.setattr(ar, "_kis_get", boom)
    monkeypatch.setattr(ar, "_KIS_TB_LOGGED", 0)
    assert ar._get_investor_data("005930", "20260901", "20260930") == ar._FLOW_MISSING


def test_normal_rows_still_counted(monkeypatch):
    """회귀: 정상 응답은 수리 전과 같은 값을 낸다 (5일 중 순매수 3일, 합계 양수)."""
    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setattr(ar, "today_kst", lambda: "20261017")
    def row(d, o, f, p):
        return {"stck_bsop_date": d, "orgn_ntby_qty": str(o), "frgn_ntby_qty": str(f),
                "prsn_ntby_qty": str(p)}
    rows = [row("20261016", 100, 50, -150), row("20261015", -30, 10, 20),
            row("20261014", 20, 20, -40), row("20261013", -5, -5, 10),
            row("20261010", 40, 0, -40)]
    monkeypatch.setattr(ar, "_kis_get", lambda *a, **k: {"rt_cd": "0", "output": rows})
    net_days, net_total, retail_days, inst, frgn = ar._get_investor_data("005930", "a", "b")
    assert (net_days, net_total, retail_days, inst, frgn) == (3, 200, 2, 125, 75)


# ── 카드: 정렬과 결측 표기 ────────────────────────────────────────────────────

def _res(ticker, score, d, **kw):
    base = {
        "ticker": ticker, "name": "N" + ticker, "sector": "기타", "cap_tier": "mid",
        "score": score, "t": 50.0, "d": d, "s_text": 50.0, "news_score": 50.0,
        "dart_score": 50.0, "rsi": 55.0, "bb_pos": 50.0, "disparity": 101.0,
        "change_pct": 0.5, "current_price": 10000, "vol_slope": 0.0,
        "net_buy_days": 3, "net_buy_total": 100, "retail_buy_days": 1,
        "inst_net": 60, "foreign_net": 40, "flow_missing": False,
        "hype_slope": 0.0, "hype_rank": 9999, "n_accel": False, "v_surge": False,
        "overheat_pen": 0.0, "source": "engine_a", "grade": "참고",
        "news_count": 0, "dart_count": 0, "finbert_mode": "none",
        "best_dart_title": "", "rating_bond": None, "rating_cp": None,
        "fg_industry": None, "market_cap": 1e12,
    }
    base.update(kw)
    return base


def _run(results, capsys, monkeypatch, tmp_db):
    monkeypatch.setattr(ar, "get_watch_history", lambda tickers, d: {})
    monkeypatch.setattr(ar, "dart_best_titles", {}, raising=False)
    cfg = {"grade": {"min_display_score": 45}, "scoring": {}}
    ar.run_step4(results, cfg, date="20261017", dry_run=True, run_type="am")
    return capsys.readouterr().out


def test_sort_is_net_buy_days_then_score_missing_last(tmp_db, capsys, monkeypatch):
    """12/8 교체: 순매수 일수 → 총점. 결측(None)은 0일보다도 뒤, D점수는 순서에 관여하지 않는다."""
    res = [_res("111111", 80, 90, net_buy_days=None, flow_missing=True),   # 총점·D 최고지만 결측
           _res("222222", 70, 90, net_buy_days=0),
           _res("333333", 55, 10, net_buy_days=4),
           _res("444444", 60, 10, net_buy_days=4),                            # 동점(4일) → 총점 60 먼저
           _res("555555", 75, 50, net_buy_days=2)]
    out = _run(res, capsys, monkeypatch, tmp_db)
    pos = [out.index(f"({t})") for t in ("444444", "333333", "555555", "222222", "111111")]
    assert pos == sorted(pos)
    assert "순매수 일수순 → 총점순" in out and "D점수순" not in out
    assert "진입 후보" not in out


def test_missing_flow_is_labelled_not_zero(tmp_db, capsys, monkeypatch):
    missing = _res("444444", 60, 0, net_buy_days=None, net_buy_total=None,
                   inst_net=None, foreign_net=None, retail_buy_days=None, flow_missing=True)
    zero = _res("555555", 60, 30, net_buy_days=0, inst_net=0, foreign_net=0)
    out = _run([missing, zero], capsys, monkeypatch, tmp_db)
    assert "조회 실패" in out and "(결측)" in out
    # 진짜 0 은 결측으로 표기되지 않는다 — 두 사실을 구분한다
    assert out.count("조회 실패") == 2 and "(0일)" in out


# ── 결측 사유 집계 (2026-10-19) ───────────────────────────────────────────────

def test_flow_fail_reasons_summarized(monkeypatch):
    """런 끝 요약 줄의 '= 사유별 집계' — 많은 순, 'timeout 2 · rt_cd=1 EGW00201 1 · ...'."""
    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setattr(ar, "_FLOW_FAIL_REASON", {})
    monkeypatch.setattr(ar, "_KIS_TB_LOGGED", 0)

    def kis_empty(reason):
        def _get(*a, **k):
            ar._KIS_ERR.reason = reason     # _kis_get 이 재시도 끝에 {} 를 돌려준 경우
            return {}
        return _get

    cases = {
        "000001": kis_empty("timeout"),
        "000002": kis_empty("timeout"),
        "000003": lambda *a, **k: {"rt_cd": "1", "msg_cd": "EGW00201", "output": []},
        "000004": lambda *a, **k: {"rt_cd": "0", "output": []},
        "000005": lambda *a, **k: {"rt_cd": "0", "output": [{"stck_bsop_date": "20260930",
                                                             "orgn_ntby_qty": ""}]},
    }
    for t, fake in cases.items():
        monkeypatch.setattr(ar, "_kis_get", fake)
        assert ar._get_investor_data(t, "a", "b") == ar._FLOW_MISSING
    def boom(*a, **k): raise RuntimeError("x")
    monkeypatch.setattr(ar, "_kis_get", boom)
    ar._get_investor_data("000006", "a", "b")

    assert ar._flow_fail_summary(list(cases) + ["000006", "999999"]) == (
        "timeout 2 · rt_cd=1 EGW00201 1 · 빈 응답 1 · 미집계(유효 행 없음) 1 · "
        "예외 RuntimeError 1 · 사유 미상 1")


def test_flow_success_clears_reason(monkeypatch):
    """한 런 안에서 실패했다가 다시 성공한 종목은 사유가 남지 않는다."""
    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setattr(ar, "_FLOW_FAIL_REASON", {"005930": "timeout"})
    monkeypatch.setattr(ar, "today_kst", lambda: "20261017")
    rows = [{"stck_bsop_date": "20261016", "orgn_ntby_qty": "1", "frgn_ntby_qty": "1",
             "prsn_ntby_qty": "-2"}]
    monkeypatch.setattr(ar, "_kis_get", lambda *a, **k: {"rt_cd": "0", "output": rows})
    ar._get_investor_data("005930", "a", "b")
    assert "005930" not in ar._FLOW_FAIL_REASON


def test_send_order_line_logs_sorted_names_and_days(tmp_db, capsys, monkeypatch, caplog):
    """발송 순서 한 줄: 정렬 후 순서 그대로, 종목명(순매수 일수), 결측은 '결측'(0과 구분)."""
    import logging
    res = [_res("111111", 80, 90, net_buy_days=None, flow_missing=True),
           _res("222222", 70, 90, net_buy_days=0),
           _res("444444", 60, 10, net_buy_days=4)]
    with caplog.at_level(logging.INFO, logger=ar.logger.name):
        out = _run(res, capsys, monkeypatch, tmp_db)
    lines = [m for m in caplog.messages if m.startswith("발송 순서")]
    assert lines == ["발송 순서(3): 1.N444444(4) 2.N222222(0) 3.N111111(결측)"]
    # 메시지 본문은 그대로다 — 로그 줄이 텔레그램 출력에 섞이지 않는다
    assert "발송 순서" not in out


def test_send_order_line_empty():
    assert ar.send_order_line([]) == "발송 순서(0): 없음"
