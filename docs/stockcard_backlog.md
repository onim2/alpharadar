# stockcard 이월 과제

작업 순서 T0 → T1 → T2 → T3 → T5 → T4 → T6 → T7 에서, 해당 단계에 와서 처리할
것들을 여기 모은다. 발견한 시점과 근거를 같이 적어 나중에 왜 이걸 적었는지
되짚을 수 있게 한다.

2026-10-02 정리 완료, 복구 태그 archive/pre-cleanup-20261002 · archive/prev-change-shadow-20261002

주의: 9/18~핫픽스 반영 전 outcomes 일부 오염. 오염 처리(재계산 또는 outcomes_clean) 전에는 analyze_exit_grid 결과를 존폐 판정에 쓰지 않는다

---

## T6 (카드 생성기)

### 장중 `close_krx` 표기 규칙 — 2026-09-17 등재

`investor_flow_daily.close_krx` 는 FDR `Close` 다. 그런데 **FDR 의 `Close` 는 장중에
'종가'가 아니라 '현재가'** 다. 같은 컬럼이 시각에 따라 다른 것을 뜻한다.

| 시각 (KST) | `close_krx` 의 실제 의미 | `base_price`(KIS) 의 의미 | 근거 |
|---|---|---|---|
| ~09:00 (아침 런) | 당일 행 없음 → null | 당일 행 있으나 수급 필드는 빈 값 | [확인] 9/17 |
| 09:00~15:30 | **현재가** (확정 아님, 계속 움직임) | 현재가 | [확인] 9/17 10:09·11:08 |
| 15:30~16:00 | 정규장 종가 (확정) | 정규장 종가 | **[추정]** |
| 16:00~20:00 | 정규장 종가 (확정) | **시간외 반영해 움직임** | **[추정]** |
| 20:00~ (저녁 런) | 정규장 종가 (확정) | 익일 기준가 (확정) | **[추정]** |

아래 두 행은 관측한 적이 없다. 09:00~15:30 구간만 실측이고(9/17 10:09·11:08 두 번,
두 번 다 `close_krx`·`base_price` 가 현재가였고 당일 수급은 빈 값), 15:30 이후는
"그럴 것이다"에 지나지 않는다. **2026-09-17 15:40·20:30 프로브 결과로 교체할 것.**
그때까지 이 표를 근거로 규칙을 확정하지 않는다.

카드가 이걸 구분하지 않으면 장중에 만든 카드의 "종가"가 확정값처럼 읽힌다.
`upper_wick_pct`(고가−종가)나 `turnover_pct` 같은 파생값도 같이 미확정이 된다.

정해야 할 것:
1. 카드 헤더에 붙일 라벨 — 장중이면 `현재가(장중, 미확정)`, 마감 후면 `종가`.
2. 확정 여부를 어디서 판단할지. `as_of` 의 시각으로 파생할 수도 있고,
   `investor_flow` 에 그날 수급 행이 있는지로 볼 수도 있다(수급은 마감 후에만 찬다 —
   9/17 10:09 실측에서 당일 행의 수급 필드가 전부 빈 문자열이었다).
3. 미확정일 때 파생 지표(`upper_wick_pct`·`turnover_pct`·태그)를 계산할지, 보류할지.
   §2 정밀도 장치의 "모르는 값은 채우지 않는다"에 따르면 보류가 맞다.
4. 저장 시점에 플래그를 남길지(`is_final`), 읽는 시점에 판단할지.

### 정규장 종가 / 익일 기준가 병기 — 2026-09-17 등재

2026-09-14 부터 두 값이 갈린다(CLAUDE.md KIS 함정 5). 카드 헤더에 **두 줄로 병기**한다.

```
정규장 종가   9,660 (FDR)
익일 기준가   9,670 (KIS, 시간외 +10)
```

차이(`base_price - close_krx`)가 시간외에서 움직인 폭이고, 그 자체가 시간외 수급
신호다. 9/11 이전은 항상 정확히 0이므로 소급 구간에서는 한 줄로 접어도 된다.

### watchlist 전용 종목의 이름 — 2026-09-16 등재

`scan_results` 에 없는 종목(풀 밖)은 종목명을 모른다. T0-b 차트 제목이 종목코드만
나오는 것이 그 때문이다. T1 의 `company.json`(`corp_name`)이 들어오면 자동으로
해결되므로 별도 소스를 붙이지 않는다.

---

## T0 보완 (저순위)

### upsert 가 값이 그대로여도 `as_of` 를 덮어쓴다 — 2026-09-17 등재

현재 조건은 `WHERE excluded.as_of > investor_flow.as_of` 하나뿐이라, 값이 하나도
바뀌지 않아도 나중 런이 `as_of` 와 `run_type` 을 새로 쓴다. 그러면 `as_of` 가
"이 값이 정해진 시각"이 아니라 "마지막으로 조회한 시각"이 된다. 잠정치가 확정치로
바뀐 **시점**을 되짚을 수 없어지는데, 그 시점을 남기는 것이 애초에 as_of 를 둔 이유였다.

수리안 — 값이 실제로 달라졌을 때만 갱신한다:

```sql
WHERE excluded.as_of > investor_flow.as_of
  AND (investor_flow.ntby_qty     IS NOT excluded.ntby_qty
    OR investor_flow.ntby_tr_pbmn IS NOT excluded.ntby_tr_pbmn
    OR investor_flow.shnu_vol     IS NOT excluded.shnu_vol
    OR investor_flow.shnu_tr_pbmn IS NOT excluded.shnu_tr_pbmn
    OR investor_flow.seln_vol     IS NOT excluded.seln_vol
    OR investor_flow.seln_tr_pbmn IS NOT excluded.seln_tr_pbmn)
```

`IS NOT` 이어야 한다. `!=` 는 한쪽이 NULL 이면 결과가 NULL 이라 조건이 서지 않는다.
`investor_flow_daily` 도 `close_krx`·`base_price`·`base_chg`·`base_sign` 로 같이 건다.

**장중 현재가 → 확정 종가 자가 교정은 그대로 유지된다.** 그 경우는 값이 실제로
달라지므로 위 조건을 통과한다. 오히려 지금보다 정확해진다 — 갱신된 `as_of` 가
"교정이 일어난 시각"을 정확히 가리키게 된다.

저순위인 까닭: 어떤 값도 틀리게 만들지 않는다. `as_of` 의 해석만 흐려지고,
아직 이 컬럼을 읽는 소비자가 없다. T3 가 잠정·확정 전환을 지표로 쓰기 시작하기
전까지는 급하지 않다.

곁가지로 정할 것: "값이 정해진 시각"과 "마지막으로 확인한 시각"을 **둘 다** 원하면
컬럼을 갈라야 한다(`as_of` / `last_seen`). 지금은 전자만 남기는 쪽으로 제안하고,
후자가 필요해지면 그때 추가한다.

---

## T1 (DART 물량구조)

### `cb_potential_pct_max` 는 상한이다 — 2026-09-16 등재

`cvbdIsDecsn` 은 발행결정 시점 스냅샷이라 이후 전환·상환이 반영되지 않는다.
전환청구기간이 끝난 건(`cvrqpd_edd < today`)은 제외하지만, 기간 내인데 이미
전액 전환된 경우는 여전히 과대계상된다. 카드 라벨에 "(상한, 상환분 미반영)"을
붙이고, T7 붕괴형 후보 태그는 이 값으로 켜되 이름을 "붕괴형 후보(확인 필요)"로 한다.

정확한 미상환 잔액은 정기보고서 본문의 "미상환 전환사채 발행현황" 표에만 있어
`document.xml` 파싱이 필요하다. 상한이 5% 미만이면 판정에 영향이 없으므로
대부분의 종목에서는 파싱까지 가지 않아도 된다.

### 매출 구성(사업의 내용) — T1-c 후보, 2026-09-17 등재

OpenDART 에 구조화 API 가 없다(전 그룹 85개 전수 확인). 담보계약·CB 미상환과 같은
`document.xml` 파서 인프라로 정기보고서 "사업의 내용" 표를 잡을 수 있다.
T1 의 A+B 가 선 뒤에 별건으로 판단한다. 그때까지 카드 §1 은 `company.json` 의
업종코드·설립일·대표·홈페이지만 싣고 사업 서술·매출 구성은 "미확인"으로 둔다.

---

## T3 (계산 층)

### 주체 교대 지표 — 2026-09-17 등재

9/17 아침 발송 19종목 중 9종목이 "기관 순매수 + 외인 순매도" 상태였다.
`frgn` 부호 반전과 `orgn` 부호 반전이 5일 내 동시에 일어나는 것을 지표 후보로 둔다.
T0 의 `investor_flow` 가 생겼으므로 계산 가능하다.

### 수급 기준일 명시 — 2026-09-17 등재

아침 런과 저녁 런은 수급 창이 다르다(`investor_exclude_today`: 저녁 런은 당일 제외,
아침 런은 전일까지 포함). 같은 종가인데 수급 값이 달라지는 것은 설계이지 버그가
아니다. 카드에 **수급 기준일**을 명시해 이 차이가 오해로 읽히지 않게 한다.
신용잔고는 결제일 기준이라 3영업일 더 늦으므로 줄마다 기준일이 다르다.


## 워크플로 (daily.yml)

### dry-run 이 DB 쓰기·커밋·알림 단계까지 모두 건너뛰게 하기 — 2026-12-09 등재 (등재만, 미착수)

현재 `workflow_dispatch` 의 `dry_run=true` 가 막는 것은 `alpharadar.py --dry-run`
(scan_results·sent_history·텔레그램)과 `Record largecap zone` 단계뿐이다.
- 스캐너가 dry-run 에서도 engine_b_history·pool_history·gated_tickers·news_articles·
  dart_filings·universe_listing 에 쓴다.
- outcomes·stockcard flow·price shadow·daily OHLC·largecap fill·briefing feed 단계가
  `dry_run` 을 보지 않는다.
- `Commit DB & DART master cache`(always)·`Commit price shadow` 가 그 DB 를 main 에 푸시한다.
- price_shadow·daily_ohlc 스크립트와 두 단계 실패 알림은 dry-run 과 무관하게 텔레그램을 보낸다.

그래서 12/9 머지(63cfe56) 후 dry-run 확인을 생략하고 실전 런으로 대신했다.
고칠 때: 쓰기 단계·커밋 단계·알림 단계에 `github.event.inputs.dry_run != 'true'` 조건,
스캐너의 나머지 save_* 도 `_SCAN_RESULTS_READONLY` 를 따르게. 코드 변경이라 워크트리 + 승인.

### ~24h 늦은 크론이 다음 날 회차로 판정된다 — 2026-12-10 등재 (등재만, 미착수)

`run_slot.py` 는 회차 날짜를 "지금+30분(EARLY_TOLERANCE)이 경계(am 06:10 · pm 16:30)를 넘은 가장 최근 평일"로 정한다.
크론 지연이 24시간에서 30분 이내로 모자라면 원래 회차가 아니라 다음 날 회차가 된다.
- 실측: 12/3 am 크론이 12/4 05:58 KST 시작(+23.75h, run 47201712953) → `20261204 am`.
  진짜 12/4 am 크론(run 47317901148, 19:38)은 같은 회차 기록이 있어 가드가 건너뛰었다.
- 라벨과 데이터는 서로 맞는다(실행 시각 기준 바). 원래 회차가 빈 채로 남고 다음 크론 런이 공회전할 뿐,
  발송 누락은 없었다. 지연이 하루를 넘기는 날이 늘면 회차 누락이 겹친다(12/2 pm 은 런 자체가 없었다).
- 고칠 때 볼 것: 스케줄 이벤트에는 EARLY_TOLERANCE 를 적용하지 않기(GitHub 는 일찍 쏘지 않는다 — 수동 실행용 장치다),
  또는 외부 스케줄러 dispatch 로 지연 자체를 없애기(CLAUDE.md 실행 절, 보류 중). 코드 변경이라 워크트리 + 승인.

