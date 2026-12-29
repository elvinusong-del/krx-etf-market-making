# KRX ETF Market Making (NautilusTrader)

KOSPI200과 코스닥150을 추종하는 국내 ETF를 대상으로 한 마켓메이킹 전략 리서치입니다.
공정가는 거래량이 가장 많은 대표 ETF로 추정하고, 지수선물과 비교합니다. 대상은 하루 동안 조사한 실제 스프레드가 왕복 수수료보다 넓은 ETF입니다.

> 현재 단계: **실시간 데이터 수집**. 백테스트 결과는 데이터가 쌓이면 추가합니다.

## 대상

| 구분 | 종목 |
|---|---|
| 대상 | ACE 200, ACE·RISE·SOL 코스닥150 |
| 공정가 기준 | KODEX 200, KODEX 코스닥150 |
| 공정가 비교 | TIGER 200, TIGER 코스닥150, KOSPI200 선물, 코스닥150 선물 (최근월물) |
| 지수 | KOSPI200, 코스닥150 |

## 데이터 수집

한국투자증권 Open API(KIS) WebSocket으로 ETF 호가(10단계)·체결·실시간 NAV, 지수선물 호가(5단계)·체결, 지수를 받아 **원본 메시지 그대로** 저장합니다.
과거 틱 데이터는 API로 받을 수 없어서 직접 쌓습니다.

- 실시간 등록 32건 (KIS 한도: 세션당 41건)
- 선물은 접속할 때마다 최근월물 코드를 계산해 만기 다음 거래일에 자동으로 다음 월물로 교체
- 받은 시각(ns), 접속 번호(conn), 수신 순번(seq)을 함께 저장, 연결 끊김·재접속 구간을 기록해 백테스트에서 제외
- 매일 장 전·후 구성종목(PDF), NAV 이력 저장 (REST)
- 오라클 클라우드 Ubuntu 서버에서 systemd 서비스로 실행

## 코드

```
krx/universe.py         대상·기준·선물·지수 목록, 선물 최근월물 계산, 실시간 등록 목록 (41건 한도 검사)
krx/kis.py              KIS 인증(접속키, 접근토큰 캐시), REST 조회
krx/collector.py        실시간 수집기 (원본 저장, 자동 재접속, 이벤트 기록)
krx/daily_snapshot.py   구성종목·NAV 이력·현재가 일일 저장
krx/convert.py          수집한 원본을 Nautilus 호가·체결 데이터로 변환 (정규장만, catalog/에 저장)
krx/spread_survey.py    ETF 40종의 실제 스프레드를 하루 동안 1분마다 조사 (REST)
krx/deploy/             서버 설치 스크립트, systemd 서비스·타이머
tests/                  테스트 (가짜 KIS 서버로 재접속까지 확인)
```

```bash
uv sync
uv run pytest -q
KIS_APP_KEY=... KIS_APP_SECRET=... uv run python -m krx.collector --always --minutes 5   # 시험 수집
bash krx/deploy/setup_server.sh                                                          # 서버 설치
```
