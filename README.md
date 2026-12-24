# 원준노래방 무작위 검색 수집

공식 6개 브랜드(금영KY, TJ태진, 은성, 뮤즈온라인/MoPlay, JW노래방, 원곡노래방)를
무작위 질의로 Piped/Invidious 공개 인스턴스에서 검색해 곡 후보를 모읍니다.

- `collect.py` — 수집 스크립트 (파이썬 표준 라이브러리만 사용)
- `data/candidates.json` — 누적·중복 제거된 곡 후보 (`id`, `title`, `channel`, `brand`, `duration`, `addedAt`)
- `.github/workflows/collect.yml` — 매시간 실행해 결과를 자동 커밋

노래방 본체는 시작할 때 `data/candidates.json`을 받아, 아직 모르는 곡만
재생 가능 여부를 검증해 자기 데이터에 반영합니다. 제외 채널
(라이브 데일리 싱어, 폴스타, 김꼬룡, TJ노래방라운지)은 수집 단계에서 거릅니다.

## 임베드 가능 확인

수집 때마다 YouTube oEmbed로 후보 곡의 임베드 가능 여부를 확인합니다
(한 번에 최대 1,000곡, 미확인 곡부터). 결과는 후보마다 `embed`
(true/false), `embedStatus`, `embedCheckedAt`로 표시되고, 파일 상단에
`embeddable` / `embedBlocked` / `embedUnknown` 합계가 들어갑니다.
임베드 불가 곡도 지우지 않고 표시만 합니다. 노래방 본체는 임베드 가능
표시 곡을 먼저 검증하고, 불가 곡은 맨 뒤에서 검증해 외부재생 후보로
기록합니다. oEmbed 확인은 임베드 허용 여부까지만 알려주며, 실제 재생
보장은 기기 검증이 최종입니다.
