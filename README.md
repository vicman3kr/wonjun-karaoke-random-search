# 원준노래방 무작위 검색

원준노래방 공식 브랜드곡을 무작위로 골라 검색 링크를 생성하는 GitHub Actions 서버입니다.

- 실행 주기: 매시간 정각 (cron `0 * * * *`, UTC 기준) + 수동 실행 가능
- 곡 목록: `data/songs.json` (곡을 추가하면 무작위 대상에 포함)
- 스크립트: `random_search.py`
- 최신 결과: `results/latest.json`
- 전체 기록: `results/history.jsonl`
- 워크플로: `.github/workflows/random-search.yml`

결과 파일은 워크플로가 자동으로 커밋합니다.
