# 출처와 변경 사항

- 원본: 김보련 데이터 파이프라인 저장소 `develop@00b1b67` 스냅샷 (원본 저장소는 수정하지 않았다)
- 반입 범위: `fabric/`, `src/`, `tests/`, `docs/`, `AGENTS.md`, `README.md`
- 변경 (2026-12-10(목)): Spark 로컬 Hive 메타스토어가 3파트 이름을 지원하지 않아 `LH_MAPS_X.schema.table`을 `LH_MAPS_X__schema.table`로 바꿨다.
  - Bronze는 `BRONZE_DATABASE`(`LH_MAPS_Bronze__dbo`)를 추가하고 적재 전에 데이터베이스를 만든다.
  - 테스트 기대값과 `docs/sql`의 이름도 같은 규칙으로 맞췄다.
- 테스트: 621건 중 587 통과, 34 실패, 3 오류. 변경 전 원본과 같은 건수이며 새 실패는 없다.
