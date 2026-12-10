# MAPS 파이프라인팀 Git 협업 규칙

## 1. 브랜치 운영 전략

| 브랜치 | 용도 | 운영 규칙 |
|---|---|---|
| `main` | 운영 확정 코드 | 운영 배포가 승인된 뒤에만 병합 |
| `develop` | 개발 통합 브랜치 | `WS_MAPS_DEV`와 연결하며 기능 통합 및 Fabric 검증에 사용 |
| `{type}/{module}-{desc}` | 작업 브랜치 | 최신 `develop`에서 분기, 병합 후 삭제 |

일반 기능 개발과 오류 수정은 작업 브랜치에서 진행한다. 작업 시작 전 최신 `develop`을 동기화한다.

### 작업 브랜치 이름

형식은 **`{type}/{module}-{desc}`**로 통일한다.

- `type`: [4. 커밋 메시지](#4-커밋-메시지)의 type과 같다 (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `ci`, `revert`).
- `module`: [5. 모듈 이름](#5-모듈-이름) 목록에서 고른다.
- `desc`: 작업 내용을 2~5단어로 요약한다.
- 모두 영어 소문자로 쓴다. `module`은 [5. 모듈 이름](#5-모듈-이름) 목록 그대로(단어 구분은 밑줄 `_`), `desc`는 하이픈 `-`으로 단어를 구분한다. 대문자, 한글은 쓰지 않는다.
- 날짜, 이름, `test1117`·`v2-develop` 같은 임시 표기나 `develop`·`main` 같은 브랜치 이름은 넣지 않는다.
- 브랜치 하나에는 PR 하나만 연결한다. 병합한 브랜치를 다음 작업에 재사용하지 않고, 새 작업은 최신 `develop`에서 새 브랜치로 시작한다.

| 좋은 예 | 피해야 할 예 |
|---|---|
| `feat/profiling-atomic-batch` | `feat/profiling-v2-develop` |
| `fix/bronze_load-csv-delimiter` | `feat/bronze_load` (재사용, 설명 없음) |
| `test/gold_validation-pk-dedup` | `test/p0-1-pk-duplicate-correction` |
| `docs/repo-git-workflow` | `feat/profiling-batch-test1117` |

## 2. 개발 및 병합 절차

| 단계 | 작업 |
|---|---|
| 1. 동기화 및 분기 | 최신 `develop`을 가져와 `{type}/{module}-{desc}` 브랜치 생성 |
| 2. 개발 및 단위 테스트 | 담당 기능을 개발하고 개발자가 단위 테스트 수행 |
| 3. 커밋 및 Push | 작업 브랜치에 커밋하고 원격 저장소에 Push |
| 4. PR 및 리뷰 | `develop` 대상으로 PR을 열고 PR 템플릿을 채운 뒤, 필요한 경우 팀원 리뷰·협의 |
| 5. 최종 승인 및 병합 | `uuhlynn-oss`가 최종 승인하고 병합 (아래 표 참고) |
| 6. 정리 및 통합 검증 | 병합된 작업 브랜치 삭제(자동) 후 `WS_MAPS_DEV`에서 함께 통합 테스트 |

작업 중에도 필요할 때 최신 `develop`을 작업 브랜치에 반영한다. 병합 충돌이 발생하면 담당자끼리 변경 의도를 확인하고 해결 방법을 조율한다. 다른 사람의 미커밋 변경을 임의로 덮어쓰거나 삭제하지 않는다.

### 리뷰와 최종 승인

| 항목 | 규칙 |
|---|---|
| 팀원 PR | 팀원 간 리뷰·협의 후 `uuhlynn-oss`가 최종 승인(Approve)하고 병합한다 |
| `uuhlynn-oss` 본인 PR | 셀프 병합할 수 있다. 다른 팀원 담당 모듈을 변경하거나 영향이 큰 변경이면 해당 팀원에게 리뷰를 요청하고 의견을 확인한 뒤 병합한다 |
| 리뷰 기록 | 리뷰·협의 내용은 PR 코멘트나 GitHub 리뷰로 남긴다 |

PR 본문은 [`.github/pull_request_template.md`](../.github/pull_request_template.md) 양식(작업 목적, 파일별 변경 내용 및 이유, 검증 결과, 현재 제한 사항, 리뷰 요청)을 따른다. PR 제목은 커밋 메시지와 같은 `type(module): description` 형식으로 쓴다.

병합된 작업 브랜치는 저장소 설정(Automatically delete head branches)에 따라 자동으로 삭제된다.

## 3. Fabric 직접 수정 및 커밋

Fabric Workspace에서 직접 수정한 경우 `WS_MAPS_DEV`의 `develop`에 커밋할 수 있다. 팀원의 일반 개발은 작업 브랜치와 PR 절차를 따른다. 단, 아래 "uuhlynn-oss 직접 커밋" 예외가 있다.

### uuhlynn-oss 직접 커밋 (PR 생략)

| 항목 | 규칙 |
|---|---|
| 대상 | `uuhlynn-oss`가 하는 모든 변경 (경로 제한 없음) |
| 절차 | 작업 브랜치·PR 없이 `develop`에 직접 커밋·Push할 수 있다 |
| 다른 팀원 | 이 예외를 쓸 수 없다. Fabric 직접 수정을 제외하고 작업 브랜치와 PR 절차를 따른다 |
| 조건 | 커밋 전 단위 테스트 수행, 커밋 메시지는 `type(module): description`(Fabric 직접 수정이면 `fabric -` 포함), 커밋 후 팀원에게 공유 |
| 주의 | 다른 팀원의 미커밋·진행 중 변경을 덮어쓰지 않는다. `main`에는 운영 배포 승인 전까지 병합하지 않는다 |

### Fabric 직접 수정 커밋

| 항목 | 규칙 |
|---|---|
| 커밋 전 | Git 변경 사항을 확인하고 팀원에게 변경 예정 내용을 공유 |
| 커밋 대상 | `develop` |
| 커밋 메시지 | `type(module): fabric - description` 형식으로 작성 |
| 커밋 후 | 반영한 변경 사항과 커밋 내용을 팀원에게 공유 |

Fabric Source control 창이 기본으로 채우는 `Committing N items from workspace ...` 메시지는 그대로 쓰지 않고 반드시 위 형식으로 바꾼다.

예시:

```text
feat(bronze_load): fabric - update notebook
fix(profiling): fabric - resolve schema error
```

## 4. 커밋 메시지

형식은 **`type(module): description`**으로 통일한다.

- `module`은 생략하지 않고 [5. 모듈 이름](#5-모듈-이름) 목록에서 고른다.
- `description`은 영어 소문자 동사 원형으로 시작하고 마침표를 붙이지 않는다.
- 같은 내용을 여러 번 커밋하지 않는다. 수정 커밋이 여러 개 쌓였다면 PR 병합 시 Squash and merge를 사용한다.

| Type | 용도 | 예시 |
|---|---|---|
| `feat` | 신규 기능 | `feat(bronze_load): add data ingestion` |
| `fix` | 오류 수정 | `fix(profiling): resolve schema error` |
| `refactor` | 구조 개선 | `refactor(mapping): simplify mapping logic` |
| `docs` | 문서 수정 | `docs(pipeline): update workflow guide` |
| `test` | 테스트 추가 및 수정 | `test(dq): cover null validation` |
| `chore` | 설정 및 기타 정리 | `chore(repo): update ignore rules` |
| `ci` | GitHub Actions 등 CI 설정 | `ci(gold_validation): run pk dedup tests` |
| `revert` | 이전 커밋·PR 되돌리기 | `revert(bronze_load): remove built-in resource imports` |

## 5. 모듈 이름

브랜치 이름, 커밋 메시지, PR 제목의 `module`에는 아래 이름만 쓴다. 모듈 이름의 단어 구분은 밑줄(`_`)로 통일한다. 새 모듈이 필요하면 팀원과 협의해 이 표에 먼저 추가한다.

| module | 대상 |
|---|---|
| `bronze_load` | Bronze 적재 (`00_bronze_load`) |
| `schema` | Schema Management, 스키마 메타데이터·레지스트리 (`001_schema_management_blk`) |
| `canonical` | Canonical Loading (`002_canonical_loading_blk`) |
| `type_inference` | 타입 추론 (`003_type_inference_blk`) |
| `profiling` | Profiling (`01_profiling_run`, `004_profiling_blk`) |
| `dq` | Data Quality (`02_dq_run`) |
| `mapping` | Mapping (`03_mapping_run`) |
| `gold_validation` | Gold Validation (`04_gold_validation_run`) |
| `ai` | AI 연동 (Silver → AI 입력, 12단계 산출물 수신) |
| `pipeline` | Fabric Data Pipeline, Copy Job 등 오케스트레이션 |
| `lakehouse` | Lakehouse 구성, shortcut, 폴더 구조 |
| `repo` | 저장소 전반 (문서, 협업 규칙, 설정, CI) |

`fabric`, `notebooks`는 모듈 이름으로 쓰지 않는다. Fabric 직접 수정은 description 앞의 `fabric -`로 표시하고, 여러 노트북에 걸친 변경은 주된 모듈을 고르거나 `repo`를 쓴다.
