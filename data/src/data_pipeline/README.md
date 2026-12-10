# MAPS Data Pipeline Python Modules

이 디렉터리는 MAPS Python 모듈의 Git 기준 소스이며, 로컬 단위 테스트에서 사용한다.

## Fabric 실행 방식

Fabric Notebook은 Lakehouse Files에 배포된 Python 패키지를 참조하지 않는다. 실행에 필요한 모듈은 각 Notebook의 다음 경로에 Built-in Resources로 포함한다.

- Schema Management: `fabric/Development_bolyun/001_schema_management_blk.Notebook/Resources/builtin/`
- Canonical Loading: `fabric/Development_bolyun/002_canonical_loading_blk.Notebook/Resources/builtin/`
- Type Inference: `fabric/Development_bolyun/003_type_inference_blk.Notebook/Resources/builtin/`

각 Notebook은 `notebookutils.nbResPath`로 리소스 경로를 확인하고, `builtin` 디렉터리를 Python import 경로에 추가한다. Notebook의 `notebook-settings.json`은 `includeResourcesInGit: on`으로 유지한다.

Built-in Resources는 Notebook 정의와 함께 Git에서 버전 관리한다. 리소스 복사본은 `src/data_pipeline`의 모듈과 동일해야 하며, `tests/test_notebook_builtin_resource_sync.py`가 두 위치의 동기화 여부를 검사한다.

## 패키지 구조

- `common/`: 테이블명, 컬럼명, 공통 상수 및 로깅
- `schema_management/`: 스키마 추출, Hash 및 메타데이터 관리
- `canonical_loading/`: Canonical 변환 및 적재
- `type_inference/`: 파일별 샘플 기반 타입 추론, Delta 저장 및 공통 조회

## Lakehouse Files 사용

`LH_MAPS_META/Files/schemas/{batch_id}/{file_id}.json`은 Type Inference 단계에서 생성하는 파일별 통합 JSON 산출물 경로다. `Files/sources/data_pipeline`에 저장된 과거 Python 파일은 런타임에서 참조하지 않는다.
