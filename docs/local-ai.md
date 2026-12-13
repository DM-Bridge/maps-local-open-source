# MAPS 로컬 AI 및 매핑엔진

Docker Compose의 `ai` 프로필은 Sentence Transformers 검색 서비스와 pgvector PostgreSQL을 시작합니다. 기본 추론 공급자는 OpenAI이고 `ollama` 프로필에서 로컬 추론을 선택할 수 있습니다. 두 실행 모드는 같은 검색과 승인·저장 경로를 사용합니다. 기존 SQL Server에는 검토와 승인 이력이 남습니다. Target, Mapping, 검증용 Receipt와 Stage 12 산출물은 `ai-results` 볼륨의 `targets`, `mappings`, `delivery` 디렉터리에 저장합니다. 검색용 PostgreSQL은 Hive Metastore와 별도 서비스와 계정을 사용합니다.

## 시작

`.env.example`을 참고해 로컬 `.env`에 `MSSQL_SA_PASSWORD`, `METASTORE_DB_PASSWORD`, `MAPS_SEARCH_DB_PASSWORD`를 설정합니다. 모델 설정은 `.env`에서 바꿀 수 있습니다.

```powershell
docker compose --profile ai config --quiet
docker compose --profile ai build
docker compose --profile ai run --rm --no-deps -e HF_HUB_OFFLINE=0 ai-search hf download intfloat/multilingual-e5-small --revision 614241f622f53c4eeff9890bdc4f31cfecc418b3 --include '*.json' '*.txt' '*.safetensors' '*.model' --exclude 'onnx/*' 'openvino/*'
docker compose --profile ai up -d
docker compose --profile ai ps
```

E5의 다운로드 명령에도 `.env`에서 선택한 모델명과 같은 판본을 지정합니다. 실행 시 검색 서비스는 마운트된 모델 캐시를 오프라인으로 엽니다. 첫 기동에는 공공표준 전체를 임베딩하는 시간이 추가됩니다. 검색 서비스는 임베딩과 인덱스가 준비된 뒤 `healthy`로 표시됩니다. Ollama, 검색 API, 검색 DB에는 호스트 포트를 공개하지 않습니다. 브라우저는 [로컬 Web](http://localhost:5173)에 접속합니다.

OpenAI 검증은 서버 `.env`에 `MAPS_OPENAI_API_KEY`를 직접 설정하고, 외부 전송을 승인한 합성 배치 ID만 `MAPS_OPENAI_ALLOWED_BATCHES`에 지정한 후 `MAPS_OPENAI_EXTERNAL_ENABLED=true`로 켭니다. 애플리케이션은 외부 공급자 전환 없이 선택된 공급자만 사용합니다. API 요청은 합성 배치의 스키마, 검증 질문, 공개 표준 후보로 제한됩니다. 입력과 출력 토큰 상한, 단일 동시 추론, 사용자별 호출 한도, 일일·월간 비용 상한을 적용합니다. API가 추정 최대 비용을 예약하므로 오류나 중단 뒤에도 해당 예산은 당분간 소진 상태로 남습니다. 예약 기록은 API 볼륨에 저장되며 한 API 컨테이너를 기준으로 합니다. 공개 배포 전에 개발 인증을 비활성화하고 실제 인증을 연결합니다. `store=false` 요청에도 공급자의 데이터 보존 정책이 적용될 수 있습니다. [OpenAI 데이터 관리 정책](https://developers.openai.com/api/docs/guides/your-data)

로컬 모델을 쓰려면 `MAPS_AI_PROVIDER=ollama`를 선택하고 `docker compose --profile ollama up -d`를 실행합니다. 설치된 모델을 확인하려면 `docker compose exec ollama ollama list`를 사용합니다. 가중치가 필요한 경우 승인을 받은 뒤 `docker compose exec ollama ollama pull qwen3:4b`를 실행합니다.

`MAPS_QUERY_DRIVER_MEMORY`는 스키마와 실행 증거를 조회하는 Spark 세션의 메모리 한도를 설정합니다. 브론즈·프로파일링·DQ·실버 노트북에는 종전 메모리 설정이 적용됩니다. 모델은 프롬프트와 응답이 충분히 작은 경우 4,096 토큰 컨텍스트를 사용하고 큰 요청에는 설정한 컨텍스트를 사용합니다. Docker에 약 7.35GiB가 할당된 장비의 동시 실행 시험에서 DQ가 메모리 부족으로 실패했습니다. 같은 배치에서 미사용 모델을 내린 뒤 공식 재시도로 DQ와 Silver 적재를 완료했습니다.

## 추천과 확정

- 타겟설계는 이름·별칭 정확 일치, `pg_trgm` 문자열 유사도와 E5 벡터 순위를 사용합니다. 검색에서 확정할 수 있는 표준 후보가 있으면 해당 컬럼의 독립 생성 호출을 생략합니다. 나머지 컬럼은 여러 컬럼을 한 요청으로 보내는 방식으로 추천합니다. 공공표준을 선택할 때는 내장 사전의 판본과 도메인 참조를 다시 검증합니다.
- AI 매핑은 규칙 후보를 유지하고 미연결 Target과 미사용 Source에 AI를 적용합니다. 민감 식별자 검사를 거친 스키마 메타데이터와 사전의 후보가 추론 입력에 사용됩니다. 등록 표준은 SQL Server의 해당 회원사 활성 등록과 대조합니다. 종전의 검토, 수동 수정, 승인 장부, 판본 재검사와 Stage 12 전달 계약을 사용합니다.
- 로컬 에이전트는 생성 진행을 스트리밍하고 일괄 추천의 검증 완료 컬럼 수를 표시합니다. 검증을 거친 최종 답변과 후보를 적용할 수 있습니다. 모델 또는 검색 장애는 명시적인 실패 또는 보류 상태로 표시합니다.
- 임베딩은 모델·판본에 따라 다시 생성하며 쿼리 벡터는 프로세스 내에서 제한된 수량을 재사용합니다. 추천 캐시는 스키마·타겟·사전·모델 판본과 입력을 포함해 짧게 보존합니다. 캐시를 사용해도 승인과 확정 시점의 증거를 다시 확인합니다.

## Stage 13 로컬 변환

`MAPS_LOCAL_MAPPING_ENABLED=true`이면 매핑 검토 화면에서 매핑 결과와 타겟 모델을 저장한 뒤 실행할 수 있습니다. 정수와 부동소수점 Target에는 명시적인 숫자 변환을 선택할 수 있습니다. 변환 자료형은 확정된 Target 판본에서 가져옵니다. 날짜와 일시는 별도로 확인한 원본 형식을 적용합니다. PK 행 처리 정책은 타겟설계에서 확정합니다.

로컬 Worker는 기존 Stage 13 패키지 검증, Silver 스냅샷, 자료형 검증과 변환 코드를 Spark에서 직접 실행합니다. API는 SQL Server에 입력 판본, 실행 승인, 활성화, 작업 선점과 종료 이력을 저장합니다. API와 Worker는 내부 Docker 네트워크에서 자동 생성된 작업용 인증 정보로 통신합니다. 확정 Stage 12 파일과 실행 패키지의 해시를 검증한 뒤, 승인된 Delta 판본에서 변환 및 행 대사에 필요한 컬럼을 읽습니다. Candidate와 격리 결과는 Delta에 저장되며, 실행 화면은 저장한 행 수를 조회합니다. 로컬 실행 범위는 Candidate 단계까지입니다.

## 사전과 모델 출처

- 공공표준용어 13,159개는 Git에 이미 있는 `PublicTerms.json.gz`의 활성 용어입니다. `PublicWords.json.gz`에는 같은 2025년 11월 판본의 활성 공통표준단어 3,280개에서 공개 식별자, 표시명, 별칭, 정의를 담았습니다. 공공데이터포털은 세 자료의 이용허락범위를 제한 없음으로 표시합니다. [표준단어](https://www.data.go.kr/data/15156439/fileData.do) · [표준용어](https://www.data.go.kr/data/15156379/fileData.do) · [도메인](https://www.data.go.kr/data/15156442/fileData.do)
- 웹 기본 모델 `gpt-6-luna`는 구조화 응답과 추론 수준 `none`을 지원하는 비용 중심 후보입니다. 표준 요금은 100만 입력 토큰당 $0.10, 100만 출력 토큰당 $0.50입니다. 현재 검증 설정에서 요청당 최대 8,000 입력 토큰에 해당하는 바이트 예산과 2,000 출력 토큰을 예약하며, 기본 호출 한도는 월간 총 1,000회, 사용자별 일간 100회입니다. 일간·월간 비용 상한은 각각 $0.03으로 유지되며, 호출 횟수 한도에 도달하기 전에도 비용 상한에 의해 호출이 차단될 수 있습니다. [GPT‑6 Luna 모델 카드](https://developers.openai.com/api/docs/models/gpt-6-luna) · [OpenAI API 요금](https://developers.openai.com/api/docs/pricing)
- 선택 로컬 모델 `qwen3:4b`의 Ollama 양자화 가중치는 약 2.5GB이며 Apache 2.0입니다. `MAPS_OLLAMA_THINKING`, `MAPS_OLLAMA_KEEP_ALIVE`, `MAPS_OLLAMA_BATCH_SIZE`, `MAPS_OLLAMA_CONTEXT_TOKENS`로 추론을 조정합니다. [Ollama 모델](https://ollama.com/library/qwen3:4b) · [Qwen3-4B 모델 카드](https://huggingface.co/Qwen/Qwen3-4B)
- `multilingual-e5-small` 가중치는 MIT입니다. 검색 입력에 `query:`와 `passage:` 접두어를 적용합니다. Sentence Transformers는 Apache 2.0, pgvector는 PostgreSQL 라이선스입니다. [E5 모델 카드](https://huggingface.co/intfloat/multilingual-e5-small) · [Sentence Transformers](https://github.com/huggingface/sentence-transformers) · [pgvector](https://github.com/pgvector/pgvector)

## 실측 지표

일반 JSON API 응답의 `Server-Timing`에서 전체 요청, 검색, 모델 로드, 입력 평가 및 응답 생성 시간을 확인합니다. `X-Maps-Ai-*` 헤더는 입력·출력 토큰과 모델 호출·캐시 재사용 횟수를 담습니다. 진행 스트림을 사용할 때는 요청 종료 후 API 로그에 최종 지표가 기록됩니다. 검색 시간은 요청 내부의 검색 호출 합계입니다. 여러 호출이 겹치는 경우 합계와 경과 시간이 다를 수 있습니다. 모델에서 출력한 토큰 수를 생성 시간으로 나누면 추론 속도를 비교할 수 있습니다.

합성 원본 20행, Source 컬럼 8개로 사용자 Docker 환경에서 검증했습니다. GPT‑6 Luna의 신규 Target 스트림은 3.72초였고 같은 요청은 캐시에 적중해 서버 처리 9ms, 클라이언트 경과 2.05초였습니다. 신규 매핑은 전체 API 34.22초 중 모델 요청이 3.48초였으며 입력 676토큰과 출력 165토큰을 사용했습니다. 기대 연결 4개 중 AI가 2개를 제안했습니다. 검토자가 나머지 2개를 확정했습니다.

최종 API에서 선택형 Qwen3 4B의 Non-thinking 추천도 확인했습니다. Worker 부하를 분리한 CPU 실행에서 신규 요청은 54.91초, 캐시 요청은 2.11초였습니다. 새 요청의 모델 로드 20.48초, 입력 평가 8.73초, 출력 생성 23.34초를 관측했습니다. 410개 입력 토큰과 94개 출력 토큰을 사용했으며, 생성 속도는 약 4.0 tokens/s였습니다. 추론 런너가 보고한 모델 크기는 3.2GB였습니다.

Spark Worker는 확정 Silver 18행을 241.33초에 처리해 Candidate 18행을 저장했습니다. 재시작 후 동일한 Candidate를 재조회하고 값, 고유 PK, BIGINT와 DATE 자료형을 확인했습니다. 같은 Silver 판본을 비교한 소규모 읽기 시험에서 선택 컬럼을 17개에서 8개로 줄였고 Spark 작업 입력은 31,364바이트에서 30,556바이트로 줄었습니다. 두 결과의 행 수와 변환 입력 체크섬이 일치했습니다. 경과 시간은 각각 1.41초와 1.39초였으며, 작업 4개와 Stage 6개로 동일했습니다. 행을 격리하는 실행에서는 원본 격리 JSON을 완전하게 보존하기 위해 해당 판본에서 필요한 추가 컬럼을 읽습니다.
