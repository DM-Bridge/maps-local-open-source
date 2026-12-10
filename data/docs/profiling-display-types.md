# 표시용 유형과 값 분포

프로파일링 화면에 컬럼별 유형 배지(`URL`, `URI`, `식별자 후보`, `코드형 후보`, `범주형 후보`)와 코드·범주 분포를 보여 주기 위한 결과입니다. 기준은 `develop` `c25af99`(통합 테이블·묶음 집계 반영)입니다.

모두 **표시용 후보**입니다. 추론 타입, 의미 타입(`semantic_type`), DQ 규칙 선택, 격리 결과, 파일별 스키마 JSON(AI 입력), `type_profile_sha256`은 바뀌지 않습니다. 코드 유효성 판정이나 새 DQ 경고·격리는 없습니다.

## 흐름

| 단계 | 하는 일 | 결과 |
| --- | --- | --- |
| 003 Type Inference | 표본 값으로 `URL`·`URI`·식별자 후보 판정 | `file_type_inference.display_type*` |
| 004 Profiling | 기존 지표로 코드·범주 후보 선별, 후보 컬럼만 값별 건수 집계 | `column_profile`의 새 컬럼 5개 |

## 유형 코드와 화면 라벨

| `display_type` | 화면 | 정하는 단계 | 값 분포 |
| --- | --- | --- | --- |
| `URL` | URL | 003 | 없음 |
| `URI` | URI | 003 | 없음 |
| `IDENTIFIER_CANDIDATE` | 식별자 후보 | 003 | 없음 |
| `CODE_CANDIDATE` | 코드형 후보 | 004 | 조건을 통과하면 제공 |
| `CATEGORY_CANDIDATE` | 범주형 후보 | 004 | 조건을 통과하면 제공 |
| NULL | 배지 없음 | | 없음 |

003이 정한 유형이 있으면 004는 그대로 옮깁니다.

## URL·URI·식별자 후보 (003)

- 대상은 추론 타입이 `STRING`인 컬럼입니다. 숫자·날짜·불리언은 판정하지 않습니다.
- 앞뒤 공백을 뺀 값 전체가 패턴과 일치해야 합니다. NULL·공백은 분모에서 뺍니다.
- 링크에 접속하거나 존재 여부를 확인하지 않습니다.

| 유형 | 패턴 | 일치율 | 최소 값 수 (이름 단서 있음 / 없음) |
| --- | --- | --- | --- |
| URL | `http://`, `https://` | 0.9 | 2 / 5 |
| URI | `abfs(s)`, `wasb(s)`, `s3`, `s3a`, `s3n`, `gs`, `hdfs`, `adl(s)`, `ftp(s)`, `sftp`, `file` 의 `://`, `dbfs:/` | 0.9 | 2 / 5 |
| URL·URI 혼합 | 둘을 합쳐 일치율 이상이면 `URI` (`MIXED_LINK_PATTERN`) | 0.9 | 2 / 5 |
| 식별자: UUID | 8-4-4-4-12 16진수 (버전 무관) | 0.95 | 2 / 5 |
| 식별자: 접두어 번호 | 영문 1~10자 + `-` 또는 `_` + 숫자 4~20자리. **접두어·구분자·자릿수가 하나로** 같아야 함 | 0.95 | 3 / 20 |

이름 단서

| 구분 | 영어 단어 | 한글 (부분 일치) |
| --- | --- | --- |
| 링크 | `url`, `uri`, `link`, `href`, `website`, `homepage`, `path` | 링크, 홈페이지, 웹사이트, 경로 |
| 식별자 | `id`, `uid`, `uuid`, `guid`, `no`, `num`, `number`, `key`, `seq`, `identifier` | 번호, 아이디, 식별 |
| 접두어 번호 제외 | `code`, `cd`, `sku`, `type`, `status`, `category`, `grade`, `class`, `flag` | 코드, 유형, 상태, 구분, 분류, 등급 |

- 고유값 비율만으로는 식별자가 되지 않습니다. 일반 숫자·날짜·`A-1`·`AB00001` 같은 값은 패턴이 달라 제외됩니다.
- 접두어 번호는 상품 코드와 모양이 같습니다. 컬럼명이 코드·분류를 가리키면 판정하지 않고(`CODE_LIKE_NAME`), 식별자 이름 단서가 없으면 값 20개 이상이면서 90% 이상이 서로 달라야 합니다.
- 코드 단서가 없는 이름의 상품 코드(예: 컬럼명 `product`에 서로 다른 `PRD-0001` 20개 이상)는 식별자 후보로 표시될 수 있습니다.

### 표본

기존 공유 표본(10%, 최대 1만 행)과 의미 타입 보충 값을 그대로 씁니다. 타입 추론과 의미 타입 판정에 들어가는 값은 바뀌지 않습니다. `STRING` 컬럼의 값이 20개 미만이고 단서(값이 아예 없음, 링크·식별자 이름, 패턴에 맞는 값)가 있으면, 해당 컬럼들을 **한 번의 쿼리**로 앞 500행까지 다시 읽습니다. 500행보다 큰 파일에서 값이 드문 컬럼은 판정되지 않을 수 있습니다.

판정은 표본 기준입니다. **전체 데이터의 형식 검사가 아니며** 이번에는 URL·URI·식별자 형식 검사를 구현하지 않았습니다. 형식 오류 수 `invalid_count`는 NULL입니다. `type_invalid_count`(추론 타입 변환 실패, `STRING`은 0)를 URL 형식 오류 수로 표시하면 안 됩니다.

`file_type_inference` 추가 컬럼: `display_type`, `display_type_reason`, `display_type_valid_count`, `display_type_match_count`, `display_type_rule_version`. 원본 값과 접두어는 저장하지 않습니다.

## 코드·범주형 후보 (004)

기존 지표만 씁니다. `valid_count = total_count - null_count - empty_count`, 고유값은 `distinct_count`입니다. 위에서부터 처음 걸리는 조건이 결과가 됩니다.

| 순서 | 조건 | `value_distribution_status` | `display_type` |
| --- | --- | --- | --- |
| 0 | 추론 행에 `display_type_rule_version`이 없음 | NULL (미판정) | NULL |
| 1 | 003이 `URL`·`URI`·식별자 후보로 판정 | `EXCLUDED_DISPLAY_TYPE` (유효값 0이면 `NO_VALID_VALUES`) | 003 값 |
| 2 | 유효값 0 | `NO_VALID_VALUES` | NULL |
| 3 | `semantic_type` 있음 (상태 무관) | `EXCLUDED_PERSONAL_DATA` | NULL |
| 4 | `semantic_status`가 `NOT_DETECTED`·`NO_DATA`가 아님 (`AMBIGUOUS`, NULL 등) | `EXCLUDED_PRIVACY_UNDETERMINED` | NULL |
| 5 | 제한 컬럼명 (아래) | `EXCLUDED_PERSONAL_DATA` | NULL |
| 6 | 추론 타입이 `STRING`·`INTEGER`·`BOOLEAN`이 아님 | `NOT_CANDIDATE` | NULL |
| 7 | 식별자 이름이거나 수량·날짜 이름 (끝 단어가 분류어·코드면 예외) | `NOT_CANDIDATE` | NULL |
| 8 | `INTEGER`인데 코드·범주 이름 단서가 없음 | `NOT_CANDIDATE` | NULL |
| 9 | 반복 없음 (`distinct_count >= valid_count`) | `NOT_CANDIDATE` | NULL |
| 10 | 아래 크기 기준 미달 | `NOT_CANDIDATE` | NULL |
| 11 | 코드·범주 이름 단서가 없음 | `EXCLUDED_PRIVACY_UNDETERMINED` (값을 읽지 않음) | 후보 |
| 12 | `max_length > 100` | `WITHHELD_VALUE_SCREEN` (값을 읽지 않음) | 후보 |
| 13 | 집계한 상위 값 중 하나라도 값 검사에 걸림 | `WITHHELD_VALUE_SCREEN` | 후보 |
| 14 | 통과 | `PROVIDED` | 후보 |

**값 분포는 컬럼명에 코드·범주 단서가 있는 컬럼만 제공합니다.** 단서가 없는 컬럼은 크기 기준을 통과하면 배지만 표시합니다. 사람 이름처럼 값의 모양으로 알 수 없는 개인정보가 저장되지 않도록 하기 위해서이며, `BOOLEAN`과 앞자리 0 컬럼에도 똑같이 적용합니다.

제외 이유는 `display_type_reason`에 남습니다(`SEMANTIC_TYPE`, `RESTRICTED_NAME`, `IDENTIFIER_NAME`, `MEASURE_OR_DATE_NAME`, `INTEGER_WITHOUT_NAME`, `NO_REPETITION`, `SMALL_WITHOUT_NAME`, `TOO_MANY_VALUES`, `SEMANTIC_NO_DATA` 등).

### 크기 기준

"이름 단서"는 아래 코드·범주 단어입니다. 후보를 고르는 이 크기 기준에서만 `BOOLEAN` 컬럼을 단서가 있는 것으로 봅니다(분포 제공 여부는 위 11번).

| 파일 크기 | 이름 단서 | 고유값 상한 | 고유값 비율 상한 |
| --- | --- | --- | --- |
| 유효값 20 미만 (소량) | 있음 | 10 | 없음 (반복 1건 이상) |
| 유효값 20 미만 (소량) | 없음 | 후보 아님 | |
| 유효값 20 이상 | 있음 | 50 | 0.5 |
| 유효값 20 이상 | 없음 | 20 | 0.2 |

### 코드형과 범주형 구분

| 결과 | 조건 |
| --- | --- |
| 코드형 후보 | 이름에 `code`, `cd`, `status`, `stat`, `type`, `typ`, `flag`, `flg`, `yn` 또는 코드·상태·유형·구분·여부가 있음 (`CODE_NAME`) |
| 코드형 후보 | 그런 이름이 없지만 003의 추론 근거가 `LEADING_ZERO` (`LEADING_ZERO`) |
| 범주형 후보 | 나머지: 범주 이름(`category`, `grade`, `class`, `kind`, `group`, `level`, `gender`, `sex`, `channel`, `region`, `segment`, `method`, `reason`, `priority`, 분류·등급·종류·채널·지역·성별·방식·사유), `BOOLEAN`, 또는 낮은 고유값 수 |

이름 단어는 대소문자 전환(`orderStatus`)과 구분 문자로 나눕니다. `STATUSCD`처럼 붙여 쓴 이름은 단서로 인식하지 못합니다. Salesforce의 끝 `__c`는 무시합니다.

## 개인정보와 노출 제한

### 확인한 기존 정책

저장소에서 확인한 노출 정책은 다음뿐입니다.

- 의미 타입 판정은 `EMAIL`, `PHONE`, `DATE_OF_BIRTH` 세 가지입니다. 이름·주소·주민번호·계좌 등은 판정하지 않습니다.
- 004 노트북 화면은 `min_value`·`max_value`를 감춥니다. 테이블에는 저장됩니다([의미 타입 설계](semantic-type-design.md)의 알려진 한계). **이번에 바꾸지 않았습니다.**
- 판정 근거(`semantic_evidence`)와 오류 메시지에는 원본 값을 넣지 않습니다.
- 컬럼별 노출 제한 목록이나 분류 테이블은 없습니다.

따라서 값을 새로 저장하는 분포에는 아래의 보수적인 규칙을 추가했습니다. 걸리면 값을 저장하지 않습니다.

### 제한 컬럼명

| 구분 | 단어 | 분류어로 끝나면 |
| --- | --- | --- |
| 항상 제외 | 비밀번호·토큰·주민·여권·면허, 종교·질병·진단·장애·건강·혈액·병력·정당·노조·범죄·인종, 급여·연봉·소득 (영어 대응어 포함) | 그래도 제외 |
| 사람·연락·계정·위치·자유 서술 | `name`/`nm`, `address`, `zip`, `card`, `account`, `bank`, `ip`, `gps`, `manager`, `owner`, `agent`, `contact`, `memo`, `comment`, `description`, `text` 등과 이름·성명·주소·우편·카드·계좌·담당·상담사·연락처·메모·비고·내용·설명, `명`으로 끝나는 이름, 의미 타입 이름 단서 | 허용 (`account_status`, `card_type`, `카드유형`) |

- 분류어: `type`, `status`, `flag`, `yn`, `grade`, `category`, `class`, `kind`, 유형·상태·구분·여부·등급·종류·분류.
- `name`/`nm`/`명`은 앞이 상품·코드·상태·유형·분류·브랜드·채널 등이면 사람 이름으로 보지 않습니다(`product_nm`, `productname`, `상품명`). 붙여 쓴 `customername`, `custnm`, `homeaddr`도 제외합니다.
- 보수적인 규칙이라 업무상 범주인 컬럼도 제외될 수 있습니다(예: IT 장애를 뜻하는 `장애유형`, `token_type`).

### 저장할 값 검사

상위 10개 값 중 하나라도 다음에 해당하면 목록 전체를 저장하지 않습니다: 이메일 모양, `://`, UUID, 전화번호 모양, 구분 문자를 포함해 9자리 이상 이어지는 숫자, 100자 초과.

### 남는 위험

코드·범주 이름 단서가 있는 컬럼에 모양으로 알 수 없는 개인정보가 들어 있으면 분포에 저장될 수 있습니다. 예를 들어 `group`, `reason`처럼 단서가 되는 이름의 컬럼에 사람 이름이나 100자 이하의 자유 서술이 반복되는 경우입니다. 분포 값은 `column_profile` 읽기 권한이 있는 모두에게 보이므로 테이블 권한을 함께 확인합니다.

## 분포 집계

- 후보 컬럼만 16개씩 묶어 한 쿼리로 읽습니다. 고유값 집계와 같은 `(컬럼 번호, 값)` 펼치기와 같은 값 표현식을 씁니다. 후보가 없으면 추가 쿼리가 없습니다.
- 고유값 쿼리에 합치지 않은 이유: 후보는 고유값 결과가 나온 뒤에야 정해집니다. 합치려면 개인정보·고유값 많은 컬럼까지 값별 건수를 만들어야 합니다.
- NULL·Empty(U+0020만 제거)는 누락입니다. 그 밖의 값은 원문 그대로 비교합니다(`"x"`와 `"x "`, `"001"`과 `"1"`은 다른 값). 탭·전각 공백만 있는 값은 기존 지표처럼 유효값입니다.
- 순서는 건수 내림차순, 같으면 값의 바이너리(UTF-8) 오름차순입니다.
- 비율 분모는 유효값 수이며 소수점 여섯 자리 반올림입니다. 반올림 때문에 비율의 합은 1과 조금 다를 수 있고, 건수는 `상위 건수 합 + other_count = valid_count`가 항상 성립합니다.
- 집계 결과의 유효값 수나 고유값 수가 앞선 지표와 다르면(실행 중 Bronze 변경) 실패합니다.
- 분포를 포함한 어떤 단계가 실패해도 저장 전에 멈추므로 그 파일의 이전 결과가 남습니다. 저장은 기존대로 파일당 Delta 커밋 1회입니다.

## 저장 형식

| 방식 | 판단 |
| --- | --- |
| `array<struct>` 컬럼 | SQL analytics endpoint는 지원 타입 목록에 없는 Delta 타입의 컬럼을 보여 주지 않습니다([Data types](https://learn.microsoft.com/en-us/fabric/data-warehouse/data-types)) |
| 분포 전용 테이블 (값당 한 행) | SQL 조회는 쉽지만 쓰기 커밋이 하나 늘어 지표와 분포가 따로 갱신될 수 있습니다 |
| **JSON 문자열 컬럼 (선택)** | SQL endpoint에 보이고, 기존 한 행·커밋 1회를 유지합니다 |

같은 문서(2026-06-11 갱신본)에 따르면 Lakehouse의 SQL analytics endpoint에서 Delta `STRING`은 `varchar(8000)`(`Latin1_General_100_BIN2_UTF8`)으로 매핑됩니다. 값 100자·상위 10개 제한으로 JSON은 가장 나쁜 경우에도 8000바이트보다 작습니다(테스트로 확인).

### 추가 컬럼 (`column_profile` 26~30번째, 모두 STRING)

| 컬럼 | 의미 |
| --- | --- |
| `display_type` | 유형 코드. 배지가 없으면 NULL |
| `display_type_reason` | 판정·제외 이유 코드 |
| `display_rule_version` | 판정에 쓴 004 규칙 버전. **NULL이면 미판정** |
| `value_distribution_status` | 위 표의 상태 |
| `value_distribution` | `PROVIDED`일 때만 JSON, 나머지는 NULL |

### NULL·0 구분

| 상황 | `value_distribution_status` | `value_distribution` |
| --- | --- | --- |
| 미판정 (전환 전 행, 003을 다시 돌리지 않은 파일) | NULL | NULL |
| 판정했지만 집계하지 않음 | `NOT_CANDIDATE`, `EXCLUDED_*`, `WITHHELD_VALUE_SCREEN` | NULL |
| 유효값 없음 | `NO_VALID_VALUES` | NULL |
| 집계 결과 0건 (예: 기타 0, 누락 0) | `PROVIDED` | `"other_count":0`, `"missing_count":0` |

## 웹 조회

```sql
SELECT column_position, column_name, inferred_data_type,
       total_count, null_count, empty_count, distinct_count, invalid_count,
       display_type, display_type_reason, value_distribution_status, value_distribution
FROM profiling.column_profile
WHERE batch_id = '<batch_id>' AND file_id = '<file_id>'
ORDER BY column_position;
```

화면 규칙

1. `display_type`을 [라벨](#유형-코드와-화면-라벨)로 바꿔 배지를 표시합니다. NULL이면 배지가 없습니다.
2. `value_distribution_status = 'PROVIDED'`이고 `display_type`이 코드형·범주형 후보인 행만 펼칠 수 있게 합니다. 배지가 코드형·범주형이어도 분포가 없을 수 있습니다.
3. `value_distribution`은 애플리케이션에서 JSON으로 파싱합니다. `value`는 항상 문자열입니다(앞자리 0 유지). 화면에 넣을 때 HTML 이스케이프합니다.
4. `value_distribution_status`가 NULL이면 "미판정", `NO_VALID_VALUES`면 "유효값 없음"으로 표시합니다.

컬럼 한 행의 응답 예시입니다(`value_distribution`은 파싱한 모습, 값은 가상).

```json
{
  "column_position": 3,
  "column_name": "order_status",
  "total_count": 1208,
  "null_count": 5,
  "empty_count": 3,
  "distinct_count": 12,
  "invalid_count": null,
  "display_type": "CODE_CANDIDATE",
  "display_type_reason": "CODE_NAME",
  "value_distribution_status": "PROVIDED",
  "value_distribution": {
    "top_limit": 10,
    "valid_count": 1200,
    "missing_count": 8,
    "distinct_count": 12,
    "top_values": [
      {"value": "OPEN", "count": 640, "ratio": 0.533333},
      {"value": "CLOSED", "count": 300, "ratio": 0.25},
      {"value": "HOLD", "count": 100, "ratio": 0.083333},
      {"value": "RETURNED", "count": 60, "ratio": 0.05},
      {"value": "CANCELED", "count": 40, "ratio": 0.033333},
      {"value": "PENDING", "count": 25, "ratio": 0.020833},
      {"value": "REOPENED", "count": 15, "ratio": 0.0125},
      {"value": "ESCALATED", "count": 10, "ratio": 0.008333},
      {"value": "DRAFT", "count": 4, "ratio": 0.003333},
      {"value": "VOID", "count": 3, "ratio": 0.0025}
    ],
    "other_count": 3,
    "other_distinct_count": 2,
    "other_ratio": 0.0025
  }
}
```

```json
{"column_position": 4, "column_name": "inbound_id", "display_type": "IDENTIFIER_CANDIDATE",
 "value_distribution_status": "EXCLUDED_DISPLAY_TYPE", "value_distribution": null, "invalid_count": null}
```

SQL에서 값 목록을 행으로 펼치려면 다음 형태를 씁니다. **Fabric SQL analytics endpoint에서 실행해 확인하지는 못했습니다.**

```sql
SELECT p.column_position, v.[value], v.[count], v.ratio
FROM profiling.column_profile AS p
CROSS APPLY OPENJSON(p.value_distribution, '$.top_values')
     WITH ([value] varchar(400) '$.value', [count] bigint '$.count', ratio float '$.ratio') AS v
WHERE p.batch_id = '<batch_id>' AND p.file_id = '<file_id>'
  AND p.value_distribution_status = 'PROVIDED';
```

## 스키마 전환

SQL은 [`sql/profiling_add_display_distribution.sql`](sql/profiling_add_display_distribution.sql)입니다. [통합 전환](profiling-unified-table-migration.md)(25컬럼)이 끝난 환경이 전제입니다. `column_profile`이 없는 새 환경은 첫 실행이 30컬럼 테이블을 만듭니다. `file_type_inference`의 새 컬럼 5개는 003이 첫 저장 때 `ALTER TABLE`로 추가합니다.

`DESCRIBE HISTORY`와 Step 1(`ALTER TABLE`)은 `LH_MAPS_META`를 연결한 노트북의 `%%sql` 셀에서 실행합니다. SQL analytics endpoint에서는 실행할 수 없습니다. Step 0·2의 `SELECT`는 양쪽에서 실행할 수 있고, endpoint에서는 메타데이터가 동기화돼야 새 컬럼이 보입니다.

| 순서 | 작업 | 중간에 멈추면 |
| --- | --- | --- |
| 1 | 003·004를 호출하는 파이프라인과 수동 실행을 멈춘다 | 변경 없음 |
| 2 | `file_type_inference`와 `column_profile`의 현재 버전 기록 (SQL Step 0, `DESCRIBE HISTORY`) | 변경 없음 |
| 3 | SQL Step 1: 컬럼 5개 추가 (일회성) | 아래 되돌리기 |
| 4 | SQL Step 2: 행·범위 수 유지, 판정된 행 0 확인 | 원인 확인 전에는 진행하지 않는다 |
| 5 | 워크스페이스 Git 업데이트로 003·004 노트북(개발·배포 4개)과 Resources 반영 | 아래 되돌리기 |
| 6 | 파일 1개에 003 → 004 실행, [`WS_MAPS_DEV` 검증](#ws_maps_dev-검증-목록) | 아래 되돌리기 |
| 7 | SQL endpoint 메타데이터 동기화 후 웹 조회 확인 | 실행을 재개하지 않는다 |
| 8 | 실행 재개 | |

- 기존 행은 지우거나 다시 쓰지 않습니다. 새 컬럼은 NULL(미판정)이며, 값을 채우려면 그 파일의 003과 004를 다시 실행합니다.
- 3과 5 사이에 이전 004가 실행되면 스키마 검증에서 실패하고 저장하지 않습니다. 새 004를 3보다 먼저 실행해도 쓰기 전에 실패합니다.
- 003만 다시 실행하지 않고 004를 실행하면 해당 파일의 표시 컬럼은 NULL입니다.

### 되돌리기

1. 실행을 멈춘다.
2. `RESTORE TABLE LH_MAPS_META__profiling.column_profile TO VERSION AS OF <2에서 기록한 버전>` — **전환 이후 저장한 결과는 사라지므로** 담당자 승인 뒤 실행하고 해당 파일을 다시 프로파일링한다.
3. 003·004 노트북을 이전 커밋으로 되돌린다.
4. `file_type_inference`의 추가 컬럼은 남는다. 이전 003의 `MERGE ... UPDATE SET *`는 원본에 없는 대상 컬럼이 있으면 기존 키 갱신에서 실패할 수 있다(확인하지 못함). 실패하면 이 테이블도 2의 버전으로 `RESTORE`한다.

## 테스트

```bash
python -m unittest tests/test_profiling_display_types.py
```

로컬 단위 테스트는 Delta 저장, SQL analytics endpoint, Fabric 노트북 실행을 대신하지 않습니다.

## 성능 (로컬)

비교 대상은 `develop` `c25af99`의 004 코드와 변경 코드입니다. 시간 단위는 초, 3회 중앙값(괄호는 최소~최대)입니다.

| 입력 (행 × 컬럼, 후보 컬럼) | 변경 전 전체 | 변경 후 전체 | 추가된 분포 집계 | 분포 쿼리 수 |
| --- | --- | --- | --- | --- |
| narrow (20만 × 8, 3) | 7.3 (6.3~11.2) | 9.3 (6.0~13.1) | 1.9 (0.9~2.0) | 1 |
| 후보 적음 (4만 × 120, 4) | 36.2 (30.3~63.1) | 42.7 (42.3~52.7) | 1.0 (0.8~1.5) | 1 |
| 후보 많음 (4만 × 120, 80) | 22.9 (21.5~23.8) | 28.8 (25.9~33.9) | 6.2 (5.0~6.3) | 5 |

- 분포 외의 통계·고유값 코드는 바뀌지 않았는데도 고유값 시간이 실행마다 13.6~42.6초로 흔들렸습니다(후보 적음). 전체 시간의 전후 차이 중 분포 시간을 넘는 부분은 편차로 봅니다. 후보 적음의 증가는 분포 집계 약 1초로 해석하는 것이 맞습니다.
- 후보 많음은 분포 집계만큼(약 5~6초, 20% 안팎) 늘었습니다.
- 세 입력 모두 기존 25개 컬럼 중 `profiled_at`을 뺀 값의 차이는 0건입니다.

후보 80컬럼의 분포 집계를 쿼리당 컬럼 수만 바꿔 쟀습니다.

| 쿼리당 컬럼 | 1 | 16 (적용) | 40 | 80 |
| --- | --- | --- | --- | --- |
| 시간 (초) | 38.1 / 51.9 | 5.4 / 5.1 / 9.0 | 5.4 / 4.2 / 8.8 | 4.3 / 3.9 / 5.0 |

컬럼별 실행(1)은 묶음 실행보다 7배 이상 느립니다. 16과 80의 차이는 편차에 가까워 고유값 집계와 같은 16을 유지했습니다.

측정 환경과 한계

- Windows 11, i7-1165G7, PySpark 4.3.0 `local[4]`, driver 2g, shuffle partitions 200. 변경 전후를 한 Spark 세션에서 번갈아 실행했습니다.
- **같은 PC에서 다른 Spark 작업이 함께 돌고 있었습니다.** 절대값은 참고용입니다.
- 입력은 합성 **CSV**입니다(Delta·parquet 아님). 읽기 비용이 Fabric과 다릅니다.
- Delta 저장과 META 조회는 대체했고, 저장 전 결합·검증까지만 실행했습니다. **저장 시간은 측정하지 못했습니다.** 003의 추가 쿼리 시간도 재지 않았습니다.
- 루프백 소켓 오류가 난 실행(총 3회 재시도)은 값에서 뺐습니다.
- Fabric 측정이 아닙니다. 아래 목록에서 확인합니다.

## `WS_MAPS_DEV` 검증 목록

- [ ] SQL Step 0~2: 컬럼 추가 전후 행·범위 수와 기존 값 유지
- [ ] 003 첫 실행이 `file_type_inference`에 컬럼 5개를 추가하고 기존 행이 NULL로 남음
- [ ] 같은 파일의 003 결과에서 기존 필드와 파일 스키마 JSON이 이전과 같음 (`inferred_at` 제외)
- [ ] 같은 파일의 004 결과에서 기존 25개 컬럼이 전환 전과 같음 (`profiled_at` 제외, [비교 방법](profiling-batch-aggregation.md#fabric-검증))
- [ ] 같은 파일의 Technical DQ `dq_run_id`, 후보·격리 건수가 전환 전과 같음
- [ ] 실행 1회에 `column_profile` 쓰기 커밋 1회, 다른 파일 행 변화 없음
- [ ] 분포 실패 주입 시 새 커밋 없음. 노트북에서 `profiling_runner.count_values`를 예외를 내는 함수로 바꾼 뒤 `run_profiling` 실행, 후 원복
- [ ] SQL analytics endpoint에 새 컬럼 5개가 보이고 한글 JSON이 잘리지 않음
- [ ] 웹 조회 SQL과 `OPENJSON` 예시 실행
- [ ] 실제 파일의 `PROVIDED` 컬럼을 사람이 훑어 개인정보가 없는지, 과도하게 제외된 컬럼이 없는지 확인
- [ ] 후보가 적은 파일·많은 파일에서 변경 전후 `Profiling timing:`과 셀 전체 시간 각 3회
- [ ] 되돌리기 4번의 이전 003 `MERGE` 동작
