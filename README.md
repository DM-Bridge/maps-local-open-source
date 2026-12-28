<h1 align="center">MAPS</h1>

<p align="center">
  <img alt="React" src="https://img.shields.io/badge/React-087EA4?style=for-the-badge&amp;logo=react&amp;logoColor=white">
  <img alt="TypeScript" src="https://img.shields.io/badge/TypeScript-3178C6?style=for-the-badge&amp;logo=typescript&amp;logoColor=white">
  <img alt=".NET" src="https://img.shields.io/badge/.NET-512BD4?style=for-the-badge&amp;logo=dotnet&amp;logoColor=white">
  <img alt="Python" src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&amp;logo=python&amp;logoColor=white">
  <img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&amp;logo=apachespark&amp;logoColor=white">
  <img alt="Delta Lake" src="https://img.shields.io/badge/Delta%20Lake-0084A8?style=for-the-badge">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&amp;logo=docker&amp;logoColor=white">
</p>

<p align="center">
  <strong>AI-assisted data standardization and migration platform</strong>
</p>

<p align="center">
  서로 다른 데이터의 구조를 이해하고, 품질을 검증하며, 하나의 표준으로 연결합니다.
</p>

<p align="center">
  <a href="#주요-기능">주요 기능</a> ·
  <a href="#데이터-처리-흐름">데이터 처리 흐름</a> ·
  <a href="#시작하기">시작하기</a> ·
  <a href="#아키텍처">아키텍처</a>
</p>

---

## 개요

MAPS는 이기종 데이터의 분석, 품질 검증, 표준화, 스키마 매핑 및 마이그레이션을 하나의 작업 흐름으로 연결하는 AI 기반 데이터 처리 플랫폼입니다.

서로 다른 컬럼명, 자료형, 데이터 구조를 가진 원본을 수집하고, 프로파일링 및 데이터 품질 검사(Data Quality)를 통해 문제를 식별합니다. AI를 활용한 타깃 스키마 설계와 컬럼 매핑 추천을 제공하며, 사용자가 확인한 설계를 기준으로 데이터를 변환하고 적재하는 과정을 지원합니다.

단순히 데이터를 이동하는 데 그치지 않고, **이관하기 전에 데이터를 이해하고, 이관할 기준을 정의하며, 이관 결과까지 확인하는 것**을 목표로 합니다.

> 현재 저장소는 로컬 실행형 개발 버전입니다. 공개 배포·라이선스 및 운영 환경에 대한 검증은 별도로 필요합니다.

## 주요 기능

| 기능 | 설명 |
| --- | --- |
| **데이터 등록 및 수집** | 원본 파일을 등록하고 데이터 처리 작업을 시작합니다. |
| **데이터 프로파일링** | 원본 스키마, 컬럼 특성 및 자료형 추론 결과를 분석합니다. |
| **데이터 품질 검사(DQ)** | 품질 규칙을 위반하는 데이터를 식별하고, 검토 및 격리하는 작업을 지원합니다. |
| **데이터 정제 및 준비** | 품질 검사와 사용자 검토를 거친 데이터를 Silver 영역으로 준비합니다. |
| **AI 타깃 스키마 설계** | 원본 메타데이터 및 표준 용어 등 참조 정보를 바탕으로 타깃 구조를 설계하도록 지원합니다. |
| **AI 컬럼 매핑** | Source–Target 컬럼 관계와 매핑 후보를 추천하고, 사용자가 이를 검토·확정할 수 있도록 지원합니다. |
| **매핑 실행 및 변환** | 확정한 매핑을 바탕으로 컬럼 값과 자료형을 변환하고 결과를 검토합니다. |
| **Gold 적재 및 내보내기** | 검증한 데이터를 최종 결과 영역에 적재하고 후속 작업에 활용합니다. |
| **작업 이력** | 단계별 처리 상태와 검토·결정 이력을 확인합니다. |

## Why MAPS?

### Understand before migrating

원본을 곧바로 타깃에 이관하지 않습니다. 데이터의 구조와 품질 상태를 파악하고, 어떤 자료형과 매핑 규칙을 적용할지 검토할 수 있도록 분석 영역을 제공합니다.

### AI-assisted, human-approved

AI는 타깃 설계와 컬럼 매핑 후보를 제안하는 역할을 수행합니다. 추천 결과를 자동으로 정답으로 간주하지 않으며, 실제 적용 여부는 담당자가 확인하고 확정할 수 있도록 구성합니다.

### Traceable data quality

품질 문제를 단순히 삭제하기보다 오류 데이터를 구분하고, 검토할 수 있는 흐름을 제공합니다. 원본, 처리 결과, 최종 적재 데이터를 단계별로 관리하는 구조를 지향합니다.

### Local deployment

Docker Compose를 이용해 로컬 환경에 웹 인터페이스, API 서버, 데이터 처리 엔진 등을 구성할 수 있습니다. 단, 외부 AI 제공자를 선택하면 별도의 네트워크 연결 및 인증 설정이 필요하며 완전한 오프라인 실행을 보장하지 않습니다.

## 데이터 처리 흐름

```mermaid
flowchart TD
    S["Source Data"] --> B["Bronze · 원본 적재"]
    B --> P["Profiling · 데이터 구조 분석"]
    P --> Q["Data Quality · 품질 검사"]
    Q --> R{"검토 및 처리 결정"}
    R --> I["격리 데이터"]
    R --> SL["Silver · 준비된 데이터"]
    SL --> T["AI Target Design"]
    T --> M["AI Column Mapping"]
    M --> A["사용자 검토 및 확정"]
    A --> E["Mapping Execution · 변환"]
    E --> V{"최종 결과 검증"}
    V --> G["Gold · 최종 적재"]
    V --> X["오류 결과 검토"]
    G --> O["Export / Downstream"]
```

| 계층 | 역할 |
| --- | --- |
| Bronze | 원본 데이터를 수집하고 후속 처리의 입력으로 관리 |
| Silver | 프로파일링, DQ 검사와 검토를 거친 데이터 준비 |
| Gold | 확정된 타깃 구조와 매핑에 따라 처리한 최종 데이터 관리 |

## 사용 예시

서로 다른 시스템의 데이터를 공통 스키마로 이관한다고 가정합니다.

| Source A | Source B | Target 후보 |
| --- | --- | --- |
| cust_no | customer_id | customer_id |
| created_dt | registered_at | registration_date |
| total_amt | amount_total | total_amount |

컬럼명의 유사성만으로 매핑을 확정하지 않습니다. 값의 자료형과 형식, 표준 용어, 업무 의미를 함께 검토하고, 필요한 변환 기준을 결정합니다.

예를 들어 `"000128"`은 일반 숫자가 아닌 식별자일 수 있으며, `"2026/01/15"`와 `"2026-01-15"`는 하나의 날짜 표현으로 표준화할 수 있습니다. 사용자는 해당 변환의 적합성을 검토한 뒤 매핑을 확정합니다.

위 표는 제품 활용 방식을 설명하기 위해 작성한 합성 예시이며 실제 실행 결과 또는 AI 추천 정확도 측정값이 아닙니다.

## 시작하기

### 요구 사항

- Git 및 저장소 접근 권한
- Docker와 Docker Compose
- 컨테이너 이미지 및 필요한 패키지를 다운로드할 수 있는 네트워크
- 실행 서비스에 충분한 CPU, 메모리 및 디스크 공간
- AI 기능을 사용할 경우 선택한 제공자에 맞는 별도 설정

### 1. 저장소 받기

Windows PowerShell 5.1 기준입니다. 저장소를 내려받을 디렉터리에서 실행합니다.

```powershell
git clone https://github.com/DM-Bridge/maps-local-open-source.git
if ($LASTEXITCODE -ne 0) { throw "Failed to clone the repository." }

Set-Location -LiteralPath ".\maps-local-open-source" -ErrorAction Stop
```

### 2. 환경 설정

저장소 루트에서 환경 설정 파일을 준비합니다. 이미 존재하는 파일은 덮어쓰지 않습니다.

```powershell
if (-not (Test-Path -LiteralPath ".env")) {
    Copy-Item -LiteralPath ".env.example" -Destination ".env" -ErrorAction Stop
}
```

`.env` 파일에서 데이터베이스 비밀번호, 서명 키, 인증 설정 등을 실행 환경에 맞게 지정합니다. 예시값을 운영 환경에 그대로 사용하지 않으며, 실제 인증정보가 포함된 파일은 버전 관리에 추가하지 않습니다.

개발용 인증 설정은 로컬 개발 목적으로만 사용하고 외부에 서비스를 노출하지 않습니다.

### 3. 실행

```powershell
docker compose config --quiet
if ($LASTEXITCODE -ne 0) { throw "Invalid Docker Compose configuration." }

docker compose up -d --build
if ($LASTEXITCODE -ne 0) { throw "Failed to start MAPS." }

docker compose ps
if ($LASTEXITCODE -ne 0) { throw "Failed to check service status." }
```

서비스가 정상적으로 시작되면 브라우저에서 다음 주소에 접속합니다.

- 웹 인터페이스: [http://localhost:5173](http://localhost:5173)
- API 서버: [http://localhost:5080](http://localhost:5080)

웹 접속 여부와 각 데이터 처리 단계의 준비 상태는 실행 환경에서 확인해야 합니다.

### 4. AI 기능 설정

AI 기능은 기본 데이터 처리 서비스와 별도로 선택한 제공자의 설정이 필요합니다.

- **OpenAI**: 외부 호출을 허용하고 사용자가 발급받은 API 키, 모델, 호출 한도 및 데이터 전송 조건을 설정해야 합니다. 기본 설정에서는 외부 OpenAI 호출이 비활성화되어 있습니다.
- **Ollama**: 로컬 모델 서비스와 모델 준비가 필요합니다. 저장소의 Compose에는 별도 실행 프로필이 정의되어 있습니다.

AI 검색 서비스와 외부 데이터베이스 내보내기 등 선택 서비스는 사용 목적에 따라 별도로 구성해야 합니다. 외부 AI 호출에는 비용 또는 데이터 전송이 발생할 수 있습니다.

### 5. 종료

```powershell
docker compose down
if ($LASTEXITCODE -ne 0) { throw "Failed to stop MAPS." }
```

위 명령은 컨테이너를 종료하는 기본 명령이며 데이터 볼륨을 삭제하는 옵션은 포함하지 않습니다.

## 아키텍처

```mermaid
flowchart TB
    U["Web Browser"] --> W["React / TypeScript"]
    W --> API["ASP.NET Core API"]
    API --> DB["SQL Server · 작업 메타데이터"]
    API --> WORKER["Python Worker"]
    WORKER --> SP["Apache Spark"]
    SP --> DL["Delta Lake · Bronze / Silver / Gold"]
    WORKER --> PG["PostgreSQL · 메타스토어 / 선택적 내보내기"]
    API --> AI["AI 추천 기능"]
    AI -.-> SEARCH["AI Search · 선택 서비스"]
    SEARCH -.-> VDB["PostgreSQL + pgvector"]
    AI -.-> MODEL["OpenAI 또는 Ollama"]
```

AI 추천과 확정된 매핑을 실행하는 처리 엔진은 역할이 구분됩니다. 데이터 처리 작업은 Spark와 Delta Lake를 기반으로 구성되며, 웹 UI와 API를 통해 진행 단계와 결과를 확인합니다.

### Technology stack

| 영역 | 기술 |
| --- | --- |
| Frontend | React, TypeScript, Vite |
| Backend | ASP.NET Core / .NET 10, Entity Framework Core |
| Data Processing | Python 3.11, PySpark, Delta Lake |
| Database & Metadata | SQL Server, PostgreSQL |
| AI & Retrieval | OpenAI, Ollama, pgvector (설정 기반) |
| Deployment | Docker Compose |

## 프로젝트 구조

```text
maps-local-open-source/
├── frontend/          # Web UI
├── backend/           # API and application services
├── worker/            # Spark-based data processing
├── ai-search/         # Semantic retrieval service
├── docker-compose.yml # Local deployment configuration
└── .env.example       # Environment configuration template
```

## 활용 분야

- 여러 시스템의 데이터를 공통 구조로 통합하는 업무
- 기존 시스템에서 신규 시스템으로의 데이터 이관
- 데이터 웨어하우스 및 데이터 레이크 적재 준비
- 표준 용어와 컬럼 매핑 기준의 검토
- 반복되는 품질 문제와 이관 결과의 추적

## 개발 상태 및 제한 사항

현재 버전은 데이터 마이그레이션 워크플로를 구현한 개발 버전입니다. 모든 데이터 형식, 데이터베이스 및 업무 유형에 대한 범용 호환성은 보장하지 않습니다.

AI 추천 결과는 검토가 필요하며, 정확성과 처리 성능은 데이터 특성, 모델 및 실행 환경에 따라 달라질 수 있습니다. 운영 환경에 적용하기 전 대상 데이터에 대한 품질 검증, 매핑 검토, 성능 테스트 및 보안 설정을 확인해야 합니다.

## 라이선스

배포 라이선스는 별도로 확정하고 명시해야 합니다. 저장소 이름에 Open Source가 포함되어 있다는 사실만으로 소스의 재배포 및 상업적 이용 권한이 부여되는 것은 아닙니다.

---

<p align="center">
  <strong>Understand. Standardize. Migrate.</strong>
</p>
