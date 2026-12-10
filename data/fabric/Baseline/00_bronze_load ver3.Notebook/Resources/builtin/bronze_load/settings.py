# Project
PROJECT_NAME = "maps"

# Fabric Lakehouse
LAKEHOUSE_NAME = "LH_MAPS_Bronze"

# 원본 파일이 있는 Lakehouse 경로
LANDING_BASE_PATH = "Files/landing"

# 브론즈 테이블명 규칙: bronze_file_{file_id}
BRONZE_TABLE_PREFIX = "bronze_"

# 이후 데이터 품질·프로파일링 결과 저장 경로
DQ_OUTPUT_BASE_PATH = "Files/dq"
PROFILING_OUTPUT_BASE_PATH = "Files/profiling"
