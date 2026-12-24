# 2026-12-10(목) [Spark 기준선 테스트를 Python 3.11 + JDK 17 환경에서 재현하려고] 파일 추가
# 2026-12-11(금) [웹 백엔드가 호출하는 worker 서버를 이미지로 실행하려고] 서버와 노트북 실행기 복사, 시작 명령 추가
# 2026-12-24(목) [Gold 테이블을 대상 PostgreSQL로 쓰려고] psycopg 설치와 export_db_runner.py 복사 추가
# 2026-12-21(월) [Gold 적재 실행기를 이미지에 넣으려고] gold_runner.py 복사 추가
# 2026-12-10(목) [Spark가 PostgreSQL 메타스토어에 연결하도록] JDBC 드라이버 추가
FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3 delta-spark==3.3.2 pytest openpyxl "psycopg[binary]==3.3.11"

ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /usr/local/lib/python3.11/site-packages/pyspark/jars/

ENV SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_LOCAL_HOSTNAME=localhost \
    PYTHONUTF8=1 \
    LANG=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1

RUN python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; b = SparkSession.builder.master('local[1]').config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension').config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'); s = configure_spark_with_delta_pip(b).getOrCreate(); print(s.range(3).count()); s.stop()"

WORKDIR /work

COPY server.py notebook_runner.py mapping_runner.py gold_runner.py export_db_runner.py /app/worker/

WORKDIR /app/worker
EXPOSE 8090
CMD ["python", "server.py"]
