FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
COPY ai-search/requirements.txt .
RUN pip install torch==2.8.0 --index-url https://download.pytorch.org/whl/cpu \
    && pip install -r requirements.txt
COPY ai-search/main.py ai-search/schema.sql ai-search/PublicWords.json.gz ./
COPY backend/src/Maps.Api/Integrations/PublicTerms.json.gz ./
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8091", "--no-access-log"]
