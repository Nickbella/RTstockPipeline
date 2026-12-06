FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Ho_Chi_Minh

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY collector/ ./collector/
COPY consumer/ ./consumer/
COPY rdbms/ ./rdbms/
COPY utils/ ./utils/
COPY config/ ./config/

RUN useradd -m appuser && mkdir -p data && chown appuser:appuser data
USER appuser

CMD ["python", "-u", "-m", "collector.ingestion", "--until", "15:05"]