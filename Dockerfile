# Container image for Google Cloud Run.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

# Cloud Run sets $PORT. One process with threads keeps database connections low.
CMD exec gunicorn --bind :$PORT --workers 1 --threads 8 --timeout 0 app:app
