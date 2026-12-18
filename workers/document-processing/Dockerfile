FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY workers/document-processing/pyproject.toml ./pyproject.toml
COPY workers/document-processing/src ./src

RUN pip install --no-cache-dir .

USER 10001:10001

ENTRYPOINT ["python", "-m", "document_worker"]
