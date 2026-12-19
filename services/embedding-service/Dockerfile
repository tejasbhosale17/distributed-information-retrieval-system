FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HF_HOME=/models

WORKDIR /app
RUN mkdir -p /models && chown 10001:10001 /models

COPY services/embedding-service/pyproject.toml ./pyproject.toml
COPY services/embedding-service/src ./src

RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu "torch==2.5.1+cpu" \
    && pip install --no-cache-dir .

USER 10001:10001

EXPOSE 8081

CMD ["uvicorn", "embedding_service.api:app", "--host", "0.0.0.0", "--port", "8081"]
