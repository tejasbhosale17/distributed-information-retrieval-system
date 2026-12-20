FROM python:3.11.9-slim@sha256:8fb099199b9f2d70342674bd9dbccd3ed03a258f26bbd1d556822c6dfc60c317

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app
COPY ai/rag-service/pyproject.toml ./pyproject.toml
COPY ai/rag-service/requirements.lock ./requirements.lock
COPY ai/rag-service/src ./src
RUN pip install --no-cache-dir -r requirements.lock \
    && pip install --no-cache-dir --no-deps . \
    && pip check
USER 10001:10001
EXPOSE 8082
CMD ["uvicorn", "rag_service.api:app", "--host", "0.0.0.0", "--port", "8082", "--no-access-log"]
