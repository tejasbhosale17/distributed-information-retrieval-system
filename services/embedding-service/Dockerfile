FROM python:3.11.9-slim@sha256:8fb099199b9f2d70342674bd9dbccd3ed03a258f26bbd1d556822c6dfc60c317

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HF_HOME=/models

WORKDIR /app
RUN mkdir -p /models && chown 10001:10001 /models

COPY services/embedding-service/pyproject.toml ./pyproject.toml
COPY services/embedding-service/requirements.lock ./requirements.lock
COPY services/embedding-service/src ./src

RUN pip install --no-cache-dir --extra-index-url https://download.pytorch.org/whl/cpu -r requirements.lock \
    && pip install --no-cache-dir --no-deps . \
    && pip check

USER 10001:10001

EXPOSE 8081

CMD ["uvicorn", "embedding_service.api:app", "--host", "0.0.0.0", "--port", "8081"]
