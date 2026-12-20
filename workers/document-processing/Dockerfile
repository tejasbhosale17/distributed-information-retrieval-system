FROM python:3.11.9-slim@sha256:8fb099199b9f2d70342674bd9dbccd3ed03a258f26bbd1d556822c6dfc60c317

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY workers/document-processing/pyproject.toml ./pyproject.toml
COPY workers/document-processing/requirements.lock ./requirements.lock
COPY workers/document-processing/src ./src

RUN pip install --no-cache-dir -r requirements.lock \
    && pip install --no-cache-dir --no-deps . \
    && pip check

USER 10001:10001

ENTRYPOINT ["python", "-m", "document_worker"]
