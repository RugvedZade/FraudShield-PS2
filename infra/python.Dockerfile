FROM python:3.11.14-slim-bookworm AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && pip check
COPY common/ common/
COPY infra/*.py infra/
ENV PYTHONPATH=/app
USER 65532:65532

FROM base AS api
USER root
COPY infra/dependencies/api.txt /tmp/deps.txt
RUN pip install --no-cache-dir -r /tmp/deps.txt && pip check
COPY api/ api/
USER 65532:65532
CMD ["python", "-m", "uvicorn", "api.app:app", "--host", "0.0.0.0", "--port", "8000"]

FROM base AS reference
USER root
COPY infra/dependencies/reference.txt /tmp/deps.txt
RUN pip install --no-cache-dir -r /tmp/deps.txt && pip check
USER 65532:65532


FROM base AS ml
USER root
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY infra/dependencies/ml.txt /tmp/deps.txt
RUN pip install --no-cache-dir -r /tmp/deps.txt && pip check
USER 65532:65532

FROM ml AS application
USER root
COPY infra/dependencies/api.txt /tmp/api.txt
RUN pip install --no-cache-dir -r /tmp/api.txt h3==4.2.2 websockets==14.2 pytest==8.3.5 && pip check && mkdir /state && chown 65532:65532 /state
WORKDIR /code
USER 65532:65532
