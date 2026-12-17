# Runs the pipeline with Spark + Delta Lake in a container (easiest option on Windows).
#   docker build -t telecom-lakehouse .
#   docker run --rm -v "${PWD}/output:/app/output" telecom-lakehouse
FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -r requirements.txt && pip install --no-cache-dir -e .
COPY . .

ENV LAKEHOUSE_ROOT=/app/output/lakehouse \
    LANDING_ROOT=/app/output/landing

ENTRYPOINT ["python", "-m", "telecom_lakehouse.pipeline"]
CMD ["demo", "--days", "3"]
