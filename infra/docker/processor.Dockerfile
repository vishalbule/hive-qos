# Single image hosts the FastAPI ingest service AND the PySpark jobs.
# Build context is the repo root so the processor/ folder name is preserved.
FROM python:3.11-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Install Java 17 (PySpark needs JVM) and a few system tools.
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        curl \
        ca-certificates \
        procps \
        libsnappy-dev \
        g++ \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"

WORKDIR /app

# Copy the package folder with its name intact so setuptools can find "processor*"
COPY processor/ /app/processor/

# Install — pyproject.toml is now at /app/processor/pyproject.toml
RUN pip install --upgrade pip \
    && pip install -e /app/processor \
    && pip install python-snappy  

# Pre-fetch Spark JARs to avoid first-run Maven download stalls.
RUN python -c "from pyspark.sql import SparkSession; \
    SparkSession.builder.appName('warmup') \
    .config('spark.jars.packages', \
        'io.delta:delta-spark_2.12:3.2.0,' \
        'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1') \
    .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension') \
    .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog') \
    .getOrCreate().stop()" || true

EXPOSE 8000

# Default command is overridden per service in docker-compose.yml.
CMD ["python", "-c", "print('override CMD via docker compose')"]
