# One image for every service (init, producer, Spark streaming job, dashboard).
# Not yet built or tested.
FROM python:3.12-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 RT_DATA_DIR=/app/data

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY sql ./sql
RUN pip install ".[spark]"

# Warm Spark's Ivy cache with the Kafka connector at BUILD time so running containers don't need Maven Central.
# Fails the build loudly if Maven is unreachable - better than failing at 2am at runtime.
RUN python -c "from rtpipeline.spark_stream import build_spark; s = build_spark(kafka=True); s.range(1).count()"

VOLUME /app/data
ENTRYPOINT ["rtp"]
CMD ["--help"]
