# ============================================================
# BASE IMAGE
# ============================================================

FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12

# ============================================================
# JAVA INSTALLATION
# ============================================================

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
        curl \
        procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ============================================================
# PYTHON DEPENDENCIES
# ============================================================

USER airflow

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir \
    -r /tmp/requirements.txt \
    --constraint \
    "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && pip check
# ============================================================
# ENVIRONMENT
# ============================================================

ENV PYTHONUNBUFFERED=1

ENV PYSPARK_PYTHON=python3

WORKDIR /opt/airflow