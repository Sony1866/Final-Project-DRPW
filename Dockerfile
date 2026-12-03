# Airflow image with the pipeline dependencies baked in (reproducible deployment)
ARG AIRFLOW_VERSION=2.10.2
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION=2.10.2
ARG PYTHON_VERSION=3.12
COPY requirements.txt /tmp/requirements.txt
# Airflow's constraint file keeps Airflow's own dependencies on tested versions
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

ENV PYTHONPATH=/opt/project \
    DATA_DIR=/opt/project/data \
    REPORTS_DIR=/opt/project/reports \
    PIPELINE_LOG_DIR=/opt/project/logs
WORKDIR /opt/project
COPY --chown=airflow:root src ./src
COPY --chown=airflow:root dags ./dags
COPY --chown=airflow:root sql ./sql
COPY --chown=airflow:root config ./config
COPY --chown=airflow:root scripts ./scripts
COPY --chown=airflow:root data/sample ./data/sample
