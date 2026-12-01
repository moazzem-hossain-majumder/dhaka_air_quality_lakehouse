FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/lake && chown airflow /opt/lake
USER airflow

COPY requirements.txt requirements_cloud.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ARG INSTALL_CLOUD=false
RUN if [ "$INSTALL_CLOUD" = "true" ]; then pip install --no-cache-dir -r /tmp/requirements_cloud.txt; fi

COPY --chown=airflow src /opt/airflow/src
COPY --chown=airflow sql /opt/airflow/sql
COPY --chown=airflow cloud /opt/airflow/cloud
ENV PYTHONPATH=/opt/airflow/src SQL_DIR=/opt/airflow/sql LAKE_URI=/opt/lake
