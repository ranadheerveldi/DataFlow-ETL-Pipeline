# DataFlow ETL Pipeline - Custom Apache Airflow 2.9.3 + Python 3.11 + OpenJDK 17 + PySpark 3.5.3
FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Resolve architecture-safe JAVA_HOME symlink for OpenJDK 17
RUN ln -sfn "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/java-17-current
ENV JAVA_HOME=/usr/lib/jvm/java-17-current
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

COPY requirements-airflow.txt /requirements-airflow.txt

# 1. Install Airflow-constraint-compatible dependencies (preserving SQLAlchemy 1.4.x)
RUN pip install --no-cache-dir \
    -r /requirements-airflow.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"

# 2. Install PySpark 3.5.3 (uses constraint-matched py4j==0.10.9.7 without touching Airflow deps)
RUN pip install --no-cache-dir pyspark==3.5.3

COPY --chown=airflow:root docker/export_db_uris.sh /opt/airflow/export_db_uris.sh
COPY --chown=airflow:root docker/airflow_entrypoint.sh /opt/airflow/airflow_entrypoint.sh
RUN sed -i 's/\r$//' /opt/airflow/export_db_uris.sh /opt/airflow/airflow_entrypoint.sh \
    && chmod +x /opt/airflow/export_db_uris.sh /opt/airflow/airflow_entrypoint.sh

ENV PYTHONPATH=/opt/airflow/dataflow
ENV PYSPARK_PYTHON=/usr/local/bin/python
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python

WORKDIR /opt/airflow/dataflow
ENTRYPOINT ["/opt/airflow/airflow_entrypoint.sh"]
