FROM python:3.12.11-slim-bookworm
RUN apt-get update \
 && apt-get install -y --no-install-recommends bash openjdk-17-jre-headless procps ca-certificates \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/telecom
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt && python -m pip check
COPY src ./src
COPY dags ./dags
COPY scripts ./scripts
COPY data/source ./data/source
RUN mkdir -p /opt/airflow/logs /opt/telecom/data/raw /opt/telecom/reports/team
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/opt/telecom AIRFLOW_HOME=/opt/airflow \
    SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python
CMD ["python","-m","src.pipeline","demo"]
