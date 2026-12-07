FROM python:3.13-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl git libgssapi-krb5-2 libkrb5-3 libltdl7 openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ARG PYSPARK_VERSION=4.0.5
ARG DELTA_VERSION=4.0.1
ARG MSSQL_JDBC_VERSION=12.10.2.jre11
ARG POSTGRES_JDBC_VERSION=42.7.15
RUN mkdir -p /opt/fabric-dev/jars \
    && curl -fSsL --retry 3 "https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.13/${DELTA_VERSION}/delta-spark_2.13-${DELTA_VERSION}.jar" -o /opt/fabric-dev/jars/delta-spark.jar \
    && curl -fSsL --retry 3 "https://repo.maven.apache.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" -o /opt/fabric-dev/jars/delta-storage.jar \
    && curl -fSsL --retry 3 "https://repo.maven.apache.org/maven2/com/microsoft/sqlserver/mssql-jdbc/${MSSQL_JDBC_VERSION}/mssql-jdbc-${MSSQL_JDBC_VERSION}.jar" -o /opt/fabric-dev/jars/mssql-jdbc.jar \
    && curl -fSsL --retry 3 "https://repo.maven.apache.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" -o /opt/fabric-dev/jars/postgresql.jar \
    && touch /opt/fabric-dev/runtime.env \
    && useradd --create-home --shell /bin/bash developer \
    && install -d -o developer -g developer /home/developer/spark-data

WORKDIR /workspace
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY init/control_plane ./init/control_plane
RUN pip install --no-cache-dir "pyspark==${PYSPARK_VERSION}" -e '.[dev,delta-sharing,event-readers,local-env]'

ENV EFB_ENV_FILE=/opt/fabric-dev/runtime.env \
    PYTHONPATH=/workspace \
    PYTHONDONTWRITEBYTECODE=1 \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_MASTER=local[2] \
    PYSPARK_SUBMIT_ARGS="--jars /opt/fabric-dev/jars/delta-spark.jar,/opt/fabric-dev/jars/delta-storage.jar,/opt/fabric-dev/jars/mssql-jdbc.jar,/opt/fabric-dev/jars/postgresql.jar \
      --conf spark.sql.catalogImplementation=hive \
      --conf spark.driver.extraJavaOptions=-Dderby.system.home=/home/developer/spark-data \
      --conf spark.sql.warehouse.dir=/home/developer/spark-data/warehouse \
      --conf spark.ui.enabled=false pyspark-shell"

USER developer
