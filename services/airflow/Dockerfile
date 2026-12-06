# syntax=docker/dockerfile:1.7
# Airflow + a Spark client (Java 17 + PySpark matching the cluster version).
# Spark jobs are submitted in client mode, so the driver runs in this container.
FROM apache/airflow:2.10.5-python3.10

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/java-17 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Same connectors as the Spark cluster, on the driver's classpath
ARG MAVEN=https://repo1.maven.org/maven2
ENV SPARK_EXTRA_JARS=/opt/airflow/jars
ADD --chown=airflow:root ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${SPARK_EXTRA_JARS}/
ADD --chown=airflow:root ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${SPARK_EXTRA_JARS}/
ADD --chown=airflow:root ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ${SPARK_EXTRA_JARS}/
