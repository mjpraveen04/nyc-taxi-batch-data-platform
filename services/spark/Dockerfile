# syntax=docker/dockerfile:1.7
# Spark master/worker image: official Apache Spark + connectors baked in,
# so jobs never download jars at runtime (reproducible, works offline).
FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

ARG MAVEN=https://repo1.maven.org/maven2
# S3A connector (matches Spark 3.5's bundled Hadoop 3.3.4) + PostgreSQL JDBC driver
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

USER spark
