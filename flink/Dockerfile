FROM flink:1.20-java17

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends gettext-base \
 && rm -rf /var/lib/apt/lists/*

# Connectors used by the SQL jobs (all pinned to Flink 1.20).
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/flink/lib/

# Iceberg (REST catalog + S3FileIO against MinIO). Flink's Iceberg runtime still needs Hadoop
# config classes on the classpath, which the shaded uber jar provides.
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.2/iceberg-flink-runtime-1.20-1.9.2.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar /opt/flink/lib/

# S3 filesystem plugin (checkpoints -> MinIO) ships in opt/. The Prometheus reporter is already
# present under plugins/ in the official image.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
 && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/ \
 && chmod 644 /opt/flink/lib/*.jar

COPY config.yaml /opt/flink/conf/config.yaml
RUN chown -R flink:flink /opt/flink/conf /opt/flink/lib /opt/flink/plugins

USER flink
