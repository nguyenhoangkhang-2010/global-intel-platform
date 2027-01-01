FROM apache/spark:3.5.7-java17-python3

USER root

# Iceberg's Spark runtime and AWS bundle, pinned to the version the Flink writer uses (1.9.2), so the
# table is written and maintained by the same Iceberg release. Spark 3.5 is the newest line it supports.
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN chmod 644 /opt/spark/jars/iceberg-*.jar \
 && apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && pip3 install --no-cache-dir -r /tmp/requirements.txt \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY maintain.py bench_read.py replay.py entrypoint.sh pytest.ini ./
COPY tests ./tests

USER spark
ENTRYPOINT ["bash", "/app/entrypoint.sh"]
CMD ["help"]
