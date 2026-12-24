FROM apache/spark:3.5.1-python3

USER root

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    SPARK_HOME=/opt/spark

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# spark-sql-kafka-0-10_2.12:3.5.1 ve gecisli JAR bagimliliklarini build sirasinda indir
# Boylece calisma zamaninda Maven Central erisimi veya --packages indirmesi gerekmez.
RUN printf 'print("Kafka connector JARs resolved")\n' > /tmp/fetch_deps.py && \
    /opt/spark/bin/spark-submit \
      --master local[1] \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      /tmp/fetch_deps.py && \
    find /tmp/.ivy2/jars -name "*.jar" -exec cp -n {} /opt/spark/jars/ \; && \
    rm -rf /tmp/.ivy2 /tmp/fetch_deps.py

COPY . .

RUN mkdir -p /app/checkpoints && chown -R spark:spark /app

USER spark

CMD ["/bin/sh", "-c", "/opt/spark/bin/spark-submit --master \"${SPARK_MASTER:-local[2]}\" --driver-memory \"${SPARK_DRIVER_MEMORY:-1g}\" --conf spark.sql.shuffle.partitions=\"${SPARK_SHUFFLE_PARTITIONS:-4}\" --conf spark.ui.enabled=false /app/metrics_job.py"]
