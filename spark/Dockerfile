FROM bitnami/spark:3.5

USER root

COPY requirements.txt /opt/spark-apps/requirements.txt
RUN pip install --no-cache-dir -r /opt/spark-apps/requirements.txt

COPY streaming_job.py /opt/spark-apps/streaming_job.py

# Note: the Kafka + Postgres connector jars are resolved via --packages
# at container start (spark-submit downloads + caches them into
# /root/.ivy2 inside the container on first run).
CMD ["/opt/bitnami/spark/bin/spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3", \
     "/opt/spark-apps/streaming_job.py"]
