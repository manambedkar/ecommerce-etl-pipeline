FROM python:3.11-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.3
WORKDIR /app
COPY transforms.py stream_job.py ./
CMD ["spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", "--driver-memory", "2g", "stream_job.py"]
