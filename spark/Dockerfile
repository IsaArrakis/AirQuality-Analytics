FROM python:3.11-slim-bookworm

RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3

ENV SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

COPY processamento.py .
COPY analises.py .
COPY alertas.py .

CMD ["spark-submit", "--master", "local[2]", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4", "processamento.py"]
