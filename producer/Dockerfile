FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir minio==7.2.15 kafka-python==2.2.15

COPY producer.py .

CMD ["python", "-u", "producer.py"]

