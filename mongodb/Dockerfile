
FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    pymongo==4.10.1 \
    minio==7.2.15 \
    pyarrow==18.1.0

COPY carregar_dados.py .

CMD ["python", "carregar_dados.py"]
