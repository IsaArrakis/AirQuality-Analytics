FROM apache/airflow:2.10.5-python3.11

RUN pip install --no-cache-dir \
    apache-airflow==2.10.5 \
    apache-airflow-providers-docker==4.0.0 \
    docker==7.1.0

COPY iniciar.py saude.py /opt/airquality/
