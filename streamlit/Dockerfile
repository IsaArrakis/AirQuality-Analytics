FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir streamlit==1.41.1 pandas==2.2.3 pymongo==4.10.1 plotly==5.24.1 requests==2.32.5
COPY app.py analytics.py pagina_lakehouse.py ./
COPY .streamlit/config.toml .streamlit/config.toml
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]
