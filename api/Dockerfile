FROM python:3.11-slim
WORKDIR /app
COPY lakehouse/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt fastapi==0.115.12 uvicorn==0.34.2 pymongo==4.10.1
COPY lakehouse/ lakehouse/
COPY api/*.py ./
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
