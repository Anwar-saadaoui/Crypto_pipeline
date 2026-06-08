FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir minio python-dotenv

COPY setup_minio.py .

CMD ["python", "setup_minio.py"]