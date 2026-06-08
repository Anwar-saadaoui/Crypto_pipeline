FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir snowflake-connector-python python-dotenv

COPY snowflake_setup.py .

CMD ["python", "snowflake_setup.py"]