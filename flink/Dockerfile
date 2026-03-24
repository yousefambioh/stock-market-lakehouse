FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python==2.0.2 psycopg2-binary==2.9.9

COPY jobs/flink_consumer.py .

CMD ["python", "-u", "flink_consumer.py"]
