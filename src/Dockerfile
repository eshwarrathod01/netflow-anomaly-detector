# Dockerfile for Python-based Kafka producers/consumers
FROM python:3.10-slim

WORKDIR /app

# Install dependencies
RUN pip install --no-cache-dir kafka-python

# Copy application scripts
COPY data_generator.py alert_consumer.py /app/

# Default command (override in docker-compose)
CMD ["python", "data_generator.py"]
