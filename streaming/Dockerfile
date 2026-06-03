# Dockerfile for Forex Streaming Producer on AWS ECS Fargate

FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY forex_producer.py .
COPY kafka_config.yaml .

# Environment variables will be set in ECS task definition
# No need to copy .env file

# Health check
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import os; exit(0 if os.path.exists('forex_producer.log') else 1)"

# Run the producer
CMD ["python", "-u", "forex_producer.py"]