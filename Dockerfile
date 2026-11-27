FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt pyspark==4.0.1
COPY pipeline.py verify.py ./
COPY sql sql
ENTRYPOINT ["python", "pipeline.py"]
