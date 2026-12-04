FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless bash && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.3 PyYAML==6.0.2
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_LOCAL_IP=127.0.0.1
WORKDIR /project
