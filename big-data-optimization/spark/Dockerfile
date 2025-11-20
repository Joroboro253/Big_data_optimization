FROM spark:latest

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    pip3 install --no-cache-dir pandas==2.2.3 minio==7.2.10 prometheus-client==0.21.0 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/spark

COPY jobs /opt/spark/jobs
COPY notebooks /opt/spark/notebooks

ENV PYTHONPATH=/opt/spark/jobs:$PYTHONPATH

