FROM apache/spark:latest

USER root

WORKDIR /app

RUN pip install pyspark pandas
