#!/bin/bash
# run_spark.sh
/opt/bitnami/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.3 \
  /opt/bitnami/spark/scripts/spark_sentiment.py