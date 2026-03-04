#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from textblob import TextBlob
import logging
import signal
import time

# ---------- Config ----------
KAFKA_BOOTSTRAP = "kafka:9092"  # Sửa thành kafka container
KAFKA_TOPICS = "reddit-stream"
PARQUET_PATH = "/tmp/reddit-sentiment"  # Sửa thành /tmp (Đã có trong container Spark)
CHECKPOINT_PATH = "/tmp/checkpoint" # (Đã có trong container Spark)
ES_HOST = "elasticsearch"  # Sửa thành elasticsearch container
ES_PORT = "9200"
APP_NAME = "RedditSentimentAnalysis"

# ---------- Logging ----------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("spark-sentiment")

# ---------- Spark session ----------
spark = (SparkSession.builder
         .appName(APP_NAME)
         # ===================================================================
         # SỬA LỖI NGHIÊM TRỌNG: Thêm lại các gói JARs bị thiếu
         # Gói cho Kafka, và gói cho Elasticsearch (phiên bản 8.11.3 cho Spark 3.5)
         # ===================================================================
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.elasticsearch:elasticsearch-spark-3.5_2.12:8.11.3")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ---------- Schema ----------
reddit_schema = StructType([
    StructField("type", StringType(), True),
    StructField("keyword", StringType(), True),
    StructField("id", StringType(), True),
    StructField("title", StringType(), True),
    StructField("text", StringType(), True),
    StructField("author", StringType(), True),
    StructField("score", IntegerType(), True),
    StructField("subreddit", StringType(), True),
    StructField("created_utc", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# ---------- UDF: sentiment via TextBlob ----------
def analyze_sentiment(text):
    if not text:
        return ("neutral", 0.0, 0.0)
    try:
        blob = TextBlob(str(text))
        polarity = float(blob.sentiment.polarity)
        subjectivity = float(blob.sentiment.subjectivity)
        if polarity > 0.1:
            sentiment = "positive"
        elif polarity < -0.1:
            sentiment = "negative"
        else:
            sentiment = "neutral"
        return (sentiment, polarity, subjectivity)
    except Exception as e:
        return ("neutral", 0.0, 0.0)

sentiment_udf = udf(analyze_sentiment,
                    StructType([
                        StructField("sentiment", StringType()),
                        StructField("polarity", FloatType()),
                        StructField("subjectivity", FloatType())
                    ]))

# ---------- Read Kafka ----------
kafka_df = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPICS)
            .option("startingOffsets", "earliest")
            .load())

# ---------- Parse JSON ----------0
parsed = (kafka_df.select(
    col("topic"),
    from_json(col("value").cast("string"), reddit_schema).alias("data"))
          .select("topic", "data.*"))

# ---------- Convert timestamp ----------
parsed = parsed.withColumn("event_ts", 
    when(col("timestamp").isNotNull(), to_timestamp(col("timestamp")))
    .otherwise(current_timestamp())
)

# ---------- Prepare content and sentiment ----------
parsed = parsed.withColumn("content", 
    when(col("type") == "post", 
         concat_ws(" ", col("title"), col("text")))
    .otherwise(col("text"))
)

parsed = parsed.withColumn("sentiment_data", sentiment_udf(col("content")))
analyzed_df = parsed.select(
    col("topic"),
    col("type"),
    col("keyword"),
    col("id"),
    col("author"),
    col("subreddit"),
    col("content"),
    col("score"),
    col("sentiment_data.sentiment").alias("sentiment"),
    col("sentiment_data.polarity").alias("polarity"),
    col("sentiment_data.subjectivity").alias("subjectivity"),
    col("event_ts")
)

# ---------- Output: Console (để debug) ----------
query_console = (analyzed_df.writeStream
                 .outputMode("append")
                 .format("console")
                 .option("truncate", False)
                 .start())

# ---------- Output: Elasticsearch ----------
def write_to_elasticsearch(batch_df, batch_id):
    try:
        (batch_df.write
        .format("org.elasticsearch.spark.sql")
        .option("es.nodes", ES_HOST)
        .option("es.port", ES_PORT)
        .option("es.resource", "reddit-sentiment") # Tên index
        .option("es.write.operation", "index")
        .option("es.mapping.id", "id") # Dùng "id" của post làm document ID
        .mode("append")
        .save())
        logger.info(f"Đã ghi batch {batch_id} vào Elasticsearch")
    except Exception as e:
        logger.error(f"Lỗi ghi Elasticsearch batch {batch_id}: {e}")

query_es = (analyzed_df.writeStream
            .outputMode("append")
            .option("checkpointLocation", CHECKPOINT_PATH + "/es")
            .foreachBatch(write_to_elasticsearch)
            .start())

# ---------- Keep streams running ----------
spark.streams.awaitAnyTermination()
