# -*- coding: utf-8 -*-

import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType

SPARK_APP_NAME = "WordCountKafkaTwitter"
SPARK_CHECKPOINT_TMP_DIR = "/tmp/spark_checkpoint_twitter"
SPARK_BATCH_INTERVAL = "10 seconds"
SPARK_LOG_LEVEL = "OFF"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "tweets-kafka"
TIMEOUT = int(os.environ.get("STREAMING_TIMEOUT", "60"))

TWEET_SCHEMA = StructType([
    StructField("id", StringType()), StructField("created_at", StringType()),
    StructField("user", StringType()), StructField("city", StringType()), StructField("text", StringType()),
])


def create_spark_session():
    spark = SparkSession.builder.appName(SPARK_APP_NAME).getOrCreate()
    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    return spark


def create_stream(spark):
    """Subscribe to the Kafka topic and parse tweets."""
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), TWEET_SCHEMA).alias("tweet"))
            .select("tweet.*")
            # Twitter's created_at: "Thu Dec 03 19:30:57 +0000 2026". The Spark 3 datetime parser does not accept
            # day-of-week letters (EEE) when parsing, so the weekday prefix is dropped before to_timestamp
            .withColumn("event_time", F.to_timestamp(F.expr("substring(created_at, 5)"), "MMM dd HH:mm:ss Z yyyy")))


def start_console_query(df, name, mode, rows=10):
    return (df.writeStream
            .queryName(name)
            .outputMode(mode)
            .format("console")
            .option("numRows", rows)
            .option("truncate", False)
            .option("checkpointLocation", f"{SPARK_CHECKPOINT_TMP_DIR}/{name}")
            .trigger(processingTime=SPARK_BATCH_INTERVAL)
            .start())


def main():
    spark = create_spark_session()
    tweets = create_stream(spark)

    words = tweets.select(F.explode(F.split(F.lower("text"), r"\s+")).alias("word")).where("word != ''")

    # 1) total word counts sorted by frequency (as in the course app)
    total_counts_sorted = words.where(~F.col("word").startswith("#")).groupBy("word").count().orderBy(F.desc("count"))
    # 2) top hashtags
    hashtags = words.where(F.col("word").startswith("#")).groupBy("word").count().orderBy(F.desc("count"))
    # 3) tweets per city in sliding event-time windows
    per_city = (tweets.withWatermark("event_time", "30 seconds")
                .groupBy(F.window("event_time", "20 seconds", "10 seconds"), "city").count())

    queries = [
        start_console_query(total_counts_sorted, "words", "complete"),
        start_console_query(hashtags, "hashtags", "complete"),
        start_console_query(per_city, "per_city", "update", rows=12),
    ]
    spark.streams.awaitAnyTermination(TIMEOUT)
    for q in queries:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
