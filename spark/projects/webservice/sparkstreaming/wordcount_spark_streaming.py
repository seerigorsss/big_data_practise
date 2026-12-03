# -*- coding: utf-8 -*-
"""
Word count service backend: Kafka -> Spark Structured Streaming -> Redis.

Port of the course DStream application (KafkaUtils.createDirectStream + updateStateByKey + foreachRDD)
to Structured Streaming, because the Python Kafka API for DStreams was removed in Spark 3.
"""

import os

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType

SPARK_APP_NAME = "WordCountServiceApp"
SPARK_CHECKPOINT_TMP_DIR = "/tmp/spark_checkpoint_wordcount_service"
SPARK_BATCH_INTERVAL = "10 seconds"
SPARK_LOG_LEVEL = "OFF"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "wordcount"

REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_CHARSET = "utf-8"
REDIS_DECODE_RESPONSES = True
REDIS_KEY_WORD_COUNT = "word_counts"
REDIS_KEY_TOP_10_WORD = "top_10_words"

MESSAGE_SCHEMA = StructType([StructField("uuid", StringType()), StructField("content", StringType())])


def save_partition_in_redis(partition):
    """
    Insert/update word count pairs in Redis for each partition.

    Note: minus for the count variable in r.zadd() is a workaround to
    guarantee lex ordering when word counts have the same value.
    The sign should be removed when consume this Redis sorted set.
    """
    import redis
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, encoding=REDIS_CHARSET, decode_responses=REDIS_DECODE_RESPONSES)
    pipe = r.pipeline()
    for row in partition:
        pipe.zadd(REDIS_KEY_WORD_COUNT, {row["word"]: -row["count"]})
    pipe.execute()


def save_top_10_in_redis(batch_df):
    """Insert/update top 10 words (the same sign workaround)."""
    import redis
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, encoding=REDIS_CHARSET, decode_responses=REDIS_DECODE_RESPONSES)
    top_10_words = batch_df.orderBy(F.desc("count"), F.asc("word")).limit(10).collect()
    pipe = r.pipeline()
    pipe.delete(REDIS_KEY_TOP_10_WORD)
    for row in top_10_words:
        pipe.zadd(REDIS_KEY_TOP_10_WORD, {row["word"]: -row["count"]})
    pipe.execute()


def save_batch_in_redis(batch_df, batch_id):
    """foreachBatch: the whole result table (complete mode) is saved into Redis."""
    batch_df.persist()
    batch_df.foreachPartition(save_partition_in_redis)
    save_top_10_in_redis(batch_df)
    print("batch {}: {} distinct words".format(batch_id, batch_df.count()), flush=True)
    batch_df.unpersist()


def main():
    spark = SparkSession.builder.appName(SPARK_APP_NAME).getOrCreate()
    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    lines = (spark.readStream
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
             .option("subscribe", KAFKA_TOPIC)
             .option("startingOffsets", "earliest")
             .load()
             .select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA)["content"].alias("line")))

    total_counts = (lines
                    .select(F.explode(F.split(F.col("line"), r"\s+")).alias("word"))
                    .where(F.col("word") != "")
                    .groupBy("word").count())

    query = (total_counts.writeStream
             .outputMode("complete")
             .foreachBatch(save_batch_in_redis)
             .option("checkpointLocation", SPARK_CHECKPOINT_TMP_DIR)
             .trigger(processingTime=SPARK_BATCH_INTERVAL)
             .start())

    timeout = os.environ.get("STREAMING_TIMEOUT")
    query.awaitTermination(int(timeout) if timeout else None)
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
