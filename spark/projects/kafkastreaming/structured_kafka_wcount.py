# -*- coding: utf-8 -*-

import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

SPARK_APP_NAME = "KafkaWordCountStructured"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "kafka-word-count"
TIMEOUT = int(os.environ.get("STREAMING_TIMEOUT", "60"))

spark = SparkSession.builder.appName(SPARK_APP_NAME).getOrCreate()
spark.sparkContext.setLogLevel("OFF")

lines = (spark.readStream
         .format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
         .option("subscribe", KAFKA_TOPIC)
         .option("startingOffsets", "earliest")
         .load()
         .select(F.col("value").cast("string").alias("line")))

total_counts = (lines
                .select(F.explode(F.split(F.col("line"), r"\s+")).alias("word"))
                .where(F.col("word") != "")
                .groupBy("word").count()
                .orderBy(F.desc("count")))

query = (total_counts.writeStream
         .outputMode("complete")
         .format("console")
         .option("numRows", 10)
         .option("truncate", False)
         .option("checkpointLocation", "/tmp/spark_checkpoint_kafka_structured")
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination(TIMEOUT)
query.stop()
spark.stop()
