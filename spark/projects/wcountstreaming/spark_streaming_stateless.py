# -*- coding: utf-8 -*-

import os
from pyspark import SparkContext, SparkConf
from pyspark.streaming import StreamingContext


# Application name
APP_NAME = "WordCount"

# Batch interval (10 seconds)
BATCH_INTERVAL = 10

# Source of stream
STREAM_HOST = "localhost"
STREAM_PORT = 9999

# Control a master type and a run time using environment variables
SPARK_MASTER = os.environ.get("SPARK_MASTER")
STREAMING_TIMEOUT = os.environ.get("STREAMING_TIMEOUT")

conf = SparkConf()
if SPARK_MASTER:
    conf.setMaster(SPARK_MASTER)

# Create Spark Context
sc = SparkContext(appName=APP_NAME, conf=conf)

# Set log level
sc.setLogLevel("ERROR")

# Create Streaming Context
ssc = StreamingContext(sc, BATCH_INTERVAL)

# Create a stream (DStream)
lines = ssc.socketTextStream(STREAM_HOST, STREAM_PORT)

# TRANSFORMATION FOR EACH BATCH

# flatMap: ["a a b", "b c"] => ["a", "a", "b", "b", "c"]
words = lines.flatMap(lambda line: line.split())

# map: ["a", "a", "b", "b", "c"] => [("a",1), ("a",1), ("b",1), ("b",1), ("c",1)]
word_tuples = words.map(lambda word: (word, 1))

# reduceByKey: [("a",1), ("a",1), ("b",1), ("b",1), ("c",1)] => [("a",2),("b",2), ("c",1)]
counts = word_tuples.reduceByKey(lambda x1, x2: x1 + x2)

# Print the result (10 records)
counts.pprint()

# Start Spark Streaming
ssc.start()

# Await termination (or stop after the timeout if it is set)
if STREAMING_TIMEOUT:
    ssc.awaitTerminationOrTimeout(int(STREAMING_TIMEOUT))
    ssc.stop(stopSparkContext=True, stopGraceFully=False)
else:
    ssc.awaitTermination()
