# -*- coding: utf-8 -*-

import os
from pyspark import SparkContext, SparkConf
from pyspark.streaming import StreamingContext


# Application name
APP_NAME = "WordCountStatefulWindow"

# Batch interval (10 seconds)
BATCH_INTERVAL = 10

# Source of stream
STREAM_HOST = "localhost"
STREAM_PORT = 9999

# Checkpoint directory
CHECKPOINT_DIR = "tmp_spark_streaming"

SPARK_MASTER = os.environ.get("SPARK_MASTER")
STREAMING_TIMEOUT = os.environ.get("STREAMING_TIMEOUT")

conf = SparkConf()
if SPARK_MASTER:
    conf.setMaster(SPARK_MASTER)

sc = SparkContext(appName=APP_NAME, conf=conf)
sc.setLogLevel("ERROR")

ssc = StreamingContext(sc, BATCH_INTERVAL)
ssc.checkpoint(CHECKPOINT_DIR)

lines = ssc.socketTextStream(STREAM_HOST, STREAM_PORT)

# TRANSFORMATION FOR EACH BATCH
words = lines.flatMap(lambda line: line.split())
word_tuples = words.map(lambda word: (word, 1))
counts = word_tuples.reduceByKey(lambda x1, x2: x1 + x2)

# Apply window: length 20 s, slide 10 s
windowed_word_counts = counts.reduceByKeyAndWindow(lambda x, y: x + y, lambda x, y: x - y, 20, 10)
# windowed_word_counts = counts.reduceByKeyAndWindow(lambda x, y: x + y, None, 20, 10)

# Print the result (10 records); drop words whose count fell to zero after leaving the window
windowed_word_counts \
    .filter(lambda x: x[1] > 0) \
    .transform(lambda rdd: rdd.sortBy(lambda x: -x[1])) \
    .pprint()

ssc.start()

if STREAMING_TIMEOUT:
    ssc.awaitTerminationOrTimeout(int(STREAMING_TIMEOUT))
    ssc.stop(stopSparkContext=True, stopGraceFully=False)
else:
    ssc.awaitTermination()
