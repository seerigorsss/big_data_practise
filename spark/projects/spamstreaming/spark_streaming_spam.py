# -*- coding: utf-8 -*-

import os
import pickle

import click
from pyspark import SparkContext
from pyspark.streaming import StreamingContext


STREAM_HOST = "localhost"
STREAM_PORT = 9999

SPARK_APP_NAME = "SpamClassificationApp"
SPARK_BATCH_INTERVAL = 10
SPARK_LOG_LEVEL = "OFF"

MODEL_SPAM_PATH = "models/spammodel.pickle"
MODEL_BINARIZER_PATH = "models/vecmodel.pickle"


def load_spam_model(model_path=MODEL_SPAM_PATH):
    with open(model_path, "rb") as f:
        return pickle.load(f)


def load_binarizer_model(model_path=MODEL_BINARIZER_PATH):
    with open(model_path, "rb") as f:
        return pickle.load(f)


def predict_wrapper(br_bin_model, br_spam_model):
    def predict(messages):
        """
        Classify messages in each partition.

        Note: Commonly messages are processed on multiple nodes,
        so sklearn must be installed on each of them
        """
        bin_model = br_bin_model.value
        spam_model = br_spam_model.value
        messages = list(messages)
        if not messages:
            return
        # vectorize the whole partition at once
        predictions = spam_model.predict(bin_model.transform(messages))
        for label, message in zip(predictions, messages):
            yield int(label), message
    return predict


def format_output(record):
    return "spam" if record[0] else "ham ", record[1][:90]


@click.command()
@click.option("-s", "--classifier", default=MODEL_SPAM_PATH, help="Model for classification.")
@click.option("-v", "--vectorizer", default=MODEL_BINARIZER_PATH, help="Model for text vectorization.")
def main(vectorizer, classifier):

    sc = SparkContext(appName=SPARK_APP_NAME)
    sc.setLogLevel(SPARK_LOG_LEVEL)

    tf_model = load_binarizer_model(model_path=vectorizer)
    spam_model = load_spam_model(model_path=classifier)

    tf_model_broadcast = sc.broadcast(tf_model)
    spam_model_broadcast = sc.broadcast(spam_model)

    ssc = StreamingContext(sc, SPARK_BATCH_INTERVAL)

    lines = ssc.socketTextStream(STREAM_HOST, STREAM_PORT)

    spam_predictions = lines.mapPartitions(predict_wrapper(tf_model_broadcast, spam_model_broadcast)).cache()

    output = spam_predictions.map(format_output)
    output.pprint(5)

    # summary per batch: number of spam/ham messages
    spam_predictions.map(lambda x: ("spam" if x[0] else "ham", 1)).reduceByKey(lambda a, b: a + b).pprint()

    ssc.start()
    timeout = os.environ.get("STREAMING_TIMEOUT")
    if timeout:
        ssc.awaitTerminationOrTimeout(int(timeout))
        ssc.stop(stopSparkContext=True, stopGraceFully=False)
    else:
        ssc.awaitTermination()


if __name__ == "__main__":
    main()
