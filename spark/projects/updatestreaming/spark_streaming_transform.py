# -*- coding: utf-8 -*-

import os
import pickle
import time

import click
from pyspark import SparkContext
from pyspark.streaming import StreamingContext


STREAM_HOST = "localhost"
STREAM_PORT = 9999

SPARK_APP_NAME = "UpdatingModelApp"
SPARK_BATCH_INTERVAL = 5
SPARK_LOG_LEVEL = "OFF"

MODEL_INPUT_PATH = "models/model-current.pickle"
MODEL_RELOAD_INTERVAL = int(os.environ.get("MODEL_RELOAD_INTERVAL", "60"))


class BroadcastModel:

    def __init__(self, sc, model_path):
        self.sc = sc
        self.model_path = model_path
        self.br_model = self.load()

    def load_model(self, model_path):
        with open(model_path, "rb") as f:
            return pickle.load(f)

    def load(self):
        model = self.load_model(self.model_path)
        self.last_update = time.time()
        print("[driver] model loaded: is_cloned =", model.is_cloned,
              "| file:", os.path.basename(os.path.realpath(self.model_path)), flush=True)
        return self.sc.broadcast(model)

    def get(self):
        """
        Return a model.

        If there is more than MODEL_RELOAD_INTERVAL seconds after
        the last update, then reload a model from an external source,
        otherwise return a current model
        """
        current_time = time.time()
        if int(current_time - self.last_update) > MODEL_RELOAD_INTERVAL:
            self.br_model.unpersist()
            self.br_model = self.load()
            self.last_update = current_time
        return self.br_model


def apply_model_wrapper(br_model):
    def apply_model(messages):
        """Transform messages in each partition with the broadcast model."""
        model = br_model.value
        for message in messages:
            yield model.transform(message)
    return apply_model


def transform_wrapper(broadcast_model):
    def transform(rdd):
        return rdd.mapPartitions(apply_model_wrapper(broadcast_model.get()))
    return transform


@click.command()
@click.option("-h", "--host", default=STREAM_HOST, help="Stream host.")
@click.option("-p", "--port", default=STREAM_PORT, help="Stream port.")
@click.option("-m", "--model", "model_path", default=MODEL_INPUT_PATH,
              help="Path where a model for transformation is placed.")
def main(host, port, model_path):
    sc = SparkContext(appName=SPARK_APP_NAME)
    sc.setLogLevel(SPARK_LOG_LEVEL)

    ssc = StreamingContext(sc, SPARK_BATCH_INTERVAL)

    # Create an updatable broadcast model
    broadcast_model = BroadcastModel(sc, model_path)

    lines = ssc.socketTextStream(host, port)

    # Transform messages
    output = lines.transform(transform_wrapper(broadcast_model))

    # Print the first 5 records of each batch
    output.pprint(5)

    ssc.start()
    timeout = os.environ.get("STREAMING_TIMEOUT")
    if timeout:
        ssc.awaitTerminationOrTimeout(int(timeout))
        ssc.stop(stopSparkContext=True, stopGraceFully=False)
    else:
        ssc.awaitTermination()


if __name__ == "__main__":
    main()
