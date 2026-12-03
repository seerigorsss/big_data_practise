# -*- coding: utf-8 -*-
"""Sends review texts from a JSON-lines file to a Kafka topic with a delay between messages."""

import json
import time

import click
from kafka import KafkaProducer


@click.command()
@click.option("-b", "--bootstrap-servers", default="localhost:9092")
@click.option("-t", "--topic", default="kafka-word-count")
@click.option("-f", "--file", "file_path", required=True)
@click.option("-d", "--delay", default=1.0)
@click.option("-n", "--limit", default=0, help="Max number of messages (0 - all).")
def main(bootstrap_servers, topic, file_path, delay, limit):
    producer = KafkaProducer(bootstrap_servers=bootstrap_servers)
    sent = 0
    with open(file_path) as f:
        for line in f:
            try:
                text = json.loads(line)["reviewText"]
            except (json.JSONDecodeError, KeyError):
                continue
            producer.send(topic, text.encode("utf-8"))
            producer.flush()
            sent += 1
            print("Sent message", sent)
            if limit and sent >= limit:
                break
            time.sleep(delay)
    producer.close()


if __name__ == "__main__":
    main()
