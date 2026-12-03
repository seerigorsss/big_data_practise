# -*- coding: utf-8 -*-
"""
Kafka producer for a tweet stream.

The original course producer listens to Twitter API v1.1 (tweepy.Stream), which is no longer
available. TweetStreamSimulator generates tweet-like JSON documents with the same structure
and passes them to StreamListener.on_data() exactly as tweepy did.
"""

import json
import random
import time
from datetime import datetime, timezone

import click
import kafka.errors
from kafka import KafkaProducer

TOPIC_NAME = "tweets-kafka"
KAFKA_HOST = "localhost"
KAFKA_PORT = "9092"

HASHTAGS = ["#bigdata", "#spark", "#kafka", "#hadoop", "#gadgets", "#electronics", "#review", "#tech"]
CITIES = ["Moscow", "Saint Petersburg", "Kazan", "Novosibirsk", "Ufa", "Yekaterinburg"]


class KafkaCommunicator:
    def __init__(self, producer, topic):
        self.producer = producer
        self.topic = topic

    def send(self, message):
        self.producer.send(self.topic, message.encode("utf-8"))

    def close(self):
        self.producer.flush()
        self.producer.close()


class StreamListener:
    """Listener to tweet stream (same processing as the course's tweepy listener)."""

    def __init__(self, communicator):
        self.communicator = communicator
        self.sent = 0

    def on_data(self, raw_data):
        """Receiving a new data: extract the full text and send the tweet to Kafka."""
        data = json.loads(raw_data)
        if "extended_tweet" in data:
            text = data["extended_tweet"]["full_text"]
        elif "text" in data:
            text = data["text"]
        else:
            return
        message = {"id": data["id_str"], "created_at": data["created_at"], "user": data["user"]["screen_name"],
                   "city": data["place"]["name"], "text": text}
        self.communicator.send(json.dumps(message))
        self.sent += 1
        print(self.sent, text)

    def on_error(self, status):
        print(status)
        return True


class TweetStreamSimulator:
    """Generates tweet-like JSON documents from short review summaries."""

    def __init__(self, listener, source_file, delay, seed=42):
        self.listener = listener
        self.source_file = source_file
        self.delay = delay
        self.random = random.Random(seed)

    def tweets(self):
        with open(self.source_file) as f:
            for i, line in enumerate(f):
                review = json.loads(line)
                tags = self.random.sample(HASHTAGS, k=self.random.randint(1, 2))
                text = "{} {}".format(review["summary"], " ".join(tags))
                tweet = {
                    "id_str": str(10 ** 17 + i),
                    "created_at": datetime.now(timezone.utc).strftime("%a %b %d %H:%M:%S %z %Y"),
                    "user": {"screen_name": review.get("reviewerID", "user").lower()},
                    "place": {"name": self.random.choice(CITIES)},
                    "text": text[:140],
                    "entities": {"hashtags": [{"text": t[1:]} for t in tags]},
                }
                if len(text) > 140:
                    tweet["extended_tweet"] = {"full_text": text}
                yield json.dumps(tweet)

    def filter(self, limit):
        for n, raw in enumerate(self.tweets(), start=1):
            self.listener.on_data(raw)
            if limit and n >= limit:
                break
            time.sleep(self.delay)


def create_communicator():
    """Create Kafka producer."""
    producer = KafkaProducer(bootstrap_servers=KAFKA_HOST + ":" + KAFKA_PORT)
    return KafkaCommunicator(producer, TOPIC_NAME)


@click.command()
@click.option("-f", "--file", "source_file", required=True, help="JSON-lines file with reviews.")
@click.option("-d", "--delay", default=0.2, help="Delay between tweets.")
@click.option("-n", "--limit", default=0, help="Max number of tweets (0 - all).")
def main(source_file, delay, limit):
    communicator = None
    try:
        communicator = create_communicator()
        stream = TweetStreamSimulator(StreamListener(communicator), source_file, delay)
        stream.filter(limit)
    except KeyboardInterrupt:
        pass
    except kafka.errors.NoBrokersAvailable:
        print("Kafka broker not found.")
    finally:
        if communicator:
            communicator.close()


if __name__ == "__main__":
    main()
