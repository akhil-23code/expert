"""
Program 8: Kafka Streams application - WORD COUNT on continuously arriving
text messages. Demonstrates:
  * STATELESS transformations : lowercase -> split into words (flatMap) -> filter
  * STATEFUL aggregation      : running count per word (kept in a state store)

Kafka Streams is a Java library, so in Python the same topology is built as a
consume -> transform -> produce loop:
    text-input  --->  [flatMap / filter / groupBy word / count]  --->  word-count-output

Run (two terminals):
  python prog8_word_count_streams.py              -> the streams application
  python prog8_word_count_streams.py --produce    -> type sentences to send
"""
import re
import sys
from collections import defaultdict
from confluent_kafka import Consumer, Producer
import config

STOP_WORDS = {"a", "an", "the", "is", "of", "to", "and", "in"}


def produce_text():
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    print(f"Type sentences to send to '{config.TEXT_INPUT_TOPIC}' (empty line / Ctrl+C to quit)")
    try:
        while True:
            line = input("> ").strip()
            if not line:
                break
            producer.produce(config.TEXT_INPUT_TOPIC, value=line.encode())
            producer.flush()
    except (KeyboardInterrupt, EOFError):
        pass


# ---------- stateless operations ----------
def flat_map_words(line):
    return re.findall(r"[a-z0-9']+", line.lower())


def keep_word(word):
    return word not in STOP_WORDS


# ---------- streams application ----------
def run_stream():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "word-count-app",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    consumer.subscribe([config.TEXT_INPUT_TOPIC])

    word_counts = defaultdict(int)       # state store
    print(f"Word count app: '{config.TEXT_INPUT_TOPIC}' -> '{config.WORD_COUNT_TOPIC}'. Ctrl+C to stop\n")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            line = msg.value().decode("utf-8")
            print(f"Input: \"{line}\"")

            words = [w for w in flat_map_words(line) if keep_word(w)]   # stateless
            for word in words:
                word_counts[word] += 1                                   # stateful
                producer.produce(config.WORD_COUNT_TOPIC, key=word.encode(),
                                 value=str(word_counts[word]).encode())
            producer.poll(0)

            print("  Updated counts:", {w: word_counts[w] for w in words})
            top = sorted(word_counts.items(), key=lambda x: -x[1])[:10]
            print("  Top words     :", top, "\n")
    except KeyboardInterrupt:
        print("\nFinal word counts:")
        for w, c in sorted(word_counts.items(), key=lambda x: -x[1]):
            print(f"  {w}: {c}")
    finally:
        producer.flush()
        consumer.close()


if __name__ == "__main__":
    if "--produce" in sys.argv:
        produce_text()
    else:
        run_stream()
