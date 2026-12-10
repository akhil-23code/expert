"""
Program 1(a): Kafka producer that publishes "Hello World" messages to demo.topic.
Demonstrates the simplest KEYLESS message publishing pattern
(no key -> Kafka spreads messages across partitions).

Run:  python prog1a_hello_producer.py
"""
from confluent_kafka import Producer
import config

producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})

for i in range(1, 11):
    message = f"Hello World {i}"
    producer.produce(config.DEMO_TOPIC, value=message.encode("utf-8"))  # no key
    print(f"Sent: {message}")

# flush() waits until all messages are actually delivered to Kafka
producer.flush()
print(f"\nAll messages published to '{config.DEMO_TOPIC}'.")
