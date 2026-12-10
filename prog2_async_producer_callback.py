"""
Program 2: Kafka producer that publishes messages ASYNCHRONOUSLY and confirms
delivery using CALLBACK functions.

produce() returns immediately (asynchronous). When the broker acknowledges
the message, Kafka calls delivery_report() - the callback - with the result.

Run:  python prog2_async_producer_callback.py
"""
import time
from confluent_kafka import Producer
import config


def delivery_report(err, msg):
    """Callback: called once for every message, success or failure."""
    if err is not None:
        print(f"  [CALLBACK] FAILED: {err}")
    else:
        print(f"  [CALLBACK] Delivered '{msg.value().decode()}' -> "
              f"topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")


producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})

for i in range(1, 11):
    message = f"Async message {i}"
    producer.produce(config.ASYNC_TOPIC,
                     key=f"key-{i}".encode(),
                     value=message.encode(),
                     callback=delivery_report)
    print(f"Sent (not yet confirmed): {message}")
    producer.poll(0)          # lets earlier callbacks run, does not block
    time.sleep(0.3)

print("\nWaiting for remaining delivery confirmations...")
producer.flush()              # blocks until every callback has fired
print("All messages confirmed.")
