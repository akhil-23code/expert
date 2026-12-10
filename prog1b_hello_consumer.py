"""
Program 1(b): Kafka consumer that reads messages from demo.topic
and displays them on the console.

Run:  python prog1b_hello_consumer.py      (Ctrl+C to stop)
"""
from confluent_kafka import Consumer
import config

consumer = Consumer({
    "bootstrap.servers": config.BOOTSTRAP_SERVERS,
    "group.id": "demo-consumer-group",
    "auto.offset.reset": "earliest",   # read from the beginning if no saved offset
})
consumer.subscribe([config.DEMO_TOPIC])
print(f"Listening on '{config.DEMO_TOPIC}' ... (Ctrl+C to stop)\n")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error:", msg.error())
            continue
        print(f"Received: {msg.value().decode('utf-8')}  "
              f"[partition={msg.partition()}, offset={msg.offset()}]")
except KeyboardInterrupt:
    print("\nStopping consumer.")
finally:
    consumer.close()
