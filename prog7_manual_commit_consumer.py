"""
Program 7: Kafka consumer demonstrating AT-LEAST-ONCE processing using
MANUAL OFFSET COMMITS.

enable.auto.commit=False  -> Kafka never commits offsets on its own.
The offset is committed only AFTER a message has been processed.
If the consumer crashes before committing, the message is delivered
again on restart (at-least-once: never lost, may be repeated).

Run:
  python prog7_manual_commit_consumer.py --produce       -> send 10 sample orders
  python prog7_manual_commit_consumer.py --crash-after 3 -> process 3, then "crash"
                                                            before committing the 4th
  python prog7_manual_commit_consumer.py                 -> restart: the uncommitted
                                                            message is processed again
"""
import json
import sys
import time
from confluent_kafka import Consumer, Producer
import config


def produce_orders():
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    for i in range(1, 11):
        order = {"order_id": i, "item": f"item-{i}", "qty": i % 3 + 1}
        producer.produce(config.ORDERS_TOPIC, key=str(i).encode(), value=json.dumps(order).encode())
        print("Produced:", order)
    producer.flush()


def process(order):
    """Business logic (e.g. save to database)."""
    print(f"  Processing order {order['order_id']}: {order['qty']} x {order['item']}")
    time.sleep(0.5)


def consume(crash_after):
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "orders-manual-commit-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,          # MANUAL commits
        "session.timeout.ms": 10000,          # faster recovery after a crash
    })
    consumer.subscribe([config.ORDERS_TOPIC])
    print("Consuming orders with manual commits ... Ctrl+C to stop\n")

    processed = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("Error:", msg.error())
                continue

            order = json.loads(msg.value())
            print(f"Received order {order['order_id']} "
                  f"(partition={msg.partition()}, offset={msg.offset()})")
            process(order)

            if crash_after is not None and processed == crash_after:
                print("\n!!! Simulated CRASH after processing but BEFORE commit !!!")
                print("Run again without --crash-after: this order will be redelivered.")
                return            # exit without committing or closing cleanly

            consumer.commit(message=msg, asynchronous=False)   # commit AFTER processing
            print(f"  Offset {msg.offset() + 1} committed for partition {msg.partition()}")
            processed += 1
    except KeyboardInterrupt:
        print("\nStopping consumer.")
    consumer.close()


if __name__ == "__main__":
    if "--produce" in sys.argv:
        produce_orders()
    else:
        crash = None
        if "--crash-after" in sys.argv:
            crash = int(sys.argv[sys.argv.index("--crash-after") + 1])
        consume(crash)
