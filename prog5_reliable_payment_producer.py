"""
Program 5: A payment system publishes reliable transaction updates.
Kafka producer demonstrating ACKS, RETRIES and BATCHING for reliable delivery.

  acks=all            -> leader waits for all in-sync replicas before confirming
  retries=5           -> failed sends are retried automatically
  retry.backoff.ms    -> wait between retries
  enable.idempotence  -> retries never create duplicate messages
  linger.ms=100       -> wait up to 100 ms to collect messages into one batch
  batch.size=16384    -> max bytes per batch

Run:  python prog5_reliable_payment_producer.py
"""
import json
import random
from datetime import datetime
from confluent_kafka import Producer
import config

conf = {
    "bootstrap.servers": config.BOOTSTRAP_SERVERS,
    "acks": "all",
    "retries": 5,
    "retry.backoff.ms": 500,
    "enable.idempotence": True,
    "linger.ms": 100,
    "batch.size": 16384,
    "compression.type": "gzip",
}
producer = Producer(conf)

print("Producer configuration:")
for k, v in conf.items():
    print(f"  {k} = {v}")
print()

success, failed = 0, 0


def delivery_report(err, msg):
    global success, failed
    if err is not None:
        failed += 1
        print(f"  FAILED after retries: {err}")
    else:
        success += 1
        txn = json.loads(msg.value())
        print(f"  ACK received: {txn['txn_id']} Rs.{txn['amount']} -> "
              f"partition={msg.partition()} offset={msg.offset()}")


for i in range(1, 21):
    txn = {
        "txn_id": f"TXN{1000 + i}",
        "account": f"ACC{random.randint(100, 105)}",
        "amount": round(random.uniform(100, 10000), 2),
        "status": random.choice(["SUCCESS", "PENDING", "FAILED"]),
        "timestamp": datetime.now().isoformat(timespec="seconds"),
    }
    producer.produce(config.PAYMENT_TOPIC,
                     key=txn["account"].encode(),   # same account -> same partition (ordering)
                     value=json.dumps(txn).encode(),
                     callback=delivery_report)
    print(f"Queued {txn['txn_id']} (batched, waits up to linger.ms)")
    producer.poll(0)

producer.flush()
print(f"\nSummary: {success} delivered, {failed} failed")
