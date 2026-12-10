"""
Program 6: In a credit-card transaction, two related events (DEBIT and CREDIT)
must be committed ATOMICALLY. Kafka producer demonstrating TRANSACTIONAL
publishing - either both events succeed together or both fail.

Run:
  python prog6_transactional_producer.py            -> commits a transaction
  python prog6_transactional_producer.py --fail     -> simulates an error, aborts
  python prog6_transactional_producer.py --read     -> shows only COMMITTED events
                                                       (isolation.level=read_committed)
"""
import json
import sys
import uuid
from datetime import datetime
from confluent_kafka import Producer, Consumer
import config


def run_transaction(simulate_failure):
    producer = Producer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "transactional.id": "credit-card-txn-producer",   # enables transactions
        "enable.idempotence": True,
        "acks": "all",
    })
    producer.init_transactions()

    txn_id = "TXN-" + uuid.uuid4().hex[:8].upper()
    amount = 2500.00
    now = datetime.now().isoformat(timespec="seconds")
    debit = {"txn_id": txn_id, "type": "DEBIT", "account": "CUSTOMER-123",
             "amount": amount, "timestamp": now}
    credit = {"txn_id": txn_id, "type": "CREDIT", "account": "MERCHANT-999",
              "amount": amount, "timestamp": now}

    producer.begin_transaction()
    print(f"Transaction {txn_id} started")
    try:
        producer.produce(config.DEBIT_TOPIC, key=txn_id.encode(), value=json.dumps(debit).encode())
        print("  Debit event sent :", debit)

        if simulate_failure:
            raise RuntimeError("Simulated failure before credit event!")

        producer.produce(config.CREDIT_TOPIC, key=txn_id.encode(), value=json.dumps(credit).encode())
        print("  Credit event sent:", credit)

        producer.commit_transaction()
        print(f"COMMITTED: both debit and credit for {txn_id} are now visible.")
    except Exception as e:
        print("ERROR:", e)
        producer.abort_transaction()
        print(f"ABORTED: neither debit nor credit for {txn_id} will be visible "
              f"to read_committed consumers.")


def read_committed():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "txn-reader-" + uuid.uuid4().hex[:6],   # fresh group = read all
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",                # hide aborted messages
    })
    consumer.subscribe([config.DEBIT_TOPIC, config.CREDIT_TOPIC])
    print("Committed events (aborted ones are skipped). Ctrl+C to stop\n")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            print(f"[{msg.topic()}] {msg.value().decode()}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    if "--read" in sys.argv:
        read_committed()
    else:
        run_transaction(simulate_failure="--fail" in sys.argv)
