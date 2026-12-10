"""
Step 0 (run once): create all Kafka topics used by the 10 programs.
Each topic gets 3 partitions so partitioning can be demonstrated.

Run:  python create_topics.py
"""
from confluent_kafka.admin import AdminClient, NewTopic
import config

TOPICS = [
    config.DEMO_TOPIC, config.ASYNC_TOPIC, config.IOT_TOPIC,
    config.PAYMENT_TOPIC, config.DEBIT_TOPIC, config.CREDIT_TOPIC,
    config.ORDERS_TOPIC, config.TEXT_INPUT_TOPIC, config.WORD_COUNT_TOPIC,
    config.STOCK_TOPIC, config.STOCK_STATS_TOPIC, config.ALERT_TOPIC,
]

admin = AdminClient({"bootstrap.servers": config.BOOTSTRAP_SERVERS})

new_topics = [NewTopic(t, num_partitions=3, replication_factor=1) for t in TOPICS]
futures = admin.create_topics(new_topics)

for topic, future in futures.items():
    try:
        future.result()
        print(f"Created topic: {topic}")
    except Exception as e:
        if "TOPIC_ALREADY_EXISTS" in str(e):
            print(f"Already exists: {topic}")
        else:
            print(f"Failed to create {topic}: {e}")

print("\nTopics on the broker:")
for name in sorted(admin.list_topics(timeout=10).topics):
    if not name.startswith("__"):
        print("  -", name)
