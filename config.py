"""
Shared settings for all lab programs.
Change BOOTSTRAP_SERVERS if Kafka is not running on localhost:9092.
"""

BOOTSTRAP_SERVERS = "localhost:9092"

# Topic names used by the programs
DEMO_TOPIC = "demo.topic"
ASYNC_TOPIC = "async-topic"
IOT_TOPIC = "iot-sensor-data"
PAYMENT_TOPIC = "payment-transactions"
DEBIT_TOPIC = "debit-events"
CREDIT_TOPIC = "credit-events"
ORDERS_TOPIC = "orders"
TEXT_INPUT_TOPIC = "text-input"
WORD_COUNT_TOPIC = "word-count-output"
STOCK_TOPIC = "stock-prices"
STOCK_STATS_TOPIC = "stock-stats"
ALERT_TOPIC = "high-temp-alerts"

TEMPERATURE_THRESHOLD = 40.0   # degrees Celsius
