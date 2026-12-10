"""
Program 3: Kafka producer that reads an IoT sensor stream, publishes structured
sensor readings using JSON SERIALIZATION, and generates ALERTS when the
temperature exceeds a threshold.

The sensor stream is simulated with random readings (one every second).

Run:  python prog3_iot_json_producer.py      (Ctrl+C to stop)
"""
import json
import random
import time
from datetime import datetime
from confluent_kafka import Producer
import config

SENSORS = ["sensor-1", "sensor-2", "sensor-3"]


def read_sensor(sensor_id):
    """Simulates reading one value from an IoT sensor."""
    return {
        "sensor_id": sensor_id,
        "temperature": round(random.uniform(25.0, 50.0), 2),
        "humidity": round(random.uniform(30.0, 90.0), 2),
        "timestamp": datetime.now().isoformat(timespec="seconds"),
    }


def delivery_report(err, msg):
    if err is not None:
        print("  Delivery failed:", err)


producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
print(f"Publishing sensor data to '{config.IOT_TOPIC}' "
      f"(threshold = {config.TEMPERATURE_THRESHOLD} C) ... Ctrl+C to stop\n")

try:
    while True:
        reading = read_sensor(random.choice(SENSORS))
        payload = json.dumps(reading)                 # JSON serialization

        producer.produce(config.IOT_TOPIC,
                         key=reading["sensor_id"].encode(),
                         value=payload.encode("utf-8"),
                         callback=delivery_report)
        producer.poll(0)
        print("Sent:", payload)

        if reading["temperature"] > config.TEMPERATURE_THRESHOLD:
            print(f"  *** ALERT: {reading['sensor_id']} temperature "
                  f"{reading['temperature']} C exceeds {config.TEMPERATURE_THRESHOLD} C ***")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nStopping producer.")
finally:
    producer.flush()
