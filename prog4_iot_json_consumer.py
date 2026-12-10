"""
Program 4: Kafka consumer that reads JSON-formatted IoT sensor data,
performs JSON DESERIALIZATION, and generates alerts when the temperature
exceeds a threshold.

Start prog3_iot_json_producer.py in another terminal to supply data.

Run:  python prog4_iot_json_consumer.py      (Ctrl+C to stop)
"""
import json
from confluent_kafka import Consumer
import config

consumer = Consumer({
    "bootstrap.servers": config.BOOTSTRAP_SERVERS,
    "group.id": "iot-consumer-group",
    "auto.offset.reset": "earliest",
})
consumer.subscribe([config.IOT_TOPIC])
print(f"Reading from '{config.IOT_TOPIC}' (threshold = "
      f"{config.TEMPERATURE_THRESHOLD} C) ... Ctrl+C to stop\n")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error:", msg.error())
            continue

        try:
            reading = json.loads(msg.value().decode("utf-8"))   # JSON deserialization
        except json.JSONDecodeError:
            print("Skipping invalid JSON:", msg.value())
            continue

        sensor = reading["sensor_id"]
        temp = reading["temperature"]
        print(f"{sensor}: temperature={temp} C, humidity={reading['humidity']}%, "
              f"time={reading['timestamp']}")

        if temp > config.TEMPERATURE_THRESHOLD:
            print(f"  *** ALERT: High temperature on {sensor}: {temp} C ***")
except KeyboardInterrupt:
    print("\nStopping consumer.")
finally:
    consumer.close()
