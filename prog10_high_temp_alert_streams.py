"""
Program 10: Kafka Streams application that detects HIGH-TEMPERATURE events
from an IoT sensor stream and publishes ALERT messages to a separate topic.

Topology (consume -> filter -> map -> produce):
    iot-sensor-data  --->  [filter temp > threshold -> build alert]  --->  high-temp-alerts

Run (three terminals):
  python prog3_iot_json_producer.py                 -> sensor data source
  python prog10_high_temp_alert_streams.py          -> the streams application
  python prog10_high_temp_alert_streams.py --alerts -> reads the alert topic
"""
import json
import sys
from datetime import datetime
from confluent_kafka import Consumer, Producer
import config


def run_stream():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "high-temp-alert-app",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    consumer.subscribe([config.IOT_TOPIC])
    print(f"Alert app: '{config.IOT_TOPIC}' -> '{config.ALERT_TOPIC}' "
          f"(threshold {config.TEMPERATURE_THRESHOLD} C). Ctrl+C to stop\n")

    total, alerts = 0, 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            reading = json.loads(msg.value())
            total += 1

            # filter: keep only high-temperature readings
            if reading["temperature"] <= config.TEMPERATURE_THRESHOLD:
                print(f"OK     {reading['sensor_id']}: {reading['temperature']} C")
                continue

            # map: convert the reading into an alert message
            alert = {
                "alert": "HIGH_TEMPERATURE",
                "sensor_id": reading["sensor_id"],
                "temperature": reading["temperature"],
                "threshold": config.TEMPERATURE_THRESHOLD,
                "reading_time": reading["timestamp"],
                "alert_time": datetime.now().isoformat(timespec="seconds"),
            }
            producer.produce(config.ALERT_TOPIC, key=reading["sensor_id"].encode(),
                             value=json.dumps(alert).encode())
            producer.poll(0)
            alerts += 1
            print(f"ALERT  {reading['sensor_id']}: {reading['temperature']} C "
                  f"-> published to '{config.ALERT_TOPIC}'  ({alerts}/{total} readings)")
    except KeyboardInterrupt:
        print(f"\nProcessed {total} readings, raised {alerts} alerts.")
    finally:
        producer.flush()
        consumer.close()


def read_alerts():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "alert-viewer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([config.ALERT_TOPIC])
    print(f"Alerts on '{config.ALERT_TOPIC}' ... Ctrl+C to stop\n")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            a = json.loads(msg.value())
            print(f"!!! {a['alert']}: {a['sensor_id']} = {a['temperature']} C "
                  f"(threshold {a['threshold']} C) at {a['reading_time']}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    if "--alerts" in sys.argv:
        read_alerts()
    else:
        run_stream()
