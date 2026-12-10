# Stream Processing and Analytics Lab (AI372IA): Kafka Programs in Python

There are 10 lab programs (1a, 1b, then 2–10), all written in Python with the `confluent-kafka` library.

| File | Program |
|------|---------|
| `config.py` | Shared settings: broker address, topic names, temperature threshold |
| `create_topics.py` | Creates all topics, each with 3 partitions (run this once) |
| `prog1a_hello_producer.py` | 1(a) Producer that sends "Hello World" messages to `demo.topic` without keys |
| `prog1b_hello_consumer.py` | 1(b) Consumer that reads `demo.topic` and prints each message |
| `prog2_async_producer_callback.py` | 2. Asynchronous producer that confirms delivery with a callback |
| `prog3_iot_json_producer.py` | 3. IoT sensor producer: JSON serialization and temperature alerts |
| `prog4_iot_json_consumer.py` | 4. IoT sensor consumer: JSON deserialization and temperature alerts |
| `prog5_reliable_payment_producer.py` | 5. Payment producer with acks, retries and batching |
| `prog6_transactional_producer.py` | 6. Transactional producer for a debit and credit pair (commit or abort) |
| `prog7_manual_commit_consumer.py` | 7. At-least-once consumer with manual offset commits |
| `prog8_word_count_streams.py` | 8. Streams app: word count (stateless and stateful steps) |
| `prog9_stock_stats_streams.py` | 9. Streams app: minimum, maximum and average stock price |
| `prog10_high_temp_alert_streams.py` | 10. Streams app: high-temperature events published to an alert topic |

> **About "Kafka Streams" in Python (programs 8–10):** Kafka Streams is a Java-only library.
> In Python, the same topology is built as a **consume → transform → produce** loop:
> read from an input topic, apply `filter`/`map`/`flatMap`/`groupBy`/`aggregate` steps,
> keep state in a dictionary (this plays the role of the state store), and write the results to an output topic.
> If the examiner asks, explain it this way.

---

## 1. One-time setup

### 1.1 Install Java and Kafka
1. Install **Java 17 or newer** and check it with `java -version`.
2. Download Kafka (for example, version 3.9.x or 4.x, the "binary" download) from https://kafka.apache.org/downloads and extract it.
   On Windows, extract it to a **short path** such as `C:\kafka`, because long paths break the `.bat` scripts.

### 1.2 Install the Python library
Open a terminal in this folder and run:
```
pip install -r requirements.txt
```

---

## 2. Start Kafka (every lab session)

These steps use KRaft mode, which needs no ZooKeeper. Run them from the Kafka folder.

### Linux / Mac
```bash
# only the FIRST time: format the storage
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties

# every time: start the broker (keep this terminal open)
bin/kafka-server-start.sh config/server.properties
```

### Windows (Command Prompt, inside `C:\kafka`)
```bat
:: only the FIRST time
bin\windows\kafka-storage.bat random-uuid
:: copy the printed id and use it below
bin\windows\kafka-storage.bat format --standalone -t <PASTE_ID_HERE> -c config\server.properties

:: every time (keep this window open)
bin\windows\kafka-server-start.bat config\server.properties
```

> In Kafka 3.x the file may be `config/kraft/server.properties`, and `--standalone` may not be needed.
> If your lab uses ZooKeeper, start `zookeeper-server-start` with `config/zookeeper.properties` first, then start the server.

Leave the broker running. Open **new terminals** in this folder to run the programs.

### Create the topics (once)
```
python create_topics.py
```
This creates every topic with 3 partitions. Kafka can also create topics automatically, but this script makes partitioning visible in the output.

If Kafka is not on `localhost:9092`, change `BOOTSTRAP_SERVERS` in `config.py`.

---

## 3. Running each program

On Linux, use `python3` where this guide says `python`. To stop a program that runs in a loop, press **Ctrl+C**.

### Program 1: Hello World producer and consumer
```
Terminal 1:  python prog1b_hello_consumer.py
Terminal 2:  python prog1a_hello_producer.py
```
- **1(a)** sends `Hello World 1` to `Hello World 10` **without a key**, so Kafka spreads them over the partitions.
- **1(b)** prints each message with its partition and offset.

### Program 2: Asynchronous producer with callbacks
```
python prog2_async_producer_callback.py
```
- `produce()` returns immediately, which is the **asynchronous** part. `poll()` and `flush()` run the callbacks.
- In the output, the "Sent (not yet confirmed)" lines appear first. The `[CALLBACK] Delivered ... partition=X offset=Y` lines follow when the broker acknowledges each message.

### Program 3: IoT sensor producer (JSON plus alerts)
```
python prog3_iot_json_producer.py
```
- Simulates 3 sensors and sends one reading per second as JSON (`json.dumps`). The sensor ID is used as the key.
- Prints `*** ALERT ***` when the temperature is above 40 °C. You can change the threshold in `config.py`.

### Program 4: IoT sensor consumer (JSON deserialization plus alerts)
```
Terminal 1:  python prog3_iot_json_producer.py
Terminal 2:  python prog4_iot_json_consumer.py
```
- Each message is turned back into a Python dictionary with `json.loads`, and an alert is printed when the temperature is above the threshold.

### Program 5: Reliable payment producer (acks, retries, batching)
```
python prog5_reliable_payment_producer.py
```
- The program prints its configuration: `acks=all`, `retries=5`, `enable.idempotence=true`, `linger.ms=100` and `batch.size=16384`.
- It sends 20 payment transactions. The account number is the key, so all transactions for one account go to the same partition and stay in order.
- An "ACK received" line is printed for each message, followed by a summary.

### Program 6: Transactional producer (atomic debit and credit)
```
python prog6_transactional_producer.py          # success: both events are committed
python prog6_transactional_producer.py --fail   # error after the debit: transaction aborted
python prog6_transactional_producer.py --read   # reader with isolation.level=read_committed
```
To demonstrate it, run the success case and the `--fail` case, then run `--read`.
Only the debit and credit pairs from **committed** transactions appear. The debit from the aborted transaction is hidden, because both events succeed together or neither does.

### Program 7: At-least-once delivery with manual offset commits
```
python prog7_manual_commit_consumer.py --produce          # 1. send 10 orders
python prog7_manual_commit_consumer.py --crash-after 3    # 2. commits 3 orders, processes the 4th, then "crashes" before committing it
python prog7_manual_commit_consumer.py                    # 3. restart: the 4th order is delivered AGAIN
```
- `enable.auto.commit=False` turns off automatic commits. The program commits each offset only **after** the message has been processed.
- In step 3, the order that was processed but not committed is delivered again. That is **at-least-once** delivery: no message is lost, but a message can be processed twice.
- After step 2, the restart can take about 10 seconds while the group rebalances.
- To run the demo again from the beginning, change `group.id` in the file.

### Program 8: Word count streams app
```
Terminal 1:  python prog8_word_count_streams.py
Terminal 2:  python prog8_word_count_streams.py --produce
             > hello kafka hello streams
             > kafka is fast
```
- **Stateless steps:** convert to lowercase, split into words (`flatMap`), and drop stop-words (`filter`).
- **Stateful step:** keep a running count for each word (`groupBy` + `count`).
- The updated counts are published to `word-count-output`. Press Ctrl+C in terminal 1 to print the final counts.

### Program 9: Stock market statistics streams app
```
Terminal 1:  python prog9_stock_stats_streams.py
Terminal 2:  python prog9_stock_stats_streams.py --produce
```
- The `--produce` mode sends simulated prices for INFY, TCS, RELIANCE and HDFC.
- The app groups prices by symbol and keeps a running **min, max and average** (calculated as sum ÷ count) for each one. It prints each update and publishes it to `stock-stats`.

### Program 10: High-temperature alert streams app
```
Terminal 1:  python prog3_iot_json_producer.py                  # sensor source
Terminal 2:  python prog10_high_temp_alert_streams.py           # streams app
Terminal 3:  python prog10_high_temp_alert_streams.py --alerts  # view the alert topic
```
- The app reads `iot-sensor-data`, keeps only readings above the threshold (**filter**), and turns each one into an alert message (**map**).
- The alerts are published to a **separate topic**, `high-temp-alerts`, which terminal 3 displays.

---

## 4. Useful Kafka command-line tools (optional, for showing results)
Linux uses the `.sh` scripts in `bin/`. Windows uses the `.bat` scripts in `bin\windows\`.
```bash
# list topics
bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
# describe a topic (shows its partitions)
bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic demo.topic
# read any topic from the beginning
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic word-count-output --from-beginning --property print.key=true
# show consumer group offsets and lag
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group orders-manual-commit-group
```

## 5. Troubleshooting
| Problem | Fix |
|---------|-----|
| `ModuleNotFoundError: confluent_kafka` | Run `pip install confluent-kafka` |
| `Connection refused` / `Broker transport failure` | The Kafka broker is not running. Start it (section 2) and check the address in `config.py` |
| A consumer shows nothing | The messages were already read by that group. Send new messages, or change `group.id` in the program |
| Program 6 hangs at `init_transactions` | The broker needs `transaction.state.log.replication.factor=1` and `transaction.state.log.min.isr=1` in `server.properties`. These are the defaults for a single broker |
| The Windows `.bat` script says "input line is too long" | Move Kafka to a short path such as `C:\kafka` |
