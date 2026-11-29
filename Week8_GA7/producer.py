"""
Kafka Producer - GA7 Streaming Pipeline
Reads input_data.csv, publishes to Kafka topic in batches of 10,
with 10 seconds between batches. Stops after 1000 records.
Usage: python3 producer.py P1
"""
import csv, json, sys, time
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BROKER = "10.128.0.4:9092"
TOPIC        = "txn-topic"
INPUT_FILE   = "input_data.csv"
BATCH_SIZE   = 10
BATCH_GAP    = 10      # seconds between batches
TOTAL_RECORDS = 1000

PRODUCER_ID = sys.argv[1] if len(sys.argv) > 1 else "P1"

def load_rows(path, limit):
    rows = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            rows.append(r)
            if len(rows) == limit:
                break
    return rows

def main():
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        linger_ms=5,
    )
    rows = load_rows(INPUT_FILE, TOTAL_RECORDS)
    print(f"[{PRODUCER_ID}] Connected to {KAFKA_BROKER} | topic={TOPIC} | rows loaded={len(rows)}", flush=True)

    sent = 0
    batch_no = 0
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i:i + BATCH_SIZE]
        batch_no += 1
        for rec in batch:
            rec["producer_id"] = PRODUCER_ID
            rec["sent_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            producer.send(TOPIC, key=PRODUCER_ID, value=rec)
        producer.flush()
        sent += len(batch)
        print(f"[{PRODUCER_ID}] {datetime.now().strftime('%H:%M:%S')} | batch {batch_no:3d} | "
              f"sent {len(batch)} records | total sent = {sent}/{TOTAL_RECORDS}", flush=True)
        if sent >= TOTAL_RECORDS:
            break
        time.sleep(BATCH_GAP)

    producer.flush()
    producer.close()
    print(f"[{PRODUCER_ID}] DONE. Published {sent} records. Producer stopped.", flush=True)

if __name__ == "__main__":
    main()
