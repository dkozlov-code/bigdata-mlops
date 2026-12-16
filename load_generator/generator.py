import csv
import gzip
import json
import os
import time
from itertools import cycle

from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA", "kafka:9092"),
        acks="all",
        value_serializer=lambda event: json.dumps(event).encode(),
    )
    rate = int(os.getenv("RATE", "25"))
    duration = int(os.getenv("DURATION", "60"))
    start = time.monotonic()
    with gzip.open("hourly.csv.gz", "rt") as source:
        for index, row in enumerate(cycle(csv.DictReader(source))):
            if index >= rate * duration:
                break
            time.sleep(max(0, start + index / rate - time.monotonic()))
            producer.send("taxi-hours", {"timestamp": row["timestamp"], "trips": int(row["trips"])}).get(timeout=10)
    producer.close()
    print(f"published={rate * duration}", flush=True)


if __name__ == "__main__":
    main()
