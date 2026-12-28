"""Send every row of the Electric Vehicle CSV to Kafka as JSON."""
import csv
import json
from pathlib import Path

from kafka import KafkaProducer

CSV_PATH = Path(__file__).parent / "input" / "Electric_Vehicle_Population_Data.csv"
TOPIC = "electric_vehicles"


def main():
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda row: json.dumps(row).encode("utf-8"),
        linger_ms=50,
        batch_size=65536,
    )
    errors = []
    sent = 0
    with CSV_PATH.open(newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            producer.send(TOPIC, value=row).add_errback(errors.append)
            sent += 1
    producer.flush()  # one flush at the end
    producer.close()
    if errors:
        raise RuntimeError(f"{len(errors)} messages failed, first error: {errors[0]!r}")
    print(f"Sent {sent} rows to topic {TOPIC}")


if __name__ == "__main__":
    main()
