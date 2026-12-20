import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from collections import Counter

from kafka import KafkaProducer
from pymongo import MongoClient


BASE_DIR = Path(__file__).resolve().parents[2]
DEFAULT_INPUT = BASE_DIR / "data" / "processed" / "events.jsonl"
TOPIC = "smartvision-events"
MONGO_URI = "mongodb://localhost:27017"
CONFIG_ID = "producer_control"


def main():
    parser = argparse.ArgumentParser(
        description="Send SmartVision events to Kafka"
    )
    parser.add_argument(
        "--input",
        default=str(DEFAULT_INPUT),
        help="Path to the JSONL events file"
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=50,
        help="Initial publishing rate in events per second"
    )
    args = parser.parse_args()

    if args.rate <= 0:
        raise ValueError("Rate must be greater than zero")

    input_path = Path(args.input)

    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    # Connect to MongoDB configuration
    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    mongo_client.admin.command("ping")

    config_collection = mongo_client["smartvision"]["system_config"]

    config_collection.update_one(
        {"_id": CONFIG_ID},
        {"$setOnInsert": {"rate": args.rate}},
        upsert=True
    )

    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1
    )

    futures = []
    partition_counts = Counter()

    current_rate = args.rate
    last_config_check = 0
    config_check_interval = 1.0

    next_send = time.monotonic()
    start_time = time.monotonic()
    sent_count = 0

    loop_id = str(uuid.uuid4())

    print(f"Reading events from: {input_path}")
    print(f"Kafka topic: {TOPIC}")
    print(f"Initial rate: {current_rate} events/second")
    print(f"Loop ID: {loop_id}")
    print("Dynamic rate control: enabled")
    print("Publishing events...\n")

    try:
        with input_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):

                if not line.strip():
                    continue

                # Check MongoDB for a new rate every second
                now = time.monotonic()

                if now - last_config_check >= config_check_interval:
                    config = config_collection.find_one(
                        {"_id": CONFIG_ID}
                    )

                    if config and "rate" in config:
                        new_rate = float(config["rate"])

                        if new_rate <= 0:
                            raise ValueError(
                                "MongoDB publishing rate must be positive"
                            )

                        if new_rate != current_rate:
                            current_rate = new_rate
                            next_send = now

                            print(
                                f"\nPublishing rate changed to "
                                f"{current_rate} events/second"
                            )

                    last_config_check = now

                event = json.loads(line)

                device_id = event.get("device_id")
                clip_id = event.get("clip_id")
                tracking_id = event.get("tracking_id")

                if (
                    device_id is None
                    or clip_id is None
                    or tracking_id is None
                ):
                    raise ValueError(
                        f"Missing device_id, clip_id or tracking_id "
                        f"at line {line_number}"
                    )

                event["loop_id"] = loop_id

                event["produced_at"] = (
                    datetime.now(timezone.utc)
                    .isoformat(timespec="milliseconds")
                    .replace("+00:00", "Z")
                )

                message_key = (
                    f"{device_id}|{clip_id}|{tracking_id}"
                )

                future = producer.send(
                    TOPIC,
                    key=message_key,
                    value=event
                )

                futures.append(future)
                sent_count += 1

                interval = 1.0 / current_rate
                next_send += interval

                delay = next_send - time.monotonic()

                if delay > 0:
                    time.sleep(delay)

        producer.flush()

        for future in futures:
            metadata = future.get(timeout=30)
            partition_counts[metadata.partition] += 1

        elapsed = time.monotonic() - start_time
        actual_rate = sent_count / elapsed if elapsed > 0 else 0

        print("\nPublishing completed successfully.")
        print(f"Messages sent: {sent_count}")
        print(f"Elapsed time: {elapsed:.2f} seconds")
        print(f"Actual average rate: {actual_rate:.2f} events/second")
        print("\nMessages per partition:")

        for partition in sorted(partition_counts):
            print(
                f"Partition {partition}: "
                f"{partition_counts[partition]} messages"
            )

    finally:
        producer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
