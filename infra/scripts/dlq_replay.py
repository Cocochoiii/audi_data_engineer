import argparse
import json
from kafka import KafkaConsumer, KafkaProducer


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay deadletter events back to telemetry.raw")
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--deadletter-topic", default="deadletter")
    parser.add_argument("--target-topic", default="telemetry.raw")
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.deadletter_topic,
        bootstrap_servers=args.brokers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=args.brokers,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    )

    replayed = 0
    for message in consumer:
        event = message.value
        if event is None:
            continue
        event["replayed"] = True
        producer.send(args.target_topic, value=event)
        replayed += 1
        if replayed >= args.limit:
            break

    producer.flush()
    print(f"replayed={replayed}")


if __name__ == "__main__":
    main()
