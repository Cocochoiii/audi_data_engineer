import json
import os
import threading
import time
from flask import Flask, jsonify, Response
from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
VALIDATED_TOPIC = os.getenv("VALIDATED_TOPIC", "telemetry.validated")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts")
ANOMALY_THRESHOLD = float(os.getenv("ANOMALY_THRESHOLD", "95.0"))

processed_counter = Counter("autopulse_rules_processed_total", "Total validated events processed")
alerts_counter = Counter("autopulse_rules_alerts_total", "Total alerts generated")

app = Flask(__name__)


def build_alert(event: dict, reason: str) -> dict:
    return {
        "eventId": event.get("eventId"),
        "tenantId": event.get("tenantId"),
        "deviceId": event.get("deviceId"),
        "region": event.get("region"),
        "metric": event.get("metric"),
        "value": event.get("value"),
        "timestampMs": int(time.time() * 1000),
        "reason": reason,
    }


def run_consumer() -> None:
    consumer = KafkaConsumer(
        VALIDATED_TOPIC,
        bootstrap_servers=KAFKA_BROKERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="rules-group",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    )

    for message in consumer:
        event = message.value
        processed_counter.inc()
        value = float(event.get("value", 0.0))

        if value >= ANOMALY_THRESHOLD:
            alert = build_alert(event, "threshold_exceeded")
            producer.send(ALERTS_TOPIC, value=alert)
            alerts_counter.inc()


@app.get("/health")
def health() -> tuple[dict, int]:
    return {"status": "ok"}, 200


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)


@app.get("/ready")
def ready() -> tuple[dict, int]:
    return jsonify({"ready": True}), 200


if __name__ == "__main__":
    worker = threading.Thread(target=run_consumer, daemon=True)
    worker.start()
    app.run(host="0.0.0.0", port=5000)
