"""
Synthetic E-Commerce Event Stream Producer (Jour 14)

Generates continuous e-commerce user activity events:
- event_id, event_time, event_type, product_id, customer_id_anonymized
- Configurable event cadence and count
- Controlled injection of malformed events (corrupt JSON, missing fields)
- Supports Kafka topic publication AND simulated directory streaming mode
"""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import random
import sys
import time
from typing import Dict, Optional, Tuple

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("stream_producer")

VALID_EVENT_TYPES = ["view", "add_to_cart", "purchase", "search", "remove_from_cart"]


def anonymize_customer(customer_id: str) -> str:
    """Hash customer_id with SHA-256 for anonymization."""
    return hashlib.sha256(customer_id.encode("utf-8")).hexdigest()[:16]


def generate_single_event(
    event_seq: int,
    anomaly_rate: float,
    products_count: int = 50,
    customers_count: int = 200,
    base_time: Optional[datetime] = None,
) -> Tuple[str, bool, Optional[str]]:
    """
    Generate an event dictionary (or malformed payload).
    Returns (payload_string, is_anomaly, anomaly_type)
    """
    event_id = f"EVT-{event_seq:08d}"
    if base_time is None:
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    else:
        now_utc = base_time.strftime("%Y-%m-%d %H:%M:%S")

    # Controlled anomaly injection
    if random.random() < anomaly_rate:
        anomaly_kind = random.choice(["corrupt_json", "missing_fields", "invalid_type"])

        if anomaly_kind == "corrupt_json":
            bad_json = f'{{"event_id": "{event_id}", "event_time": "{now_utc}", "CORRUPTED_JSON_CONTENT'
            return bad_json, True, "corrupt_json"

        elif anomaly_kind == "missing_fields":
            incomplete_event = {
                "event_id": event_id,
                "event_time": now_utc,
                "event_type": None,  # Missing type
                "product_id": None,
                "customer_id_anonymized": None,
            }
            return json.dumps(incomplete_event), True, "missing_fields"

        elif anomaly_kind == "invalid_type":
            bad_type_event = {
                "event_id": event_id,
                "event_time": now_utc,
                "event_type": "UNKNOWN_ACTION_99",
                "product_id": f"PROD-{random.randint(1, products_count):04d}",
                "customer_id_anonymized": anonymize_customer(f"CUST-{random.randint(1, customers_count):05d}"),
            }
            return json.dumps(bad_type_event), True, "invalid_type"

    # Nominal valid event
    event = {
        "event_id": event_id,
        "event_time": now_utc,
        "event_type": random.choice(VALID_EVENT_TYPES),
        "product_id": f"PROD-{random.randint(1, products_count):04d}",
        "customer_id_anonymized": anonymize_customer(f"CUST-{random.randint(1, customers_count):05d}"),
    }
    return json.dumps(event), False, None


def run_producer(
    bootstrap_servers: str = "localhost:9094",
    topic: str = "stream_events",
    total_events: int = 100,
    events_per_second: float = 10.0,
    anomaly_rate: float = 0.05,
    simulate_dir: Optional[str] = None,
    seed: int = 42,
) -> Dict[str, int]:
    """Run event producer to Kafka or to local streaming file landing."""
    random.seed(seed)
    sleep_interval = 1.0 / events_per_second if events_per_second > 0 else 0.0

    kafka_producer = None
    use_file_simulation = bool(simulate_dir)

    if not use_file_simulation and KAFKA_AVAILABLE:
        try:
            logger.info("Attempting connection to Kafka cluster at: %s...", bootstrap_servers)
            kafka_producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,
                acks=1,
                request_timeout_ms=5000,
            )
            logger.info("Connected to Kafka successfully. Publishing to topic '%s'.", topic)
        except Exception as exc:
            logger.warning("Could not reach Kafka broker (%s). Falling back to simulated streaming mode.", exc)
            use_file_simulation = True

    if use_file_simulation or kafka_producer is None:
        target_dir = Path(simulate_dir or "data/streaming/events_raw")
        target_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Operating in SIMULATED STREAMING mode -> Target directory: %s", target_dir)

    metrics = {
        "total_generated": 0,
        "published": 0,
        "anomalies": 0,
    }

    logger.info("Starting stream production: Target=%d events, Rate=%.1f evt/s, AnomalyRate=%.2f",
                total_events, events_per_second, anomaly_rate)

    batch_file_events = []
    file_batch_counter = 1
    # Base timestamp stepping forward by 1 minute per batch of 10 events
    # to allow streaming window state & watermark advancement
    base_sim_time = datetime(2026, 11, 15, 10, 0, 0, tzinfo=timezone.utc)

    try:
        for seq in range(1, total_events + 1):
            event_ts = base_sim_time + timedelta(minutes=(seq - 1) // 10)
            payload_str, is_anomaly, anomaly_kind = generate_single_event(
                seq, anomaly_rate, base_time=event_ts
            )
            metrics["total_generated"] += 1
            if is_anomaly:
                metrics["anomalies"] += 1

            if kafka_producer:
                kafka_producer.send(topic, value=payload_str)
                metrics["published"] += 1
            else:
                batch_file_events.append(payload_str)
                # Flush batch of 10 events to an individual JSON file for file-based streaming
                if len(batch_file_events) >= 10 or seq == total_events:
                    out_file = Path(simulate_dir or "data/streaming/events_raw") / f"events_batch_{file_batch_counter:05d}.json"
                    with open(out_file, "w", encoding="utf-8") as f:
                        f.write("\n".join(batch_file_events))
                    metrics["published"] += len(batch_file_events)
                    batch_file_events = []
                    file_batch_counter += 1

            if seq % 25 == 0 or seq == total_events:
                logger.info("Progress: %d/%d events produced (Anomalies: %d)",
                            seq, total_events, metrics["anomalies"])

            if sleep_interval > 0 and seq < total_events:
                time.sleep(sleep_interval)

        if kafka_producer:
            kafka_producer.flush(timeout=10)
            kafka_producer.close()

    except KeyboardInterrupt:
        logger.info("Producer interrupted by user.")

    logger.info("=== Producer Execution Summary ===")
    logger.info("Total Events Generated: %d", metrics["total_generated"])
    logger.info("Total Events Published: %d", metrics["published"])
    logger.info("Total Anomalies Injected: %d", metrics["anomalies"])

    return metrics


def main():
    parser = argparse.ArgumentParser(description="Synthetic E-Commerce Event Stream Producer")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9094", help="Kafka broker address")
    parser.add_argument("--topic", type=str, default="stream_events", help="Kafka topic name")
    parser.add_argument("--total-events", type=int, default=100, help="Total number of events to emit")
    parser.add_argument("--events-per-second", type=float, default=20.0, help="Cadence of event emission")
    parser.add_argument("--anomaly-rate", type=float, default=0.05, help="Fraction of malformed events (0.05 = 5%)")
    parser.add_argument("--simulate", action="store_true", help="Force local file simulation mode")
    parser.add_argument("--simulate-dir", type=str, default="data/streaming/events_raw", help="Target dir for simulation")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()

    target_sim_dir = args.simulate_dir if args.simulate else None
    run_producer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        total_events=args.total_events,
        events_per_second=args.events_per_second,
        anomaly_rate=args.anomaly_rate,
        simulate_dir=target_sim_dir,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
