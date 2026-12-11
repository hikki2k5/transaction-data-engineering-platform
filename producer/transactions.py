"""Deterministic JSON fixtures and a small acknowledged Kafka producer."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path


def valid_event(index, run_id):
    user = index % 20
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=index)
    return {"event_id": f"{run_id}-event-{index:08d}", "transaction_id": f"{run_id}-tx-{index:08d}",
            "user_id": f"user-{user:02d}", "account_id": f"account-{user:02d}",
            "amount": f"{100 + index % 900}.25", "currency": ("AUD", "USD", "VND")[user % 3],
            "merchant_category": ("GROCERY", "TRAVEL", "RETAIL", "DINING")[index % 4],
            "transaction_type": "ATM_WITHDRAWAL" if index % 5 == 0 else "CARD_PAYMENT",
            "channel": "MOBILE", "country": "VN" if index % 3 == 0 else "AU", "city": "Demo City",
            "status": "DECLINED" if index % 7 == 0 else "APPROVED",
            "event_timestamp": timestamp.isoformat(), "ingestion_timestamp": timestamp.isoformat()}


def messages(count, invalid, duplicates, run_id):
    for index in range(count):
        yield json.dumps(valid_event(index, run_id)), True
    for index in range(invalid):
        event = valid_event(count + index, run_id)
        case = index % 6
        if case == 0:
            yield "{broken-json", False
            continue
        if case == 1:
            event["amount"] = "0"
        elif case == 2:
            event["user_id"] = "   "
        elif case == 3:
            event["currency"] = "INVALID"
        elif case == 4:
            event["event_timestamp"] = "not-a-timestamp"
        else:
            event["channel"] = "INVALID"
        yield json.dumps(event), False
    for index in range(duplicates):
        yield json.dumps(valid_event(index % count, run_id)), True


def main():
    from confluent_kafka import Producer
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--invalid", type=int, default=12)
    parser.add_argument("--duplicates", type=int, default=5)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--topic", required=True)
    args = parser.parse_args()
    if args.count < 1 or min(args.invalid, args.duplicates) < 0:
        parser.error("Use positive count and nonnegative invalid/duplicates")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
                         "acks": "all", "enable.idempotence": True, "delivery.timeout.ms": 30000})
    delivered, failures = [], []
    def acknowledged(error, message):
        (failures if error else delivered).append(str(error) if error else message.offset())
    for index, (payload, _) in enumerate(messages(args.count, args.invalid, args.duplicates, args.run_id)):
        while True:
            try:
                producer.produce(args.topic, key=str(index), value=payload, callback=acknowledged)
                break
            except BufferError:
                producer.poll(.1)
        producer.poll(0)
    remaining = producer.flush(35)
    total = args.count + args.invalid + args.duplicates
    if remaining or failures or len(delivered) != total:
        raise RuntimeError(f"Kafka delivery failed: acknowledged={len(delivered)} expected={total}, pending={remaining}, errors={failures[:3]}")
    result = {"run_id": args.run_id, "unique_valid": args.count, "invalid": args.invalid,
              "duplicates": args.duplicates, "published": total, "acknowledged": len(delivered)}
    root = Path(os.getenv("DATA_LAKE_ROOT", "./data-lake"))
    root.mkdir(parents=True, exist_ok=True)
    (root / "producer.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
