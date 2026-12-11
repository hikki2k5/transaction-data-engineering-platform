"""Independent fixture reconciliation and warehouse assertions inside Docker."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "producer"), str(ROOT / "pipelines"), str(ROOT / "pipelines/data-quality")]
from transactions import messages, valid_event
import warehouse


def lake_summary(root):
    import pyarrow.parquet as pq
    bronze = list((root / "bronze").rglob("part-*.json"))
    quarantine = list((root / "quarantine").rglob("part-*.json"))
    silver = [p for p in (root / "silver").rglob("*.parquet") if "_temporary" not in p.parts]
    checkpoint = root / "checkpoints/transaction_streaming"
    offsets = [int(p.name) for p in (checkpoint / "offsets").glob("*") if p.name.isdigit()]
    commits = [int(p.name) for p in (checkpoint / "commits").glob("*") if p.name.isdigit()]
    return {"bronze": sum(sum(1 for _ in p.open()) for p in bronze),
            "silver": sum(pq.ParquetFile(p).metadata.num_rows for p in silver),
            "quarantine": sum(sum(1 for _ in p.open()) for p in quarantine), "silver_files": len(silver),
            "checkpoint_committed": bool(offsets and commits and max(commits) >= max(offsets))}


def expected_features(events):
    by_user = defaultdict(list)
    for event in events:
        by_user[event["user_id"]].append(event)
    result = {}
    for user, rows in by_user.items():
        snapshot = max(datetime.fromisoformat(r["event_timestamp"]) for r in rows)
        def window(delta):
            return [r for r in rows if datetime.fromisoformat(r["event_timestamp"]) >= snapshot - delta]
        minute5, hour, day, week, month = [window(delta) for delta in (
            timedelta(minutes=5), timedelta(hours=1), timedelta(hours=24), timedelta(days=7), timedelta(days=30))]
        amounts = [Decimal(r["amount"]) for r in week]
        avg = sum(amounts) / len(amounts)
        stddev = (sum((a - avg) ** 2 for a in amounts) / (len(amounts) - 1)).sqrt() if len(amounts) > 1 else None
        result[user] = {"tx_count_5min": len(minute5), "tx_count_1h": len(hour), "tx_count_24h": len(day),
                        "spend_24h": sum(Decimal(r["amount"]) for r in day), "avg_amount_7d": avg,
                        "max_amount_7d": max(amounts), "amount_stddev_7d": stddev,
                        "declined_tx_count_24h": sum(r["status"] == "DECLINED" for r in day),
                        "overseas_tx_count_30d": sum(r["country"] != "AU" for r in month),
                        "unique_merchant_count_7d": len({r["merchant_category"] for r in week}),
                        "cash_withdrawal_ratio_30d": Decimal(sum(r["transaction_type"] == "ATM_WITHDRAWAL" for r in month)) / len(month),
                        "last_transaction_at": snapshot, "feature_snapshot_at": snapshot}
    return result


def verify(root):
    import pyarrow.parquet as pq
    from psycopg2.extras import RealDictCursor
    from contextlib import closing
    from check_feature_tables import assert_feature_table_quality
    meta = json.loads((root / "producer.json").read_text())
    count, invalid, duplicates = meta["unique_valid"], meta["invalid"], meta["duplicates"]
    expected = list(messages(count, invalid, duplicates, meta["run_id"]))
    summary = lake_summary(root)
    assert summary["bronze"] == count + invalid + duplicates, summary
    assert summary["silver"] == count + duplicates, summary
    assert summary["quarantine"] == invalid, summary
    def json_records(folder):
        return [json.loads(line) for p in (root / folder).rglob("part-*.json") for line in p.read_text().splitlines()]
    bronze = json_records("bronze")
    assert Counter(row["raw_payload"] for row in bronze) == Counter(payload for payload, _ in expected)
    assert all(row["kafka_partition"] is not None and row["kafka_offset"] is not None for row in bronze)
    bad = json_records("quarantine")
    assert all(row["error_reason"].strip() for row in bad)
    assert Counter(row["raw_payload"] for row in bad) == Counter(p for p, valid in expected if not valid)
    silver = [row for file in warehouse.files() for row in pq.ParquetFile(file).read().to_pylist()]
    assert Counter(row["event_id"] for row in silver) == Counter(json.loads(p)["event_id"] for p, valid in expected if valid)
    fixtures = [valid_event(i, meta["run_id"]) for i in range(count)]
    with closing(warehouse.connect()) as connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
        counts = {}
        for table in ("raw.transactions_raw", "core.cleaned_transactions", "features.customer_transaction_features", "raw.loaded_files"):
            cursor.execute("SELECT COUNT(*) AS n FROM " + table)
            counts[table] = cursor.fetchone()["n"]
        assert counts["raw.transactions_raw"] == count + duplicates, counts
        assert counts["core.cleaned_transactions"] == count, counts
        assert counts["raw.loaded_files"] == summary["silver_files"], counts
        cursor.execute("SELECT * FROM core.cleaned_transactions")
        actual = {row["event_id"]: row for row in cursor.fetchall()}
        for event in fixtures:
            row = actual[event["event_id"]]
            for field in ("transaction_id", "user_id", "account_id", "currency", "status", "country", "transaction_type"):
                assert row[field] == event[field], (field, row, event)
            assert row["amount"] == Decimal(event["amount"])
            assert row["event_timestamp"] == datetime.fromisoformat(event["event_timestamp"])
        expected_rows = expected_features(fixtures)
        cursor.execute("SELECT * FROM features.customer_transaction_features")
        actual_features = {row["user_id"]: row for row in cursor.fetchall()}
        assert set(actual_features) == set(expected_rows)
        for user, features in expected_rows.items():
            for name, wanted in features.items():
                got = actual_features[user][name]
                if isinstance(wanted, Decimal):
                    tolerance = Decimal("0.005") if name in ("avg_amount_7d", "spend_24h", "max_amount_7d") else Decimal("0.000001")
                    assert abs(got - wanted) <= tolerance, (user, name, got, wanted)
                else:
                    assert got == wanted, (user, name, got, wanted)
        assert_feature_table_quality(connection)
        # Verify DQ actually rejects bad data, then roll back the injected change.
        cursor.execute("SAVEPOINT dq_test")
        cursor.execute("UPDATE features.customer_transaction_features SET tx_count_5min=-1 WHERE user_id=%s", (fixtures[0]["user_id"],))
        detected = False
        try:
            assert_feature_table_quality(connection)
        except AssertionError:
            detected = True
        cursor.execute("ROLLBACK TO SAVEPOINT dq_test")
        assert detected, "DQ failed to detect a negative feature count"
    return {"lake": summary, "warehouse_counts": counts, "all_feature_values_verified": True,
            "quarantine_payloads_verified": True, "negative_quality_test_passed": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["lake", "verify", "summary"])
    args = parser.parse_args()
    root = Path(os.environ["DATA_LAKE_ROOT"])
    if args.action == "lake":
        result = lake_summary(root)
    elif args.action == "verify":
        result = verify(root)
    else:
        result = json.loads((root / "warehouse.json").read_text())
    print(json.dumps(result))
