"""Parquet loading, SQL transformations, customer features and data quality checks."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
FIELDS = ("event_id", "transaction_id", "user_id", "account_id", "amount", "currency",
          "merchant_category", "transaction_type", "channel", "country", "city", "status",
          "event_timestamp", "ingestion_timestamp")


def connect():
    import psycopg2
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"),
                            port=int(os.getenv("POSTGRES_PORT", "55433")),
                            dbname=os.getenv("POSTGRES_DB", "transaction_de"),
                            user=os.getenv("POSTGRES_USER", "de_user"),
                            password=os.getenv("POSTGRES_PASSWORD", "de_local_password"), connect_timeout=10)


def files():
    root = Path(os.environ["DATA_LAKE_ROOT"]) / "silver/transactions_cleaned"
    paths = sorted(str(p) for p in root.rglob("*.parquet")
                   if not any(part.startswith("_") for part in p.relative_to(root).parts))
    if not paths:
        raise FileNotFoundError(f"No committed silver Parquet files under {root}")
    return paths


def load(paths):
    import pyarrow.parquet as pq
    from psycopg2.extras import execute_values
    loaded_rows = skipped = 0
    for path in paths:
        digest = hashlib.sha256()
        with open(path, "rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
        checksum = digest.hexdigest()
        with closing(connect()) as connection, connection, connection.cursor() as cursor:
            # Manifest and raw rows commit together; an exception rolls back both.
            cursor.execute("SELECT sha256 FROM raw.loaded_files WHERE source_file=%s", (path,))
            previous = cursor.fetchone()
            if previous:
                if previous[0] != checksum:
                    raise ValueError(f"Previously loaded immutable file changed: {path}")
                skipped += 1
                continue
            count = 0
            for batch in pq.ParquetFile(path).iter_batches(batch_size=1000, columns=list(FIELDS)):
                rows = [tuple(row.get(field) for field in FIELDS) + (path,) for row in batch.to_pylist()]
                execute_values(cursor, "INSERT INTO raw.transactions_raw (" + ",".join(FIELDS) + ",source_file) VALUES %s", rows)
                count += len(rows)
            cursor.execute("INSERT INTO raw.loaded_files(source_file,sha256,row_count) VALUES (%s,%s,%s)",
                           (path, checksum, count))
            loaded_rows += count
    return {"source_files": len(paths), "skipped_files": skipped, "raw_rows_loaded": loaded_rows}


def sql_transform(filename, table):
    with closing(connect()) as connection, connection, connection.cursor() as cursor:
        cursor.execute((ROOT / "postgres/transforms" / filename).read_text(encoding="utf-8"))
        cursor.execute("SELECT COUNT(*) FROM " + table)
        count = cursor.fetchone()[0]
    return {"rows": count}


def quality():
    from check_feature_tables import assert_feature_table_quality
    with closing(connect()) as connection:
        assert_feature_table_quality(connection)
    return {"checks_passed": 5}


def write_summary(load_result, core_result, feature_result, quality_result):
    result = {"load": load_result, "core": core_result, "features": feature_result, "quality": quality_result}
    path = Path(os.environ["DATA_LAKE_ROOT"]) / "warehouse.json"
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["reset"])
    parser.add_argument("--confirm-demo-reset", action="store_true")
    args = parser.parse_args()
    if not args.confirm_demo_reset:
        parser.error("Reset is destructive; explicitly pass --confirm-demo-reset for this project's test database")
    with closing(connect()) as connection, connection, connection.cursor() as cursor:
        cursor.execute("SELECT current_database()")
        if cursor.fetchone()[0] != "transaction_de":
            raise RuntimeError("Refusing to reset a database other than transaction_de")
        cursor.execute("TRUNCATE raw.transactions_raw, raw.loaded_files, core.cleaned_transactions, features.customer_transaction_features")
