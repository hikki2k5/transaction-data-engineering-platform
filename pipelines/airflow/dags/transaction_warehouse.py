"""Ordered lake loading, SQL transformation, feature generation and quality tasks."""
from datetime import datetime, timedelta, timezone
from airflow.decorators import dag, task
import warehouse


@dag(dag_id="transaction_warehouse", schedule="@hourly", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, default_args={"retries": 1, "retry_delay": timedelta(seconds=5)},
     tags=["data-engineering"])
def transaction_warehouse():
    @task
    def discover():
        return warehouse.files()

    @task
    def load_raw(paths):
        return warehouse.load(paths)

    @task
    def transform_core(load_result):
        return warehouse.sql_transform("raw_to_core_cleaned_transactions.sql", "core.cleaned_transactions")

    @task
    def build_features(core_result):
        return warehouse.sql_transform("customer_transaction_features.sql", "features.customer_transaction_features")

    @task
    def check_quality(feature_result):
        return warehouse.quality()

    @task
    def summary(load_result, core_result, feature_result, quality_result):
        return warehouse.write_summary(load_result, core_result, feature_result, quality_result)

    loaded = load_raw(discover())
    core = transform_core(loaded)
    features = build_features(core)
    summary(loaded, core, features, check_quality(features))


transaction_warehouse()
