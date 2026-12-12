"""Cross-platform Docker commands and one functional end-to-end smoke test."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import statistics
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / (".env" if (ROOT / ".env").exists() else ".env.example")
COMPOSE = ["docker", "compose", "-p", "transaction-de", "--env-file", str(ENV_FILE), "-f", str(ROOT / "infra/docker-compose.yml")]


def run(command, timeout=600):
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if result.returncode:
        raise RuntimeError("Command failed: " + " ".join(command) + "\n" + result.stdout[-6000:] + result.stderr[-6000:])
    return result.stdout.strip() or result.stderr.strip()


def compose(*args, timeout=600):
    return run(COMPOSE + list(args), timeout)


def execute(root, *args, timeout=600):
    return compose("exec", "-T", "-e", "DATA_LAKE_ROOT=" + root, "airflow", *args, timeout=timeout)


def inspect(root, action):
    return json.loads(execute(root, "python", "/opt/project/scripts/inspect_pipeline.py", action))


def wait_lake(root, expected, container):
    deadline = time.monotonic() + 300
    last = None
    while time.monotonic() < deadline:
        state = run(["docker", "inspect", "-f", "{{.State.Running}}", container])
        if state != "true":
            raise RuntimeError("Spark stopped unexpectedly\n" + run(["docker", "logs", "--tail", "100", container]))
        try:
            last = inspect(root, "lake")
            if all(last[key] == value for key, value in expected.items()) and last["checkpoint_committed"]:
                return last
            if any(last[key] > value for key, value in expected.items()):
                raise AssertionError(f"Unexpected extra records: {last} expected={expected}")
        except RuntimeError:
            pass  # A file may still be committing; bounded polling retries it.
        time.sleep(3)
    raise TimeoutError(f"Lake did not reach expected counts: last={last}, expected={expected}")


def start_stream(run_id, root):
    name = "transaction-de-stream-" + run_id
    compose("run", "-d", "--no-deps", "--name", name, "-e", "TRANSACTION_EVENTS_TOPIC=" + run_id,
            "-e", "DATA_LAKE_ROOT=" + root, "stream")
    return name


def stop_stream(name):
    run(["docker", "stop", "-t", "20", name])
    run(["docker", "rm", name])


def demo_up():
    print(compose("up", "-d", "--wait", "--wait-timeout", "300", "kafka", "postgres", "airflow"), flush=True)
    print(compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092",
                  "--create", "--if-not-exists", "--topic", "transaction_events", "--partitions", "3",
                  "--replication-factor", "1"), flush=True)
    name = "de-live-stream"
    existing = run(["docker", "ps", "-a", "--filter", "name=^/" + name + "$", "--format", "{{.Names}}"])
    if existing:
        container = json.loads(run(["docker", "inspect", name]))[0]
        config = container["Config"]
        env = dict(value.split("=", 1) for value in config.get("Env", []))
        if (config.get("Labels", {}).get("com.docker.compose.project") != "transaction-de"
                or env.get("TRANSACTION_EVENTS_TOPIC") != "transaction_events"
                or env.get("DATA_LAKE_ROOT") != "/data-lake/default"):
            raise RuntimeError("de-live-stream belongs to a different project or demo configuration; refusing to reuse it")
        bindings = container["HostConfig"].get("PortBindings", {}).get("4040/tcp") or []
        if not any(binding.get("HostIp") == "127.0.0.1" and binding.get("HostPort") == "4040" for binding in bindings):
            raise RuntimeError("de-live-stream lacks localhost:4040. Run 'docker stop de-live-stream', then "
                               "'docker rm de-live-stream', and retry demo-up. No volumes need deleting.")
        if not container["State"]["Running"]:
            print(run(["docker", "start", name]), flush=True)
        else:
            print("Reusing running Spark demo.", flush=True)
    else:
        print(compose("run", "-d", "--no-deps", "--name", name, "-p", "127.0.0.1:4040:4040", "stream"), flush=True)
    print("Airflow: http://localhost:8086 (unless AIRFLOW_HOST_PORT is overridden)")
    print("Spark UI: http://localhost:4040 (allow a few seconds for Spark startup)")


def airflow_run(root):
    logical_date = datetime.now(timezone.utc).isoformat()
    output = execute(root, "airflow", "dags", "test", "transaction_warehouse", logical_date)
    code = ("import sqlite3,json; c=sqlite3.connect('file:/opt/airflow/metadata/airflow.db?mode=ro',uri=True); "
            "r=c.execute(\"SELECT run_id,state FROM dag_run WHERE dag_id='transaction_warehouse' ORDER BY id DESC LIMIT 1\").fetchone(); "
            "tasks=c.execute(\"SELECT task_id,state FROM task_instance WHERE dag_id='transaction_warehouse' AND run_id=?\",(r[0],)).fetchall(); "
            "print(json.dumps({'state':r[1],'tasks':tasks}))")
    state = json.loads(execute(root, "python", "-c", code))
    if state["state"] != "success" or len(state["tasks"]) != 6 or any(s != "success" for _, s in state["tasks"]):
        raise RuntimeError("Airflow task verification failed: " + str(state) + "\n" + output[-4000:])
    return state


def pipeline():
    started = time.perf_counter()
    run_id = "de-" + str(time.time_ns())
    root = "/data-lake/" + run_id
    count, invalid, duplicates = 100, 12, 5
    active = None
    try:
        compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092",
                "--create", "--topic", run_id, "--partitions", "3", "--replication-factor", "1")
        execute(root, "python", "/opt/project/pipelines/warehouse.py", "reset", "--confirm-demo-reset")
        active = start_stream(run_id, root)
        producer = json.loads(execute(root, "python", "/opt/project/producer/transactions.py", "--topic", run_id,
                                       "--run-id", run_id, "--count", str(count), "--invalid", str(invalid),
                                       "--duplicates", str(duplicates)))
        expected = {"bronze": count + invalid + duplicates, "silver": count + duplicates, "quarantine": invalid}
        lake = wait_lake(root, expected, active)
        stop_stream(active)
        active = None
        first_started = time.perf_counter()
        first_dag = airflow_run(root)
        first_dag_seconds = time.perf_counter() - first_started
        first = inspect(root, "summary")
        verified = inspect(root, "verify")
        rerun_started = time.perf_counter()
        second_dag = airflow_run(root)
        rerun_seconds = time.perf_counter() - rerun_started
        second = inspect(root, "summary")
        replay_verified = inspect(root, "verify")
        assert second["load"]["raw_rows_loaded"] == 0, second
        assert second["load"]["skipped_files"] == lake["silver_files"], second
        assert verified["warehouse_counts"] == replay_verified["warehouse_counts"]
        result = {"run_id": run_id, "unique_valid_events": count, "invalid_events": invalid,
                  "duplicate_events": duplicates, "producer": producer,
                  "airflow_first": first_dag, "airflow_rerun": second_dag,
                  "warehouse_first": first, "warehouse_rerun": second,
                  "safe_rerun_verified": True, "verification": verified, "passed": True,
                  "timings_seconds": {"functional_run": time.perf_counter() - started,
                                      "first_dag": first_dag_seconds, "rerun_dag": rerun_seconds}}
        print(json.dumps(result, indent=2), flush=True)
        return result
    except Exception:
        if active:
            print(run(["docker", "logs", "--tail", "100", active]), file=sys.stderr)
        raise
    finally:
        if active:
            stop_stream(active)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up", "demo-up", "down", "status", "test", "e2e", "benchmark"])
    args = parser.parse_args()
    if args.action == "up":
        print(compose("build", "airflow", "stream", timeout=1800))
        print(compose("up", "-d", "--wait", "--wait-timeout", "300", "kafka", "postgres", "airflow"))
    elif args.action == "demo-up":
        demo_up()
    elif args.action == "down":
        print(compose("down"))  # Retains all volumes; never implicitly deletes data.
    elif args.action == "status":
        print(compose("ps"))
    elif args.action == "test":
        print(compose("exec", "-T", "airflow", "python", "-m", "unittest", "discover", "-s", "/opt/project/tests", "-v"))
    else:
        report = {"created_at": datetime.now(timezone.utc).isoformat(), "complete": False,
                  "runs": [], "failures": []}
        try:
            repetitions = 3 if args.action == "benchmark" else 1
            for index in range(repetitions):
                print(f"Functional run {index + 1}/{repetitions}: 100 valid, 12 invalid, 5 duplicates; two DAG runs", flush=True)
                report["runs"].append(pipeline())
            if args.action == "benchmark":
                report["scope"] = "Local small-fixture wall time including Spark startup, polling, validation and two DAG runs; not a load test. Images already built. Later runs may warm caches."
                report["median_seconds"] = {key: statistics.median(r["timings_seconds"][key] for r in report["runs"])
                                            for key in ("functional_run", "first_dag", "rerun_dag")}
            report["complete"] = True
        except Exception as error:
            report["failures"].append({"type": type(error).__name__, "message": str(error)})
            raise
        finally:
            path = ROOT / ("reports/benchmarks.json" if args.action == "benchmark" else "reports/verification.json")
            path.parent.mkdir(exist_ok=True)
            path.write_text(json.dumps(report, indent=2), encoding="utf-8")
            print(f"Report: {path}", flush=True)


if __name__ == "__main__":
    main()
