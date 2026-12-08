"""Trigger one scheduled DAG run and print its task states and warehouse results."""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from airflow.models import DagRun, TaskInstance
from airflow.utils.session import create_session
from psycopg2.extras import RealDictCursor

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gleif_pipeline import connect_warehouse


DAG_ID = "gleif_company_links"
TASKS = ["ingest_raw", "build_staging", "check_quality", "apply_history", "verify_result"]


def poll_run(run_id):
    with create_session() as session:
        run = session.query(DagRun).filter_by(dag_id=DAG_ID, run_id=run_id).one_or_none()
        if not run:
            return None, {}
        tasks = (
            session.query(TaskInstance.task_id, TaskInstance.state)
            .filter_by(dag_id=DAG_ID, run_id=run_id)
            .all()
        )
        return run.state, dict(tasks)


def report_warehouse():
    with closing(connect_warehouse()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT b.batch_id, b.row_count AS expected_rows, count(r.row_no) AS raw_rows,
                   b.content_sha256 AS content_sha256
            FROM raw.batch b LEFT JOIN raw.relationship r USING (batch_id)
            GROUP BY b.batch_id ORDER BY b.snapshot_at
        """)
        raw_batches = cur.fetchall()
        cur.execute("""
            SELECT batch_id, snapshot_at, inserted_versions, closed_versions
            FROM ops.applied_batch ORDER BY snapshot_at
        """)
        applied = cur.fetchall()
        cur.execute("""
            SELECT count(*) AS history_rows,
                   count(*) FILTER (WHERE is_current) AS current_rows,
                   count(DISTINCT russian_lei) FILTER (WHERE is_current) AS unique_current_keys,
                   md5(string_agg(to_jsonb(h)::text, E'\\n' ORDER BY russian_lei, valid_from))
                     AS history_fingerprint
            FROM ods.relationship_history AS h
        """)
        history = cur.fetchone()
        print(json.dumps(dict(raw=raw_batches, applied=applied, **history),
                         indent=2, default=str, ensure_ascii=False))


def report_logs(run_id):
    base = Path(os.environ.get("AIRFLOW__LOGGING__BASE_LOG_FOLDER", "/opt/airflow/logs"))
    run_logs = base / f"dag_id={DAG_ID}" / f"run_id={run_id}"
    pattern = re.compile(r"INFO - (raw )?batch=|Finished running|PASS=|"
                         r"ERROR [A-Z]|^psycopg2\.errors\.|^CONTEXT:|^ValueError:")
    for task in TASKS:
        for log in sorted((run_logs / f"task_id={task}").glob("attempt=*.log")):
            for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
                if pattern.search(line):
                    print(f"[{task}] {line}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch_id")
    parser.add_argument("--timeout", type=int, default=600, help="seconds to wait for Airflow")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", args.batch_id):
        parser.error("Use a batch_id containing lowercase ASCII letters, digits or underscores.")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    run_id = f"manual__{args.batch_id}__{stamp}"
    subprocess.run(["airflow", "dags", "trigger", DAG_ID, "--run-id", run_id,
                    "--conf", json.dumps({"batch_id": args.batch_id})],
                   check=True, stdout=subprocess.DEVNULL)
    print(f"dag_id={DAG_ID} run_id={run_id} batch_id={args.batch_id}", flush=True)
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        state, tasks = poll_run(run_id)
        if state in {"success", "failed"}:
            for name in TASKS:
                print(f"{name}: {tasks.get(name)}")
            print(f"dag_state={state}")
            report_logs(run_id)
            report_warehouse()
            return 0 if state == "success" else 1
        time.sleep(2)
    print(f"Airflow did not reach a terminal state in {args.timeout}s. run_id={run_id}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
