"""Airflow task entry points for the local GLEIF warehouse."""

import hashlib
import json
import logging
import os
import re
import subprocess
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg2
from psycopg2.extras import Json, execute_values


ROOT = Path("/opt/airflow/hw_2")
LOG = logging.getLogger(__name__)


def get_batch_id(dag_run):
    value = (dag_run.conf or {}).get("batch_id", "snapshot_a")
    if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise ValueError("Invalid batch_id; expected a lowercase fixture name")
    return value


def connect_warehouse():
    return psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.environ["WAREHOUSE_PORT"],
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        connect_timeout=15,
    )


def ingest_raw(dag_run):
    batch_id = get_batch_id(dag_run)
    fixture = json.loads((ROOT / "sample_data" / f"{batch_id}.json").read_text("utf-8"))
    if fixture["batch_id"] != batch_id:
        raise ValueError("Fixture batch_id does not match the requested batch")
    snapshot_at = datetime.fromisoformat(fixture["snapshot_at"])
    if snapshot_at.utcoffset() is None:
        raise ValueError("snapshot_at requires an explicit timezone")
    rows = fixture["rows"]
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("rows must be a list of JSON objects")
    if not rows:
        raise ValueError("Refusing to apply an empty company snapshot")
    canonical = json.dumps(fixture, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    with closing(connect_warehouse()) as connection, connection, connection.cursor() as cur:
        cur.execute(
            """INSERT INTO raw.batch (batch_id, snapshot_at, content_sha256, row_count)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (batch_id) DO NOTHING RETURNING batch_id""",
            (batch_id, snapshot_at, digest, len(rows)),
        )
        inserted = cur.fetchone() is not None
        if inserted:
            execute_values(
                cur,
                "INSERT INTO raw.relationship (batch_id, row_no, payload) VALUES %s",
                [(batch_id, n, Json(row)) for n, row in enumerate(rows, start=1)],
            )
        else:
            cur.execute(
                """SELECT content_sha256, snapshot_at, row_count,
                          (SELECT count(*) FROM raw.relationship r WHERE r.batch_id = b.batch_id)
                     FROM raw.batch b WHERE b.batch_id = %s""",
                (batch_id,),
            )
            if cur.fetchone() != (digest, snapshot_at, len(rows), len(rows)):
                raise ValueError(f"Existing raw batch {batch_id!r} differs from its fixture")
    LOG.info("raw batch=%s rows=%s sha256=%s inserted=%s", batch_id, len(rows), digest, inserted)


def build_staging():
    project_dir = str(ROOT / "dbt")
    with TemporaryDirectory(prefix="gleif-dbt-") as workdir:
        env = {
            **os.environ,
            "DBT_LOG_PATH": str(Path(workdir) / "logs"),
            "DBT_TARGET_PATH": str(Path(workdir) / "target"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DBT_USE_COLORS": "false",
        }
        result = subprocess.run(
            ["/opt/dbt/bin/dbt", "run", "--project-dir", project_dir, "--profiles-dir", project_dir],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        LOG.info("dbt output:\n%s", result.stdout)
        result.check_returncode()


def run_warehouse_step(dag_run, query):
    batch_id = get_batch_id(dag_run)
    with closing(connect_warehouse()) as connection, connection, connection.cursor() as cur:
        cur.execute(query, (batch_id,))
        summary = cur.fetchone()[0]
    LOG.info("batch=%s %s", batch_id, json.dumps(summary, ensure_ascii=False, sort_keys=True))
