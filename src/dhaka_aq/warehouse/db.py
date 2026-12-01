"""Small Postgres helpers: connections, SQL files, COPY, run logging."""
from __future__ import annotations

import io
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass

import pandas as pd
import psycopg2

from .. import alerts, config
from ..logging_setup import get_logger

log = get_logger("db")


def connect():
    return psycopg2.connect(**config.PG)


def run_sql_file(name: str) -> None:
    sql = (config.SQL_DIR / name).read_text()
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
    log.info("executed sql file %s", name)


def named_queries(name: str = "04_analytics.sql") -> dict[str, str]:
    text = (config.SQL_DIR / name).read_text()
    parts = re.split(r"^-- name: (\w+)\s*$", text, flags=re.M)
    return {n: body.strip().rstrip(";") for n, body in zip(parts[1::2], parts[2::2])}


def fetch_df(sql: str, params=None) -> pd.DataFrame:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def copy_df(df: pd.DataFrame, table: str) -> int:
    """Bulk load a DataFrame with COPY. Column order must match the DataFrame."""
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)
    cols = ", ".join(df.columns)
    with connect() as conn, conn.cursor() as cur:
        cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)
    return len(df)


def get_watermark(source: str, key: str):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT watermark FROM ops.ingest_watermark WHERE source=%s AND key=%s", (source, key))
        row = cur.fetchone()
    return row[0] if row else None


def set_watermark(source: str, key: str, value) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.ingest_watermark (source, key, watermark) VALUES (%s, %s, %s)
               ON CONFLICT (source, key) DO UPDATE SET watermark = EXCLUDED.watermark, updated_at = now()""",
            (source, key, value),
        )


@dataclass
class RunInfo:
    task: str
    rows: int = 0


@contextmanager
def logged_run(task: str):
    """Record start, finish, duration, rows and errors for a pipeline task in ops.pipeline_run_log."""
    run = RunInfo(task)
    start = time.time()
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ops.pipeline_run_log (task) VALUES (%s) RETURNING run_id", (task,))
        run_id = cur.fetchone()[0]
    status, error = "success", None
    try:
        yield run
    except Exception as exc:
        status, error = "failed", str(exc)[:1000]
        alerts.send(f"task {task} failed: {error}")
        raise
    finally:
        with connect() as conn, conn.cursor() as cur:
            cur.execute(
                """UPDATE ops.pipeline_run_log SET status=%s, finished_at=now(), duration_sec=%s,
                   rows_processed=%s, error_message=%s WHERE run_id=%s""",
                (status, round(time.time() - start, 2), run.rows, error, run_id),
            )
        log.info("task=%s status=%s rows=%s", task, status, run.rows)
