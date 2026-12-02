"""Olist pipeline DAG.

extract -> validate -> transform -> load_dims -> load_fact -> quality_check

The DAG holds NO business logic: every task calls one function from src/.
The load tasks use Jannat's module (src/load/loader.py). Until it is merged
they only log a warning, so the rest of the pipeline can already be tested.
"""
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from src.extract import run_extract
from src.quality import run_quality
from src.quality.checks import raise_if_failed
from src.transform import run_transform, run_validate

try:
    from src.load.loader import load_dimensions, load_fact, load_quality_report
    LOAD_ERROR = None
except ImportError as exc:          # load module not merged yet (or a library is missing)
    LOAD_ERROR = str(exc)

log = logging.getLogger("airflow.task")

# Folders inside the Airflow containers (docker-compose mounts ./data there).
# Set RAW_SUBDIR=sample in .env to test on the 1000-order sample first.
BASE = Path(os.getenv("DATA_DIR", "/opt/airflow/data"))
RAW = BASE / os.getenv("RAW_SUBDIR", "raw")
STAGING, CLEAN, STAR = BASE / "staging", BASE / "clean", BASE / "star"
REJECTED, QUALITY = BASE / "rejected", BASE / "quality"


def notify_failure(context):
    """Runs when a task fails after all its retries."""
    ti = context["task_instance"]
    log.error("Task %s failed in DAG %s (try %s): %s",
              ti.task_id, ti.dag_id, ti.try_number, context.get("exception"))


def t_extract():
    manifest = run_extract(RAW, STAGING)
    log.info("extract: %s", {k: v["rows"] for k, v in manifest.items()})


def t_validate():
    run_validate(STAGING, QUALITY)


def t_transform():
    manifest = run_transform(STAGING, CLEAN, STAR, REJECTED)
    log.info("transform: star=%s rejected=%s",
             {k: v["rows"] for k, v in manifest["star"].items()}, manifest["rejected"])


def t_load_dims():
    if LOAD_ERROR:
        log.warning("load_dims skipped, src/load is not available yet: %s", LOAD_ERROR)
        return
    load_dimensions(STAR)


def t_load_fact():
    if LOAD_ERROR:
        log.warning("load_fact skipped, src/load is not available yet: %s", LOAD_ERROR)
        return
    staged, inserted = load_fact(STAR)
    log.info("fact_sales: %d rows staged, %d newly inserted", staged, inserted)


def t_quality():
    report = run_quality(STAR, CLEAN, QUALITY, fail_on_error=False)
    if LOAD_ERROR:
        log.warning("quality report not stored in the database (no src/load yet)")
    else:
        load_quality_report(QUALITY / "quality_report.csv")
    raise_if_failed(report)         # fail the task AFTER the report is saved


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="olist_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["olist", "depi"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=t_extract)
    validate = PythonOperator(task_id="validate", python_callable=t_validate)
    transform = PythonOperator(task_id="transform", python_callable=t_transform)
    load_dims = PythonOperator(task_id="load_dims", python_callable=t_load_dims)
    load_fact_task = PythonOperator(task_id="load_fact", python_callable=t_load_fact)
    quality_check = PythonOperator(task_id="quality_check", python_callable=t_quality)

    extract >> validate >> transform >> load_dims >> load_fact_task >> quality_check
