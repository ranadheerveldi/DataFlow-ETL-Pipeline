"""Apache Airflow DAG orchestrating the DataFlow batch ETL pipeline.

Calls the modular Phase 1-4 components directly without duplicating ETL logic:
1. check_source_files      -> discover_csv_files + WarehouseConnectionManager.check_connection
2. extract_raw_data        -> extract_raw_files
3. transform_with_pyspark  -> run_transformation
4. validate_data_quality   -> run_validation (DQ gate)
5. load_to_postgres        -> load_batch_to_postgres (idempotent staging + upsert)
6. generate_pipeline_stats -> verify pipeline_audit & write execution summary JSON

Scheduled as manual trigger only (schedule=None) because the UCI Online Retail
dataset is a fixed historical archive.
"""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

# Ensure project root is importable both inside Docker (/opt/airflow/dataflow)
# and when parsed locally from airflow/dags/.
_CANDIDATE_ROOT = Path(__file__).resolve().parents[2]
_DOCKER_ROOT = Path("/opt/airflow/dataflow")
for _root in (_DOCKER_ROOT, _CANDIDATE_ROOT):
    if (_root / "src").exists() and str(_root) not in sys.path:
        sys.path.insert(0, str(_root))
        break

from config.config import PipelineConfig, load_config
from src.database.db_connection import WarehouseConnectionManager
from src.extraction.extract import discover_csv_files, extract_raw_files
from src.loading.load import load_batch_to_postgres
from src.transformation.transform import run_transformation
from src.utils.logger import get_logger
from src.validation.validate import run_validation

DAG_ID = "dataflow_sales_etl_pipeline"


def resolve_batch_id(
    dag_run_id: str | None,
    ds_nodash: str | None,
    conf: dict[str, Any] | None = None,
) -> str:
    """Derive a retry-safe deterministic batch_id for an Airflow DAG run."""
    if conf and conf.get("batch_id"):
        return str(conf["batch_id"]).strip()
    date_part = (ds_nodash or datetime.now(timezone.utc).strftime("%Y%m%d")).replace("-", "")
    digest = hashlib.sha256((dag_run_id or "manual").encode("utf-8")).hexdigest()[:8]
    return f"airflow_{date_part}_{digest}"


def _conf_path(conf: dict[str, Any], key: str, default: Path) -> Path:
    raw = conf.get(key)
    return Path(str(raw)) if raw else default


def _on_task_failure(context: dict[str, Any]) -> None:
    """Log structured failure diagnostics without exposing credentials."""
    cfg = load_config()
    dag_run = context.get("dag_run")
    ti = context.get("task_instance")
    conf = getattr(dag_run, "conf", None) or {}
    batch_id = resolve_batch_id(
        getattr(dag_run, "run_id", None),
        context.get("ds_nodash"),
        conf,
    )
    logger = get_logger(
        "airflow_dag",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=batch_id,
    )
    exc = context.get("exception")
    logger.error(
        "Airflow task failed | dag_id=%s | task_id=%s | run_id=%s | error=%s",
        getattr(ti, "dag_id", DAG_ID),
        getattr(ti, "task_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        f"{type(exc).__name__}: {exc}" if exc else "unknown",
    )


def task_check_source_files(**context: Any) -> dict[str, Any]:
    """Verify raw CSV availability and warehouse PostgreSQL connectivity."""
    cfg: PipelineConfig = load_config()
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    batch_id = resolve_batch_id(
        getattr(dag_run, "run_id", None),
        context.get("ds_nodash"),
        conf,
    )
    raw_dir = _conf_path(conf, "raw_dir", cfg.paths.raw_dir)

    logger = get_logger(
        "airflow_dag",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=batch_id,
    )
    csv_files = discover_csv_files(raw_dir)
    conn_info = WarehouseConnectionManager(
        db_config=cfg.warehouse_db,
        log_level=cfg.log_level,
    ).check_connection()

    result = {
        "batch_id": batch_id,
        "raw_dir": str(raw_dir),
        "raw_file_count": len(csv_files),
        "warehouse_database": conn_info["database"],
        "warehouse_user": conn_info["user"],
    }
    logger.info("Preflight passed: %d CSV files, target DB=%s", len(csv_files), conn_info["database"])
    return result


def task_extract_raw_data(**context: Any) -> dict[str, Any]:
    """Run Step 1 extraction and return manifest metadata."""
    cfg = load_config()
    ti = context["ti"]
    preflight = ti.xcom_pull(task_ids="check_source_files")
    conf = getattr(context.get("dag_run"), "conf", None) or {}

    batch_id = preflight["batch_id"]
    raw_dir = Path(preflight["raw_dir"])
    staging_root = _conf_path(conf, "staging_root", cfg.paths.processed_dir / "_staging")
    reports_dir = _conf_path(conf, "reports_dir", cfg.paths.reports_dir)

    manifest = extract_raw_files(
        raw_dir=raw_dir,
        staging_root=staging_root,
        reports_dir=reports_dir,
        batch_id=batch_id,
        config=cfg,
    )
    return {
        "batch_id": manifest.batch_id,
        "staged_dir": manifest.staged_dir,
        "manifest_path": manifest.manifest_path,
        "total_files": manifest.total_files,
        "total_rows": manifest.total_rows,
    }


def task_transform_with_pyspark(**context: Any) -> dict[str, Any]:
    """Run Step 2 PySpark cleaning, classification, deduplication, and quarantine routing."""
    cfg = load_config()
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract_raw_data")
    conf = getattr(context.get("dag_run"), "conf", None) or {}

    metrics = run_transformation(
        staged_dir=Path(extract_meta["staged_dir"]),
        processed_dir=_conf_path(conf, "processed_dir", cfg.paths.processed_dir),
        quarantine_dir=_conf_path(conf, "quarantine_dir", cfg.paths.quarantine_dir),
        reports_dir=_conf_path(conf, "reports_dir", cfg.paths.reports_dir),
        batch_id=extract_meta["batch_id"],
        config=cfg,
    )
    return metrics.to_dict()


def task_validate_data_quality(**context: Any) -> dict[str, Any]:
    """Run Step 3 Data Quality validation and enforce the DQ gate."""
    cfg = load_config()
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract_raw_data")
    transform_meta = ti.xcom_pull(task_ids="transform_with_pyspark")
    conf = getattr(context.get("dag_run"), "conf", None) or {}

    report = run_validation(
        batch_id=transform_meta["batch_id"],
        processed_path=Path(transform_meta["processed_path"]),
        quarantine_path=Path(transform_meta["quarantine_path"]),
        manifest_path=Path(extract_meta["manifest_path"]),
        reports_dir=_conf_path(conf, "reports_dir", cfg.paths.reports_dir),
        raise_on_failure=True,
        config=cfg,
    )
    return {
        "batch_id": report.batch_id,
        "dq_status": report.dq_status,
        "total_source_rows": report.total_source_rows,
        "accepted_rows": report.accepted_rows,
        "quarantined_rows": report.quarantined_rows,
        "valid_sales_count": report.valid_sales_count,
        "cancellations_count": report.cancellations_count,
        "unidentified_customers_count": report.unidentified_customers_count,
        "zero_unit_price_count": report.zero_unit_price_count,
        "exact_duplicates_count": report.exact_duplicates_count,
        "passed_checks_count": report.passed_checks_count,
        "failed_checks_count": report.failed_checks_count,
    }


def task_load_to_postgres(**context: Any) -> dict[str, Any]:
    """Run Step 4 idempotent PostgreSQL staging + upsert load."""
    cfg = load_config()
    ti = context["ti"]
    transform_meta = ti.xcom_pull(task_ids="transform_with_pyspark")
    conf = getattr(context.get("dag_run"), "conf", None) or {}

    load_result = load_batch_to_postgres(
        batch_id=transform_meta["batch_id"],
        processed_path=Path(transform_meta["processed_path"]),
        reports_dir=_conf_path(conf, "reports_dir", cfg.paths.reports_dir),
        db_config=cfg.warehouse_db,
        config=cfg,
        ensure_schema=bool(conf.get("ensure_schema", False)),
    )
    return load_result.to_dict()


def task_generate_pipeline_stats(**context: Any) -> dict[str, Any]:
    """Verify persisted pipeline_audit row and write execution summary JSON."""
    cfg = load_config()
    ti = context["ti"]
    dq_meta = ti.xcom_pull(task_ids="validate_data_quality")
    load_meta = ti.xcom_pull(task_ids="load_to_postgres")
    conf = getattr(context.get("dag_run"), "conf", None) or {}

    batch_id = load_meta["batch_id"]
    run_number = int(load_meta["run_number"])
    reports_dir = _conf_path(conf, "reports_dir", cfg.paths.reports_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)

    mgr = WarehouseConnectionManager(db_config=cfg.warehouse_db, log_level=cfg.log_level)
    with mgr.transaction() as (_, cur):
        cur.execute(
            """
            SELECT audit_id, status, dq_status, total_source_rows,
                   processed_records_count, inserted_records_count,
                   updated_records_count, unchanged_records_count,
                   rejected_records_count
            FROM pipeline_audit
            WHERE batch_id = %s AND run_number = %s
            """,
            (batch_id, run_number),
        )
        row = cur.fetchone()

    if row is None:
        raise RuntimeError(
            f"Missing pipeline_audit record for batch_id={batch_id}, run_number={run_number}"
        )

    summary = {
        "dag_id": DAG_ID,
        "run_id": getattr(context.get("dag_run"), "run_id", "manual"),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "batch_id": batch_id,
        "audit_id": int(row[0]),
        "run_number": run_number,
        "status": str(row[1]),
        "dq_status": str(row[2]),
        "total_source_rows": int(row[3]),
        "processed_records_count": int(row[4]),
        "inserted_records_count": int(row[5]),
        "updated_records_count": int(row[6]),
        "unchanged_records_count": int(row[7]),
        "rejected_records_count": int(row[8]),
        "dq_checks_passed": dq_meta["passed_checks_count"],
        "dq_checks_failed": dq_meta["failed_checks_count"],
        "valid_sales_count": dq_meta["valid_sales_count"],
        "cancellations_count": dq_meta["cancellations_count"],
        "unidentified_customers_count": dq_meta["unidentified_customers_count"],
        "zero_unit_price_count": dq_meta["zero_unit_price_count"],
        "exact_duplicates_count": dq_meta["exact_duplicates_count"],
    }

    summary_path = reports_dir / f"pipeline_execution_summary_{batch_id}.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    logger = get_logger(
        "airflow_dag",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=batch_id,
    )
    logger.info(
        "Pipeline execution summary written to %s (audit_id=%d, inserted=%d, updated=%d, unchanged=%d)",
        summary_path.name,
        summary["audit_id"],
        summary["inserted_records_count"],
        summary["updated_records_count"],
        summary["unchanged_records_count"],
    )
    return summary


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "dataflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id=DAG_ID,
    description="DataFlow End-to-End Batch Sales ETL Pipeline (PySpark + DQ Gate + PostgreSQL)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["dataflow", "etl", "pyspark", "postgresql"],
) as dag:
    check_source_files = PythonOperator(
        task_id="check_source_files",
        python_callable=task_check_source_files,
    )
    extract_raw_data = PythonOperator(
        task_id="extract_raw_data",
        python_callable=task_extract_raw_data,
    )
    transform_with_pyspark = PythonOperator(
        task_id="transform_with_pyspark",
        python_callable=task_transform_with_pyspark,
    )
    validate_data_quality = PythonOperator(
        task_id="validate_data_quality",
        python_callable=task_validate_data_quality,
    )
    load_to_postgres = PythonOperator(
        task_id="load_to_postgres",
        python_callable=task_load_to_postgres,
    )
    generate_pipeline_stats = PythonOperator(
        task_id="generate_pipeline_stats",
        python_callable=task_generate_pipeline_stats,
    )

    (
        check_source_files
        >> extract_raw_data
        >> transform_with_pyspark
        >> validate_data_quality
        >> load_to_postgres
        >> generate_pipeline_stats
    )
