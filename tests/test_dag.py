"""Automated tests for Phase 5 Airflow DAG structure and end-to-end task callables."""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

from config.config import PROJECT_ROOT
from tests.conftest import write_sample_csv
from tests.test_loading import isolated_pg_config  # noqa: F401 - reuse isolated schema fixture

DAG_FILE = PROJECT_ROOT / "airflow" / "dags" / "sales_etl_dag.py"


def _load_dag_module_with_optional_stub(monkeypatch: pytest.MonkeyPatch):
    """Import sales_etl_dag directly, providing minimal Airflow stubs only if Airflow is absent."""
    try:
        from airflow import DAG  # noqa: F401
    except ImportError:
        fake_airflow = types.ModuleType("airflow")
        fake_operators = types.ModuleType("airflow.operators")
        fake_python = types.ModuleType("airflow.operators.python")

        class _StubDAG:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.tasks = []

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

        class _StubPythonOperator:
            def __init__(self, task_id: str, python_callable, **kwargs):
                self.task_id = task_id
                self.python_callable = python_callable
                self.downstream_task_ids: list[str] = []

            def __rshift__(self, other):
                self.downstream_task_ids.append(other.task_id)
                return other

        fake_airflow.DAG = _StubDAG
        fake_python.PythonOperator = _StubPythonOperator
        monkeypatch.setitem(sys.modules, "airflow", fake_airflow)
        monkeypatch.setitem(sys.modules, "airflow.operators", fake_operators)
        monkeypatch.setitem(sys.modules, "airflow.operators.python", fake_python)

    spec = importlib.util.spec_from_file_location("test_sales_etl_dag_mod", DAG_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_dag_file_ast_configuration_and_task_order() -> None:
    """Verify DAG schedule=None, catchup=False, retries, and 6-task dependency chain in AST."""
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)

    dag_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "DAG"
    ]
    assert len(dag_calls) == 1
    kw_map = {kw.arg: kw.value for kw in dag_calls[0].keywords if kw.arg}

    assert isinstance(kw_map["schedule"], ast.Constant) and kw_map["schedule"].value is None
    assert isinstance(kw_map["catchup"], ast.Constant) and kw_map["catchup"].value is False
    assert isinstance(kw_map["max_active_runs"], ast.Constant) and kw_map["max_active_runs"].value == 1
    assert isinstance(kw_map["max_active_tasks"], ast.Constant) and kw_map["max_active_tasks"].value == 1

    expected_tasks = [
        "check_source_files",
        "extract_raw_data",
        "transform_with_pyspark",
        "validate_data_quality",
        "load_to_postgres",
        "generate_pipeline_stats",
    ]
    op_task_ids = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "PythonOperator"
        ):
            for kw in node.keywords:
                if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    op_task_ids.append(kw.value.value)
    assert op_task_ids == expected_tasks

    # Confirm default_args specifies retries=2
    assert '"retries": 2' in source


def test_resolve_batch_id_deterministic_and_supports_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch ID resolution is deterministic per run_id and honors explicit conf override."""
    mod = _load_dag_module_with_optional_stub(monkeypatch)

    b1 = mod.resolve_batch_id("manual__2026-11-26T10:00:00+00:00", "20261126")
    b2 = mod.resolve_batch_id("manual__2026-11-26T10:00:00+00:00", "20261126")
    b3 = mod.resolve_batch_id("manual__2026-11-26T11:00:00+00:00", "20261126")

    assert b1 == b2
    assert b1 != b3
    assert len(b1) <= 64
    assert mod.resolve_batch_id("run_1", "20261126", {"batch_id": "custom_batch_99"}) == "custom_batch_99"


def test_dag_tasks_end_to_end_small_fixture(
    spark,
    isolated_pg_config,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute all 6 DAG PythonOperator callables sequentially on an isolated small fixture."""
    # Prevent internal SparkSession.stop() inside task callables from tearing down
    # the session-scoped pytest SparkSession before subsequent test modules run.
    monkeypatch.setattr(spark, "stop", lambda: None)
    mod = _load_dag_module_with_optional_stub(monkeypatch)
    db_cfg, schema_mgr = isolated_pg_config
    schema_mgr.apply_schema()

    raw_dir = tmp_path / "raw"
    staging_root = tmp_path / "staging"
    processed_dir = tmp_path / "processed"
    quarantine_dir = tmp_path / "quarantine"
    reports_dir = tmp_path / "reports"

    write_sample_csv(
        raw_dir / "online_retail_2010_12.csv",
        [
            ["536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],
            ["536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],  # exact dup
            ["C536379", "D", "Discount", "-1", "2010-12-01 09:41:00", "27.50", "", "France"],  # cancel + NULL customer
        ],
    )

    # Route WarehouseConnectionManager in both DAG and loader to isolated PostgreSQL test schema.
    monkeypatch.setattr(mod, "WarehouseConnectionManager", lambda **kwargs: schema_mgr)
    monkeypatch.setattr(
        "src.loading.load.WarehouseConnectionManager",
        lambda db_config=None, log_level="INFO": schema_mgr,
    )

    xcom_store: dict[str, dict] = {}

    class _FakeTI:
        def xcom_pull(self, task_ids: str):
            return xcom_store[task_ids]

    dag_run = SimpleNamespace(
        run_id="manual__2026-11-26T12:00:00+00:00",
        conf={
            "batch_id": "dag_fixture_batch_01",
            "raw_dir": str(raw_dir),
            "staging_root": str(staging_root),
            "processed_dir": str(processed_dir),
            "quarantine_dir": str(quarantine_dir),
            "reports_dir": str(reports_dir),
        },
    )
    ctx = {"dag_run": dag_run, "ds_nodash": "20261126", "ti": _FakeTI()}

    xcom_store["check_source_files"] = mod.task_check_source_files(**ctx)
    xcom_store["extract_raw_data"] = mod.task_extract_raw_data(**ctx)
    xcom_store["transform_with_pyspark"] = mod.task_transform_with_pyspark(**ctx)
    xcom_store["validate_data_quality"] = mod.task_validate_data_quality(**ctx)
    xcom_store["load_to_postgres"] = mod.task_load_to_postgres(**ctx)
    summary = mod.task_generate_pipeline_stats(**ctx)

    assert summary["batch_id"] == "dag_fixture_batch_01"
    assert summary["status"] == "SUCCESS"
    assert summary["dq_status"] == "PASSED"
    assert summary["total_source_rows"] == 3
    assert summary["processed_records_count"] == 2
    assert summary["inserted_records_count"] == 2
    assert summary["rejected_records_count"] == 1
    assert summary["cancellations_count"] == 1
    assert summary["unidentified_customers_count"] == 1

    summary_file = reports_dir / "pipeline_execution_summary_dag_fixture_batch_01.json"
    assert summary_file.exists()
    persisted = json.loads(summary_file.read_text(encoding="utf-8"))
    assert persisted["audit_id"] == summary["audit_id"]
