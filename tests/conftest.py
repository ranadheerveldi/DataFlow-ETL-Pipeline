"""Shared pytest fixtures for DataFlow ETL Pipeline tests."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from src.extraction.extract import REQUIRED_SOURCE_COLUMNS
from src.transformation.transform import create_spark_session


@pytest.fixture(scope="session")
def spark():
    """Provide a single shared local SparkSession for fast unit test execution."""
    session = create_spark_session(
        app_name="DataFlow_Test_Suite",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def write_sample_csv(path: Path, rows: list[list[str]], headers: list[str] | None = None) -> Path:
    """Write a small synthetic CSV fixture with UCI Online Retail columns."""
    path.parent.mkdir(parents=True, exist_ok=True)
    header_row = headers if headers is not None else list(REQUIRED_SOURCE_COLUMNS)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header_row)
        writer.writerows(rows)
    return path
