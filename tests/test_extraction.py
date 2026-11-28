"""Automated tests for Step 1: Extraction (src/extraction/extract.py)."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

import pytest

from src.extraction.extract import (
    EXTRACTED_METADATA_COLUMNS,
    REQUIRED_SOURCE_COLUMNS,
    ExtractionError,
    extract_raw_files,
)
from tests.conftest import write_sample_csv


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_multi_file_extraction_and_lineage(tmp_path: Path) -> None:
    """Extracts multiple monthly CSVs, preserves raw files, and attaches lineage."""
    raw_dir = tmp_path / "raw"
    staging_dir = tmp_path / "staging"
    reports_dir = tmp_path / "reports"

    file1 = write_sample_csv(
        raw_dir / "online_retail_2010_12.csv",
        [
            ["536365", "85123A", "WHITE HEART", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],
            ["C536379", "D", "Discount", "-1", "2010-12-01 09:41:00", "27.5", "14527", "United Kingdom"],
        ],
    )
    file2 = write_sample_csv(
        raw_dir / "online_retail_2011_01.csv",
        [
            ["539993", "22386", "JUMBO BAG", "10", "2011-01-04 10:00:00", "1.95", "", "United Kingdom"],
        ],
    )

    hash1_before = _sha256(file1)
    hash2_before = _sha256(file2)

    manifest = extract_raw_files(
        raw_dir=raw_dir,
        staging_root=staging_dir,
        reports_dir=reports_dir,
        batch_id="test_batch_001",
    )

    assert manifest.batch_id == "test_batch_001"
    assert manifest.total_files == 2
    assert manifest.total_rows == 3
    assert Path(manifest.manifest_path).exists()

    # Original raw files must remain completely untouched.
    assert _sha256(file1) == hash1_before
    assert _sha256(file2) == hash2_before

    # Verify manifest JSON contents.
    manifest_json = json.loads(Path(manifest.manifest_path).read_text(encoding="utf-8"))
    assert manifest_json["total_rows"] == 3
    assert [f["source_file"] for f in manifest_json["files"]] == [
        "online_retail_2010_12.csv",
        "online_retail_2011_01.csv",
    ]

    # Verify staged rows preserve raw values and stable source_row_num.
    staged_file1 = Path(manifest.staged_dir) / "online_retail_2010_12.csv"
    with staged_file1.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0].keys()) == [*REQUIRED_SOURCE_COLUMNS, *EXTRACTED_METADATA_COLUMNS]
    assert len(rows) == 2
    assert rows[0]["source_file"] == "online_retail_2010_12.csv"
    assert rows[0]["source_row_num"] == "1"
    assert rows[1]["source_row_num"] == "2"
    assert rows[0]["batch_id"] == "test_batch_001"


def test_extraction_schema_validation_fails_on_missing_column(tmp_path: Path) -> None:
    """Rejects CSV files missing any required UCI Online Retail column."""
    raw_dir = tmp_path / "raw"
    write_sample_csv(
        raw_dir / "bad_schema.csv",
        [["536365", "85123A", "6"]],
        headers=["InvoiceNo", "StockCode", "Quantity"],
    )

    with pytest.raises(ExtractionError, match="missing required columns"):
        extract_raw_files(
            raw_dir=raw_dir,
            staging_root=tmp_path / "staging",
            reports_dir=tmp_path / "reports",
        )


def test_extraction_missing_directory_and_no_files(tmp_path: Path) -> None:
    """Fails cleanly when raw directory is missing or contains zero CSV files."""
    with pytest.raises(ExtractionError, match="does not exist"):
        extract_raw_files(
            raw_dir=tmp_path / "nonexistent",
            staging_root=tmp_path / "staging",
            reports_dir=tmp_path / "reports",
        )

    empty_dir = tmp_path / "empty_raw"
    empty_dir.mkdir()
    with pytest.raises(ExtractionError, match="No CSV files found"):
        extract_raw_files(
            raw_dir=empty_dir,
            staging_root=tmp_path / "staging",
            reports_dir=tmp_path / "reports",
        )


def test_extraction_fails_on_zero_byte_and_header_only_files(tmp_path: Path) -> None:
    """Rejects 0-byte CSV files and header-only CSV files without silent skipping."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    zero_byte = raw_dir / "empty.csv"
    zero_byte.write_text("", encoding="utf-8")

    with pytest.raises(ExtractionError, match="empty"):
        extract_raw_files(
            raw_dir=raw_dir,
            staging_root=tmp_path / "staging",
            reports_dir=tmp_path / "reports",
        )

    zero_byte.unlink()
    write_sample_csv(raw_dir / "header_only.csv", [])
    with pytest.raises(ExtractionError, match="0 data rows"):
        extract_raw_files(
            raw_dir=raw_dir,
            staging_root=tmp_path / "staging",
            reports_dir=tmp_path / "reports",
        )


def test_extraction_stable_row_identity_across_reruns(tmp_path: Path) -> None:
    """Repeated extractions attach identical (source_file, source_row_num) pairs."""
    raw_dir = tmp_path / "raw"
    write_sample_csv(
        raw_dir / "online_retail_2010_12.csv",
        [
            ["536365", "85123A", "ITEM A", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],
            ["536365", "85123A", "ITEM A", "6", "2010-12-01 08:26:00", "2.55", "17850", "United Kingdom"],
        ],
    )

    m1 = extract_raw_files(raw_dir=raw_dir, staging_root=tmp_path / "s1", reports_dir=tmp_path / "r1", batch_id="b1")
    m2 = extract_raw_files(raw_dir=raw_dir, staging_root=tmp_path / "s2", reports_dir=tmp_path / "r2", batch_id="b2")

    with (Path(m1.staged_dir) / "online_retail_2010_12.csv").open(encoding="utf-8") as f1:
        r1 = [(r["source_file"], r["source_row_num"]) for r in csv.DictReader(f1)]
    with (Path(m2.staged_dir) / "online_retail_2010_12.csv").open(encoding="utf-8") as f2:
        r2 = [(r["source_file"], r["source_row_num"]) for r in csv.DictReader(f2)]

    assert r1 == r2 == [
        ("online_retail_2010_12.csv", "1"),
        ("online_retail_2010_12.csv", "2"),
    ]
