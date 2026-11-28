"""Step 1: Raw CSV discovery, schema validation, row-identity tagging, and manifest generation.

Reads monthly CSV files from data/raw/ strictly read-only, validates required
columns and non-empty files, computes SHA-256 checksums, attaches stable
source-row identity (source_file, source_row_num, batch_id), and emits staged
extracted CSVs plus an ingestion manifest JSON.
"""

from __future__ import annotations

import csv
import hashlib
import json
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from config.config import PipelineConfig, load_config
from src.utils.logger import get_logger

REQUIRED_SOURCE_COLUMNS: tuple[str, ...] = (
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
)

EXTRACTED_METADATA_COLUMNS: tuple[str, ...] = (
    "source_file",
    "source_row_num",
    "batch_id",
)


class ExtractionError(ValueError):
    """Raised when raw input discovery, file integrity, or schema validation fails."""


@dataclass(frozen=True)
class FileExtractionMetadata:
    """Audit metadata for a single extracted CSV file."""

    source_file: str
    file_path: str
    size_bytes: int
    sha256: str
    row_count: int
    extracted_at: str


@dataclass(frozen=True)
class ExtractionManifest:
    """Batch-level ingestion manifest produced by Step 1 extraction."""

    batch_id: str
    extracted_at: str
    raw_dir: str
    staged_dir: str
    manifest_path: str
    total_files: int
    total_rows: int
    files: list[FileExtractionMetadata]

    def to_dict(self) -> dict:
        """Serialize manifest to a JSON-compatible dictionary."""
        return asdict(self)


def generate_batch_id(prefix: str = "batch") -> str:
    """Generate a unique, sortable batch identifier for a pipeline run."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    suffix = uuid.uuid4().hex[:8]
    return f"{prefix}_{ts}_{suffix}"


def _compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 digest of a file without loading it entirely into memory."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def discover_csv_files(raw_dir: Path) -> list[Path]:
    """Discover CSV files in raw_dir sorted deterministically by filename."""
    if not raw_dir.exists():
        raise ExtractionError(f"Raw data directory does not exist: {raw_dir}")
    if not raw_dir.is_dir():
        raise ExtractionError(f"Raw data path is not a directory: {raw_dir}")

    csv_files = sorted(
        (p for p in raw_dir.iterdir() if p.is_file() and p.suffix.lower() == ".csv"),
        key=lambda p: p.name,
    )
    if not csv_files:
        raise ExtractionError(f"No CSV files found in raw data directory: {raw_dir}")
    return csv_files


def validate_csv_header(csv_path: Path) -> list[str]:
    """Validate that a CSV file is non-empty and contains all required columns."""
    if csv_path.stat().st_size == 0:
        raise ExtractionError(f"Raw CSV file is empty (0 bytes): {csv_path}")

    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)

    if not header:
        raise ExtractionError(f"Raw CSV file is missing a header row: {csv_path}")

    normalized_header = [col.strip() for col in header]
    missing_cols = [col for col in REQUIRED_SOURCE_COLUMNS if col not in normalized_header]
    if missing_cols:
        raise ExtractionError(
            f"Raw CSV file '{csv_path.name}' is missing required columns: {missing_cols}. "
            f"Found: {normalized_header}"
        )
    return normalized_header


def extract_raw_files(
    raw_dir: Path | None = None,
    staging_root: Path | None = None,
    reports_dir: Path | None = None,
    batch_id: str | None = None,
    config: PipelineConfig | None = None,
) -> ExtractionManifest:
    """Extract all raw CSVs into a batch staging directory with row-level lineage.

    Preserves all raw CSV files unchanged, validates schemas and non-empty files,
    attaches (source_file, source_row_num, batch_id) to every row, and writes
    an ingestion manifest JSON.
    """
    cfg = config or load_config()
    effective_raw_dir = Path(raw_dir) if raw_dir is not None else cfg.paths.raw_dir
    effective_staging_root = (
        Path(staging_root)
        if staging_root is not None
        else (cfg.paths.processed_dir / "_staging")
    )
    effective_reports_dir = (
        Path(reports_dir) if reports_dir is not None else cfg.paths.reports_dir
    )
    effective_batch_id = batch_id or generate_batch_id()

    logger = get_logger(
        "extraction",
        log_level=cfg.log_level,
        log_file=cfg.paths.logs_dir / "pipeline.log",
        batch_id=effective_batch_id,
    )

    csv_files = discover_csv_files(effective_raw_dir)
    logger.info("Discovered %d raw CSV file(s) in %s", len(csv_files), effective_raw_dir)

    batch_staging_dir = effective_staging_root / effective_batch_id
    batch_staging_dir.mkdir(parents=True, exist_ok=True)
    effective_reports_dir.mkdir(parents=True, exist_ok=True)

    file_metadata_list: list[FileExtractionMetadata] = []
    total_rows = 0

    for csv_path in csv_files:
        header = validate_csv_header(csv_path)
        col_index = {col_name: idx for idx, col_name in enumerate(header)}
        checksum = _compute_sha256(csv_path)
        file_size = csv_path.stat().st_size
        staged_csv_path = batch_staging_dir / csv_path.name

        row_count = 0
        with (
            csv_path.open("r", encoding="utf-8-sig", newline="") as src_handle,
            staged_csv_path.open("w", encoding="utf-8", newline="") as dst_handle,
        ):
            reader = csv.reader(src_handle)
            next(reader)  # skip validated header

            writer = csv.writer(dst_handle)
            writer.writerow([*REQUIRED_SOURCE_COLUMNS, *EXTRACTED_METADATA_COLUMNS])

            for line_num, raw_row in enumerate(reader, start=1):
                if len(raw_row) < len(header):
                    # Pad trailing missing cells so malformed rows are never silently dropped
                    raw_row = list(raw_row) + [""] * (len(header) - len(raw_row))
                elif len(raw_row) > len(header):
                    raise ExtractionError(
                        f"Malformed CSV row in '{csv_path.name}' at data row {line_num}: "
                        f"expected {len(header)} columns, got {len(raw_row)}"
                    )

                ordered_values = [raw_row[col_index[col]] for col in REQUIRED_SOURCE_COLUMNS]
                writer.writerow([*ordered_values, csv_path.name, line_num, effective_batch_id])
                row_count += 1

        if row_count == 0:
            raise ExtractionError(
                f"Raw CSV file '{csv_path.name}' contains header only and 0 data rows."
            )

        extracted_ts = datetime.now(timezone.utc).isoformat()
        file_meta = FileExtractionMetadata(
            source_file=csv_path.name,
            file_path=str(csv_path.resolve()),
            size_bytes=file_size,
            sha256=checksum,
            row_count=row_count,
            extracted_at=extracted_ts,
        )
        file_metadata_list.append(file_meta)
        total_rows += row_count
        logger.info(
            "Extracted '%s': %d rows (sha256=%s...)",
            csv_path.name,
            row_count,
            checksum[:12],
        )

    manifest_path = effective_reports_dir / f"extraction_manifest_{effective_batch_id}.json"
    manifest = ExtractionManifest(
        batch_id=effective_batch_id,
        extracted_at=datetime.now(timezone.utc).isoformat(),
        raw_dir=str(effective_raw_dir.resolve()),
        staged_dir=str(batch_staging_dir.resolve()),
        manifest_path=str(manifest_path.resolve()),
        total_files=len(file_metadata_list),
        total_rows=total_rows,
        files=file_metadata_list,
    )

    with manifest_path.open("w", encoding="utf-8") as mf:
        json.dump(manifest.to_dict(), mf, indent=2)

    logger.info(
        "Extraction complete: %d files, %d total rows. Manifest saved to %s",
        manifest.total_files,
        manifest.total_rows,
        manifest_path,
    )
    return manifest


if __name__ == "__main__":
    result = extract_raw_files()
    print(
        f"Extraction finished: batch_id={result.batch_id}, "
        f"files={result.total_files}, rows={result.total_rows:,}"
    )
