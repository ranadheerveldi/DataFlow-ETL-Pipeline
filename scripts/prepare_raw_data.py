"""Prepare monthly raw CSV files from the immutable UCI Online Retail Excel dataset.

This script reads the original Excel workbook strictly in read-only mode,
preserves all source columns and data anomalies unchanged (null CustomerID,
cancellations starting with 'C', negative/zero quantities and prices, exact
duplicates, etc.), and writes monthly CSV partitions into data/raw/.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import re
import sys
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.config import load_config
from src.utils.logger import get_logger

EXPECTED_HEADERS = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]

EXCEL_EPOCH = datetime(1899, 12, 30)
_CELL_COL_RE = re.compile(r"^([A-Z]+)")


def _col_letters_to_index(col_ref: str) -> int:
    """Convert Excel column letters (e.g., 'A', 'H') to a 0-based column index."""
    match = _CELL_COL_RE.match(col_ref)
    if not match:
        return 0
    idx = 0
    for ch in match.group(1):
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _excel_serial_to_timestamp_str(raw_val: str | float | int | datetime | None) -> str:
    """Convert an Excel date serial or datetime into 'YYYY-MM-DD HH:MM:SS'."""
    if raw_val is None or raw_val == "":
        return ""
    if isinstance(raw_val, datetime):
        return raw_val.strftime("%Y-%m-%d %H:%M:%S")
    text = str(raw_val).strip()
    try:
        serial = float(text)
    except ValueError:
        return text
    total_seconds = round(serial * 86400)
    dt = EXCEL_EPOCH + timedelta(seconds=total_seconds)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _format_clean_number(raw_val: str | float | int | None, is_integer_field: bool = False) -> str:
    """Format numeric cells cleanly without binary float artifacts like 2.5499999999999998."""
    if raw_val is None or raw_val == "":
        return ""
    if isinstance(raw_val, int) and not isinstance(raw_val, bool):
        return str(raw_val)
    text = str(raw_val).strip()
    if text == "":
        return ""
    try:
        num = float(text)
        dec = Decimal(str(round(num, 6)))
        if is_integer_field and dec == dec.to_integral_value():
            return str(int(dec))
        normalized = dec.normalize()
        # Avoid scientific notation (e.g., 1E+2) when formatting decimals as strings.
        formatted = format(normalized, "f")
        if "." in formatted:
            formatted = formatted.rstrip("0").rstrip(".")
        return formatted if formatted != "-0" else "0"
    except (ValueError, InvalidOperation):
        return text


def _iter_rows_openpyxl(excel_path: Path) -> Iterator[list[str]]:
    """Stream rows from an .xlsx file using openpyxl in read-only mode."""
    import openpyxl  # type: ignore

    wb = openpyxl.load_workbook(excel_path, read_only=True, data_only=True)
    try:
        ws = wb.active
        row_iter = ws.iter_rows(values_only=True)
        header_row = next(row_iter, None)
        if header_row is None:
            raise ValueError(f"Workbook {excel_path} is empty.")
        headers = [str(cell).strip() if cell is not None else "" for cell in header_row[:8]]
        if headers != EXPECTED_HEADERS:
            raise ValueError(f"Unexpected headers: {headers}. Expected: {EXPECTED_HEADERS}")

        for row in row_iter:
            padded = list(row[:8]) + [None] * max(0, 8 - len(row))
            yield [
                "" if padded[0] is None else str(padded[0]),
                "" if padded[1] is None else str(padded[1]),
                "" if padded[2] is None else str(padded[2]),
                _format_clean_number(padded[3], is_integer_field=True),
                _excel_serial_to_timestamp_str(padded[4]),
                _format_clean_number(padded[5], is_integer_field=False),
                _format_clean_number(padded[6], is_integer_field=True),
                "" if padded[7] is None else str(padded[7]),
            ]
    finally:
        wb.close()


def _iter_rows_xml_stream(excel_path: Path) -> Iterator[list[str]]:
    """Fallback streaming .xlsx reader using Python stdlib zipfile + ElementTree.

    Avoids external Excel dependencies when running in minimal environments while
    handling shared strings, inline strings, and sparse omitted cells.
    """
    with zipfile.ZipFile(excel_path, "r") as zf:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            with zf.open("xl/sharedStrings.xml") as ss_file:
                for _, elem in ET.iterparse(ss_file, events=("end",)):
                    if elem.tag.endswith("}si") or elem.tag == "si":
                        text_parts = [
                            t.text or ""
                            for t in elem.iter()
                            if t.tag.endswith("}t") or t.tag == "t"
                        ]
                        shared_strings.append("".join(text_parts))
                        elem.clear()

        sheet_name = "xl/worksheets/sheet1.xml"
        if sheet_name not in zf.namelist():
            candidates = sorted(n for n in zf.namelist() if n.startswith("xl/worksheets/sheet"))
            if not candidates:
                raise ValueError(f"No worksheet XML found inside {excel_path}")
            sheet_name = candidates[0]

        with zf.open(sheet_name) as sheet_file:
            is_header = True
            for _, elem in ET.iterparse(sheet_file, events=("end",)):
                if not (elem.tag.endswith("}row") or elem.tag == "row"):
                    continue

                row_values: list[str | None] = [None] * 8
                for cell in elem:
                    ref = cell.attrib.get("r", "")
                    col_idx = _col_letters_to_index(ref)
                    if col_idx >= 8:
                        continue
                    cell_type = cell.attrib.get("t")
                    raw_val: str | None = None

                    if cell_type == "inlineStr":
                        raw_val = "".join(
                            t.text or ""
                            for t in cell.iter()
                            if t.tag.endswith("}t") or t.tag == "t"
                        )
                    else:
                        v_elem = next(
                            (ch for ch in cell if ch.tag.endswith("}v") or ch.tag == "v"),
                            None,
                        )
                        if v_elem is not None and v_elem.text is not None:
                            if cell_type == "s":
                                raw_val = shared_strings[int(v_elem.text)]
                            else:
                                raw_val = v_elem.text

                    row_values[col_idx] = raw_val

                elem.clear()

                if is_header:
                    is_header = False
                    headers = [(val or "").strip() for val in row_values]
                    if headers != EXPECTED_HEADERS:
                        raise ValueError(
                            f"Unexpected headers: {headers}. Expected: {EXPECTED_HEADERS}"
                        )
                    continue

                yield [
                    "" if row_values[0] is None else str(row_values[0]),
                    "" if row_values[1] is None else str(row_values[1]),
                    "" if row_values[2] is None else str(row_values[2]),
                    _format_clean_number(row_values[3], is_integer_field=True),
                    _excel_serial_to_timestamp_str(row_values[4]),
                    _format_clean_number(row_values[5], is_integer_field=False),
                    _format_clean_number(row_values[6], is_integer_field=True),
                    "" if row_values[7] is None else str(row_values[7]),
                ]


def _sha256_file(path: Path) -> str:
    """Compute SHA-256 checksum of a file in streaming chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _month_partition_key(invoice_date_str: str) -> str:
    """Derive YYYY_MM partition suffix from formatted InvoiceDate string."""
    if len(invoice_date_str) >= 7 and invoice_date_str[4] == "-":
        year_month = invoice_date_str[:7].replace("-", "_")
        if year_month[:4].isdigit() and year_month[5:7].isdigit():
            return year_month
    return "unknown_date"


def export_excel_to_monthly_csvs(
    source_excel: Path,
    output_dir: Path,
    overwrite: bool = True,
) -> dict[str, int]:
    """Export Online Retail Excel workbook to monthly CSV files without altering source.

    Returns:
        Mapping of output CSV filename -> number of data rows written.
    """
    logger = get_logger("prepare_raw_data")

    if not source_excel.exists():
        raise FileNotFoundError(f"Source Excel dataset not found: {source_excel}")

    output_dir.mkdir(parents=True, exist_ok=True)
    source_hash_before = _sha256_file(source_excel)
    logger.info("Source Excel SHA-256 (before): %s", source_hash_before)

    existing_csvs = sorted(output_dir.glob("online_retail_*.csv"))
    if existing_csvs and not overwrite:
        raise FileExistsError(
            f"Found {len(existing_csvs)} existing CSVs in {output_dir}. Pass --overwrite to replace."
        )
    for old_csv in existing_csvs:
        old_csv.unlink()

    try:
        import openpyxl  # noqa: F401

        logger.info("Streaming Excel workbook using openpyxl: %s", source_excel)
        row_stream = _iter_rows_openpyxl(source_excel)
    except ImportError:
        logger.info(
            "openpyxl not installed in current environment; using stdlib XML streaming reader for %s",
            source_excel,
        )
        row_stream = _iter_rows_xml_stream(source_excel)

    writers: dict[str, tuple[object, csv.writer]] = {}
    row_counts: Counter[str] = Counter()

    try:
        for row in row_stream:
            month_key = _month_partition_key(row[4])
            filename = f"online_retail_{month_key}.csv"
            if filename not in writers:
                target_path = output_dir / filename
                handle = target_path.open("w", newline="", encoding="utf-8")
                writer = csv.writer(handle)
                writer.writerow(EXPECTED_HEADERS)
                writers[filename] = (handle, writer)
            writers[filename][1].writerow(row)
            row_counts[filename] += 1
    finally:
        for handle, _ in writers.values():
            handle.close()

    source_hash_after = _sha256_file(source_excel)
    if source_hash_before != source_hash_after:
        raise RuntimeError("Integrity check failed: source Excel checksum changed!")

    total_rows = sum(row_counts.values())
    logger.info(
        "Exported %d total rows across %d monthly CSV files into %s (source Excel preserved untouched).",
        total_rows,
        len(row_counts),
        output_dir,
    )
    return dict(sorted(row_counts.items()))


def main() -> None:
    """CLI entrypoint for raw dataset preparation."""
    cfg = load_config()
    parser = argparse.ArgumentParser(
        description="Export immutable Online Retail.xlsx into monthly raw CSV batches."
    )
    parser.add_argument(
        "--source",
        type=Path,
        default=cfg.paths.source_excel_path,
        help="Path to the original Online Retail.xlsx workbook.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=cfg.paths.raw_dir,
        help="Target directory for monthly CSV files.",
    )
    parser.add_argument(
        "--no-overwrite",
        action="store_true",
        help="Fail if online_retail_*.csv files already exist in output directory.",
    )
    args = parser.parse_args()

    counts = export_excel_to_monthly_csvs(
        source_excel=args.source,
        output_dir=args.output_dir,
        overwrite=not args.no_overwrite,
    )
    print("\nExported Monthly Raw CSV Summary:")
    for fname, cnt in counts.items():
        print(f"  {fname}: {cnt:,} rows")
    print(f"  TOTAL: {sum(counts.values()):,} rows")


if __name__ == "__main__":
    main()
