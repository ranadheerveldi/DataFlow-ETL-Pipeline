"""Structured logging utility for DataFlow ETL Pipeline."""

from __future__ import annotations

import logging
import os
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

_LOG_FORMAT = (
    "%(asctime)s | %(levelname)-8s | %(name)s | batch=%(batch_id)s | %(message)s"
)
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


class _BatchContextFilter(logging.Filter):
    """Inject a default batch_id field if not provided via LoggerAdapter/extra."""

    def __init__(self, batch_id: str = "-") -> None:
        super().__init__()
        self.batch_id = batch_id

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "batch_id"):
            record.batch_id = self.batch_id
        return True


def get_logger(
    name: str,
    log_level: str | None = None,
    log_file: str | Path | None = None,
    batch_id: str = "-",
) -> logging.Logger:
    """Create or retrieve a configured logger with console and optional rotating file output.

    Args:
        name: Module or component logger name.
        log_level: Logging level name (defaults to LOG_LEVEL env var or INFO).
        log_file: Optional file path for persistent pipeline logs.
        batch_id: Execution batch identifier attached to log records.

    Returns:
        Configured logging.Logger instance.
    """
    level_name = (log_level or os.getenv("LOG_LEVEL", "INFO")).upper()
    numeric_level = getattr(logging, level_name, logging.INFO)

    logger = logging.getLogger(name)
    logger.setLevel(numeric_level)
    logger.propagate = False

    formatter = logging.Formatter(fmt=_LOG_FORMAT, datefmt=_DATE_FORMAT)

    # Refresh batch filter on repeated calls for the same logger name.
    logger.filters = [f for f in logger.filters if not isinstance(f, _BatchContextFilter)]
    logger.addFilter(_BatchContextFilter(batch_id=batch_id))

    has_stream_handler = any(
        isinstance(h, logging.StreamHandler) and not isinstance(h, RotatingFileHandler)
        for h in logger.handlers
    )
    if not has_stream_handler:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setLevel(numeric_level)
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

    if log_file is not None:
        target_path = Path(log_file).resolve()
        target_path.parent.mkdir(parents=True, exist_ok=True)
        has_file_handler = any(
            isinstance(h, RotatingFileHandler)
            and Path(getattr(h, "baseFilename", "")).resolve() == target_path
            for h in logger.handlers
        )
        if not has_file_handler:
            file_handler = RotatingFileHandler(
                target_path,
                maxBytes=10 * 1024 * 1024,
                backupCount=5,
                encoding="utf-8",
            )
            file_handler.setLevel(numeric_level)
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)

    for handler in logger.handlers:
        handler.setLevel(numeric_level)

    return logger
