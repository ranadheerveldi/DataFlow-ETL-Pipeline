#!/usr/bin/env bash
set -euo pipefail

# Export safely URL-encoded DB URIs, then delegate to official Airflow entrypoint.
source /opt/airflow/export_db_uris.sh
exec /entrypoint "$@"
