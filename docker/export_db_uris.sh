#!/usr/bin/env bash
# URL-encode PostgreSQL credentials safely before Airflow initializes connections.
# Prevents special password characters (e.g. '@', ':', '/', '#') from breaking URIs.

if [[ -n "${AIRFLOW_DB_USER:-}" && -n "${AIRFLOW_DB_PASSWORD:-}" ]]; then
  eval "$(
    python - <<'PY'
import os, shlex
from urllib.parse import quote_plus

af_user = quote_plus(os.environ["AIRFLOW_DB_USER"])
af_pw = quote_plus(os.environ["AIRFLOW_DB_PASSWORD"])
af_host = os.environ.get("AIRFLOW_DB_HOST", "host.docker.internal")
af_port = os.environ.get("AIRFLOW_DB_PORT", "5432")
af_db = quote_plus(os.environ["AIRFLOW_DB_NAME"])

wh_user = quote_plus(os.environ["WAREHOUSE_DB_USER"])
wh_pw = quote_plus(os.environ["WAREHOUSE_DB_PASSWORD"])
wh_host = os.environ.get("WAREHOUSE_DB_HOST", "host.docker.internal")
wh_port = os.environ.get("WAREHOUSE_DB_PORT", "5432")
wh_db = quote_plus(os.environ["WAREHOUSE_DB_NAME"])

print(f"export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN={shlex.quote(f'postgresql+psycopg2://{af_user}:{af_pw}@{af_host}:{af_port}/{af_db}')}")
print(f"export AIRFLOW_CONN_DATAFLOW_POSTGRES={shlex.quote(f'postgresql://{wh_user}:{wh_pw}@{wh_host}:{wh_port}/{wh_db}')}")
PY
  )"
fi
