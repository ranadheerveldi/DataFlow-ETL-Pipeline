-- ==============================================================================
-- DataFlow ETL Pipeline - Safe Database & Role Provisioning Template
-- Run as a PostgreSQL superuser via psql with variables:
--   psql -h localhost -p 5432 -U postgres \
--     -v warehouse_user=dataflow_user -v warehouse_pw='YOUR_STRONG_PASSWORD' \
--     -v warehouse_db=dataflow_dw \
--     -v airflow_user=airflow_user -v airflow_pw='YOUR_AIRFLOW_PASSWORD' \
--     -v airflow_db=airflow_db \
--     -f sql/setup_databases.sql
--
-- Note: Existing roles and databases are NEVER dropped or overwritten.
-- ==============================================================================

SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L',
    :'warehouse_user',
    :'warehouse_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'warehouse_user') \gexec

SELECT format(
    'CREATE DATABASE %I OWNER %I',
    :'warehouse_db',
    :'warehouse_user'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'warehouse_db') \gexec

SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L',
    :'airflow_user',
    :'airflow_pw'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'airflow_user') \gexec

SELECT format(
    'CREATE DATABASE %I OWNER %I',
    :'airflow_db',
    :'airflow_user'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'airflow_db') \gexec
