#!/bin/bash
set -euo pipefail

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=api_password="$API_DB_PASSWORD" --set=ON_ERROR_STOP=1 <<'SQL'
SELECT format('CREATE ROLE iris_reader LOGIN PASSWORD %L', :'api_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'iris_reader')
\gexec
ALTER ROLE iris_reader PASSWORD :'api_password';
CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION iris;
GRANT CONNECT ON DATABASE iris TO iris_reader;
GRANT USAGE ON SCHEMA gold TO iris_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO iris_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE iris IN SCHEMA gold
  GRANT SELECT ON TABLES TO iris_reader;
ALTER ROLE iris_reader SET default_transaction_read_only = on;
ALTER ROLE iris_reader SET statement_timeout = '5s';
SQL
