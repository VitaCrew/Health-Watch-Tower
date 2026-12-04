#!/bin/sh
set -eu

psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres \
    -v migrator_password="$(cat /run/secrets/watchtower-migrator)" \
    -v runtime_password="$(cat /run/secrets/watchtower-runtime)" \
    -v openfga_password="$(cat /run/secrets/openfga-db)" <<'SQL'
CREATE ROLE watchtower_migrator LOGIN PASSWORD :'migrator_password';
CREATE ROLE watchtower_runtime LOGIN PASSWORD :'runtime_password';
CREATE ROLE openfga LOGIN PASSWORD :'openfga_password';
CREATE DATABASE watchtower OWNER watchtower_migrator;
CREATE DATABASE openfga OWNER openfga;
REVOKE CONNECT ON DATABASE watchtower FROM PUBLIC;
GRANT CONNECT ON DATABASE watchtower TO watchtower_runtime;
REVOKE CONNECT ON DATABASE openfga FROM PUBLIC;
SQL

psql -X -v ON_ERROR_STOP=1 -U postgres -d watchtower <<'SQL'
CREATE EXTENSION IF NOT EXISTS timescaledb;
ALTER DEFAULT PRIVILEGES FOR ROLE watchtower_migrator GRANT USAGE ON SCHEMAS TO watchtower_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE watchtower_migrator GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO watchtower_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE watchtower_migrator GRANT USAGE, SELECT ON SEQUENCES TO watchtower_runtime;
SQL
