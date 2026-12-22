#!/bin/sh
set -eu
psql --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=api_password="$DB_API_PASSWORD" --set=worker_password="$DB_WORKER_PASSWORD" <<'SQL'
CREATE ROLE iip_api LOGIN PASSWORD :'api_password';
CREATE ROLE iip_worker LOGIN PASSWORD :'worker_password';
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO iip_api, iip_worker;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO iip_api;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, UPDATE ON TABLES TO iip_worker;
SQL
