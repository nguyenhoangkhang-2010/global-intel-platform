-- The role the API logs in with: it can read what it serves and nothing else. Idempotent; run on every
-- start by the api-init service, because a database made before the API has no such role.
SELECT 'CREATE ROLE gip_api' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'gip_api') \gexec
ALTER ROLE gip_api WITH LOGIN PASSWORD :'password';
ALTER ROLE gip_api SET default_transaction_read_only = on;
ALTER ROLE gip_api SET statement_timeout = '5s';
ALTER ROLE gip_api SET timezone = 'UTC';

GRANT USAGE ON SCHEMA public TO gip_api;
GRANT SELECT ON observations, obs_hourly, alerts TO gip_api;

-- dbt replaces its tables on every run, and a grant goes with the old table. The default privileges
-- put it on each new one.
CREATE SCHEMA IF NOT EXISTS analytics;
GRANT USAGE ON SCHEMA analytics TO gip_api;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO gip_api;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO gip_api;
