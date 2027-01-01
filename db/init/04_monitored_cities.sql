-- Operators' changes to the list of monitored cities, on top of config/cities.yaml:
--   a new id, active            -> the city is monitored too
--   the id of a configured city -> the row replaces it, or switches it off with active = false
--   no row (or a deleted one)   -> what the configuration says
--
-- The live connector does not read this table. Debezium publishes every change of it to Kafka and the
-- connector follows that topic (docker-compose.cdc.yml), so a change takes effect within seconds,
-- without a restart and without giving the ingestion a database login.
CREATE TABLE IF NOT EXISTS monitored_cities (
    id         text             PRIMARY KEY CHECK (id ~ '^[a-z][a-z0-9_]{1,30}$'),
    name       text             NOT NULL CHECK (name <> ''),
    country    text             NOT NULL CHECK (country ~ '^[A-Z]{2}$'),
    lat        double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon        double precision NOT NULL CHECK (lon BETWEEN -180 AND 180),
    active     boolean          NOT NULL DEFAULT true,
    updated_by text             NOT NULL DEFAULT current_user,
    updated_at timestamptz      NOT NULL DEFAULT now()
);

-- Updates and deletes then carry the whole previous row, so the topic is a complete history.
ALTER TABLE monitored_cities REPLICA IDENTITY FULL;

CREATE OR REPLACE FUNCTION touch_monitored_city() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    NEW.updated_by := current_user;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS monitored_cities_touch ON monitored_cities;
CREATE TRIGGER monitored_cities_touch
    BEFORE UPDATE ON monitored_cities
    FOR EACH ROW EXECUTE FUNCTION touch_monitored_city();

-- Written by the connector every few seconds. The slot only lets go of old WAL when the connector
-- confirms something, and this table changes even when the cities do not.
CREATE TABLE IF NOT EXISTS cdc_heartbeat (
    id int         PRIMARY KEY,
    at timestamptz NOT NULL
);
