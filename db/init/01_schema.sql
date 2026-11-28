-- Serving layer: TimescaleDB (time) + PostGIS (space) in one PostgreSQL.
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS postgis;

-- ---------------------------------------------------------------------------
-- observations: the canonical, normalized, long-format fact table.
-- One row = one metric of one station at one event time.
-- PK (obs_id, event_time) makes the Flink JDBC sink an idempotent upsert, so replays and
-- at-least-once redeliveries converge to the same state (effectively-once).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS observations (
    obs_id       text             NOT NULL,
    source       text             NOT NULL,
    domain       text             NOT NULL,   -- weather | air_quality | flood | hazard | traffic
    station_id   text             NOT NULL,
    metric       text             NOT NULL,
    value        double precision NOT NULL,
    unit         text,
    event_time   timestamptz      NOT NULL,
    lat          double precision NOT NULL,
    lon          double precision NOT NULL,
    geom         geography(Point, 4326),
    ingest_time  timestamptz,                -- when the connector fetched it from the source API
    processed_at timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (obs_id, event_time)
);

SELECT create_hypertable('observations', 'event_time',
                         chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS observations_station_metric_time
    ON observations (station_id, metric, event_time DESC);
CREATE INDEX IF NOT EXISTS observations_domain_time
    ON observations (domain, event_time DESC);
CREATE INDEX IF NOT EXISTS observations_geom
    ON observations USING GIST (geom);

-- geom is derived here so the streaming job only ships plain lon/lat columns.
CREATE OR REPLACE FUNCTION set_observation_geom() RETURNS trigger AS $$
BEGIN
    NEW.geom := ST_SetSRID(ST_MakePoint(NEW.lon, NEW.lat), 4326)::geography;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS observations_set_geom ON observations;
CREATE TRIGGER observations_set_geom
    BEFORE INSERT OR UPDATE ON observations
    FOR EACH ROW EXECUTE FUNCTION set_observation_geom();

-- ---------------------------------------------------------------------------
-- obs_1h: windowed aggregates computed by Flink (event-time tumbling windows).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS obs_1h (
    station_id   text             NOT NULL,
    metric       text             NOT NULL,
    window_start timestamptz      NOT NULL,
    window_end   timestamptz      NOT NULL,
    avg_value    double precision,
    min_value    double precision,
    max_value    double precision,
    n            bigint,
    PRIMARY KEY (station_id, metric, window_start)
);
SELECT create_hypertable('obs_1h', 'window_start',
                         chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);

-- ---------------------------------------------------------------------------
-- anomalies: statistical outliers flagged by the streaming job (rolling z-score per station+metric).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS anomalies (
    obs_id       text             PRIMARY KEY,
    domain       text             NOT NULL,
    station_id   text             NOT NULL,
    metric       text             NOT NULL,
    value        double precision NOT NULL,
    event_time   timestamptz      NOT NULL,
    window_mean  double precision,
    window_std   double precision,
    z_score      double precision,
    detected_at  timestamptz      NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS anomalies_time ON anomalies (event_time DESC);

-- ---------------------------------------------------------------------------
-- dq_rejects: every record that failed a data-quality rule, with the reason.
-- Nothing is silently dropped.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dq_rejects (
    obs_id       text             NOT NULL,
    source       text,
    domain       text,
    station_id   text,
    metric       text,
    value        double precision,
    event_time   timestamptz,
    reason       text             NOT NULL,
    rejected_at  timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (obs_id, reason)
);
CREATE INDEX IF NOT EXISTS dq_rejects_time ON dq_rejects (rejected_at DESC);
