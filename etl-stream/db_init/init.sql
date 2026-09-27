BEGIN;

CREATE SCHEMA IF NOT EXISTS metropolia_stream;

CREATE TABLE IF NOT EXISTS metropolia_stream.dim_zone (
    zone_id          TEXT PRIMARY KEY,
    zone_center_lat  DOUBLE PRECISION,
    zone_center_lng  DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS metropolia_stream.accident_raw (
    dataset_id      TEXT NOT NULL,
    accident_id     TEXT NOT NULL,
    source_file     TEXT NOT NULL,
    source_kind     TEXT NOT NULL DEFAULT 'historical_replay',
    payload         JSONB NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (dataset_id, accident_id)
);

CREATE TABLE IF NOT EXISTS metropolia_stream.accident_transformed (
    dataset_id              TEXT NOT NULL,
    accident_id             TEXT NOT NULL,

    event_time_local        TIMESTAMP NOT NULL,
    source_start_time       TEXT NOT NULL,

    zone_id                 TEXT NOT NULL,
    start_lat               DOUBLE PRECISION,
    start_lng               DOUBLE PRECISION,

    severity                SMALLINT,
    weather_macro           TEXT,
    road_condition          TEXT,

    temperature_c           DOUBLE PRECISION,
    visibility_mi           DOUBLE PRECISION,
    wind_speed_mph          DOUBLE PRECISION,
    road_hazard_count       SMALLINT,

    historical_risk_label   TEXT,
    quality_flags           JSONB NOT NULL,

    processed_at            TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (dataset_id, accident_id),

    FOREIGN KEY (dataset_id, accident_id)
        REFERENCES metropolia_stream.accident_raw (
            dataset_id,
            accident_id
        )
);

CREATE INDEX IF NOT EXISTS idx_manual_stream_zone_time
ON metropolia_stream.accident_transformed (
    zone_id,
    event_time_local DESC
);

-- Message invalid disimpan agar tidak hilang diam-diam.
CREATE TABLE IF NOT EXISTS metropolia_stream.rejected_messages (
    topic           TEXT NOT NULL,
    partition_id    INTEGER NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    raw_message     BYTEA,
    reason          TEXT NOT NULL,
    rejected_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (topic, partition_id, kafka_offset)
);

-- Menggunakan lookup zona milik Streaming ETL.
CREATE OR REPLACE VIEW metropolia_stream.v_risk_features AS
SELECT
    t.*,
    z.zone_center_lat,
    z.zone_center_lng,
    (z.zone_id IS NOT NULL) AS zone_lookup_found,

    'preparation_weather_proxy'::TEXT AS road_condition_source,

    'pending_validated_model'::TEXT AS risk_detection_status,
    NULL::TEXT AS detected_risk_label,
    NULL::DOUBLE PRECISION AS recommended_speed_kmh

FROM metropolia_stream.accident_transformed t

LEFT JOIN metropolia_stream.dim_zone z
    ON t.zone_id = z.zone_id;

COMMIT;