BEGIN;

CREATE TEMP TABLE zone_lookup_import (
    zone_id          TEXT,
    zone_center_lat  DOUBLE PRECISION,
    zone_center_lng  DOUBLE PRECISION,
    total_records    TEXT
) ON COMMIT DROP;

COPY zone_lookup_import (
    zone_id,
    zone_center_lat,
    zone_center_lng,
    total_records
)
FROM '/lookup/zone.csv'
WITH (
    FORMAT CSV,
    HEADER TRUE,
    ENCODING 'UTF8'
);

INSERT INTO metropolia_stream.dim_zone (
    zone_id,
    zone_center_lat,
    zone_center_lng
)
SELECT
    TRIM(zone_id),
    zone_center_lat,
    zone_center_lng
FROM zone_lookup_import
WHERE zone_id IS NOT NULL
  AND TRIM(zone_id) <> ''

ON CONFLICT (zone_id)
DO UPDATE SET
    zone_center_lat = EXCLUDED.zone_center_lat,
    zone_center_lng = EXCLUDED.zone_center_lng;

COMMIT;