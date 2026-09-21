-- =============================================================================
-- SKEMA DATA WAREHOUSE: KECELAKAAN LALU LINTAS AS + LOOKUP ZONA
-- Satu database, dua tabel + satu view:
--   dim_zone                       -> tabel referensi zona (dari Zone_Lookup/zone.csv)
--   monthly_zone_accident_summary  -> ringkasan bulanan per zona per label risiko
--   v_zone_accident_map            -> gabungan keduanya, siap dipakai untuk peta/visualisasi
-- =============================================================================

-- 1. TABEL DIMENSI: ZONA
CREATE TABLE IF NOT EXISTS dim_zone (
    -- ID zona, misal ZONE_33.9_-118.4 (kotak koordinat sekitar 0,1 derajat)
    zone_id          VARCHAR(50) PRIMARY KEY,
    -- Titik pusat zona
    zone_center_lat  DOUBLE PRECISION,
    zone_center_lng  DOUBLE PRECISION,
    -- Jumlah catatan kecelakaan di zona ini menurut file lookup
    total_records    INT
);

-- 2. TABEL FAKTA: RINGKASAN BULANAN
CREATE TABLE IF NOT EXISTS monthly_zone_accident_summary (
    -- Tanggal 1 pada bulan kejadian (misal 2016-07-01 = seluruh Juli 2016)
    accident_month         DATE         NOT NULL,
    -- Merujuk ke dim_zone.zone_id ('UNKNOWN' kalau data tidak punya zona)
    zone_id                VARCHAR(50)  NOT NULL,
    -- Label risiko dari data bersih (misal Waspada, Bahaya)
    risk_label             VARCHAR(50)  NOT NULL,

    -- Jumlah kecelakaan, dan berapa yang terjadi akhir pekan / di persimpangan
    total_accidents        INT          NOT NULL,
    weekend_accidents      INT          NOT NULL,
    junction_accidents     INT          NOT NULL,

    -- Rata-rata (boleh NULL kalau semua nilai di grup itu kosong/tidak wajar)
    avg_severity           NUMERIC(6, 2),
    avg_distance_mi        NUMERIC(10, 2),
    avg_duration_min       NUMERIC(12, 2),
    avg_temperature_c      NUMERIC(6, 2),
    avg_visibility_mi      NUMERIC(8, 2),
    avg_wind_speed_mph     NUMERIC(8, 2),
    avg_road_hazard_count  NUMERIC(8, 2),

    -- [SINTAKS KUNCI: COMPOSITE PRIMARY KEY] syarat agar UPSERT tidak membuat baris ganda
    PRIMARY KEY (accident_month, zone_id, risk_label)
);

-- 3. VIEW: gabungan fakta + koordinat zona (untuk peta/heatmap di tools visualisasi)
CREATE OR REPLACE VIEW v_zone_accident_map AS
SELECT
    s.accident_month,
    s.zone_id,
    z.zone_center_lat,
    z.zone_center_lng,
    s.risk_label,
    s.total_accidents,
    s.weekend_accidents,
    s.junction_accidents,
    s.avg_severity,
    s.avg_duration_min
FROM monthly_zone_accident_summary s
LEFT JOIN dim_zone z ON z.zone_id = s.zone_id;
