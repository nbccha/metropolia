-- =============================================================================
-- SKEMA DATA WAREHOUSE TARGET: ANALITIK KECELAKAAN LALU LINTAS AS (US ACCIDENTS)
-- =============================================================================

CREATE TABLE IF NOT EXISTS daily_accident_summary (
    -- Tanggal kecelakaan mulai terjadi (DATE murni: YYYY-MM-DD)
    accident_date DATE NOT NULL,

    -- Kode negara bagian AS (misal: CA, TX, FL)
    state VARCHAR(10) NOT NULL,

    -- Tingkat keparahan dampak ke lalu lintas: 1 (paling ringan) sampai 4 (paling berat)
    severity SMALLINT NOT NULL,

    -- Jumlah kecelakaan pada grup ini
    total_accidents INT NOT NULL,

    -- Berapa di antaranya terjadi malam hari / di persimpangan (junction)
    night_accidents INT NOT NULL,
    junction_accidents INT NOT NULL,

    -- Rata-rata panjang ruas jalan yang terdampak (mil)
    avg_distance_mi NUMERIC(10, 2),

    -- Rata-rata lama dampak ke lalu lintas (menit)
    avg_duration_min NUMERIC(12, 2),

    -- Rata-rata suhu (Celsius) dan jarak pandang (mil)
    avg_temperature_c NUMERIC(6, 2),
    avg_visibility_mi NUMERIC(8, 2),

    -- [SINTAKS KUNCI: COMPOSITE PRIMARY KEY]
    -- Kombinasi 3 kolom ini unik, syarat agar UPSERT (ON CONFLICT) tidak membuat baris ganda.
    PRIMARY KEY (accident_date, state, severity)
);
