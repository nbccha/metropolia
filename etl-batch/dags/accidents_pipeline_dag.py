# ==============================================================================
# PIPELINE DAG AIRFLOW: US ACCIDENTS (DATA BERSIH) + ZONE LOOKUP - BATCH ETL
# ==============================================================================

from datetime import datetime, timedelta

from airflow import DAG, settings
from airflow.models import Connection
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# ID koneksi yang dipakai oleh semua task SQL di bawah
POSTGRES_CONN_ID = 'postgres_accident_conn'

default_args = {
    'owner': 'accident_analytics_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 9, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


def register_postgres_connection():
    """Mendaftarkan (atau memperbarui) koneksi ke database target langsung dari kode."""
    session = settings.Session()
    try:
        conn = session.query(Connection).filter(Connection.conn_id == POSTGRES_CONN_ID).first()
        if conn is None:
            conn = Connection(conn_id=POSTGRES_CONN_ID)
            session.add(conn)
        conn.conn_type = 'postgres'
        conn.host = 'target-postgres'       # nama service di docker-compose, BUKAN localhost
        conn.schema = 'accident_warehouse'  # untuk tipe Postgres, "schema" = nama database
        conn.login = 'de_user'
        conn.set_password('password123')
        conn.port = 5432                    # port di dalam jaringan Docker (bukan 5433)
        session.commit()
        print(f">> Koneksi '{POSTGRES_CONN_ID}' berhasil didaftarkan.")
    finally:
        session.close()


with DAG(
    dag_id='us_accidents_batch_pipeline',
    default_args=default_args,
    description='Pipeline Batch ETL Kecelakaan Lalu Lintas AS (data bersih) + Lookup Zona',
    schedule_interval='@hourly',
    catchup=False,
    # Hanya 1 run aktif dalam satu waktu. Kalau 2 run jalan bersamaan, keduanya menulis
    # ke tabel staging yang sama dan isinya bisa dobel.
    max_active_runs=1,
    tags=['accidents', 'zone', 'pyspark', 'postgres']
) as dag:

    # TASK 1: DAFTARKAN KONEKSI DATABASE
    task_register_conn = PythonOperator(
        task_id='register_postgres_connection',
        python_callable=register_postgres_connection
    )

    # TASK 2: PASTIKAN TABEL & VIEW WAREHOUSE ADA (isi sama dengan sql/init_accidents.sql)
    task_create_tables = SQLExecuteQueryOperator(
        task_id='create_warehouse_tables',
        conn_id=POSTGRES_CONN_ID,
        sql="""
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
        """
    )

    # TASK 3: PYSPARK (membaca folder data bersih + zone.csv -> 2 tabel staging)
    # execution_timeout: kalau macet lebih dari 1 jam, task dihentikan otomatis.
    task_pyspark_transform = BashOperator(
        task_id='run_pyspark_zone_accident_transform',
        bash_command='python /opt/airflow/scripts/spark_accidents_etl.py',
        execution_timeout=timedelta(hours=1)
    )

    # TASK 4: UPSERT TABEL DIMENSI ZONA (staging_dim_zone -> dim_zone)
    # DISTINCT ON = pengaman: 1 baris per kunci, supaya ON CONFLICT tidak error
    # "cannot affect row a second time" kalau staging kebetulan berisi kunci ganda.
    task_upsert_dim_zone = SQLExecuteQueryOperator(
        task_id='upsert_dim_zone',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            INSERT INTO dim_zone (zone_id, zone_center_lat, zone_center_lng, total_records)
            SELECT DISTINCT ON (zone_id)
                zone_id, zone_center_lat, zone_center_lng, total_records
            FROM staging_dim_zone
            ORDER BY zone_id
            ON CONFLICT (zone_id)
            DO UPDATE SET
                zone_center_lat = EXCLUDED.zone_center_lat,
                zone_center_lng = EXCLUDED.zone_center_lng,
                total_records   = EXCLUDED.total_records;
        """
    )

    # TASK 5: UPSERT TABEL FAKTA (staging_zone_accident_summary -> monthly_zone_accident_summary)
    task_upsert_summary = SQLExecuteQueryOperator(
        task_id='upsert_zone_accident_summary',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            INSERT INTO monthly_zone_accident_summary (
                accident_month, zone_id, risk_label,
                total_accidents, weekend_accidents, junction_accidents,
                avg_severity, avg_distance_mi, avg_duration_min,
                avg_temperature_c, avg_visibility_mi, avg_wind_speed_mph, avg_road_hazard_count
            )
            SELECT DISTINCT ON (accident_month, zone_id, risk_label)
                accident_month, zone_id, risk_label,
                total_accidents, weekend_accidents, junction_accidents,
                ROUND(avg_severity::numeric, 2),
                ROUND(avg_distance_mi::numeric, 2),
                ROUND(avg_duration_min::numeric, 2),
                ROUND(avg_temperature_c::numeric, 2),
                ROUND(avg_visibility_mi::numeric, 2),
                ROUND(avg_wind_speed_mph::numeric, 2),
                ROUND(avg_road_hazard_count::numeric, 2)
            FROM staging_zone_accident_summary
            ORDER BY accident_month, zone_id, risk_label
            ON CONFLICT (accident_month, zone_id, risk_label)
            DO UPDATE SET
                total_accidents       = EXCLUDED.total_accidents,
                weekend_accidents     = EXCLUDED.weekend_accidents,
                junction_accidents    = EXCLUDED.junction_accidents,
                avg_severity          = EXCLUDED.avg_severity,
                avg_distance_mi       = EXCLUDED.avg_distance_mi,
                avg_duration_min      = EXCLUDED.avg_duration_min,
                avg_temperature_c     = EXCLUDED.avg_temperature_c,
                avg_visibility_mi     = EXCLUDED.avg_visibility_mi,
                avg_wind_speed_mph    = EXCLUDED.avg_wind_speed_mph,
                avg_road_hazard_count = EXCLUDED.avg_road_hazard_count;
        """
    )

    # Urutan: koneksi -> tabel -> PySpark -> dimensi zona -> fakta ringkasan
    task_register_conn >> task_create_tables >> task_pyspark_transform >> task_upsert_dim_zone >> task_upsert_summary
