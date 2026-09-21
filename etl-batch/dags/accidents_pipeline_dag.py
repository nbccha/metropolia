# ==============================================================================
# PIPELINE DAG AIRFLOW: AUTOMATED BATCH US ACCIDENTS ETL ORCHESTRATION (4 TASK)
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
    description='Pipeline Batch ETL Rekapitulasi Kecelakaan Lalu Lintas AS',
    schedule_interval='@daily',
    catchup=False,
    # Hanya 1 run yang boleh aktif dalam satu waktu. Kalau 2 run jalan bersamaan,
    # keduanya menulis ke tabel staging yang sama dan isinya bisa dobel.
    max_active_runs=1,
    tags=['accidents', 'pyspark', 'postgres']
) as dag:

    # TASK 1: DAFTARKAN KONEKSI DATABASE
    task_register_conn = PythonOperator(
        task_id='register_postgres_connection',
        python_callable=register_postgres_connection
    )

    # TASK 2: PASTIKAN TABEL WAREHOUSE ADA (IF NOT EXISTS, aman dijalankan berulang)
    task_create_tables = SQLExecuteQueryOperator(
        task_id='create_warehouse_tables',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            CREATE TABLE IF NOT EXISTS daily_accident_summary (
                accident_date       DATE           NOT NULL,
                state               VARCHAR(10)    NOT NULL,
                severity            SMALLINT       NOT NULL,
                total_accidents     INT            NOT NULL,
                night_accidents     INT            NOT NULL,
                junction_accidents  INT            NOT NULL,
                avg_distance_mi     NUMERIC(10, 2),
                avg_duration_min    NUMERIC(12, 2),
                avg_temperature_c   NUMERIC(6, 2),
                avg_visibility_mi   NUMERIC(8, 2),
                PRIMARY KEY (accident_date, state, severity)
            );
        """
    )

    # TASK 3: TRANSFORMASI PYSPARK (CSV 3 GB -> tabel staging)
    # execution_timeout: kalau macet lebih dari 1 jam, task dihentikan otomatis.
    task_pyspark_transform = BashOperator(
        task_id='run_pyspark_accident_transform',
        bash_command='python /opt/airflow/scripts/spark_accidents_etl.py',
        execution_timeout=timedelta(hours=1)
    )

    # TASK 4: UPSERT IDEMPOTEN (staging -> tabel warehouse)
    task_upsert_dwh = SQLExecuteQueryOperator(
        task_id='upsert_to_accident_warehouse',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            INSERT INTO daily_accident_summary (
                accident_date,
                state,
                severity,
                total_accidents,
                night_accidents,
                junction_accidents,
                avg_distance_mi,
                avg_duration_min,
                avg_temperature_c,
                avg_visibility_mi
            )
            SELECT DISTINCT ON (accident_date, state, severity)
                accident_date,
                state,
                severity,
                total_accidents,
                night_accidents,
                junction_accidents,
                ROUND(avg_distance_mi::numeric, 2),
                ROUND(avg_duration_min::numeric, 2),
                ROUND(avg_temperature_c::numeric, 2),
                ROUND(avg_visibility_mi::numeric, 2)
            FROM staging_accident_summary
            -- DISTINCT ON menyisakan 1 baris per kombinasi kunci. Ini pengaman:
            -- ON CONFLICT DO UPDATE menolak (error "cannot affect row a second time")
            -- kalau ada kombinasi kunci yang sama dua kali dalam satu perintah INSERT.
            ORDER BY accident_date, state, severity
            ON CONFLICT (accident_date, state, severity)
            DO UPDATE SET
                total_accidents    = EXCLUDED.total_accidents,
                night_accidents    = EXCLUDED.night_accidents,
                junction_accidents = EXCLUDED.junction_accidents,
                avg_distance_mi    = EXCLUDED.avg_distance_mi,
                avg_duration_min   = EXCLUDED.avg_duration_min,
                avg_temperature_c  = EXCLUDED.avg_temperature_c,
                avg_visibility_mi  = EXCLUDED.avg_visibility_mi;
        """
    )

    task_register_conn >> task_create_tables >> task_pyspark_transform >> task_upsert_dwh
