import os
import psycopg2

def get_row_count():
    try:
        conn = psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'postgres'),
            user=os.getenv('POSTGRES_USER', 'postgres'),
            password=os.getenv('POSTGRES_PASSWORD', 'kelompok6hebat'),
            dbname=os.getenv('POSTGRES_DB', 'us_db_accidents'),
            port=os.getenv('POSTGRES_PORT', '5432')
        )
        cursor = conn.cursor()
        # Sesuaikan dengan nama tabel hasil ETL Anda
        cursor.execute("SELECT COUNT(*) FROM us_accidents;")
        count = cursor.fetchone()[0]
        cursor.close()
        conn.close()
        return count, "Connected"
    except Exception as e:
        return 0, f"Error: {e}"
