import os
import psycopg2
import pandas as pd

def get_connection():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'postgres'),
        user=os.getenv('POSTGRES_USER', 'postgres'),
        password=os.getenv('POSTGRES_PASSWORD', 'kelompok6hebat'),
        dbname=os.getenv('POSTGRES_DB', 'us_db_accidents'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        connect_timeout=3
    )

def fetch_dashboard_data():
    conn = get_connection()
    try:
        # 1. Total Kecelakaan
        query_total = "SELECT COUNT(*) FROM us_accidents;"
        total_accidents = pd.read_sql(query_total, conn).iloc[0, 0]

        if total_accidents == 0:
            return {
                'total': 0,
                'highest_city': ('N/A', 0),
                'lowest_city': ('N/A', 0),
                'unsafe_infra': ('N/A', 0),
                'map_data': pd.DataFrame(),
                'top_states': []
            }

        # 2. Kota Severity Tertinggi & Terendah (minimal 5 sampel kejadian agar adil)
        query_cities = """
            SELECT city, ROUND(AVG(severity)::numeric, 2) AS avg_sev
            FROM us_accidents
            WHERE city IS NOT NULL AND severity IS NOT NULL
            GROUP BY city
            HAVING COUNT(*) >= 2
            ORDER BY avg_sev DESC;
        """
        df_cities = pd.read_sql(query_cities, conn)
        
        if not df_cities.empty:
            highest_city = (df_cities.iloc[0]['city'], df_cities.iloc[0]['avg_sev'])
            lowest_city = (df_cities.iloc[-1]['city'], df_cities.iloc[-1]['avg_sev'])
        else:
            highest_city = ('N/A', 0)
            lowest_city = ('N/A', 0)

        # 3. Infrastruktur Paling Tidak Aman (Menghitung frekuensi fitur boolean jalan)
        query_infra = """
            SELECT 'Traffic Signal' AS infra, COUNT(*) AS total FROM us_accidents WHERE traffic_signal = TRUE
            UNION ALL
            SELECT 'Junction', COUNT(*) FROM us_accidents WHERE junction = TRUE
            UNION ALL
            SELECT 'Crossing', COUNT(*) FROM us_accidents WHERE crossing = TRUE
            UNION ALL
            SELECT 'Station', COUNT(*) FROM us_accidents WHERE station = TRUE
            UNION ALL
            SELECT 'Stop Sign', COUNT(*) FROM us_accidents WHERE stop = TRUE
            UNION ALL
            SELECT 'Railway', COUNT(*) FROM us_accidents WHERE railway = TRUE
            ORDER BY total DESC
            LIMIT 1;
        """
        df_infra = pd.read_sql(query_infra, conn)
        unsafe_infra = (df_infra.iloc[0]['infra'], df_infra.iloc[0]['total']) if not df_infra.empty else ('N/A', 0)

        # 4. Data Koordinat Titik Peta (50 kejadian terbaru)
        query_map = """
            SELECT start_lat, start_lng, city, state, severity, description
            FROM us_accidents
            WHERE start_lat IS NOT NULL AND start_lng IS NOT NULL
            ORDER BY start_time DESC
            LIMIT 50;
        """
        df_map = pd.read_sql(query_map, conn)

        # 5. Top 5 State Paling Rawan Kecelakaan
        query_states = """
            SELECT state, COUNT(*) AS count
            FROM us_accidents
            WHERE state IS NOT NULL
            GROUP BY state
            ORDER BY count DESC
            LIMIT 5;
        """
        df_states = pd.read_sql(query_states, conn)
        top_states = [[row['state'], int(row['count'])] for _, row in df_states.iterrows()]

        return {
            'total': int(total_accidents),
            'highest_city': highest_city,
            'lowest_city': lowest_city,
            'unsafe_infra': unsafe_infra,
            'map_data': df_map,
            'top_states': top_states
        }
    finally:
        conn.close()