import json
import os
import time
from dotenv import load_dotenv
from kafka import KafkaConsumer
import psycopg2
import math

load_dotenv()

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic_name = os.getenv("KAFKA_TOPIC", "us-accidents-topic")
group_id = os.getenv("KAFKA_CONSUMER_GROUP", "us-accidents-group")

pg_host = os.getenv("POSTGRES_HOST", "postgres")
pg_db = os.getenv("POSTGRES_DB", "us_db_accidents")
pg_user = os.getenv("POSTGRES_USER", "postgres")
pg_password = os.getenv("POSTGRES_PASSWORD", "kelompok6hebat")
pg_port = os.getenv("POSTGRES_PORT", "5432")

def get_db_connection():
    while True:
        try:
            connection = psycopg2.connect(
                host = pg_host,
                database=pg_db,
                user=pg_user,
                password=pg_password,
                port=pg_port
            )
            print("Berhasil terhubung ke PostgreSQL")
            return connection
        except Exception as e:
            print("Gagal terhubung ke database {e}")
            time.sleep(3)

def parse_value_deserializer(serialized_message):
    if serialized_message is None:
        return None
    return json.loads(serialized_message.decode("utf-8"))

def clean_value(val):
    if val is None:
       return None
    # Jika tipe data float dan bernilai NaN
    if isinstance(val, float) and math.isnan(val):
       return None
    # Jika berupa string "NaN", "NaT", atau string kosong
    if isinstance(val, str) and val.strip().lower() in ["nan", "nat", ""]:
       return None
    return val

def run_consumer():
    print("Menunggu Kafka siap untuk Consumer..")
    time.sleep(5)

    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset = "earliest",
        enable_auto_commit = True,
        group_id = group_id,
        value_deserializer=parse_value_deserializer
    )

    db_conn = get_db_connection()
    cursor = db_conn.cursor()

    print(f"Consumer mendengarkan topik Kafka: {topic_name}")

    insert_query = """
            INSERT INTO us_accidents (
                id, source, severity, start_time, end_time, start_lat, start_lng, 
                end_lat, end_lng, distance_mi, description, street, city, 
                county, state, zipcode, country, timezone, airport_code, 
                weather_timestamp, temperature_f, wind_chill_f, humidity_percent, 
                pressure_in, visibility_mi, wind_direction, wind_speed_mph, precipitation_in, 
                weather_condition, amenity, bump, crossing, give_way, 
                junction, no_exit, railway, roundabout, station, stop, 
                traffic_calming, traffic_signal, turning_loop, sunrise_sunset, 
                civil_twilight, nautical_twilight, astronomical_twilight
            ) VALUES (
                %(id)s, %(source)s, %(severity)s, %(start_time)s, %(end_time)s, %(start_lat)s, %(start_lng)s, 
                %(end_lat)s, %(end_lng)s, %(distance_mi)s, %(description)s, %(street)s, %(city)s, 
                %(county)s, %(state)s, %(zipcode)s, %(country)s, %(timezone)s, %(airport_code)s, 
                %(weather_timestamp)s, %(temperature_f)s, %(wind_chill_f)s, %(humidity_percent)s, 
                %(pressure_in)s, %(visibility_mi)s, %(wind_direction)s, %(wind_speed_mph)s, %(precipitation_in)s, 
                %(weather_condition)s, %(amenity)s, %(bump)s, %(crossing)s, %(give_way)s, 
                %(junction)s, %(no_exit)s, %(railway)s, %(roundabout)s, %(station)s, %(stop)s, 
                %(traffic_calming)s, %(traffic_signal)s, %(turning_loop)s, %(sunrise_sunset)s, 
                %(civil_twilight)s, %(nautical_twilight)s, %(astronomical_twilight)s
            ) ON CONFLICT (id) DO NOTHING;
        """

    batch_count = 0
# Fungsi pembantu untuk membersihkan nilai NaN / string kosong menjadi None (NULL di SQL)

    for message in consumer:
      data = message.value
      if not data:
        continue

      try:
        # Bersihkan semua field dalam dictionary data agar string 'NaN' menjadi None
        cleaned_data = {k: clean_value(v) for k, v in data.items()}

        # Eksekusi query menggunakan data yang sudah bersih
        cursor.execute(insert_query, cleaned_data)
        db_conn.commit()
        batch_count += 1

        if batch_count % 1000 == 0:
          print(f"Berhasil menyimpan {batch_count} data ke PostgreSQL")

      except Exception as e:
        print(f"Error saat memasukkan data ke DB: {e}")
        db_conn.rollback()
if __name__ == "__main__":
    run_consumer()

