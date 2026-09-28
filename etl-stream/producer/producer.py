import json
import os
import time
from dotenv import load_dotenv
from kafka import KafkaProducer
import pandas as pd
import numpy as np

# Load variabel dari file .env
load_dotenv()

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic_name = os.getenv("KAFKA_TOPIC", "us-accidents-topic")


# Fungsi biasa pengganti lambda untuk serialisasi data ke JSON
def json_serializer(v):
  # default=str menangani tipe data waktu/timestamp pandas agar bisa di-encode ke json
  return json.dumps(v, default=str).encode("utf-8")


# Inisialisasi Kafka Producer menggunakan fungsi serializer di atas
producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers, value_serializer=json_serializer
)

# Path file CSV di dalam container Docker (hasil mounting volume)
csv_file_path = "/app/data/us_accidents.csv"
chunk_size = 10000  # Membaca 10.000 baris sekali jalan agar RAM aman


def transform_chunk(chunk):
    # 1. Membersihkan nama kolom agar sesuai dengan init.sql & consumer.py
    chunk.columns = (
        chunk.columns.str.replace("(","_",regex=False)
        .str.replace(")","",regex=False)
        .str.replace("%", "percent", regex=False)
        .str.replace(" ","_",regex=False)
        .str.lower()
    )

    # 2. Parsing Tanggal & Ekstraksi Fitur Temporal (Waktu)
    if "start_time" in chunk.columns:
        chunk["start_time"] = pd.to_datetime(chunk["start_time"], errors="coerce")
        chunk["hour"] = chunk["start_time"].dt.hour
        chunk["dayofweek"] = chunk["start_time"].dt.dayofweek + 1 # 1=Senin, 7=Minggu
        chunk["month"] = chunk["start_time"].dt.month
        chunk["year"] = chunk["start_time"].dt.year
        chunk["is_weekend"] = chunk["dayofweek"].isin([1, 7]).astype(int)

    if "end_time" in chunk.columns and "start_time" in chunk.columns:
        chunk["end_time"] = pd.to_datetime(chunk["end_time"], errors="coerce")
        # Durasi dalam menit
        chunk["duration_minutes"] = (chunk["end_time"] - chunk["start_time"]).dt.total_seconds() / 60.0

    # 3. Macro Weather Clustering (Pengelompokan cuaca makro)
    if "weather_condition" in chunk.columns:
        conditions = chunk["weather_condition"].fillna("Other").astype(str)
        
        choices = ["Rain", "Snow", "Fog", "Severe", "Clear"]
        conditions_list = [
            conditions.str.contains("rain|drizzle|shower", case=False, na=False),
            conditions.str.contains("snow|ice|sleet|freez", case=False, na=False),
            conditions.str.contains("fog|mist|haze", case=False, na=False),
            conditions.str.contains("storm|thunder|tornado", case=False, na=False),
            conditions.str.contains("clear|fair|cloud|overcast", case=False, na=False)
        ]
        chunk["weather_macro"] = np.select(conditions_list, choices, default="Other")

    # 4. Pembuatan Zone_ID (Geofencing Grid 0.1°)
    if "start_lat" in chunk.columns and "start_lng" in chunk.columns:
        lat_grid = (chunk["start_lat"] // 0.1) * 0.1
        lng_grid = (chunk["start_lng"] // 0.1) * 0.1
        chunk["zone_id"] = "ZONE_" + lat_grid.round(2).astype(str) + "_" + lng_grid.round(2).astype(str)

    # Konversi timestamp kembali ke string agar aman diserialisasi ke JSON
    if "start_time" in chunk.columns:
        chunk["start_time"] = chunk["start_time"].astype(str)
    if "end_time" in chunk.columns:
        chunk["end_time"] = chunk["end_time"].astype(str)

    # Ganti nilai NaN/NaT dengan None agar jadi NULL di database
    chunk = chunk.where(pd.notnull(chunk), None)
    return chunk


def run_producer():
  print(
      f"Memulai pengiriman data dari {csv_file_path} ke Kafka topic:"
      f" {topic_name}..."
  )

  try:
    # Membaca CSV dengan chunking untuk mencegah Out of Memory (OOM)
    for chunk in pd.read_csv(csv_file_path, chunksize=chunk_size):
      # Terapkan transformasi (cleaning, temporal, weather macro, zone_id)
      processed_chunk = transform_chunk(chunk)
      
      for _, row in processed_chunk.iterrows():
        row_dict = row.to_dict()
        record_id = str(row_dict.get("id", ""))

        # Kirim data ke Kafka
        producer.send(
            topic_name, 
            key=record_id.encode("utf-8") if record_id else None,
            value=row_dict
        )

      print(f"Berhasil mengirim {len(processed_chunk)} baris data ter-transformasi ke Kafka...")
      producer.flush()
      time.sleep(1) # Jeda per chunk agar streaming terasa natural

    print("Semua data US Accidents selesai dikirim ke Kafka!")

  except Exception as e:
    print(f"Terjadi kesalahan pada producer: {e}")
  finally:
    producer.close()


if __name__ == "__main__":
  run_producer()