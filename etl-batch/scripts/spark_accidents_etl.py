# ==============================================================================
# SKRIP TRANSFORMASI PYSPARK: BATCH US ACCIDENTS INGESTION & AGGREGATION
# Dataset: US Accidents (2016 - 2023), sekitar 7,7 juta baris / 3 GB
# ==============================================================================

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, to_timestamp, substring, when, lit, coalesce, trim, upper, lower,
    sum as _sum, avg as _avg, count as _count, round as _round,
)

# Jalur berkas CSV di dalam container (terhubung ke ./data di laptop via bind mount).
# Kalau file penuh tidak ada (misal repo hasil clone dari GitHub), otomatis pakai file sampel.
FULL_CSV = "/opt/airflow/data/US_Accidents_March23.csv"
SAMPLE_CSV = "/opt/airflow/data/US_Accidents_sample.csv"
INPUT_PATH = FULL_CSV if os.path.exists(FULL_CSV) else SAMPLE_CSV

# Memori Spark. Naikkan kalau muncul OutOfMemoryError dan Docker punya RAM lebih.
DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "3g")

# Kolom yang benar-benar dipakai (dataset punya 46 kolom, sisanya diabaikan)
REQUIRED_COLUMNS = [
    "Severity", "Start_Time", "End_Time", "Distance(mi)", "State",
    "Temperature(F)", "Visibility(mi)", "Junction", "Sunrise_Sunset",
]

# Batas kewajaran data (di luar batas ini dianggap error pencatatan -> NULL)
MAX_DURATION_MIN = 7 * 24 * 60   # dampak lalu lintas lebih dari 7 hari dianggap tidak wajar
MIN_TEMP_F, MAX_TEMP_F = -80.0, 135.0  # di luar rekor suhu AS


def build_summary(df_raw):
    """Membersihkan data mentah lalu mengagregasinya jadi ringkasan harian per negara bagian
    dan tingkat keparahan. Dipisah jadi fungsi sendiri supaya gampang dites tanpa database."""

    # --------------------------------------------------------------------------
    # LANGKAH 1: PILIH KOLOM, RAPIKAN NAMA & TIPE DATA
    # --------------------------------------------------------------------------
    # CSV dibaca sebagai teks semua (tanpa inferSchema) supaya tidak perlu membaca
    # 3 GB dua kali. Tiap kolom yang dipakai di-cast sendiri di sini.
    # Nama kolom seperti Distance(mi) mengandung tanda kurung, jadi ditulis dengan backtick.
    #
    # Start_Time/End_Time: sebagian baris punya pecahan detik (mis. ".000000000"),
    # jadi hanya 19 karakter pertama (yyyy-MM-dd HH:mm:ss) yang diambil.
    df = df_raw.select(
        col("Severity").cast("int").alias("severity"),
        to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").alias("start_time"),
        to_timestamp(substring(col("End_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").alias("end_time"),
        col("`Distance(mi)`").cast("double").alias("distance_mi"),
        upper(trim(col("State"))).alias("state"),
        col("`Temperature(F)`").cast("double").alias("temp_f"),
        col("`Visibility(mi)`").cast("double").alias("visibility_mi"),
        coalesce(lower(col("Junction")) == "true", lit(False)).alias("is_junction"),
        coalesce(col("Sunrise_Sunset") == "Night", lit(False)).alias("is_night"),
    )

    # --------------------------------------------------------------------------
    # LANGKAH 2: DATA CLEANSING
    # --------------------------------------------------------------------------
    # Buang baris yang tidak punya tanggal, negara bagian, atau severity valid
    df = df.filter(
        col("start_time").isNotNull()
        & col("state").isNotNull() & (col("state") != "")
        & col("severity").between(1, 4)
    )

    duration_min = (col("end_time").cast("long") - col("start_time").cast("long")) / 60.0

    df = df \
        .withColumn("accident_date", to_date(col("start_time"))) \
        .withColumn(
            # Durasi negatif / nol / lebih dari 7 hari -> NULL (tidak ikut rata-rata)
            "duration_min",
            when((duration_min > 0) & (duration_min <= MAX_DURATION_MIN), duration_min)
        ) \
        .withColumn(
            # Fahrenheit -> Celsius, suhu tidak wajar dijadikan NULL
            "temp_c",
            when(col("temp_f").between(MIN_TEMP_F, MAX_TEMP_F), (col("temp_f") - 32.0) * 5.0 / 9.0)
        ) \
        .withColumn("distance_ok", when(col("distance_mi") >= 0, col("distance_mi"))) \
        .withColumn("visibility_ok", when(col("visibility_mi") >= 0, col("visibility_mi")))

    # --------------------------------------------------------------------------
    # LANGKAH 3: AGREGASI (GROUP BY 3 DIMENSI: tanggal, negara bagian, severity)
    # --------------------------------------------------------------------------
    return df.groupBy("accident_date", "state", "severity").agg(
        _count("*").alias("total_accidents"),
        _sum(when(col("is_night"), 1).otherwise(0)).alias("night_accidents"),
        _sum(when(col("is_junction"), 1).otherwise(0)).alias("junction_accidents"),
        _round(_avg("distance_ok"), 2).alias("avg_distance_mi"),
        _round(_avg("duration_min"), 2).alias("avg_duration_min"),
        _round(_avg("temp_c"), 2).alias("avg_temperature_c"),
        _round(_avg("visibility_ok"), 2).alias("avg_visibility_mi"),
    )


def run_accident_etl():
    # --------------------------------------------------------------------------
    # TAHAP 1: INISIALISASI SPARK SESSION
    # --------------------------------------------------------------------------
    spark = SparkSession.builder \
        .appName("USAccidentsBatchETL") \
        .master("local[2]") \
        .config("spark.driver.memory", DRIVER_MEMORY) \
        .config("spark.sql.shuffle.partitions", "16") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

    # --------------------------------------------------------------------------
    # TAHAP 2: EXTRACT
    # --------------------------------------------------------------------------
    print(f">> [EXTRACT] Membaca data kecelakaan dari: {INPUT_PATH}")
    # Tanpa inferSchema = semua kolom dibaca sebagai teks (jauh lebih cepat untuk file besar).
    # quote/escape '"' supaya kolom Description yang berisi koma & tanda kutip terbaca benar.
    df_raw = spark.read \
        .option("header", True) \
        .option("quote", '"') \
        .option("escape", '"') \
        .csv(INPUT_PATH)

    # Bersihkan karakter BOM (kadang menempel di nama kolom pertama pada file dari Windows)
    df_raw = df_raw.toDF(*[c.replace("\ufeff", "").strip() for c in df_raw.columns])

    missing = [c for c in REQUIRED_COLUMNS if c not in df_raw.columns]
    if missing:
        raise ValueError(f"Kolom berikut tidak ditemukan di CSV: {missing}. "
                         f"Kolom yang ada: {df_raw.columns}")

    # --------------------------------------------------------------------------
    # TAHAP 3: TRANSFORM
    # --------------------------------------------------------------------------
    print(">> [TRANSFORM] Membersihkan data dan menghitung agregasi harian...")
    # cache() menyimpan hasil agregasi (kecil) di memori, jadi file 3 GB
    # hanya dibaca SEKALI walau hasilnya dipakai untuk count dan untuk ditulis.
    df_summary = build_summary(df_raw).cache()
    n_rows = df_summary.count()
    n_accidents = df_summary.agg(_sum("total_accidents")).first()[0]
    print(f">> [TRANSFORM] Baris ringkasan: {n_rows} | Total kecelakaan yang diproses: {n_accidents}")

    # --------------------------------------------------------------------------
    # TAHAP 4: LOAD KE POSTGRESQL (JDBC, POLA STAGING)
    # --------------------------------------------------------------------------
    print(">> [LOAD] Menulis hasil olahan ke tabel staging...")

    # Host wajib 'target-postgres' (nama service di docker-compose), BUKAN 'localhost'.
    jdbc_url = "jdbc:postgresql://target-postgres:5432/accident_warehouse"
    db_properties = {
        "user": "de_user",
        "password": "password123",
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",   # kirim 10 ribu baris per batch supaya penulisan lebih cepat
    }

    df_summary.write.jdbc(
        url=jdbc_url,
        table="staging_accident_summary",
        mode="overwrite",
        properties=db_properties
    )

    print(">> [SUKSES] Komputasi PySpark selesai tanpa kendala!")
    spark.stop()


if __name__ == "__main__":
    run_accident_etl()
