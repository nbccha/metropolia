# ==============================================================================
# SKRIP TRANSFORMASI PYSPARK: US ACCIDENTS (DATA BERSIH) + ZONE LOOKUP
# ==============================================================================

import glob
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trunc, to_timestamp, substring, when, lit, coalesce, trim, lower,
    sum as _sum, avg as _avg, count as _count, round as _round, concat, dayofweek
)

# ------------------------------------------------------------------------------
# PENGATURAN LOKASI DATA (Updated to Raw Dataset)
# ------------------------------------------------------------------------------
DATA_ROOT = "/opt/airflow/data"

# File RAW kecelakaan asli dari Kaggle
ACCIDENT_FILE = f"{DATA_ROOT}/raw/US_Accidents_March23.csv"
SAMPLE_DIR = f"{DATA_ROOT}/sample"

# Folder tabel lookup zona (referensi)
ZONE_DIR = f"{DATA_ROOT}/processed/Zone_Lookup"  

CSV_SEP = ","
DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "3g")

# 1. Kolom yang wajib ada di file RAW US_Accidents_March23.csv
ACCIDENT_REQUIRED = [
    "Severity", "Start_Time", "Start_Lat", "Start_Lng", "Distance(mi)",
    "Temperature(F)", "Visibility(mi)", "Wind_Speed(mph)", "Junction"
]

# 2. Kolom yang wajib ada di file Zone_Lookup/zone.csv (TETAP DIPAKAI)
ZONE_REQUIRED = ["Zone_ID", "Zone_Center_Lat", "Zone_Center_Lng", "Total_Records"]

# Batas kewajaran (di luar batas -> NULL, tidak ikut rata-rata)
MAX_DURATION_MIN = 7 * 24 * 60
MIN_TEMP_F, MAX_TEMP_F = -80.0, 135.0


def has_csv(folder):
    """True kalau folder (termasuk subfolder) berisi minimal satu file .csv."""
    return len(glob.glob(os.path.join(folder, "**", "*.csv"), recursive=True)) > 0


def read_csv_folder(spark, folder):
    """Membaca SEMUA file .csv di dalam folder, termasuk yang ada di subfolder (per tahun).
    Tanpa inferSchema = semua kolom dibaca sebagai teks (cepat), lalu di-cast satu per satu."""
    df = spark.read \
        .option("header", True) \
        .option("sep", CSV_SEP) \
        .option("quote", '"') \
        .option("escape", '"') \
        .option("recursiveFileLookup", "true") \
        .option("pathGlobFilter", "*.csv") \
        .csv(folder)
    # Bersihkan karakter BOM / spasi yang kadang menempel di nama kolom
    return df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])


def check_columns(df, required, label):
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"[{label}] Kolom berikut tidak ditemukan: {missing}. "
                         f"Kolom yang ada: {df.columns}")


def build_zone_dim(df_zone_raw):
    """Merapikan tabel lookup zona: 1 baris per Zone_ID."""
    return df_zone_raw.select(
        trim(col("Zone_ID")).alias("zone_id"),
        col("Zone_Center_Lat").cast("double").alias("zone_center_lat"),
        col("Zone_Center_Lng").cast("double").alias("zone_center_lng"),
        col("Total_Records").cast("int").alias("total_records"),
    ).filter(col("zone_id").isNotNull() & (col("zone_id") != "")) \
     .dropDuplicates(["zone_id"])

def generate_zone_id(df):
    """Membuat Zone_ID otomatis dari Start_Lat dan Start_Lng mentah"""
    return df.withColumn("lat_grid", _round(col("Start_Lat"), 1)) \
             .withColumn("lng_grid", _round(col("Start_Lng"), 1)) \
             .withColumn("zone_id", concat(lit("ZONE_"), col("lat_grid"), lit("_"), col("lng_grid")))


def build_accident_summary(df_raw):
    """Membersihkan data kecelakaan MENTAH lalu meringkasnya per bulan x zona x label risiko."""

    # 1. Generate Zone_ID dari koordinat raw
    df = generate_zone_id(df_raw)

    # 2. PILIH KOLOM & RAPIKAN TIPE DATA DARI RAW DATA
    df = df.select(
        coalesce(col("zone_id"), lit("UNKNOWN")).alias("zone_id"),
        
        # Penentuan Risk_Label dari Severity mentah
        when(col("Severity").cast("int") >= 3, lit("Bahaya"))
            .otherwise(lit("Waspada")).alias("risk_label"),
            
        to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").alias("start_time"),
        col("Severity").cast("double").alias("severity"),
        col("`Distance(mi)`").cast("double").alias("distance_mi"),
        
        # Hitung durasi (menit) jika ada End_Time di raw data
        when(col("End_Time").isNotNull(), 
             (to_timestamp(substring(col("End_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").cast("long") - 
              to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").cast("long")) / 60.0
        ).otherwise(lit(None)).alias("duration_min"),
        
        col("`Temperature(F)`").cast("double").alias("temp_f"),
        col("`Visibility(mi)`").cast("double").alias("visibility_mi"),
        col("`Wind_Speed(mph)`").cast("double").alias("wind_mph"),
        
        # Cek Is_Weekend langsung dari Start_Time mentah
        (dayofweek(to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss")).isin([1, 7])).alias("is_weekend"),
        coalesce(lower(trim(col("Junction"))) == "true", lit(False)).alias("is_junction"),
        lit(0.0).alias("hazard_count") # Default 0 untuk data raw
    )

    # 3. CLEANSING RINGAN & AGREGASI
    df = df.filter(col("start_time").isNotNull()) \
        .withColumn("accident_month", trunc(col("start_time").cast("date"), "month")) \
        .withColumn("duration_ok",
                    when((col("duration_min") > 0) & (col("duration_min") <= MAX_DURATION_MIN),
                         col("duration_min"))) \
        .withColumn("temp_c",
                    when(col("temp_f").between(MIN_TEMP_F, MAX_TEMP_F),
                         (col("temp_f") - 32.0) * 5.0 / 9.0)) \
        .withColumn("distance_ok", when(col("distance_mi") >= 0, col("distance_mi"))) \
        .withColumn("visibility_ok", when(col("visibility_mi") >= 0, col("visibility_mi"))) \
        .withColumn("wind_ok", when(col("wind_mph") >= 0, col("wind_mph"))) \
        .withColumn("hazard_ok", when(col("hazard_count") >= 0, col("hazard_count")))

    return df.groupBy("accident_month", "zone_id", "risk_label").agg(
        _count("*").alias("total_accidents"),
        _sum(when(col("is_weekend"), 1).otherwise(0)).alias("weekend_accidents"),
        _sum(when(col("is_junction"), 1).otherwise(0)).alias("junction_accidents"),
        _round(_avg("severity"), 2).alias("avg_severity"),
        _round(_avg("distance_ok"), 2).alias("avg_distance_mi"),
        _round(_avg("duration_ok"), 2).alias("avg_duration_min"),
        _round(_avg("temp_c"), 2).alias("avg_temperature_c"),
        _round(_avg("visibility_ok"), 2).alias("avg_visibility_mi"),
        _round(_avg("wind_ok"), 2).alias("avg_wind_speed_mph"),
        _round(_avg("hazard_ok"), 2).alias("avg_road_hazard_count"),
    )

    # --------------------------------------------------------------------------
    # LANGKAH 1: PILIH KOLOM & RAPIKAN TIPE DATA
    # --------------------------------------------------------------------------
    # Start_Time berformat '2016-07-04 18:45:10+07' (ada akhiran zona waktu).
    # Cukup 19 karakter pertama (yyyy-MM-dd HH:mm:ss) supaya jam lokal tetap apa adanya.
    # Kolom Start_Lat/Start_Lng sengaja TIDAK dipakai (koordinat zona sudah ada di lookup).
    df = df_raw.select(
        when(col("Zone_ID").isNull() | (trim(col("Zone_ID")) == ""), "UNKNOWN")
            .otherwise(trim(col("Zone_ID"))).alias("zone_id"),
        when(col("Risk_Label").isNull() | (trim(col("Risk_Label")) == ""), "Unknown")
            .otherwise(trim(col("Risk_Label"))).alias("risk_label"),
        to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss").alias("start_time"),
        col("Severity").cast("double").alias("severity"),
        col("`Distance(mi)`").cast("double").alias("distance_mi"),
        col("Duration_Minutes").cast("double").alias("duration_min"),
        col("`Temperature(F)`").cast("double").alias("temp_f"),
        col("`Visibility(mi)`").cast("double").alias("visibility_mi"),
        col("`Wind_Speed(mph)`").cast("double").alias("wind_mph"),
        col("Road_Hazard_Feature_Count").cast("double").alias("hazard_count"),
        # Is_Weekend bisa 0/1 atau TRUE/FALSE, dua-duanya ditangani
        coalesce(col("Is_Weekend").cast("int") == 1,
                 lower(trim(col("Is_Weekend"))) == "true",
                 lit(False)).alias("is_weekend"),
        coalesce(lower(trim(col("Junction"))) == "true", lit(False)).alias("is_junction"),
    )

    # --------------------------------------------------------------------------
    # LANGKAH 2: CLEANSING RINGAN (data sudah bersih, ini hanya pengaman)
    # --------------------------------------------------------------------------
    df = df.filter(col("start_time").isNotNull()) \
        .withColumn("accident_month", trunc(col("start_time").cast("date"), "month")) \
        .withColumn("duration_ok",
                    when((col("duration_min") > 0) & (col("duration_min") <= MAX_DURATION_MIN),
                         col("duration_min"))) \
        .withColumn("temp_c",
                    when(col("temp_f").between(MIN_TEMP_F, MAX_TEMP_F),
                         (col("temp_f") - 32.0) * 5.0 / 9.0)) \
        .withColumn("distance_ok", when(col("distance_mi") >= 0, col("distance_mi"))) \
        .withColumn("visibility_ok", when(col("visibility_mi") >= 0, col("visibility_mi"))) \
        .withColumn("wind_ok", when(col("wind_mph") >= 0, col("wind_mph"))) \
        .withColumn("hazard_ok", when(col("hazard_count") >= 0, col("hazard_count")))

    # --------------------------------------------------------------------------
    # LANGKAH 3: AGREGASI (GROUP BY 3 DIMENSI: bulan, zona, label risiko)
    # --------------------------------------------------------------------------
    return df.groupBy("accident_month", "zone_id", "risk_label").agg(
        _count("*").alias("total_accidents"),
        _sum(when(col("is_weekend"), 1).otherwise(0)).alias("weekend_accidents"),
        _sum(when(col("is_junction"), 1).otherwise(0)).alias("junction_accidents"),
        _round(_avg("severity"), 2).alias("avg_severity"),
        _round(_avg("distance_ok"), 2).alias("avg_distance_mi"),
        _round(_avg("duration_ok"), 2).alias("avg_duration_min"),
        _round(_avg("temp_c"), 2).alias("avg_temperature_c"),
        _round(_avg("visibility_ok"), 2).alias("avg_visibility_mi"),
        _round(_avg("wind_ok"), 2).alias("avg_wind_speed_mph"),
        _round(_avg("hazard_ok"), 2).alias("avg_road_hazard_count"),
    )


def run_etl():
    # --------------------------------------------------------------------------
    # TAHAP 1: INISIALISASI SPARK SESSION
    # --------------------------------------------------------------------------
    spark = SparkSession.builder \
        .appName("USAccidentsZoneBatchETL") \
        .master("local[2]") \
        .config("spark.driver.memory", DRIVER_MEMORY) \
        .config("spark.sql.shuffle.partitions", "16") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

    # Host 'target-postgres' adalah nama service di docker-compose
    jdbc_url = "jdbc:postgresql://target-postgres:5432/accident_warehouse"
    db_properties = {
        "user": "de_user",
        "password": "password123",
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
    }

    # --------------------------------------------------------------------------
    # TAHAP 2: ZONE LOOKUP (kecil) -> staging_dim_zone
    # --------------------------------------------------------------------------
    print(f">> [ZONE] Membaca lookup zona dari: {ZONE_DIR}")
    df_zone_raw = read_csv_folder(spark, ZONE_DIR)
    check_columns(df_zone_raw, ZONE_REQUIRED, "zone")
    df_zone = build_zone_dim(df_zone_raw).cache()
    print(f">> [ZONE] Jumlah zona: {df_zone.count()}")
    df_zone.write.jdbc(url=jdbc_url, table="staging_dim_zone", mode="overwrite", properties=db_properties)

    # --------------------------------------------------------------------------
    # TAHAP 3: DATA KECELAKAAN RAW -> staging_zone_accident_summary (TARUH DI SINI!)
    # --------------------------------------------------------------------------
    print(f">> [EXTRACT] Membaca data kecelakaan MENTAH dari: {ACCIDENT_FILE}")
    
    # Membaca satu file CSV raw langsung
    df_raw = spark.read \
        .option("header", True) \
        .option("sep", CSV_SEP) \
        .option("quote", '"') \
        .option("escape", '"') \
        .csv(ACCIDENT_FILE)
        
    check_columns(df_raw, ACCIDENT_REQUIRED, "kecelakaan raw")

    print(">> [TRANSFORM] Membersihkan data mentah dan menghitung ringkasan bulanan per zona...")
    df_summary = build_accident_summary(df_raw).cache()
    n_rows = df_summary.count()
    n_accidents = df_summary.agg(_sum("total_accidents")).first()[0]
    print(f">> [TRANSFORM] Baris ringkasan: {n_rows} | Total kecelakaan yang diproses: {n_accidents}")

    print(">> [LOAD] Menulis hasil olahan ke tabel staging...")
    df_summary.write.jdbc(url=jdbc_url, table="staging_zone_accident_summary",
                          mode="overwrite", properties=db_properties)

    print(">> [SUKSES] Komputasi PySpark selesai tanpa kendala!")
    spark.stop()


if __name__ == "__main__":
    run_etl()
