# ==============================================================================
# SKRIP TRANSFORMASI PYSPARK: US ACCIDENTS + ZONE LOOKUP
# ==============================================================================

import glob
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trunc, to_timestamp, substring, when, lit, coalesce, trim, lower,
    sum as _sum, avg as _avg, count as _count, round as _round, concat,
    dayofweek, floor, unix_timestamp
)
from pyspark.ml.feature import Imputer

# ------------------------------------------------------------------------------
# PENGATURAN LOKASI DATA
# ------------------------------------------------------------------------------
DATA_ROOT = "/opt/airflow/data"
ACCIDENT_FILE = f"{DATA_ROOT}/raw/US_Accidents_March23.csv"
ZONE_DIR = f"{DATA_ROOT}/processed/Zone_Lookup"

CSV_SEP = ","
DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "3g")
ZONE_GRID_DEGREES = 0.1

# Kolom boolean fitur infrastruktur/risiko jalan (dipakai untuk Road_Hazard_Feature_Count)
ROAD_FEATURE_COLS = [
    "Amenity", "Bump", "Crossing", "Give_Way", "Junction", "No_Exit",
    "Railway", "Roundabout", "Station", "Stop", "Traffic_Calming", "Traffic_Signal",
]

# Kolom WAJIB ada di file RAW
ACCIDENT_REQUIRED = [
    "ID", "Severity", "Start_Time", "End_Time", "Start_Lat", "Start_Lng",
    "Distance(mi)", "Temperature(F)", "Visibility(mi)", "Wind_Speed(mph)",
    "Weather_Condition",
] + ROAD_FEATURE_COLS

# Kolom numerik yang diimputasi median-nya kalau kosong 
NUMERIC_IMPUTE_COLS = ["Temperature(F)", "Visibility(mi)", "Wind_Speed(mph)"]

# Batas kewajaran buat pengaman tambahan (di luar batas -> NULL, tidak ikut rata-rata)
MAX_DURATION_MIN = 7 * 24 * 60
MIN_TEMP_F, MAX_TEMP_F = -80.0, 135.0


def has_csv(folder):
    """True kalau folder (termasuk subfolder) berisi minimal satu file .csv."""
    return len(glob.glob(os.path.join(folder, "**", "*.csv"), recursive=True)) > 0


def read_csv_folder(spark, folder):
    """Membaca SEMUA file .csv di dalam folder, termasuk yang ada di subfolder (per tahun)."""
    df = spark.read \
        .option("header", True) \
        .option("sep", CSV_SEP) \
        .option("quote", '"') \
        .option("escape", '"') \
        .option("recursiveFileLookup", "true") \
        .option("pathGlobFilter", "*.csv") \
        .csv(folder)
    return df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])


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


# ------------------------------------------------------------------------------
# PREPROCESSING 
# ------------------------------------------------------------------------------

def clean_accidents_raw(df_raw):
    """1) Dedup by ID  2) dropna kolom wajib  3) validasi rentang nilai."""
    df = df_raw.withColumn("Severity", col("Severity").cast("int")) \
               .withColumn("Start_Lat", col("Start_Lat").cast("double")) \
               .withColumn("Start_Lng", col("Start_Lng").cast("double"))

    before = df.count()

    # Dedup berdasarkan ID asli (bukan berdasarkan kolom hasil ringkasan) dipotong jadi zone_id/risk_label/dll
    # jadi bisa salah membuang barisyang sebetulnya beda kejadian tapi kebetulan sama di kolom-kolom itu.
    df = df.dropDuplicates(["ID"])
    after_dedup = df.count()

    df = df.dropna(subset=["ID", "Severity", "Start_Time", "Start_Lat", "Start_Lng"])
    df = df.filter(col("Severity").isin(1, 2, 3, 4)) \
           .filter(col("Start_Lat").between(-90, 90)) \
           .filter(col("Start_Lng").between(-180, 180))

    after_validate = df.count()
    print(f">> [CLEAN] Baris mentah: {before} | setelah dedup ID: {after_dedup} "
          f"(duplikat: {before - after_dedup}) | setelah dropna+validasi rentang: {after_validate} "
          f"(dibuang: {after_dedup - after_validate})")
    return df


def generate_zone_id(df):
    """Zone_ID dari grid koordinat (floor-based binning, ~0.1 derajat)"""
    lat_grid = _round(floor(col("Start_Lat") / ZONE_GRID_DEGREES) * ZONE_GRID_DEGREES, 2)
    lng_grid = _round(floor(col("Start_Lng") / ZONE_GRID_DEGREES) * ZONE_GRID_DEGREES, 2)
    return df.withColumn(
        "zone_id",
        concat(lit("ZONE_"), lat_grid.cast("string"), lit("_"), lng_grid.cast("string"))
    )


def impute_numeric(df, numeric_cols):
    """Isi nilai numerik yang kosong dengan median kolomnya"""
    present = [c for c in numeric_cols if c in df.columns]
    if not present:
        return df
    for c in present:
        df = df.withColumn(c, col(c).cast("double"))
    imputed_cols = [f"{c}__imputed" for c in present]
    imputer = Imputer(inputCols=present, outputCols=imputed_cols, strategy="median")
    df = imputer.fit(df).transform(df)
    for original, imputed in zip(present, imputed_cols):
        df = df.drop(original).withColumnRenamed(imputed, original)
    return df


def add_weather_macro(df):
    """Weather_Macro 5 kategori (Clear/Rain/Snow/Fog/Severe) + Other"""
    weather = col("Weather_Condition")
    return df.withColumn(
        "weather_macro",
        when(weather.rlike("(?i)rain|drizzle|shower"), "Rain")
        .when(weather.rlike("(?i)snow|ice|sleet|freez"), "Snow")
        .when(weather.rlike("(?i)fog|mist|haze"), "Fog")
        .when(weather.rlike("(?i)storm|thunder|tornado"), "Severe")
        .when(weather.rlike("(?i)clear|fair|cloud|overcast"), "Clear")
        .otherwise("Other")
    )


def add_road_hazard_count(df):
    """Road_Hazard_Feature_Count = jumlah fitur infrastruktur berisiko (boolean) yang bernilai true."""
    present = [c for c in ROAD_FEATURE_COLS if c in df.columns]
    if not present:
        print(">> [WARN] Tidak ada kolom fitur jalan ditemukan, Road_Hazard_Feature_Count = 0.")
        return df.withColumn("road_hazard_feature_count", lit(0))

    hazard_bool = [
        coalesce(lower(trim(col(c))) == "true", lit(False)).cast("int") for c in present
    ]
    hazard_expr = hazard_bool[0]
    for h in hazard_bool[1:]:
        hazard_expr = hazard_expr + h
    return df.withColumn("road_hazard_feature_count", hazard_expr)


def add_risk_label(df):
    """Risk_Label (Aman/Waspada/Bahaya)"""
    severity = col("Severity")
    visibility = col("`Visibility(mi)`")
    weather_macro = col("weather_macro")
    hazard_count = col("road_hazard_feature_count")

    return df.withColumn(
        "risk_label",
        when(
            (severity >= 3)
            | ((visibility < 2) & weather_macro.isin("Snow", "Severe", "Fog"))
            | ((weather_macro == "Snow") & (severity >= 2)),
            "Bahaya"
        ).when(
            (severity == 2) | (visibility < 5) | weather_macro.isin("Rain", "Fog") | (hazard_count >= 2),
            "Waspada"
        ).otherwise("Aman")
    )


def build_accident_summary(df_raw):
    """Preprocessing penuh pada data kecelakaan MENTAH, lalu meringkasnya per bulan x zona x label risiko"""

    # 1-3. Dedup by ID, dropna kolom wajib, validasi rentang nilai
    df = clean_accidents_raw(df_raw)

    # 4. Parsing timestamp eksplisit.
    df = df.withColumn("start_ts", to_timestamp(substring(col("Start_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss")) \
           .withColumn("end_ts", to_timestamp(substring(col("End_Time"), 1, 19), "yyyy-MM-dd HH:mm:ss"))

    # 5. Validasi urutan waktu logis (End_Time >= Start_Time, atau salah satunya null)
    df = df.filter(
        col("end_ts").isNull() | col("start_ts").isNull()
        | (col("end_ts") >= col("start_ts"))
    )

    # 6. Zone_ID dari koordinat (grid binning)
    df = generate_zone_id(df)

    # 7. Imputasi median untuk kolom numerik yang kosong
    df = impute_numeric(df, NUMERIC_IMPUTE_COLS)

    # 8. Weather_Macro
    df = add_weather_macro(df)

    # 9. Road_Hazard_Feature_Count dari kolom boolean fitur jalan (bukan placeholder 0)
    df = add_road_hazard_count(df)

    # 10. Risk_Label gabungan (severity + visibility + cuaca + hazard count)
    df = add_risk_label(df)

    # 11. Durasi kejadian (menit); null kalau End_Time kosong
    df = df.withColumn(
        "duration_min",
        when(col("end_ts").isNotNull(),
             (unix_timestamp(col("end_ts")) - unix_timestamp(col("start_ts"))) / 60.0)
    )

    # 12. Pilih & rapikan kolom final buat tahap agregasi
    df = df.select(
        coalesce(col("zone_id"), lit("UNKNOWN")).alias("zone_id"),
        col("risk_label"),
        col("start_ts").alias("start_time"),
        col("Severity").cast("double").alias("severity"),
        col("`Distance(mi)`").cast("double").alias("distance_mi"),
        col("duration_min"),
        col("`Temperature(F)`").cast("double").alias("temp_f"),
        col("`Visibility(mi)`").cast("double").alias("visibility_mi"),
        col("`Wind_Speed(mph)`").cast("double").alias("wind_mph"),
        (dayofweek(col("start_ts")).isin([1, 7])).alias("is_weekend"),
        coalesce(lower(trim(col("Junction"))) == "true", lit(False)).alias("is_junction"),
        col("road_hazard_feature_count").cast("double").alias("hazard_count"),
    )

    # 12. Cleansing ringan sisa (pengaman nilai di luar nalar yang lolos validasi awal)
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

    # 13. Agregasi (group by 3 dimensi: bulan, zona, label risiko)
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
    df_zone = build_zone_dim(df_zone_raw).cache()
    print(f">> [ZONE] Jumlah zona: {df_zone.count()}")
    df_zone.write.jdbc(url=jdbc_url, table="staging_dim_zone", mode="overwrite", properties=db_properties)

    # --------------------------------------------------------------------------
    # TAHAP 3: DATA KECELAKAAN MENTAH -> PREPROCESSING -> staging_zone_accident_summary
    # --------------------------------------------------------------------------
    print(f">> [EXTRACT] Membaca data kecelakaan MENTAH dari: {ACCIDENT_FILE}")

    df_raw = spark.read \
        .option("header", True) \
        .option("sep", CSV_SEP) \
        .option("quote", '"') \
        .option("escape", '"') \
        .csv(ACCIDENT_FILE)

    check_columns(df_raw, ACCIDENT_REQUIRED, "kecelakaan raw")

    print(">> [TRANSFORM] Preprocessing data mentah (dedup ID, dropna, validasi, imputasi, "
          "weather macro, hazard count, risk label) lalu menghitung ringkasan bulanan per zona...")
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
