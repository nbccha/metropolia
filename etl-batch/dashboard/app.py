import pandas as pd
import streamlit as st
from sqlalchemy import create_engine
import numpy as np
import pydeck as pdk

# Konfigurasi halaman Streamlit agar lebar
st.set_page_config(
    page_title="US Accidents Analytics Dashboard", page_icon="🚨", layout="wide"
)

st.title("🚨 US Accidents Analytics Dashboard (2016-2023)")
st.markdown(
    "Dashboard analitik data kecelakaan lalu lintas AS berdasarkan integrasi"
    " Pipeline Airflow, PySpark, dan PostgreSQL."
)


# 1. Koneksi ke Database PostgreSQL menggunakan SQLAlchemy
@st.cache_resource
def get_engine():
  return create_engine(
      "postgresql+psycopg2://de_user:password123@localhost:5433/accident_warehouse"
  )


engine = get_engine()

# 2. Ambil data dari View PostgreSQL
@st.cache_data
def load_data():
  query = "SELECT * FROM v_zone_accident_map"
  return pd.read_sql(query, engine)


df = load_data()

# Pastikan kolom tanggal bertipe datetime
if "accident_month" in df.columns:
  df["accident_month"] = pd.to_datetime(df["accident_month"])

# --- SIDEBAR: FILTER INTERAKTIF ---
st.sidebar.header("🔍 Filter Data")

# Filter berdasarkan Risk Label
if "risk_label" in df.columns:
  risk_options = df["risk_label"].unique()
  selected_risk = st.sidebar.multiselect(
      "Pilih Label Risiko:", options=risk_options, default=risk_options
  )
  df = df[df["risk_label"].isin(selected_risk)]

# --- METRIK UTAMA (KPIs) ---
st.subheader("📈 Ringkasan Metrik")
col1, col2, col3 = st.columns(3)

total_accidents = (
    df["total_accidents"].sum() if "total_accidents" in df.columns else 0
)
avg_sev = df["avg_severity"].mean() if "avg_severity" in df.columns else 0
avg_dur = (
    df["avg_duration_min"].mean() if "avg_duration_min" in df.columns else 0
)

col1.metric("Total Kecelakaan", f"{total_accidents:,}")
col2.metric("Rata-rata Keparahan", f"{avg_sev:.2f}")
col3.metric("Rata-rata Durasi (Menit)", f"{avg_dur:.2f}")

st.markdown("---")

# --- GRAFIK TREN WAKTU (TIME-SERIES) ---
st.subheader("📊 Grafik Tren Jumlah Kecelakaan per Bulan")

if "accident_month" in df.columns and "total_accidents" in df.columns:
  # Kelompokkan data berdasarkan bulan dan jumlahkan total kecelakaan
  df_trend = (
      df.groupby("accident_month")["total_accidents"].sum().reset_index()
  )
  df_trend = df_trend.sort_values("accident_month")

  # Set index menjadi accident_month agar line_chart Streamlit membacanya sebagai sumbu X waktu
  df_trend = df_trend.set_index("accident_month")

  # Tampilkan grafik garis interaktif bawaan Streamlit
  st.line_chart(df_trend)
else:
  st.warning(
      "Kolom 'accident_month' atau 'total_accidents' tidak ditemukan dalam"
      " dataset."
  )

st.markdown("---")

# --- TABEL DATA & PETA SEBARAN ---
st.subheader("🗺️ Peta Titik Zona Rawan (By Zone)")
if (
    "zone_center_lat" in df.columns
    and "zone_center_lng" in df.columns
    and "zone_id" in df.columns
):
    # 1. Bersihkan dan pastikan tipe data float
    clean_df = df.dropna(
        subset=["zone_center_lat", "zone_center_lng", "zone_id"]
    ).copy()
    clean_df["zone_center_lat"] = clean_df["zone_center_lat"].astype(float)
    clean_df["zone_center_lng"] = clean_df["zone_center_lng"].astype(float)

    # 2. Agregasi per zone_id
    map_df = (
        clean_df.groupby("zone_id")
        .agg({
            "zone_center_lat": "first",
            "zone_center_lng": "first",
            "total_accidents": "sum",
        })
        .reset_index()
    )

    map_df = map_df.rename(
        columns={"zone_center_lat": "lat", "zone_center_lng": "lon"}
    )

    if len(map_df) > 5000:
        map_df = (
            map_df.sort_values(by="total_accidents", ascending=False)
            .head(5000)
            .reset_index(drop=True)
        )

    # 3. Generate warna terang/neon agar kontras
    @st.cache_data
    def get_zone_colors(zone_series):
        unique_zones = zone_series.unique()
        np.random.seed(42)
        color_map = {}
        for zone in unique_zones:
            r_val = int(np.random.randint(120, 255))
            g_val = int(np.random.randint(120, 255))
            b_val = int(np.random.randint(120, 255))
            color_map[zone] = [r_val, g_val, b_val]
        return color_map

    zone_colors = get_zone_colors(map_df["zone_id"])
    map_df["color"] = map_df["zone_id"].map(
        lambda z: zone_colors.get(z, [255, 255, 0]) + [220]
    )

    if not map_df.empty:
        mid_lat = map_df["lat"].mean()
        mid_lon = map_df["lon"].mean()
    else:
        mid_lat, mid_lon = 37.0902, -95.7129

    # 4. Konfigurasi Layer PyDeck
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=map_df,
        get_position=["lon", "lat"],
        get_color="color",
        get_radius=25000,
        pickable=True,
        auto_highlight=True,
    )

    view_state = pdk.ViewState(
        latitude=mid_lat, longitude=mid_lon, zoom=3, pitch=0
    )

    # 5. Gunakan CartoDB Dark Matter (Tidak butuh Mapbox Token dan latar belakang pasti muncul)
    r = pdk.Deck(
        layers=[layer],
        initial_view_state=view_state,
        map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
        tooltip={
            "html": (
                "<b>Zone ID:</b> {zone_id} <br><b>Total Accidents:</b>"
                " {total_accidents}"
            )
        },
    )

    st.pydeck_chart(r, use_container_width=True)
else:
    st.info("Kolom koordinat atau zone_id tidak lengkap.")

st.subheader("🏆 Top 10 Zona dengan Kecelakaan Tertinggi")
if "zone_id" in df.columns and "total_accidents" in df.columns:
  top_zones = (
      df.groupby("zone_id")["total_accidents"]
      .sum()
      .reset_index()
      .sort_values(by="total_accidents", ascending=False)
      .head(10)
  )

  # Ubah zone_id menjadi string agar terbaca kategori di bar chart
  top_zones["zone_id"] = top_zones["zone_id"].astype(str)
  top_zones = top_zones.set_index("zone_id")

  st.bar_chart(top_zones)


# --- ANALISIS WAKTU: JAM KEJADIAN KECELAKAAN ---
st.subheader("⏰ Pola Jam Kejadian Kecelakaan (Hourly Distribution)")

# Pastikan ada kolom waktu/timestamp (misal: 'start_time' atau 'accident_hour')
# Jika data dataframe memiliki kolom timestamp, kita ekstrak jamnya:
if "start_time" in df.columns:
  # Konversi ke datetime dan ambil jamnya (0 - 23)
  df["accident_hour"] = pd.to_datetime(df["start_time"]).dt.hour

  # Kelompokkan berdasarkan jam
  df_hourly = (
      df.groupby("accident_hour")["total_accidents"].sum().reset_index()
  )
  df_hourly = df_hourly.set_index("accident_hour")

  # Tampilkan sebagai bar chart interaktif
  st.bar_chart(df_hourly)
  st.markdown(
      "Grafik di atas memperlihatkan tren jam berapa saja volume kecelakaan"
      " paling tinggi terjadi dalam rentang 24 jam."
  )
elif "accident_hour" in df.columns:
  # Jika kolom jam sudah tersedia langsung dari database/ETL
  df_hourly = (
      df.groupby("accident_hour")["total_accidents"].sum().reset_index()
  )
  df_hourly = df_hourly.set_index("accident_hour")
  st.bar_chart(df_hourly)
else:
  st.info(
      "💡 Tips: Pastikan ada kolom waktu/timestamp (seperti `start_time`) di"
      " view PostgreSQL kamu untuk mengaktifkan analisis per jam ini."
  )