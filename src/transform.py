import pandas as pd


def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Membersihkan dan menstandarisasi raw dataset cuaca:
    1. Standarisasi spasi & format teks pada kolom Location
    2. Type casting kolom Date_Time ke datetime dan parameter cuaca ke numerik
    3. Penanganan missing values (NaN) pada kolom wajib
    4. Penghapusan duplikasi berdasarkan kombinasi Location dan Date_Time
    5. Validasi rentang fisik (outlier filtering) dan pembulatan presisi desimal
    """
    df_clean = df.copy()

    # 1. Standarisasi teks pada kolom Location (hapus spasi berlebih di awal/akhir)
    if "Location" in df_clean.columns:
        df_clean["Location"] = df_clean["Location"].astype(str).str.strip()

    # 2. Type casting: konversi Date_Time ke datetime dan kolom ukur ke numerik
    df_clean["Date_Time"] = pd.to_datetime(df_clean["Date_Time"], errors="coerce")

    numeric_cols = [
        "Temperature_C",
        "Humidity_pct",
        "Precipitation_mm",
        "Wind_Speed_kmh",
    ]
    for col in numeric_cols:
        df_clean[col] = pd.to_numeric(df_clean[col], errors="coerce")

    # 3. Penanganan missing values (hapus baris jika ada nilai kosong/gagal parsing)
    df_clean = df_clean.dropna(subset=["Location", "Date_Time"] + numeric_cols)

    # 4. Penghapusan data duplikat berdasarkan kunci unik stasiun/kota & waktu
    df_clean = df_clean.drop_duplicates(subset=["Location", "Date_Time"], keep="first")

    # 5. Validasi rentang nilai fisik cuaca (menjaga dari outlier tidak wajar)
    df_clean = df_clean[
        (df_clean["Temperature_C"].between(-60, 60))
        & (df_clean["Humidity_pct"].between(0, 100))
        & (df_clean["Precipitation_mm"] >= 0)
        & (df_clean["Wind_Speed_kmh"] >= 0)
    ]

    # 6. Standarisasi presisi angka desimal (2 angka di belakang koma) & reset index
    df_clean[numeric_cols] = df_clean[numeric_cols].round(2)
    df_clean = df_clean.reset_index(drop=True)

    return df_clean


def _kategori_suhu(temp: float) -> str:
    """Mengelompokkan rata-rata suhu per 8 jam."""
    if temp < 14.0:
        return "Cool"
    if temp <= 15.5:
        return "Moderate"
    return "Warm"


def _kategori_hujan(precip: float) -> str:
    """Mengelompokkan rata-rata curah hujan per 8 jam."""
    if precip < 4.8:
        return "Light Rain"
    if precip <= 5.2:
        return "Moderate Rain"
    return "Heavy Rain"


def _kategori_angin(wind: float) -> str:
    """Mengelompokkan rata-rata kecepatan angin per 8 jam."""
    if wind < 14.6:
        return "Calm"
    if wind <= 15.4:
        return "Breezy"
    return "Windy"


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Membuat dataset cuacanya jadi ringkasan per kota, date, dan rentangan 8 jam:
    1. Mengambil date, month, lalu ngebagi jam menjadi 3 blok waktu (00-08, 08-16, 16-24)
    2. Menghitung rata-rata, nilai min/max, dan total data per kota dan blok waktu
    3. Membuat kolom baru (selisih suhu, label waktu, kategori suhu, hujan, dan angin)
    4. Mengurutkan hasil berdasarkan kota, date, dan blok waktu
    """
    # menyalin data agar tabel asli dari tahap sebelumnya tidak berubah
    df_feat = df.copy()
    if df_feat.empty:
        return df_feat

    # memastikan kolom waktu bertipe datetime lalu ambil tanggalnya
    df_feat["Date_Time"] = pd.to_datetime(df_feat["Date_Time"], errors="coerce")
    df_feat["Date"] = df_feat["Date_Time"].dt.date

    # membagi 1 hari menjadi 3 blok waktu per 8 jam 
    df_feat["Time_Block"] = pd.cut(
        df_feat["Date_Time"].dt.hour,
        bins=[-1, 7, 15, 23],
        labels=["00:00-08:00", "08:00-16:00", "16:00-24:00"],
    ).astype(str)

    # mengrinkas data berdasarkan kota, date, dan blok waktu
    df_agg = (
        df_feat.groupby(["Location", "Date", "Time_Block"], as_index=False)
        .agg(
            Total_Records=("Temperature_C", "count"),
            Avg_Temp_C=("Temperature_C", "mean"),
            Min_Temp_C=("Temperature_C", "min"),
            Max_Temp_C=("Temperature_C", "max"),
            Avg_Humidity_pct=("Humidity_pct", "mean"),
            Total_Precip_mm=("Precipitation_mm", "sum"),
            Avg_Precip_mm=("Precipitation_mm", "mean"),
            Avg_Wind_kmh=("Wind_Speed_kmh", "mean"),
            Max_Wind_kmh=("Wind_Speed_kmh", "max"),
        )
    )

    # menambahkan kolom bulan dan label waktu biar lebih mudah dibaca saat analisis
    df_agg["Month"] = pd.to_datetime(df_agg["Date"]).dt.month
    label_waktu = {
        "00:00-08:00": "Pagi",
        "08:00-16:00": "Siang",
        "16:00-24:00": "Malam",
    }
    df_agg["Time_Label"] = df_agg["Time_Block"].map(label_waktu)

    # menghitung selisih suhu tertinggi dan terendah pada blok waktu tersebut
    df_agg["Temp_Range_C"] = df_agg["Max_Temp_C"] - df_agg["Min_Temp_C"]

    # merapihkan angka desimal menjadi 2 angka di belakang koma
    kolom_angka = [
        "Avg_Temp_C",
        "Min_Temp_C",
        "Max_Temp_C",
        "Temp_Range_C",
        "Avg_Humidity_pct",
        "Total_Precip_mm",
        "Avg_Precip_mm",
        "Avg_Wind_kmh",
        "Max_Wind_kmh",
    ]
    df_agg[kolom_angka] = df_agg[kolom_angka].round(2)

    # menambahkan kolom kategori cuaca dari hasil rata-rata
    df_agg["Temp_Category"] = df_agg["Avg_Temp_C"].apply(_kategori_suhu)
    df_agg["Rain_Category"] = df_agg["Avg_Precip_mm"].apply(_kategori_hujan)
    df_agg["Wind_Category"] = df_agg["Avg_Wind_kmh"].apply(_kategori_angin)

    # mengurutkan tabel berdasarkan nama kota, date, dan blok waktu
    df_agg = df_agg.sort_values(["Location", "Date", "Time_Block"]).reset_index(drop=True)

    # menyusun urutan kolom agar rapi
    urutan_kolom = [
        "Location",
        "Date",
        "Month",
        "Time_Block",
        "Time_Label",
        "Total_Records",
        "Avg_Temp_C",
        "Min_Temp_C",
        "Max_Temp_C",
        "Temp_Range_C",
        "Avg_Humidity_pct",
        "Total_Precip_mm",
        "Avg_Precip_mm",
        "Avg_Wind_kmh",
        "Max_Wind_kmh",
        "Temp_Category",
        "Rain_Category",
        "Wind_Category",
    ]
    return df_agg[urutan_kolom]
