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


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Filter, sort, kolom kategori, agregasi."""
    raise NotImplementedError
