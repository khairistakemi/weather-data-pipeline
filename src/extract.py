import logging
import os
from datetime import datetime, timezone
from io import StringIO

import pandas as pd
import requests
from prefect import get_run_logger

REQUIRED_COLUMNS = [
    "Location",
    "Date_Time",
    "Temperature_C",
    "Humidity_pct",
    "Precipitation_mm",
    "Wind_Speed_kmh",
]


def get_logger_safe():
    """Menggunakan Prefect logger saat dijalankan dalam flow, atau logging standar saat dites mandiri."""
    try:
        return get_run_logger()
    except Exception:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        )
        return logging.getLogger("extract_weather")


def extract_data(
    source_path: str = "data/raw/weather_data.csv",
    raw_output_path: str = "data/raw/raw_weather.csv",
) -> pd.DataFrame:
    """
    Membaca data cuaca mentah (dari file CSV lokal atau URL), memvalidasi skema
    kolom wajib, lalu menyimpan salinan mentah ke raw_output_path.
    Mengembalikan DataFrame hasil ekstraksi.
    """
    logger = get_logger_safe()
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    try:
        logger.info(f"[EXTRACT] Memulai ekstraksi data dari '{source_path}' pada {ingested_at}")

        # 1. Baca data dari URL (HTTP/HTTPS) atau file CSV lokal
        if source_path.startswith(("http://", "https://")):
            response = requests.get(source_path, timeout=60)
            response.raise_for_status()
            df = pd.read_csv(StringIO(response.text))
        else:
            if not os.path.exists(source_path):
                raise FileNotFoundError(
                    f"File sumber tidak ditemukan di '{source_path}'. "
                    "Pastikan weather_data.csv sudah diunduh ke folder data/raw/."
                )
            df = pd.read_csv(source_path)

        # 2. Validasi isi & skema kolom agar sesuai dengan tahap Transform
        if df.empty:
            raise ValueError(f"Dataset dari '{source_path}' kosong (0 baris).")

        missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing_cols:
            raise ValueError(
                f"Kolom wajib tidak lengkap. Kolom yang hilang: {missing_cols}"
            )

        # 3. Simpan salinan data mentah ke data/raw/raw_weather.csv
        output_dir = os.path.dirname(raw_output_path) or "."
        os.makedirs(output_dir, exist_ok=True)
        df.to_csv(raw_output_path, index=False)

        logger.info(
            f"[EXTRACT] Berhasil menyimpan {len(df):,} baris & {df.shape[1]} kolom "
            f"ke '{raw_output_path}' (waktu ambil: {ingested_at})"
        )
        return df

    except FileNotFoundError as exc:
        logger.error(f"[EXTRACT] File tidak ditemukan: {exc}")
        raise
    except requests.exceptions.RequestException as exc:
        logger.error(f"[EXTRACT] Gagal mengambil data dari URL '{source_path}': {exc}")
        raise
    except (pd.errors.EmptyDataError, pd.errors.ParserError) as exc:
        logger.error(f"[EXTRACT] Gagal mem-parsing file CSV '{source_path}': {exc}")
        raise
    except ValueError as exc:
        logger.error(f"[EXTRACT] Validasi data gagal: {exc}")
        raise
    except Exception as exc:
        logger.error(f"[EXTRACT] Terjadi kesalahan tak terduga saat ekstraksi: {exc}")
        raise


if __name__ == "__main__":
    extract_data()
