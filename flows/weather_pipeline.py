import os
import time

import pandas as pd
from prefect import flow, task, get_run_logger

# PENGUJIAN FLOW
if os.getenv("USE_DEV_STUBS") == "1":
    from dev_stubs import extract_data, clean_data, engineer_features, load_data
else:
    from src.extract import extract_data
    from src.transform import clean_data, engineer_features
    from src.load import load_data


# TASKS
@task(name="Extract Weather Data", retries=3, retry_delay_seconds=10, timeout_seconds=300)
def extract_task(source_path: str, raw_output_path: str) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info(f"[EXTRACT] Membaca data dari: {source_path}")
    try:
        df = extract_data(source_path, raw_output_path)
    except Exception as exc:
        logger.error(f"[EXTRACT] Gagal: {exc}")
        raise
    logger.info(f"[EXTRACT] Selesai: {len(df):,} baris, {df.shape[1]} kolom. Raw disimpan di {raw_output_path}")
    return df


@task(name="Clean & Standardize Data", retries=2, retry_delay_seconds=5, timeout_seconds=600)
def clean_task(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    rows_before = len(df)
    logger.info(f"[CLEAN] Mulai: {rows_before:,} baris")
    try:
        cleaned = clean_data(df)
    except Exception as exc:
        logger.error(f"[CLEAN] Gagal: {exc}")
        raise
    logger.info(f"[CLEAN] Selesai: {len(cleaned):,} baris (dibuang {rows_before - len(cleaned):,})")
    return cleaned


@task(name="Filter by Location & Period", timeout_seconds=300)
def filter_task(df: pd.DataFrame, locations: list[str] | None,
                start_date: str | None, end_date: str | None) -> pd.DataFrame:
    logger = get_run_logger()
    rows_before = len(df)
    if locations:
        df = df[df["Location"].isin(locations)]
        logger.info(f"[FILTER] Lokasi dipilih: {locations}")
    if start_date or end_date:
        dt = pd.to_datetime(df["Date_Time"], errors="coerce")
        if start_date:
            df = df[dt >= pd.Timestamp(start_date)]
            dt = dt[df.index]
        if end_date:
            df = df[dt <= pd.Timestamp(end_date) + pd.Timedelta(days=1)]
        logger.info(f"[FILTER] Periode: {start_date or '-'} s/d {end_date or '-'}")
    logger.info(f"[FILTER] {rows_before:,} -> {len(df):,} baris")
    if df.empty:
        raise ValueError("Hasil filter kosong. Periksa parameter locations/start_date/end_date.")
    return df


@task(name="Feature Engineering & Aggregation", retries=2, retry_delay_seconds=5, timeout_seconds=600)
def feature_task(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info(f"[FEATURE] Mulai: {len(df):,} baris")
    try:
        out = engineer_features(df)
    except Exception as exc:
        logger.error(f"[FEATURE] Gagal: {exc}")
        raise
    logger.info(f"[FEATURE] Selesai: {len(out):,} baris, kolom: {list(out.columns)}")
    return out


@task(name="Export Processed Dataset", retries=2, retry_delay_seconds=5, timeout_seconds=300)
def export_task(df: pd.DataFrame, processed_output_path: str) -> str:
    logger = get_run_logger()
    os.makedirs(os.path.dirname(processed_output_path) or ".", exist_ok=True)
    df.to_csv(processed_output_path, index=False)
    logger.info(f"[EXPORT] Processed dataset disimpan: {processed_output_path} ({len(df):,} baris)")
    return processed_output_path


@task(name="Load to Database", retries=3, retry_delay_seconds=15, timeout_seconds=900)
def load_task(df: pd.DataFrame) -> int:
    logger = get_run_logger()
    logger.info(f"[LOAD] Memuat {len(df):,} baris ke database")
    try:
        n = load_data(df)
    except Exception as exc:
        logger.error(f"[LOAD] Gagal: {exc}")
        raise
    logger.info(f"[LOAD] Selesai: {n:,} baris dimuat")
    return n


# FLOW
@flow(name="weather-etl-pipeline", log_prints=True)
def weather_pipeline(
    input_path: str = "data/raw/weather_data.csv",
    raw_output_path: str = "data/raw/raw_weather.csv",
    processed_output_path: str = "data/processed/processed_weather.csv",
    locations: list[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    logger = get_run_logger()
    logger.info(
        f"Pipeline dimulai | input={input_path} | locations={locations} "
        f"| periode={start_date}..{end_date}"
    )
    t0 = time.time()
    try:
        # Dependency: tiap task menerima future dari task sebelumnya
        raw_f = extract_task.submit(input_path, raw_output_path)
        clean_f = clean_task.submit(raw_f)
        filter_f = filter_task.submit(clean_f, locations, start_date, end_date)
        feat_f = feature_task.submit(filter_f)
        export_f = export_task.submit(feat_f, processed_output_path)
        # Load menunggu export selesai
        load_f = load_task.submit(feat_f, wait_for=[export_f])

        rows_loaded = load_f.result()
        out_path = export_f.result()
    except Exception as exc:
        logger.error(f"Pipeline GAGAL: {exc}")
        raise

    summary = {
        "processed_file": out_path,
        "rows_loaded": rows_loaded,
        "duration_seconds": round(time.time() - t0, 2),
    }
    logger.info(f"Pipeline selesai: {summary}")
    return summary


if __name__ == "__main__":
    weather_pipeline()
